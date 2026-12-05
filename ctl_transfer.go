package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/djylb/timeshim"
)

// commandInput only charges the idle budget while a read is outstanding.
// A completed read cannot time out a later read or close inherited stdin.
type commandInput struct {
	ctx  context.Context
	idle time.Duration
}

func (r commandInput) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	ctx := r.ctx
	if r.idle > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.idle)
		defer cancel()
	}
	return readStdin(ctx, p)
}

// With sole ownership of the pipe, a read of at most the buffered bytes
// cannot block waiting for a sender. This also bounds a receive if the
// sender disconnected while its transport retained a write handle.
func readReadyPipe(ctx context.Context, p []byte, peek func() (uint32, error), read func([]byte) (int, error)) (int, error) {
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		available, err := peek()
		if err != nil {
			return 0, err
		}
		if available > 0 {
			n := min(uint64(len(p)), uint64(available))
			return read(p[:int(n)])
		}
		if err := pause(ctx, 10*time.Millisecond); err != nil {
			return 0, err
		}
	}
}

func transferSetting(key string, fallback time.Duration, zero bool) (time.Duration, error) {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback, nil
	}
	d, e := time.ParseDuration(raw + "s")
	if e != nil || d < 0 || !zero && d == 0 {
		return 0, fmt.Errorf("%s requires seconds", key)
	}
	return d, nil
}
func retryTransfer(ctx context.Context, attempt func() error) error {
	window, e := transferSetting("CX_PUBLISH_RETRY_WINDOW", 30*time.Minute, true)
	if e != nil {
		return e
	}
	clock := timeshim.Or(contextClock(ctx))
	end := clock.Now().Add(window)
	delay := 5 * time.Second
	for {
		e = attempt()
		if e == nil || ctx.Err() != nil {
			return e
		}
		var ex *exec.ExitError
		connection := errors.Is(e, ctlExit(9)) || errors.Is(e, context.DeadlineExceeded) || errors.Is(e, io.ErrUnexpectedEOF) || errors.Is(e, io.ErrClosedPipe) || errors.Is(e, syscall.EPIPE) || errors.As(e, &ex) && (ex.ExitCode() == 255 || ex.ExitCode() == 9)
		if !connection || clock.Now().Add(delay).After(end) {
			return e
		}
		diagnosticf("cx: transfer interrupted; retry in %s: %v\n", delay, e)
		if err := timeshim.Sleep(ctx, clock, delay); err != nil {
			return err
		}
		delay = min(2*delay, time.Minute)
	}
}
func sendTask(ctx context.Context, h endpoint, req jobSubmission, raw []byte, progress func(int64)) error {
	idle, e := transferSetting("CX_TRANSFER_IDLE", 120*time.Second, false)
	if e != nil {
		return e
	}
	d, e := submissionDir(req.Host, req.ID)
	if e != nil {
		return e
	}
	digest := snapSum(raw)
	p := filepath.Join(d, "packet-"+digest)
	if e = snapImmutable(p, raw); e != nil {
		return e
	}
	return retryTransfer(ctx, func() error {
		return sendPacket(ctx, h, []string{"task-receive", req.ID, digest, strconv.Itoa(len(raw)), idle.String()}, p, progress, idle, nil)
	})
}
func taskPacketPath(root, id string) (string, error) {
	dir, e := jobDir(filepath.Join(root, ".work"), id)
	return filepath.Join(dir, ".offered.json"), e
}
func receiveTask(ctx context.Context, a []string) error {
	if len(a) != 4 || !snapHex(a[1], 64) {
		return errors.New("invalid task offer")
	}
	size, e := strconv.ParseInt(a[2], 10, 64)
	if e != nil || size < 0 {
		return errors.New("invalid task size")
	}
	idle, e := time.ParseDuration(a[3])
	if e != nil || idle <= 0 {
		return errors.New("invalid transfer timeout")
	}
	root, e := stateRoot()
	if e != nil {
		return e
	}
	p, e := taskPacketPath(root, a[0])
	if e != nil {
		return e
	}
	lock, e := jobOperationLock(ctx, root, a[0])
	if e != nil {
		return e
	}
	defer closeBestEffort(lock)
	if hash, hashErr := fileHash(p); hashErr == nil {
		if hash != a[1] {
			return errors.New("job already bound to another request")
		}
		_, hashErr = fmt.Fprintln(os.Stdout, "done")
		return hashErr
	} else if !os.IsNotExist(hashErr) {
		return hashErr
	}
	if e = os.MkdirAll(filepath.Dir(p), 0700); e != nil {
		return e
	}
	part := filepath.Join(filepath.Dir(p), "."+a[1]+".part")
	if e = receivePacket(part, a[1], size, commandInput{ctx, idle}, os.Stdout); e != nil {
		return e
	}
	return os.Rename(part, p)
}
func startInstalledTask(ctx context.Context, id, hash string) error {
	root, e := stateRoot()
	if e != nil {
		return e
	}
	p, e := taskPacketPath(root, id)
	if e != nil {
		return e
	}
	b, e := readSharedFile(p)
	if e != nil {
		return e
	}
	if snapSum(b) != hash {
		return errors.New("task packet checksum mismatch")
	}
	err := startNodeJob(ctx, string(b))
	if err != nil && (ctx.Err() != nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) {
		// The same digest can be replayed even if the launcher lost its
		// acknowledgement after the node published the registration.
		diagnosticf("cx: registration of %s unconfirmed: %v\n", id, errors.Join(err, ctx.Err()))
		return ctlExit(9)
	}
	return err
}

func transferLock(ctx context.Context, path string) (*os.File, error) {
	ctx, cancel := context.WithTimeout(ctx, transferLimit)
	defer cancel()
	for {
		lock, e := lockPath(path, os.O_CREATE)
		if e != nil || lock != nil {
			return lock, e
		}
		if e = pause(ctx, 150*time.Millisecond); e != nil {
			return nil, e
		}
	}
}
