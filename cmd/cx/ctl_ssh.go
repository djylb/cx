package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/djylb/timeshim"
)

const sshConnect = 90 * time.Second
const wireReady = "cx-wire: ready\n"
const wireHopReady = "cx-wire: hop-ready\n"
const wireProgress = "cx-wire: receiving\n"

var unsupportedMaster atomic.Bool

var detectMaster sync.Once
var masterChecked = make(chan struct{})

func checkMaster() {
	_ = checkMasterWithin(context.Background())
}

func checkMasterWithin(ctx context.Context) error {
	if runtime.GOOS != "windows" {
		return nil
	}
	detectMaster.Do(func() {
		go func() {
			defer close(masterChecked)
			probe, stop := context.WithTimeout(context.Background(), 3*time.Second)
			defer stop()
			// -G expands options and exits before opening a connection.
			b, e := exec.CommandContext(probe, "ssh", "-G", "-F", os.DevNull, "-oControlMaster=auto", "-oControlPath=none", "-oControlPersist=10m", "--", "cx-probe").CombinedOutput()
			if (e != nil && unsupportedDiagnostic(runtime.GOOS, string(b))) || (e == nil && !strings.Contains(strings.ToLower(string(b)), "controlmaster auto")) {
				unsupportedMaster.Store(true)
			}
		}()
	})
	select {
	case <-masterChecked:
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

func sshOptions() ([]string, error) {
	opts, _, e := endpointSSHOptions(context.Background(), "")
	return opts, e
}

// Each alias on this machine has a current control socket generation. Changed
// generations leave existing sessions alone, including masters that cannot
// respond to control commands.
type sshMaster struct {
	state      string
	generation string
}

const sshGenerationBytes = 8

func (m *sshMaster) controlOption() string {
	socket := filepath.Join(filepath.Dir(m.state), "cm-%C-"+m.generation)
	return "-oControlPath=" + strconv.Quote(filepath.ToSlash(socket))
}

func endpointSSHOptions(ctx context.Context, host string) ([]string, sshMaster, error) {
	// Compression keeps JSON listings (several MB on a busy node) quick over slow links.
	opts := []string{"-oBatchMode=yes", "-oCompression=yes", "-oConnectTimeout=" + strconv.Itoa(int(sshConnect/time.Second))}
	var master sshMaster
	if e := ctx.Err(); e != nil {
		return nil, master, e
	}
	if e := checkMasterWithin(ctx); e != nil {
		return nil, master, e
	}
	if unsupportedMaster.Load() {
		return opts, master, nil
	}
	home, e := os.UserHomeDir()
	if e != nil {
		return nil, master, e
	}
	dir := filepath.Join(home, ".cache", "cx", "ssh")
	// Allow room for the expanded %C, the generation and OpenSSH's temporary
	// listener suffix, even when OpenSSH creates a new master.
	if len(dir)+len("/cm-")+40+1+2*sshGenerationBytes+17 >= 104 && runtime.GOOS != "windows" {
		sum := sha256.Sum256([]byte(home))
		dir = filepath.Join("/tmp", fmt.Sprintf("cx-%d-%x", os.Getuid(), sum[:6]))
	}
	if e = os.MkdirAll(dir, 0700); e != nil {
		return nil, master, e
	}
	info, e := os.Lstat(dir)
	if e != nil {
		return nil, master, e
	}
	if !info.IsDir() || !privateSSHDir(info) {
		return nil, master, fmt.Errorf("SSH control directory must be private: %s", dir)
	}
	path := "-oControlPath=" + strconv.Quote(filepath.ToSlash(filepath.Join(dir, "cm-%C")))
	if host != "" {
		sum := sha256.Sum256([]byte(host))
		master.state = filepath.Join(dir, fmt.Sprintf("master-%x", sum[:sshGenerationBytes]))
		lock, lockErr := lockUntil(ctx, master.state+".lock")
		if lockErr != nil {
			return nil, master, lockErr
		}
		defer closeBestEffort(lock)
		master.generation, e = master.current()
		if e != nil {
			return nil, master, e
		}
		path = master.controlOption()
	}
	opts = append(opts, "-oControlMaster=auto", path, "-oControlPersist=10m")
	return opts, master, nil
}

// The generation file is private and read and written under its lock. If a
// controller dies during a write, a fresh generation repairs the short file.
func (m *sshMaster) current() (string, error) {
	b, e := os.ReadFile(m.state)
	if os.IsNotExist(e) {
		return strings.TrimPrefix(filepath.Base(m.state), "master-"), nil
	}
	if e != nil {
		return "", e
	}
	if gen, err := hex.DecodeString(string(b)); err == nil && len(gen) == sshGenerationBytes {
		return string(b), nil
	}
	return m.next()
}

func (m *sshMaster) next() (string, error) {
	var nonce [sshGenerationBytes]byte
	_, _ = rand.Read(nonce[:])
	gen := hex.EncodeToString(nonce[:])
	return gen, os.WriteFile(m.state, []byte(gen), 0600)
}

func (m *sshMaster) retire(ctx context.Context) error {
	lock, e := lockUntil(ctx, m.state+".lock")
	if e != nil {
		return e
	}
	defer closeBestEffort(lock)
	if e = ctx.Err(); e != nil {
		return e
	}
	gen, e := m.current()
	if e == nil && gen == m.generation {
		_, e = m.next()
	}
	return e
}

const (
	// Leave headroom below OpenSSH's default MaxSessions of ten. Long-lived
	// observers and streams cannot take the first two slots.
	sshSessionSlots        = 8
	sshQuerySlots          = 2
	sshSessionPollInterval = 50 * time.Millisecond
)

type sshSessionAdmissionError struct{ error }

func (e sshSessionAdmissionError) Unwrap() error { return e.error }

func (m *sshMaster) acquireSession(ctx context.Context, long bool) (*os.File, error) {
	first := 0
	if long {
		first = sshQuerySlots
	}
	for {
		if e := ctx.Err(); e != nil {
			return nil, e
		}
		slot, e := m.trySSHSession(first)
		if slot != nil || e != nil {
			return slot, e
		}
		if e = timeshim.Sleep(ctx, timeshim.Or(contextClock(ctx)), sshSessionPollInterval); e != nil {
			return nil, e
		}
	}
}

func (m *sshMaster) trySSHSession(first int) (*os.File, error) {
	guard, e := lockPath(m.state+".lock", os.O_CREATE)
	if e != nil || guard == nil {
		return nil, e
	}
	defer closeBestEffort(guard)
	// A waiter follows a retired generation before opening a session.
	m.generation, e = m.current()
	if e != nil {
		return nil, e
	}
	for i := first; i < sshSessionSlots; i++ {
		// Keep the lock files in place: removing a locked inode would let a
		// second process lock a new inode at the same path.
		path := fmt.Sprintf("%s-%s-session-%d.lock", m.state, m.generation, i)
		slot, e := lockPath(path, os.O_CREATE)
		if slot != nil || e != nil {
			return slot, e
		}
	}
	return nil, nil
}

func unsupportedDiagnostic(platform, diag string) bool {
	if platform != "windows" {
		return false
	}
	s := strings.ToLower(diag)
	for _, k := range []string{"controlmaster", "controlpath", "controlpersist", "unix_listener", "mux_client", "getsockname failed", "af_unix"} {
		if strings.Contains(s, k) {
			return true
		}
	}
	return false
}

// Option parsing can reject the command before SSH opens a session. Runtime
// mux diagnostics can also arrive after a remote command has started.
func masterOptionsRejected(platform, diag string) bool {
	if platform != "windows" || strings.Contains(diag, wireHopReady) {
		return false
	}
	for line := range strings.SplitSeq(strings.ToLower(diag), "\n") {
		_, option, rejected := strings.Cut(strings.TrimSpace(line), "bad configuration option: ")
		if rejected && (option == "controlmaster" || option == "controlpath" || option == "controlpersist") {
			return true
		}
	}
	return false
}

type progressWriter struct {
	dst      io.Writer
	activity chan<- struct{}
	active   *atomic.Bool
	final    *atomic.Bool
	tail     string
	stderr   bool
}

func (w *progressWriter) Write(p []byte) (int, error) {
	if !w.stderr {
		w.active.Store(true)
		w.final.Store(true)
	} else {
		part := w.tail + string(p)
		if strings.Contains(part, wireReady) {
			w.final.Store(true)
		}
		if strings.Contains(part, wireReady) || strings.Contains(part, wireHopReady) {
			w.active.Store(true)
		}
		w.tail = part[max(0, len(part)-max(len(wireReady), len(wireHopReady))):]
	}
	if w.active.Load() {
		select {
		case w.activity <- struct{}{}:
		default:
		}
	}
	return w.dst.Write(p)
}

var errWireSilence = fmt.Errorf("wire silence: %w", context.DeadlineExceeded)
var errSSHMasterUnsupported = fmt.Errorf("%w: SSH multiplexing unsupported", ctlExit(9))

// SSH's exit 255 also covers identity and authentication failures. A proxy
// can report a closed connection after either, so check those first.
func sshRouteFailure(err error, diag string) (interrupted, identityRejected bool) {
	diag = strings.ToLower(diag)
	for _, rejection := range []string{"host key verification failed", "remote host identification has changed",
		"permission denied", "authentication failed", "authentication failures"} {
		if strings.Contains(diag, rejection) {
			return false, true
		}
	}
	if errors.Is(err, errWireSilence) {
		return true, false
	}
	exit, ok := errors.AsType[*exec.ExitError](err)
	if !ok || exit.ExitCode() != 255 {
		return false, false
	}
	if strings.Contains(diag, "cx: relay to ") && strings.Contains(diag, "wire silence: context deadline exceeded") {
		return true, false
	}
	for _, interruption := range []string{"connection reset", "connection closed", "connection refused", "connection timed out",
		"operation timed out", "timed out during banner exchange", "broken pipe", "no route to host", "network is unreachable", "disconnected from"} {
		if strings.Contains(diag, interruption) {
			return true, false
		}
	}
	return false, false
}

// Acknowledgement or output switches from the connection clock to the
// silence clock. Only those clocks can produce errWireSilence.
func runWithActivity(ctx context.Context, cmd *transportProcess, cancel context.CancelFunc, connect, idle time.Duration, out, diag io.Writer, onReady func(), connectUntilReady bool) (ready bool, err error) {
	activity := make(chan struct{}, 1)
	final := &cmd.answered
	var active atomic.Bool
	// Only the controller can distinguish a silent relay from an acknowledged node.
	// Preserve the error chain used for exit codes, retry and transport history.
	defer func() {
		if err == nil {
			return
		}
		phase := "connecting to node"
		if final.Load() {
			phase = "waiting for node response"
		} else if active.Load() {
			phase = "relay ready, waiting for node"
		}
		err = fmt.Errorf("%s: %w", phase, err)
	}()
	cmd.Stdout = &progressWriter{dst: out, activity: activity, active: &active, final: final}
	cmd.Stderr = &progressWriter{dst: diag, activity: activity, active: &active, final: final, stderr: true}
	if cmd.WaitDelay == 0 {
		cmd.WaitDelay = time.Second
	}
	if e := cmd.startTransport(); e != nil {
		return false, e
	}
	done := make(chan processWait, 1)
	go func() { done <- processWait{cmd.waitTransport()} }()
	timer := timeshim.NewTimer(timeshim.Or(contextClock(ctx)), connect)
	defer timer.Stop()
	announce := func() {
		if onReady != nil && final.Load() {
			onReady()
			onReady = nil
		}
	}
	defer announce()
	progress := func() {
		announce()
		if !connectUntilReady || final.Load() {
			timer.Reset(idle)
		}
	}
	for {
		select {
		case waited := <-done:
			if e := ctx.Err(); e != nil {
				return final.Load(), e
			}
			return final.Load(), waited.err
		case <-ctx.Done():
			cancel()
			<-done
			return final.Load(), ctx.Err()
		case <-activity:
			progress()
		case <-timer.C:
			select {
			case waited := <-done:
				return final.Load(), waited.err
			case <-activity:
				if !connectUntilReady || final.Load() {
					progress()
					continue
				}
			default:
			}
			cause := ctx.Err()
			cancel()
			<-done
			if cause != nil {
				return final.Load(), cause
			}
			return final.Load(), errWireSilence
		}
	}
}

type transportProcess struct {
	host string
	*exec.Cmd
	ctx               context.Context
	master            sshMaster
	session           *os.File
	started           time.Time
	proxies           []process
	unanswered        *time.Timer
	watchRequest      []byte
	watchInput        *os.File
	connect, idle     time.Duration
	onReady           func()
	longSession       bool
	remote            bool
	connectUntilReady bool
	answered          atomic.Bool
}

func (p *transportProcess) releaseSession() {
	if p.session != nil {
		closeBestEffort(p.session)
		p.session = nil
	}
}

func (p *transportProcess) startTransport() (err error) {
	if p.Process != nil {
		return p.Start()
	}
	if p.master.state != "" {
		old := p.master.controlOption()
		p.session, err = p.master.acquireSession(p.ctx, p.longSession)
		if err != nil {
			return sshSessionAdmissionError{fmt.Errorf("waiting for SSH session: %w", err)}
		}
		if current := p.master.controlOption(); current != old {
			for i, arg := range p.Args {
				if arg == old {
					p.Args[i] = current
					break
				}
			}
		}
	}
	defer func() {
		if err != nil {
			p.releaseSession()
		}
	}()
	if err = p.ctx.Err(); err != nil {
		return err
	}
	p.watchCancel()
	p.started = timeshim.Or(contextClock(p.ctx)).Now()
	if p.watchRequest != nil {
		rd, wr, e := os.Pipe()
		if e != nil {
			return e
		}
		defer closeBestEffort(rd)
		p.Stdin, p.watchInput = rd, wr
		if err = p.Start(); err != nil {
			closeBestEffort(wr)
			return err
		}
		go func() { _, _ = wr.Write(p.watchRequest) }()
		return nil
	}
	return p.Start()
}

func (p *transportProcess) waitTransport() error {
	defer p.releaseSession()
	if p.watchInput != nil {
		defer closeBestEffort(p.watchInput)
	}
	defer func() {
		if p.unanswered != nil {
			p.unanswered.Stop()
		}
		p.endProxies()
	}()
	return p.Wait()
}

func (p *transportProcess) runTransport() error {
	if e := p.startTransport(); e != nil {
		return e
	}
	return p.waitTransport()
}

func (p *transportProcess) run(ctx context.Context, cancel context.CancelFunc, out io.Writer, diag *bytes.Buffer) (outcome error) {
	// A canceled stdio transfer must unblock the exec stdin copier even if
	// the child has already exited and exec.Cmd no longer calls Cancel.
	if rd, ok := p.Stdin.(*io.PipeReader); ok {
		stop := context.AfterFunc(p.ctx, func() { closeBestEffort(rd) })
		defer stop()
	}
	ready, e := runWithActivity(p.ctx, p, cancel, p.connect, p.idle, out, diag, func() {
		p.noteTransport(true, nil)
		if p.onReady != nil {
			p.onReady()
		}
	}, p.connectUntilReady)
	defer func() {
		if ready || outcome != nil {
			p.noteTransport(ready, outcome)
		}
	}()
	if cause := ctx.Err(); cause != nil {
		if errors.Is(e, cause) {
			return e
		}
		return cause
	}
	if e == nil || p.Process == nil || p.master.state == "" {
		return e
	}
	var ex *exec.ExitError
	failedBeforeReady := !ready && errors.As(e, &ex) && ex.ExitCode() == 255
	if failedBeforeReady && masterOptionsRejected(runtime.GOOS, diag.String()) {
		unsupportedMaster.Store(true)
		return errSSHMasterUnsupported
	}
	if errors.Is(e, errWireSilence) || failedBeforeReady {
		if retireErr := p.master.retire(ctx); retireErr != nil && ctx.Err() == nil {
			diagnosticf("cx: SSH control socket: %v\n", retireErr)
		}
	}
	if cause := ctx.Err(); cause != nil {
		return cause
	}
	return e
}

func (h endpoint) connectionBudget(idle time.Duration) time.Duration {
	if h.SSH == "" {
		return idle
	}
	d := sshConnect
	for r := h.relay; r != nil; r = r.relay {
		d += sshConnect
	}
	return d
}
func cleanDiag(b []byte) string {
	s := strings.ReplaceAll(string(b), wireReady, "")
	s = strings.ReplaceAll(s, wireHopReady, "")
	return strings.ReplaceAll(s, wireProgress, "")
}
func (h endpoint) rawSSH(ctx context.Context, program string, args []string, stdin string, idle time.Duration) ([]byte, error) {
	// Probe and bootstrap batches can be replayed against the same staging name.
	for i := 0; ; i++ {
		opts, master, e := endpointSSHOptions(ctx, h.SSH)
		if e != nil {
			return nil, e
		}
		c, stop := context.WithCancel(ctx)
		cmd := transportProcess{Cmd: exec.CommandContext(c, program, append(opts, args...)...), ctx: c, master: master,
			connect: sshConnect, idle: idle, host: h.name, remote: true, longSession: program == "sftp"}
		cmd.Stdin = strings.NewReader(stdin)
		var b, diag bytes.Buffer
		e = cmd.run(ctx, stop, &b, &diag)
		stop()
		if errors.Is(e, errSSHMasterUnsupported) {
			i--
			continue
		}
		if e != nil {
			var ex *exec.ExitError
			_, admissionFailed := errors.AsType[sshSessionAdmissionError](e)
			retry := !admissionFailed && (errors.Is(e, context.DeadlineExceeded) || (errors.As(e, &ex) && ex.ExitCode() == 255))
			if retry && i < 3 && ctx.Err() == nil {
				if err := pause(ctx, time.Second<<i); err != nil {
					return nil, err
				}
				continue
			}
			return nil, fmt.Errorf("%s: %w: %s", program, e, diag.String())
		}
		return b.Bytes(), nil
	}
}

// An operation can compute for longer than the controller's silence limit, for
// example a listing on a loaded node. Progress lines keep the silence clock for
// lost connections; the operation itself stays bounded by the caller's deadline.
// They stop after wireProgressLimit so that a stuck operation still ends for
// callers without one.
const (
	wireProgressInterval = 2 * time.Second
	wireProgressLimit    = 30 * time.Minute
)

func reportWireProgress(w io.Writer, interval time.Duration) (stop func()) {
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for range wireProgressLimit / interval {
			select {
			case <-done:
				return
			case <-ticker.C:
				if _, err := io.WriteString(w, wireProgress); err != nil {
					return
				}
			}
		}
	}()
	return func() { close(done) }
}

type receiveProgress struct{ last time.Time }

func (w *receiveProgress) Write(p []byte) (int, error) {
	if time.Since(w.last) >= time.Second {
		if _, e := io.WriteString(os.Stderr, wireProgress); e != nil {
			return 0, e
		}
		w.last = time.Now()
	}
	return len(p), nil
}
