package main

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

func snapManifest(store, id string) (Manifest, []byte, error) {
	var m Manifest
	if !snapHex(id, 64) {
		return m, nil, errors.New("invalid snapshot ID")
	}
	b, e := readSharedFile(filepath.Join(store, "manifests", id+".json"))
	if e != nil {
		return m, nil, e
	}
	if snapSum(b) != id {
		return m, nil, errors.New("manifest checksum mismatch")
	}
	if e = json.Unmarshal(b, &m); e != nil {
		return m, nil, e
	}
	return m, b, m.validate()
}
func snapGroups(m Manifest) map[string][]string {
	groups := map[string][]string{}
	for _, r := range m.Repositories {
		for _, oid := range []string{r.OID, r.Base} {
			if oid != "" && !slices.Contains(groups[r.key()], oid) {
				groups[r.key()] = append(groups[r.key()], oid)
			}
		}
	}
	return groups
}

// Declare owners of trees excluded from sibling snapshots in the bundle header.
func snapPrerequisites(p string, oids []string) error {
	in, e := os.Open(p)
	if e != nil {
		return e
	}
	defer closeBestEffort(in)
	rd := bufio.NewReader(in)
	out, e := os.Create(p + ".new")
	if e != nil {
		return e
	}
	defer closeBestEffort(out)
	line, e := rd.ReadString('\n')
	seen := map[string]bool{}
	for e == nil {
		if _, e = io.WriteString(out, line); e != nil {
			return e
		}
		line, e = rd.ReadString('\n')
		if strings.HasPrefix(line, "-") {
			parts := strings.Fields(line)
			if len(parts) > 0 {
				seen[parts[0][1:]] = true
			}
		} else if !strings.HasPrefix(line, "@") {
			break
		}
	}
	if e != nil {
		return e
	}
	for _, oid := range oids {
		if !seen[oid] {
			if _, e = fmt.Fprintf(out, "-%s published snapshot\n", oid); e != nil {
				return e
			}
		}
	}
	if _, e = io.WriteString(out, line); e != nil {
		return e
	}
	_, e = io.Copy(out, rd)
	if e = errors.Join(e, in.Close(), out.Close()); e != nil {
		return e
	}
	return os.Rename(p+".new", p)
}
func snapArchive(ctx context.Context, store, id, receipts, dst string, full bool) error {
	m, raw, e := snapManifest(store, id)
	if e != nil {
		return e
	}
	tmp, e := os.MkdirTemp(filepath.Dir(dst), ".build-")
	if e != nil {
		return e
	}
	defer removeTreeBestEffort(tmp)
	groups := snapGroups(m)
	seen := map[string]bool{}
	if e = os.WriteFile(filepath.Join(tmp, "manifest.json"), raw, 0600); e != nil {
		return e
	}
	members := []string{"manifest.json"}
	for _, r := range m.Repositories {
		k := r.key()
		if seen[k] {
			continue
		}
		seen[k] = true
		oids := groups[k]
		var old []string
		if !full {
			// Exclude everything the destination already received, not just the last
			// snapshot: a snapshot without history is a parentless commit, and alone it
			// would resend the whole history that an earlier --with-history send delivered.
			for _, prior := range publishedIDs(receipts, k) {
				if prev, _, manifestErr := snapManifest(store, prior); manifestErr == nil {
					for _, oid := range snapGroups(prev)[k] {
						if !slices.Contains(old, oid) {
							old = append(old, oid)
						}
					}
				}
			}
		}
		if len(old) > 0 {
			all := true
			for _, oid := range oids {
				all = all && slices.Contains(old, oid)
			}
			if all {
				continue
			}
		}
		name := k + ".bundle"
		g := snapGit{ctx: ctx, dir: r.bare(store)}
		p := filepath.Join(tmp, name)
		args := []string{"bundle", "create", p}
		if runtime.GOOS == "windows" {
			// Resolving a full object ID loads Git's config before it looks up
			// the long loose refs. The named refs supply the bundle headers.
			args = append(args, oids[0]+"^{commit}")
		}
		for _, oid := range oids {
			args = append(args, "refs/snapshots/"+oid)
		}
		if len(old) > 0 {
			args = append(args, "--not")
			for _, oid := range old {
				args = append(args, oid, oid+"^{tree}")
			}
		}
		if _, e = g.get(append(args, "--")...); e != nil {
			return e
		}
		if len(old) > 0 {
			if e = snapPrerequisites(p, old); e != nil {
				return e
			}
		}
		members = append(members, name)
	}
	f, e := os.Create(filepath.Join(tmp, "packet"))
	if e != nil {
		return e
	}
	if e = errors.Join(writeSnapshotArchive(f, tmp, members), f.Close()); e != nil {
		return e
	}
	return os.Rename(f.Name(), dst)
}

func writeSnapshotArchive(dst io.Writer, dir string, members []string) (err error) {
	w := tar.NewWriter(dst)
	defer func() { err = errors.Join(err, w.Close()) }()
	sort.Strings(members)
	for _, name := range members {
		p := filepath.Join(dir, name)
		st, archiveErr := os.Stat(p)
		if archiveErr != nil {
			return archiveErr
		}
		if archiveErr = w.WriteHeader(&tar.Header{Name: name, Mode: 0600, Size: st.Size()}); archiveErr != nil {
			return archiveErr
		}
		input, archiveErr := os.Open(p)
		if archiveErr != nil {
			return archiveErr
		}
		_, archiveErr = io.Copy(w, input)
		if archiveErr = errors.Join(archiveErr, input.Close()); archiveErr != nil {
			return archiveErr
		}
	}
	return nil
}
func snapImport(ctx context.Context, store, id, packet string) error {
	return snapImportWithSync(ctx, store, id, packet, func(bare string) error { return syncSnapshotRepo(ctx, bare) })
}

func snapImportWithSync(ctx context.Context, store, id, packet string, syncRepo func(string) error) error {
	tmp, e := os.MkdirTemp(store, ".import-")
	if e != nil {
		return e
	}
	defer removeTreeBestEffort(tmp)
	f, e := openJobFile(packet, jobFileRead)
	if e != nil {
		return e
	}
	defer closeBestEffort(f)
	rd := tar.NewReader(f)
	seen := map[string]bool{}
	for {
		h, extractErr := rd.Next()
		if extractErr == io.EOF {
			break
		}
		if extractErr != nil {
			return extractErr
		}
		name := h.Name
		key, ext, _ := strings.Cut(name, ".")
		if seen[name] || h.Typeflag != tar.TypeReg || name != "manifest.json" && (!snapHex(key, 64) || ext != "bundle") {
			return errors.New("invalid snapshot archive member")
		}
		seen[name] = true
		if extractErr = writeStream(filepath.Join(tmp, name), rd); extractErr != nil {
			return extractErr
		}
	}
	raw, e := readSharedFile(filepath.Join(tmp, "manifest.json"))
	if e != nil {
		return e
	}
	if snapSum(raw) != id {
		return errors.New("invalid publication manifest")
	}
	var m Manifest
	if e = json.Unmarshal(raw, &m); e != nil {
		return e
	}
	if e = m.validate(); e != nil {
		return e
	}
	groups := snapGroups(m)
	for member := range seen {
		if member == "manifest.json" {
			continue
		}
		if _, ok := groups[strings.TrimSuffix(member, ".bundle")]; !ok {
			return errors.New("bundle outside snapshot manifest")
		}
	}
	for _, r := range m.Repositories {
		oids := groups[r.key()]
		if len(oids) == 0 {
			continue
		}
		delete(groups, r.key())
		if e = snapImportGroup(ctx, store, tmp, r, oids, syncRepo); e != nil {
			return e
		}
	}
	for _, r := range m.Repositories {
		g := snapGit{ctx: ctx, dir: r.bare(store)}
		if e = snapVerifyRepo(g, r); e != nil {
			return e
		}
	}
	return publishImmutable(filepath.Join(store, "manifests", id+".json"), raw, filepath.Dir(store))
}

func snapImportGroup(ctx context.Context, store, tmp string, r SnapshotRepo, oids []string, syncRepo func(string) error) error {
	bare := r.bare(store)
	if e := os.MkdirAll(filepath.Dir(bare), 0700); e != nil {
		return e
	}
	lock, e := lockSnapshotRepo(ctx, bare)
	if e != nil {
		return e
	}
	defer closeBestEffort(lock)
	g := snapGit{ctx: ctx, dir: bare}
	if e = initSnapshotBare(snapGit{ctx: ctx, dir: tmp}, r, bare); e != nil {
		return e
	}
	if len(r.Shallow) > 0 {
		if e = snapImmutable(filepath.Join(bare, "shallow"), []byte(strings.Join(r.Shallow, "\n")+"\n")); e != nil {
			return e
		}
	}
	p := filepath.Join(tmp, r.key()+".bundle")
	if _, e = os.Stat(p); e == nil {
		if _, e = g.get("bundle", "unbundle", p); e != nil {
			return e
		}
	} else if !os.IsNotExist(e) {
		return e
	}
	if e = snapVerifyObjects(g, oids); e != nil {
		return e
	}
	var refs strings.Builder
	for _, oid := range oids {
		kind, typeErr := g.get("cat-file", "-t", oid)
		if typeErr != nil {
			return typeErr
		}
		if kind != "commit" {
			return errors.New("invalid snapshot commit")
		}
		refs.WriteString("update refs/snapshots/")
		refs.WriteString(oid)
		refs.WriteByte(' ')
		refs.WriteString(oid)
		refs.WriteByte('\n')
	}
	if _, e = g.input([]byte(refs.String()), "update-ref", "--stdin"); e != nil {
		return e
	}
	for _, oid := range oids {
		if e = touchSnapshotRef(bare, oid); e != nil {
			return e
		}
	}
	return syncRepo(bare)
}

func initSnapshotBare(g snapGit, r SnapshotRepo, bare string) error {
	for _, name := range []string{"HEAD", "config", "objects", "refs"} {
		if _, err := os.Stat(filepath.Join(bare, name)); os.IsNotExist(err) {
			_, initErr := g.get("init", "-q", "--bare", "--object-format="+r.objectFormat(), bare)
			return initErr
		} else if err != nil {
			return err
		}
	}
	return nil
}

// snapshotLockLimit bounds the wait for other submissions of the same
// repository. All its worktrees share one mirror, so they queue here.
const snapshotLockLimit = 10 * time.Minute

func lockSnapshotRepo(ctx context.Context, bare string) (*os.File, error) {
	lock, err := lockUntil(ctx, bare+".lock")
	if err == nil || ctx.Err() != nil || !errors.Is(err, context.DeadlineExceeded) {
		return lock, err
	}
	diagnosticf("cx: waiting for other submissions to release snapshot mirror %s\n", filepath.Base(bare))
	return lockUntilFor(ctx, bare+".lock", snapshotLockLimit)
}

func syncSnapshotRepo(ctx context.Context, bare string) error {
	if err := syncSnapshotRepoWith(ctx, bare, syncJobFile, syncJobDir); err != nil {
		return err
	}
	// The snapshot is already durable, so a failed merge only leaves more packs.
	if _, err := mergeSnapshotPacks(ctx, bare); err != nil && ctx.Err() == nil {
		diagnosticf("cx: notice: merge packs of snapshot mirror %s: %v\n", filepath.Base(bare), err)
	}
	return nil
}

// The modification time of snapshotSyncMark is the start of the last complete
// sync. Every writer holds the mirror lock and gives new files the current
// time, so anything older is already durable. The slack covers coarse file times.
const (
	snapshotSyncMark  = "cx-synced"
	snapshotSyncSlack = 10 * time.Second
)

// Object packs, loose objects and refs live on the snapshot store volume.
// Flush the files and directory entries changed since the last complete sync
// before acknowledging the import. A mirror can hold tens of thousands of
// files; syncing all of them would block every other submission.
// The caller holds the bare repository lock throughout.
func syncSnapshotRepoWith(ctx context.Context, bare string, syncFile func(*os.File) error, syncDir func(string) error) error {
	started := time.Now()
	mark := filepath.Join(bare, snapshotSyncMark)
	var since time.Time
	if info, err := os.Stat(mark); err == nil && !info.ModTime().After(started) {
		since = info.ModTime().Add(-snapshotSyncSlack)
	} else if err != nil && !os.IsNotExist(err) {
		return err
	}
	syncPath := func(path string) error { return syncSnapshotFile(path, syncFile) }
	ifChanged := func(sync func(string) error) func(string) error {
		return func(path string) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			info, err := os.Lstat(path)
			if err != nil || info.ModTime().Before(since) {
				return err
			}
			return sync(path)
		}
	}
	for _, name := range []string{"objects", "refs"} {
		if err := syncFileTree(filepath.Join(bare, name), ifChanged(syncDir), ifChanged(syncPath)); err != nil {
			return err
		}
	}
	for _, name := range []string{"HEAD", "config", "shallow", "packed-refs"} {
		err := syncPath(filepath.Join(bare, name))
		if err != nil && (!os.IsNotExist(err) || name != "shallow" && name != "packed-refs") {
			return err
		}
	}
	// bare is <store>/repos/<id>.git. Persist the creation of the store too.
	parent := filepath.Dir(filepath.Dir(filepath.Dir(bare)))
	for dir := bare; ; dir = filepath.Dir(dir) {
		if err := syncDir(dir); err != nil {
			return err
		}
		if dir == parent {
			break
		}
	}
	f, err := openJobFile(mark, jobFileAppendCreate)
	if err != nil {
		return err
	}
	return errors.Join(f.Close(), os.Chtimes(mark, started, started))
}

// ReceiveSnapshot reads a snapshot packet. Its first stdout line is the durable
// uncompressed offset, or done on a cache hit.
func ReceiveSnapshot(ctx context.Context, args []string) error {
	store, e := snapStore()
	if e != nil {
		return e
	}
	idle, e := snapIdle()
	if len(args) == 4 {
		idle, e = time.ParseDuration(args[3])
		args = args[:3]
		if e == nil && idle <= 0 {
			e = errors.New("invalid snapshot idle timeout")
		}
	}
	if e != nil {
		return e
	}
	return snapReceiveAt(ctx, store, args, commandInput{ctx, idle}, os.Stdout)
}
func snapReceiveAt(ctx context.Context, store string, args []string, input io.Reader, reply io.Writer) error {
	if len(args) != 3 || !snapHex(args[0], 64) || !snapHex(args[1], 64) {
		return errors.New("invalid snapshot offer")
	}
	size, e := strconv.ParseInt(args[2], 10, 64)
	if e != nil || size < 0 {
		return errors.New("invalid publication size")
	}
	id := args[0]
	dir := filepath.Join(store, "incoming")
	if e = os.MkdirAll(dir, 0700); e != nil {
		return e
	}
	lock, e := lockUntil(ctx, filepath.Join(dir, id+".lock"))
	if e != nil {
		return e
	}
	defer closeBestEffort(lock)
	if ready, err := snapshotAvailable(ctx, store, id); err != nil {
		return err
	} else if ready {
		_, e = fmt.Fprintln(reply, "done")
		return e
	}
	p := filepath.Join(dir, args[1]+".part")
	if e = receivePacket(p, args[1], size, input, reply); e != nil {
		return e
	}
	process, stop := context.WithTimeout(ctx, 5*time.Minute)
	defer stop()
	if e = snapImport(process, store, id, p); e != nil {
		diagnosticf("%v\n", e)
		return ctlExit(65)
	}
	return os.Remove(p)
}

func receivePacket(p, digest string, size int64, input io.Reader, reply io.Writer) error {
	f, e := os.OpenFile(p, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if e != nil {
		return e
	}
	defer closeBestEffort(f)
	st, e := f.Stat()
	if e != nil {
		return e
	}
	n := st.Size()
	if n > size {
		if e = f.Truncate(0); e != nil {
			return e
		}
		n = 0
	}
	if _, e = fmt.Fprintln(reply, n); e != nil {
		return e
	}
	if n < size {
		z, streamErr := gzip.NewReader(input)
		if streamErr != nil {
			return receivePacketStreamError(streamErr)
		}
		defer closeBestEffort(z)
		last := time.Time{}
		meter := &snapProgress{bytes: n, report: func(sizeNow int64) {
			if sizeNow == size || time.Since(last) >= time.Second {
				_, _ = fmt.Fprintln(reply, "bytes", sizeNow)
				last = time.Now()
			}
		}}
		w := io.MultiWriter(f, &receiveProgress{}, meter)
		written, streamErr := io.Copy(w, io.LimitReader(z, size-n+1))
		if streamErr != nil {
			return receivePacketStreamError(streamErr)
		}
		if written != size-n {
			return fmt.Errorf("incomplete snapshot payload: got %d, expected %d", written, size-n)
		}
	}
	if e = errors.Join(f.Sync(), f.Close()); e != nil {
		return e
	}
	hash, e := fileHash(p)
	if e != nil {
		return e
	}
	if hash != digest {
		_ = os.Remove(p)
		return errors.New("archive checksum mismatch")
	}
	return nil
}

func receivePacketStreamError(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		diagnosticf("cx: receive packet: %v\n", err)
		return errors.Join(ctlExit(9), err)
	}
	return err
}

type snapAck struct {
	ready  chan string
	report func(int64)
	buf    string
	sent   bool
}

func (a *snapAck) Write(b []byte) (int, error) {
	a.buf += string(b)
	for {
		line, rest, ok := strings.Cut(a.buf, "\n")
		if !ok {
			if len(a.buf) > 128 {
				return 0, errors.New("invalid snapshot progress")
			}
			return len(b), nil
		}
		a.buf = rest
		line = strings.TrimSpace(line)
		if !a.sent {
			a.sent = true
			a.ready <- line
		}
		if a.report != nil {
			n, e := strconv.ParseInt(strings.TrimPrefix(line, "bytes "), 10, 64)
			if e == nil {
				a.report(n)
			}
		}
	}
}
func snapSend(ctx context.Context, hub endpoint, args []string, p string, progress func(int64), traffic *packetTraffic) error {
	idle, e := snapIdle()
	if e != nil {
		return e
	}
	return sendPacket(ctx, hub, append(append([]string{"snap-receive"}, args...), idle.String()), p, progress, idle, traffic)
}
func sendPacket(ctx context.Context, hub endpoint, args []string, p string, progress func(int64), idle time.Duration, traffic *packetTraffic) error {
	attempt, cancel := context.WithCancel(ctx)
	defer cancel()
	cmd, e := hub.transportCommand(attempt, args, idle)
	if e != nil {
		return e
	}
	rd, wr, e := os.Pipe()
	if e != nil {
		return e
	}
	defer closeBestEffort(rd)
	defer closeBestEffort(wr)
	cmd.Stdin = rd
	a := &snapAck{ready: make(chan string, 1), report: progress}
	done := make(chan error, 1)
	var diag bytes.Buffer
	go func() {
		err := cmd.run(ctx, cancel, a, &diag)
		_ = rd.Close()
		done <- err
	}()
	var line string
	finished := false
	select {
	case line = <-a.ready:
	case e = <-done:
		if e != nil {
			return fmt.Errorf("transfer handshake: %w %s", e, cleanDiag(diag.Bytes()))
		}
		select {
		case line = <-a.ready:
			finished = true
		default:
			return errors.New("missing transfer acknowledgement")
		}
	}
	if traffic != nil {
		traffic.CacheHit = line == "done"
	}
	if line != "done" {
		var n int64
		n, e = strconv.ParseInt(line, 10, 64)
		if e == nil {
			var f *os.File
			f, e = os.Open(p)
			if e == nil {
				defer closeBestEffort(f)
				var st os.FileInfo
				st, e = f.Stat()
				if e == nil && (n < 0 || n > st.Size()) {
					e = errors.New("invalid receive offset")
				}
				if e == nil && n < st.Size() {
					_, e = f.Seek(n, 0)
					if e == nil {
						var output io.Writer = wr
						if traffic != nil {
							output = payloadWriter{wr, traffic}
						}
						z := gzip.NewWriter(output)
						_, e = io.Copy(z, f)
						e = errors.Join(e, z.Close())
					}
				}

			}
		}
	}
	_ = wr.Close()
	if e != nil {
		cancel()
	}
	var runErr error
	if !finished {
		runErr = <-done
	}
	if runErr != nil {
		return fmt.Errorf("packet receive: %w: %s", errors.Join(runErr, e), cleanDiag(diag.Bytes()))
	}
	return e
}

type packetTraffic struct {
	PayloadBytes int64 `json:"payload_bytes"`
	CacheHit     bool  `json:"cache_hit"`
}

type payloadWriter struct {
	writer  io.Writer
	traffic *packetTraffic
}

func (w payloadWriter) Write(p []byte) (int, error) {
	n, err := w.writer.Write(p)
	w.traffic.PayloadBytes += int64(n)
	return n, err
}

func Publish(ctx context.Context, hub endpoint, sid SnapshotID, progress func(int64)) error {
	if len(hub.SnapshotSources) == 0 {
		return publishSnapshot(ctx, hub, sid, progress, nil, true)
	}
	hs, err := loadEndpoints()
	if err != nil {
		return err
	}
	_, err = hs.publishWithSources(ctx, hub, sid, progress)
	return err
}

func publishSnapshot(ctx context.Context, hub endpoint, sid SnapshotID, progress func(int64), traffic *packetTraffic, probePublished bool) error {
	store, e := snapStore()
	if e != nil {
		return e
	}
	id := string(sid)
	m, _, e := snapManifest(store, id)
	if e != nil {
		return e
	}
	local := hub.SSH == "" && hub.relay == nil
	target := store
	if local {
		if hub.State != "" {
			target = filepath.Join(hub.State, "snapshot")
		}
		if ready, err := snapshotAvailable(ctx, target, id); err != nil {
			return err
		} else if ready {
			if traffic != nil {
				traffic.CacheHit = true
			}
			if progress != nil {
				progress(0)
			}
			return nil
		}
	}
	receipts := snapshotReceipts(store, hub)
	if e = os.MkdirAll(receipts, 0700); e != nil {
		return e
	}
	l, e := transferLock(ctx, filepath.Join(receipts, id+".lock"))
	if e != nil {
		return e
	}
	defer closeBestEffort(l)
	p := filepath.Join(receipts, id+".tar")
	if !local && probePublished && publishedSnapshot(receipts, id, m) {
		// The incremental bases only hint that a probe may pay off. The
		// receiving store can have been cleaned or replaced since publication.
		probe, cancel := context.WithTimeout(ctx, 2*time.Second)
		state, err := hub.snapshotState(probe, id)
		cancel()
		if err == nil && *state.Ready {
			if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
				return err
			}
			if traffic != nil {
				traffic.CacheHit = true
			}
			if progress != nil {
				progress(0)
			}
			return nil
		}
	}
	full := false
	return retryTransfer(ctx, func() error {
		for {
			if _, e = os.Stat(p); os.IsNotExist(e) {
				if e = snapArchive(ctx, store, id, receipts, p, full); e != nil {
					if full {
						return e
					}
					full = true
					if e = snapArchive(ctx, store, id, receipts, p, true); e != nil {
						return e
					}
				}
			} else if e != nil {
				return e
			}
			if local {
				if e = os.MkdirAll(target, 0700); e == nil {
					e = snapImport(ctx, target, id, p)
				}

			} else {
				h, err := fileHash(p)
				if err != nil {
					return err
				}
				st, err := os.Stat(p)
				if err != nil {
					return err
				}
				e = snapSend(ctx, hub, []string{id, h, strconv.FormatInt(st.Size(), 10)}, p, progress, traffic)
			}
			if e == nil {
				if e = recordPublishedGroups(receipts, id, m); e != nil {
					return e
				}
				return os.Remove(p)
			}
			var ex *exec.ExitError
			if !full && (local || errors.As(e, &ex) && ex.ExitCode() == 65) {
				full = true
				if err := os.Remove(p); err != nil {
					return err
				}
				continue
			}
			return e
		}
	})
}

func snapshotReceipts(store string, hub endpoint) string {
	dest, _ := json.Marshal(hub)
	return filepath.Join(store, "published", snapSum(dest))
}

func publishedSnapshot(receipts, id string, m Manifest) bool {
	for k := range snapGroups(m) {
		if !slices.Contains(publishedIDs(receipts, k), id) {
			return false
		}
	}
	return true
}

// publishedDepth is how many recent snapshots per repository a receipt keeps as
// incremental bases. Each one adds its commits to the bundle's --not list; a send
// whose bases the destination no longer has falls back to a full bundle.
const publishedDepth = 16

// publishedIDs lists the snapshots of repository k sent to this destination, newest first.
func publishedIDs(receipts, k string) []string {
	data, err := readSharedFile(filepath.Join(receipts, k))
	if err != nil {
		return nil
	}
	return strings.Fields(string(data))
}

func recordPublishedGroups(receipts, id string, m Manifest) error {
	for k := range snapGroups(m) {
		ids := append([]string{id}, slices.DeleteFunc(publishedIDs(receipts, k), func(prior string) bool { return prior == id })...)
		ids = ids[:min(len(ids), publishedDepth)]
		if err := atomicWrite(filepath.Join(receipts, k), []byte(strings.Join(ids, "\n")+"\n")); err != nil {
			return err
		}
	}
	return nil
}

// A verified cache hit or peer import is also a valid base for this sender's
// next incremental bundle. Keep the same destination receipts as a direct send.
func rememberConfirmedSnapshot(h endpoint, id string) error {
	store, err := snapStore()
	if err != nil {
		return err
	}
	m, _, err := snapManifest(store, id)
	if err != nil {
		return err
	}
	receipts := snapshotReceipts(store, h)
	if err = os.MkdirAll(receipts, 0700); err != nil {
		return err
	}
	return recordPublishedGroups(receipts, id, m)
}

type snapProgress struct {
	report func(int64)
	bytes  int64
}

func (w *snapProgress) Write(b []byte) (int, error) {
	w.bytes += int64(len(b))
	w.report(w.bytes)
	return len(b), nil
}

func snapVerifyRepo(g snapGit, r SnapshotRepo) error {
	if len(r.Shallow) > 0 {
		boundary, err := readSharedFile(filepath.Join(g.dir, "shallow"))
		if err != nil {
			return err
		}
		if string(boundary) != strings.Join(r.Shallow, "\n")+"\n" {
			return errors.New("snapshot shallow boundary mismatch")
		}
	}
	for _, oid := range []string{r.OID, r.Base} {
		if oid == "" {
			continue
		}
		actual, e := g.get("rev-parse", "--verify", "refs/snapshots/"+oid+"^{commit}")
		if e != nil {
			return e
		}
		if actual != oid {
			return errors.New("snapshot ref mismatch")
		}
	}
	if r.Base != "" {
		parents, e := g.get("rev-list", "-1", "--parents", r.OID)
		if e != nil {
			return e
		}
		if parents != r.OID+" "+r.Base {
			return errors.New("invalid snapshot parent")
		}
		if r.History {
			if r.Head == nil || r.Base != *r.Head {
				return errors.New("invalid history base")
			}
		} else {
			parents, e = g.get("rev-list", "-1", "--parents", r.Base)
			if e != nil {
				return e
			}
			if parents != r.Base {
				return errors.New("invalid synthetic base")
			}
		}
	}
	return nil
}

func snapVerifyObjects(g snapGit, oids []string) error {
	_, err := g.get(append([]string{"rev-list", "--quiet", "--objects", "--missing=error"}, oids...)...)
	return err
}

func validateSnapshotRepos(ctx context.Context, store string, m Manifest) error {
	groups := snapGroups(m)
	for _, r := range m.Repositories {
		g := snapGit{ctx: ctx, dir: r.bare(store)}
		if err := snapVerifyRepo(g, r); err != nil {
			return err
		}
		if oids := groups[r.key()]; len(oids) > 0 {
			if err := snapVerifyObjects(g, oids); err != nil {
				return err
			}
			delete(groups, r.key())
		}
	}
	return nil
}

// An immutable manifest can survive damage to its bare repository. A fresh
// publication repairs the repository using the same manifest and object IDs.
func snapshotAvailable(ctx context.Context, store, id string) (bool, error) {
	m, _, err := snapManifest(store, id)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := validateSnapshotRepos(ctx, store, m); err != nil {
		return false, ctx.Err()
	}
	// Confirm a manifest made visible by an importer which exited before
	// its last directory flush. The Git dependencies preceded the link.
	return true, syncJobTree(filepath.Join(store, "manifests"), filepath.Dir(store))
}

func snapIdle() (time.Duration, error) {
	return transferSetting("CX_PUBLISH_IDLE", 120*time.Second, false)
}
