package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"time"
)

func submitScript(ctx context.Context, h endpoint, args []string, path, shell string) (reply, error) {
	f, e := openJobFile(path, jobFileRead)
	if e != nil {
		return reply{}, e
	}
	defer closeBestEffort(f)
	idle, e := transferSetting("CX_TRANSFER_IDLE", 120*time.Second, false)
	if e != nil {
		return reply{}, e
	}
	ctx, cancel := context.WithTimeout(ctx, transferLimit)
	defer cancel()
	attempt, stop := context.WithCancel(ctx)
	defer stop()
	cmd, e := h.transportCommand(attempt, append([]string{"submit-script", shell}, args[1:]...), idle)
	if e != nil {
		return reply{}, e
	}
	rd, wr := io.Pipe()
	defer closeBestEffort(rd)
	go func() {
		z := gzip.NewWriter(wr)
		_, copyErr := io.Copy(z, f)
		if closeErr := wr.CloseWithError(errors.Join(copyErr, z.Close())); closeErr != nil {
			diagnosticf("cx: close script input: %v\n", closeErr)
		}
	}()
	cmd.Stdin = rd
	var out, diag bytes.Buffer
	e = cmd.run(ctx, stop, &out, &diag)
	if e != nil {
		var ex *exec.ExitError
		if errors.As(e, &ex) && ex.ExitCode() >= 0 && ex.ExitCode() != 255 {
			diagnosticf("%s", cleanDiag(diag.Bytes()))
			return reply{data: out.Bytes(), code: ex.ExitCode()}, nil
		}
		diagnosticf("%v %v\n", e, cleanDiag(diag.Bytes()))
		return reply{}, ctlExit(9)
	}
	return reply{data: out.Bytes(), code: 0}, nil
}

func receiveScript(ctx context.Context, args []string) error {
	if len(args) < 4 {
		return errors.New("submit-script SHELL JOB CWD")
	}
	shell := defaultShell(args[1])
	ext, e := scriptExtension(shell)
	if e != nil {
		return e
	}
	root, e := stateRoot()
	if e != nil {
		return e
	}
	cwd, unlock, e := lockCommandWorkspace(ctx, root, args[2], args[3])
	if e != nil {
		return e
	}
	defer unlock()
	dir, e := jobDir(filepath.Join(root, ".scripts"), args[2])
	if e != nil {
		return e
	}
	if e = os.MkdirAll(dir, 0700); e != nil {
		return e
	}
	z, e := gzip.NewReader(os.Stdin)
	if e != nil {
		return e
	}
	defer closeBestEffort(z)
	f, e := createJobTemp(dir, ".script-")
	if e != nil {
		return e
	}
	defer removeBestEffort(f.Name())
	hash := sha256.New()
	_, e = io.Copy(io.MultiWriter(f, hash, &receiveProgress{}), z)
	if e = errors.Join(e, f.Close()); e != nil {
		return e
	}
	path := filepath.Join(dir, fmt.Sprintf("%x%s", hash.Sum(nil), ext))
	if e = os.Link(f.Name(), path); e != nil && !os.IsExist(e) {
		return e
	}
	argv, e := scriptArgv(shell, path)
	if e != nil {
		return e
	}
	submit := append([]string{"submit-command"}, args[2:]...)
	return submitNodeCommand(ctx, append(append(submit, "--"), argv...), cwd)
}
