package main

import (
	"bufio"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

var (
	nonzeroExitLine  = regexp.MustCompile(`(?i)\bnon[- ]?zero exit\b|\b(?:exit(?:[ _-](?:code|status))?|exited with (?:exit )?(?:status|code))[=: ]+[+-]?0*[1-9][0-9]*\b`)
	commandErrorLine = regexp.MustCompile(`(?i)\b(?:error|fatal)\b|command not found|no such file or directory|permission denied`)
)

func commandFailed(details *ResultDetails) bool {
	return details.ExitCode != nil && *details.ExitCode != 0 || details.Status != nil && *details.Status == "failed"
}

func commandFailureContext(ctx context.Context, dir string, live bool) (string, error) {
	var f *os.File
	var err error
	var length int64
	if live {
		f, length, err = openCommandOutput(dir, nil)
	} else {
		f, err = openJobFile(filepath.Join(dir, commandOutputName), jobFileRead)
	}
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	defer closeBestEffort(f)
	var in io.Reader = f
	if live {
		in = io.LimitReader(f, length)
	}
	return scanCommandFailure(ctx, bufio.NewReader(in))
}

func scanCommandFailure(ctx context.Context, in *bufio.Reader) (string, error) {
	const around = 2
	var previous, excerpt []string
	var remaining, priority int
	for ctx.Err() == nil {
		line, kind, err := readCommandDiagnosticLine(ctx, in)
		if err != nil && err != io.EOF {
			return "", err
		}
		if err == io.EOF && line == "" {
			break
		}
		if kind > priority || kind == 2 {
			excerpt = append(excerpt[:0], previous...)
			excerpt = append(excerpt, line)
			remaining, priority = around, kind
		} else if remaining > 0 {
			excerpt = append(excerpt, line)
			remaining--
		}
		if len(previous) == around {
			previous = previous[1:]
		}
		previous = append(previous, line)
		if err == io.EOF {
			break
		}
	}
	return strings.Join(excerpt, "\n"), ctx.Err()
}

func readCommandDiagnosticLine(ctx context.Context, in *bufio.Reader) (string, int, error) {
	const previewBytes = 1024
	var line, overlap string
	var kind int
	for ctx.Err() == nil {
		part, err := in.ReadSlice('\n')
		if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, bufio.ErrBufferFull) {
			return "", 0, err
		}
		window := overlap + string(part)
		switch {
		case nonzeroExitLine.MatchString(window):
			kind = 2
		case kind == 0 && commandErrorLine.MatchString(window):
			kind = 1
		}
		line += string(part[:min(len(part), previewBytes-len(line))])
		if !errors.Is(err, bufio.ErrBufferFull) {
			line = strings.TrimRight(strings.ToValidUTF8(line, "�"), "\r\n")
			return line, kind, err
		}
		const markerOverlap = 64
		overlap = window[max(0, len(window)-markerOverlap):]
	}
	return "", 0, ctx.Err()
}
