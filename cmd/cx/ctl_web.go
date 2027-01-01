package main

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

//go:embed web.html
var webPage []byte

const (
	webDefaultPort = "7717"
	// Requests within this time share one look at the hosts. Nothing is
	// queried while no page is open.
	webReuse        = 20 * time.Second
	webQueryTimeout = 90 * time.Second
)

// webJobFields are the listing fields the page shows. Prompts, commands and
// paths stay out of it.
var webJobFields = []string{
	"host", "project", "job", "status", "phase", "queue_reason", "engine", "model", "effort", "role", "module", "session",
	"completed_turns", "last_completed_status", "last_event_time", "context_percent", "tokens", "plan_step", "rate_limit",
}

type webState struct {
	At       time.Time `json:"at"`
	Hosts    []fields  `json:"hosts"`
	Jobs     []fields  `json:"jobs"`
	Warnings []string  `json:"warnings"`
}

// ctlWeb serves a read-only overview of the hosts and their unfinished jobs to
// browsers on this computer.
func ctlWeb(ctx context.Context, o ctlOptions) error {
	if len(o.pos) != 0 {
		return ctlUsage("web", errors.New("web takes no arguments"))
	}
	port := o.port
	if port == "" {
		port = webDefaultPort
	}
	if n, err := strconv.ParseUint(port, 10, 16); err != nil {
		return ctlUsage("web", fmt.Errorf("invalid --port %q", port))
	} else if n == 0 {
		port = "0" // The system picks a free port.
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	var listen net.ListenConfig
	listener, err := listen.Listen(ctx, "tcp", net.JoinHostPort("127.0.0.1", port))
	if err != nil {
		return fmt.Errorf("%w (choose another port with --port N)", err)
	}
	server := &http.Server{
		Handler:           webHandler(listener.Addr().String(), func(ctx context.Context) webState { return queryWebState(ctx, exe) }),
		ReadHeaderTimeout: 10 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	stop := context.AfterFunc(ctx, func() { _ = server.Close() })
	defer stop()
	_, _ = fmt.Fprintf(os.Stdout, "http://%s/\n", listener.Addr())
	diagnosticf("cx web: read-only overview for this computer; stop with Ctrl-C\n")
	if err = server.Serve(listener); errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func webHandler(addr string, load func(context.Context) webState) http.Handler {
	_, port, _ := net.SplitHostPort(addr)
	var mu sync.Mutex
	var state webState
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(webPage)
	})
	mux.HandleFunc("GET /state", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		if time.Since(state.At) > webReuse {
			// A closed page must not cut short a result that others wait for.
			ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), webQueryTimeout)
			state = load(ctx)
			cancel()
		}
		current := state
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(current)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Another site can point its own name at 127.0.0.1 to read this page.
		if r.Host != "127.0.0.1:"+port && r.Host != "localhost:"+port {
			http.Error(w, "unexpected Host", http.StatusForbidden)
			return
		}
		h := w.Header()
		h.Set("Cache-Control", "no-store")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'self'; img-src data:; base-uri 'none'; frame-ancestors 'none'")
		mux.ServeHTTP(w, r)
	})
}

// queryWebState reads the same JSON that scripts get from cx hosts and cx ls.
func queryWebState(ctx context.Context, exe string) webState {
	var hosts, jobs []fields
	var hostNotes, jobNotes []string
	var queries sync.WaitGroup
	queries.Go(func() { hosts, hostNotes = queryWebRows(ctx, exe, "hosts", "--json") })
	queries.Go(func() { jobs, jobNotes = queryWebRows(ctx, exe, "ls", "--active", "--json") })
	queries.Wait()
	state := webState{At: time.Now(), Hosts: hosts, Jobs: make([]fields, 0, len(jobs)), Warnings: slices.Concat([]string{}, hostNotes, jobNotes)}
	for _, job := range jobs {
		row := make(fields, len(webJobFields))
		for _, name := range webJobFields {
			if value := job[name]; value != nil {
				row[name] = value
			}
		}
		state.Jobs = append(state.Jobs, row)
	}
	return state
}

func queryWebRows(ctx context.Context, exe string, args ...string) ([]fields, []string) {
	cmd := exec.CommandContext(ctx, exe, args...)
	endOnCancel(cmd)
	cmd.WaitDelay = 5 * time.Second
	var out, diag bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &diag
	runErr := cmd.Run()
	rows := make([]fields, 0)
	var notes []string
	decoder := json.NewDecoder(&out)
	decoder.UseNumber()
	for {
		var row fields
		if err := decoder.Decode(&row); err != nil {
			if !errors.Is(err, io.EOF) {
				notes = append(notes, fmt.Sprintf("cx %s: %v", args[0], err))
			}
			break
		}
		rows = append(rows, row)
	}
	// Unreachable hosts and similar trouble arrive on stderr beside the other rows.
	for line := range strings.Lines(diag.String()) {
		if line = strings.TrimSpace(line); line != "" {
			notes = append(notes, line)
		}
	}
	if runErr != nil && len(notes) == 0 {
		notes = append(notes, fmt.Sprintf("cx %s: %v", args[0], runErr))
	}
	return rows, notes
}
