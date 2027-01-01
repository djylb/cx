package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"slices"
	"strings"
	"text/tabwriter"
	"time"
)

// jobCounts summarizes a host's unfinished jobs. Idle jobs wait for a message
// and use no CPU.
type jobCounts struct {
	Running int `json:"running"`
	Queued  int `json:"queued"`
	Idle    int `json:"idle"`
}

func countJobs(rows []fields) jobCounts {
	var c jobCounts
	for _, row := range rows {
		switch row["status"] {
		case "running":
			c.Running++
		case "queued":
			c.Queued++
		default:
			c.Idle++
		}
	}
	return c
}

type hostRow struct {
	facts fields
	err   error
	name  string
}

// ctlHosts prints one table row per host, or with --json one object per host
// as each answers.
func ctlHosts(ctx context.Context, args []string) error {
	o, err := parseCtl("hosts", args)
	if err != nil {
		return ctlUsage("hosts", err)
	}
	if len(o.pos) > 1 {
		return ctlUsage("hosts", errors.New("hosts accepts at most one host"))
	}
	hs, err := loadEndpoints()
	if err != nil {
		return err
	}
	names := hs.names()
	if len(o.pos) == 1 {
		names = o.pos
	} else {
		ctx = withSharedRetry(ctx)
	}
	for _, name := range names {
		if _, err = hs.get(name); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	replies := make(chan hostRow, len(names))
	for _, name := range names {
		go func() {
			facts, factsErr := observeHost(ctx, hs[name], name, o.json)
			replies <- hostRow{name: name, facts: facts, err: factsErr}
		}()
	}
	enc := json.NewEncoder(os.Stdout)
	rows := make([]hostRow, 0, len(names))
	for range names {
		row := <-replies
		rows = append(rows, row)
		if !o.json {
			continue
		}
		if row.err != nil {
			err = enc.Encode(fields{"host": row.name, "error": row.err.Error()})
		} else {
			err = enc.Encode(row.facts)
		}
		if err != nil {
			return err
		}
	}
	slices.SortFunc(rows, func(a, b hostRow) int { return slices.Index(names, a.name) - slices.Index(names, b.name) })
	if !o.json {
		if err = printHosts(os.Stdout, rows); err != nil {
			return err
		}
	}
	var failures []error
	for _, row := range rows {
		if row.err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", row.name, row.err))
		}
	}
	return errors.Join(failures...)
}

// observeHost reads a host's facts, with its engines if full, and counts its
// unfinished jobs.
func observeHost(ctx context.Context, h endpoint, name string, full bool) (fields, error) {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	counted := make(chan *jobCounts, 1)
	go func() {
		var rows []fields
		r, err := h.call(ctx, listingCallTimeout, "active-rows")
		if err != nil || r.code != 0 || decodeRows(r.data, &rows) != nil {
			counted <- nil
			return
		}
		c := countJobs(rows)
		counted <- &c
	}()
	asOf := observationTime(ctx)
	args := []string{"facts"}
	if !full {
		args = append(args, "--load")
	}
	r, err := h.call(ctx, 30*time.Second, args...)
	if err == nil && r.code != 0 && !full {
		// An older node does not know --load.
		full = true
		r, err = h.call(ctx, 30*time.Second, "facts")
	}
	if err == nil && r.code != 0 {
		err = ctlExit(r.code)
	}
	var facts fields
	if err == nil {
		err = decodeRows(r.data, &facts)
		if err == nil && facts == nil {
			err = errors.New("expected host facts object")
		}
	}
	if err != nil {
		return nil, err
	}
	if full {
		saveHostFacts(ctx, h, name, r.data, asOf)
	}
	facts["host"] = name
	if jobs := <-counted; jobs != nil {
		facts["jobs"] = jobs
	}
	return facts, nil
}

func factNumber(f fields, key string) (float64, bool) {
	n, ok := f[key].(json.Number)
	if !ok {
		return 0, false
	}
	v, err := n.Float64()
	return v, err == nil
}

const unknownFact = "-"

func printHosts(w io.Writer, rows []hostRow) error {
	table := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(table, "HOST\tPLATFORM\tCORES\tLOAD/CORE\tCPU\tMEM FREE\tDISK FREE\tRUNNING\tQUEUED\tIDLE\tSHELLS\tNOTES")
	for _, row := range rows {
		f := row.facts
		if row.err != nil {
			_, _ = fmt.Fprintf(table, "%s\t%s\n", row.name, "unavailable: "+strings.Join(strings.Fields(row.err.Error()), " "))
			continue
		}
		bytes := func(key string) string {
			if n, ok := factNumber(f, key); ok {
				return fmt.Sprintf("%.0f GB", n/(1<<30))
			}
			return unknownFact
		}
		platform := fmt.Sprintf("%v/%v", f["os"], f["arch"])
		if f["wsl"] == true {
			platform += " (WSL)"
		}
		cores, load, cpu := unknownFact, unknownFact, unknownFact
		count, known := factNumber(f, "cpu_cores")
		if known {
			cores = fmt.Sprintf("%.0f", count)
		}
		if n, ok := factNumber(f, "load1"); ok && count > 0 {
			load = fmt.Sprintf("%.2f", n/count)
		}
		if n, ok := factNumber(f, "cpu_usage_percent"); ok {
			cpu = fmt.Sprintf("%.0f%%", n)
		}
		running, queued, idle := unknownFact, unknownFact, unknownFact
		if jobs, ok := f["jobs"].(*jobCounts); ok {
			running, queued, idle = fmt.Sprint(jobs.Running), fmt.Sprint(jobs.Queued), fmt.Sprint(jobs.Idle)
		}
		shells, _ := f["shells"].(map[string]any)
		notes := ""
		if shared := sameComputer(row, rows); len(shared) > 0 {
			notes = "same machine as " + strings.Join(shared, ", ") + ", which this load leaves out"
		}
		_, _ = fmt.Fprintln(table, strings.Join([]string{
			row.name, platform, cores, load, cpu, bytes("memory_available_bytes"), bytes("disk_free_bytes"), running, queued, idle,
			listOr(slices.Sorted(maps.Keys(shells))), notes,
		}, "\t"))
	}
	return table.Flush()
}

// sameComputer returns the hosts that share a computer with row: a WSL
// distribution takes its hostname from the Windows it runs in.
func sameComputer(row hostRow, rows []hostRow) []string {
	var names []string
	for _, other := range rows {
		a, b := row.facts, other.facts
		pair := a["wsl"] == true && b["os"] == "windows" || b["wsl"] == true && (a["os"] == "windows" || a["wsl"] == true)
		name, _ := a["hostname"].(string)
		otherName, _ := b["hostname"].(string)
		if pair && other.name != row.name && name != "" && strings.EqualFold(name, otherName) {
			names = append(names, other.name)
		}
	}
	return names
}

func listOr(names []string) string {
	if len(names) == 0 {
		return unknownFact
	}
	return strings.Join(names, ",")
}
