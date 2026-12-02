package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"text/tabwriter"
	"time"
)

func ctlModels(ctx context.Context, hs endpoints, o ctlOptions) error {
	if len(o.pos) != 1 {
		return ctlUsage("models", errors.New("models requires one HOST"))
	}
	if o.engine != "" {
		if _, err := lookupEngine(o.engine); err != nil {
			return ctlUsage("models", err)
		}
	}
	if err := checkModelSandbox(o.sandbox); err != nil {
		return ctlUsage("models", err)
	}
	host := o.pos[0]
	h, err := hs.get(host)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, modelsNodeTimeout+5*time.Second)
	defer cancel()
	args := []string{"models"}
	if o.engine != "" {
		args = append(args, "--engine", o.engine)
	}
	if o.profile != "" {
		args = append(args, "--profile", o.profile)
	}
	if o.sandbox != "" {
		args = append(args, "--sandbox", o.sandbox)
	}
	asOf := observationTime(ctx)
	r, err := h.call(ctx, modelsNodeTimeout, args...)
	if err != nil {
		return err
	}
	if r.code != 0 {
		return r.output()
	}
	var result hostModels
	if err = json.Unmarshal(r.data, &result); err != nil {
		return err
	}
	if result.Engines == nil {
		return errors.New("expected host model catalog")
	}
	result.Host = host
	saveHostModels(ctx, h, host, result, asOf, o.profile == "")
	if o.json {
		return json.NewEncoder(os.Stdout).Encode(result)
	}
	return printModels(os.Stdout, result)
}

func ctlHostLimits(ctx context.Context, h endpoint, args []string) error {
	o, err := parseCtl("limits", args)
	if err != nil {
		return ctlUsage("limits", err)
	}
	if len(o.pos) != 0 {
		return ctlUsage("limits", errors.New("limits accepts one HOST or JOB"))
	}
	node := []string{"account-limits"}
	if o.profile != "" {
		node = append(node, "--profile", o.profile)
	}
	ctx, cancel := context.WithTimeout(ctx, modelsNodeTimeout+5*time.Second)
	defer cancel()
	r, err := h.call(ctx, modelsNodeTimeout, node...)
	if err != nil {
		return err
	}
	if r.code != 0 {
		return r.output()
	}
	var result hostLimits
	if err = json.Unmarshal(r.data, &result); err != nil {
		return err
	}
	if len(result.Result) == 0 {
		return errors.New("missing host account rate limits")
	}
	result.Host = h.name
	return json.NewEncoder(os.Stdout).Encode(result)
}

func printModels(w io.Writer, result hostModels) error {
	table := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, "HOST\tPROFILE\tCONFIG\tENGINE\tSTATUS\tINSTALLED\tLOGIN\tMODEL\tEFFORTS\tDEFAULT EFFORT\tERROR"); err != nil {
		return err
	}
	profile := result.Profile
	if profile == "" {
		profile = "(base)"
	}
	names := make([]string, 0, len(result.Engines))
	for name := range result.Engines {
		names = append(names, name)
	}
	slices.Sort(names)
	value := func(s *string) string {
		if s == nil {
			return "unknown"
		}
		return *s
	}
	for _, name := range names {
		engine := result.Engines[name]
		detail := strings.Join(strings.Fields(engine.Error), " ")
		installed := "unknown"
		if engine.Installed != nil {
			installed = fmt.Sprint(*engine.Installed)
		}
		if len(engine.Models) == 0 {
			catalog := "unknown"
			if engine.Models != nil {
				catalog = "[]"
			}
			if _, err := fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\tunknown\tunknown\t%s\n", result.Host, profile, result.ConfigMode, name, engine.Status, installed, value(engine.LoginStatus), catalog, detail); err != nil {
				return err
			}
		}
		for _, model := range engine.Models {
			efforts := "unknown"
			if model.Efforts != nil {
				efforts = "[" + strings.Join(model.Efforts, ",") + "]"
			}
			if _, err := fmt.Fprintf(table, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", result.Host, profile, result.ConfigMode, name, engine.Status, installed, value(engine.LoginStatus), model.ID, efforts, value(model.DefaultEffort), detail); err != nil {
				return err
			}
		}
	}
	return table.Flush()
}
