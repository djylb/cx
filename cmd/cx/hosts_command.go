package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/BurntSushi/toml"
)

const (
	hostsCommandInterval = time.Minute
	hostsCommandTimeout  = 10 * time.Second
	hostsCommandLockWait = hostsCommandTimeout + 5*time.Second
	hostsCommandDrain    = time.Second
)

// hostList is the last answer of hosts_cmd. A failed run keeps the hosts of the
// previous answer, so jobs on them stay reachable.
type hostList struct {
	Command []string          `json:"command"`
	Checked time.Time         `json:"checked"`
	Error   string            `json:"error,omitempty"`
	Hosts   string            `json:"hosts,omitempty"`     // TOML as printed
	Known   map[string]string `json:"platforms,omitempty"` // detected platform by SSH alias
}

var hostsCommandNotice sync.Once

func reportHostsCommand(reason string) {
	hostsCommandNotice.Do(func() { diagnosticf("cx: hosts_cmd: %s\n", reason) })
}

func hostListPath() (string, error) {
	root, err := controllerCacheRoot()
	return filepath.Join(root, "hosts-command.json"), err
}

// decodeHosts reads the hosts.toml format and rejects unknown settings.
func decodeHosts(data string, into any) error {
	md, err := toml.Decode(data, into)
	if err != nil {
		return err
	}
	if keys := md.Undecoded(); len(keys) > 0 {
		return fmt.Errorf("unknown host setting %s", keys[0])
	}
	return nil
}

func (l hostList) endpoints() (endpoints, error) {
	var out struct {
		Hosts endpoints `toml:"hosts"`
	}
	if err := decodeHosts(l.Hosts, &out); err != nil {
		return nil, err
	}
	for name, h := range out.Hosts {
		if h.Platform == "" {
			h.Platform = l.Known[h.SSH]
			out.Hosts[name] = h
		}
	}
	return out.Hosts, nil
}

func readHostList(path string, command []string) hostList {
	var list hostList
	if err := readJSON(path, &list); err != nil || !slices.Equal(list.Command, command) {
		return hostList{Command: command}
	}
	return list
}

func (l hostList) fresh(now time.Time) bool {
	age := now.Sub(l.Checked)
	return age >= 0 && age < hostsCommandInterval
}

// listedHosts returns the hosts printed by hosts_cmd. One cx process at a time
// runs the command; the others use the previous answer.
func listedHosts(command []string) (endpoints, error) {
	path, err := hostListPath()
	if err != nil {
		return nil, err
	}
	list := readHostList(path, command)
	if !list.fresh(time.Now()) {
		if list, err = refreshHostList(path, list); err != nil {
			return nil, err
		}
	}
	if list.Error != "" {
		reportHostsCommand(list.Error)
	}
	return list.endpoints()
}

func refreshHostList(path string, list hostList) (hostList, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return list, err
	}
	lock, err := lockPath(path+".lock", os.O_CREATE)
	if err != nil {
		return list, err
	}
	if lock == nil {
		if !list.Checked.IsZero() {
			return list, nil
		}
		if lock, err = lockUntilFor(context.Background(), path+".lock", hostsCommandLockWait); err != nil {
			return list, err
		}
	}
	defer closeBestEffort(lock)
	if list = readHostList(path, list.Command); list.fresh(time.Now()) {
		return list, nil
	}
	list.Error = ""
	next := list
	if next.Hosts, err = runHostsCommand(list.Command); err == nil {
		_, err = next.endpoints()
	}
	if err != nil {
		next = list
		next.Error = err.Error()
	}
	next.Checked = time.Now().UTC()
	return next, writeJSON(path, next)
}

func runHostsCommand(command []string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), hostsCommandTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, command[0], command[1:]...)
	cmd.WaitDelay = hostsCommandDrain
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if ctx.Err() != nil {
		return "", fmt.Errorf("%s did not finish within %s", command[0], hostsCommandTimeout)
	}
	if err != nil {
		if detail := strings.TrimSpace(stderr.String()); detail != "" {
			return "", fmt.Errorf("%w: %s", err, brief(detail))
		}
		return "", err
	}
	return string(out), nil
}

// rememberListedPlatform records the platform that setup detected on a host
// from hosts_cmd; hosts.toml holds no entry to update.
func rememberListedPlatform(ctx context.Context, command []string, name, plat string) error {
	path, err := hostListPath()
	if err != nil {
		return err
	}
	lock, err := lockUntilFor(ctx, path+".lock", hostsCommandLockWait)
	if err != nil {
		return err
	}
	defer closeBestEffort(lock)
	list := readHostList(path, command)
	hosts, err := list.endpoints()
	if err != nil {
		return err
	}
	h, ok := hosts[name]
	if !ok {
		return errors.New("host removed during setup")
	}
	if h.Platform == plat {
		return nil
	}
	list.Known = maps.Clone(list.Known)
	if list.Known == nil {
		list.Known = map[string]string{}
	}
	list.Known[h.SSH] = plat
	return writeJSON(path, list)
}
