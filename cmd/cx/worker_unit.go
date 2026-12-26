package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// A new session does not leave the systemd service that hosts the submitter.
// Stopping that service ends every process in its control group, so a worker
// submitted through an SSH server that keeps connections in its own service
// moves to a scope of its own before it starts anything.

// leaveServiceEnv tells a new worker that its submitter runs inside a service.
const leaveServiceEnv = "CXRUN_LEAVE_SERVICE"

const (
	leaveServiceTimeout = 10 * time.Second
	leaveServicePoll    = 10 * time.Millisecond
)

// cgroupService returns the service that directly hosts the process with this
// /proc/PID/cgroup content. userManaged reports a service of a user manager.
// Login sessions and other scopes return an empty name.
func cgroupService(content string) (name string, userManaged bool) {
	var group string
	for line := range strings.Lines(content) {
		fields := strings.SplitN(strings.TrimSpace(line), ":", 3)
		if len(fields) == 3 && (fields[1] == "name=systemd" || fields[1] == "" && group == "") {
			group = fields[2]
		}
	}
	for ; group != "/" && group != "." && group != ""; group = path.Dir(group) {
		unit := path.Base(group)
		if name == "" {
			switch path.Ext(unit) {
			case ".scope":
				return "", false
			case ".service":
				name = unit
				continue
			}
		}
		if strings.HasPrefix(unit, "user@") && strings.HasSuffix(unit, ".service") {
			return name, true
		}
	}
	return name, false
}

func hostingService() (name string, userManaged bool) {
	if runtime.GOOS != "linux" {
		return "", false
	}
	if _, err := os.Stat("/run/systemd/system"); err != nil {
		return "", false
	}
	b, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return "", false
	}
	return cgroupService(string(b))
}

// scopeManager prepares a busctl call to the service manager that can hold this
// account's workers for as long as they run.
func scopeManager(ctx context.Context, userManaged bool) (*exec.Cmd, error) {
	busctl, err := exec.LookPath("busctl")
	if err != nil {
		return nil, err
	}
	if os.Geteuid() == 0 {
		return exec.CommandContext(ctx, busctl, "--system"), nil
	}
	uid := strconv.Itoa(os.Geteuid())
	if !userManaged {
		// Without lingering, the user manager ends its scopes after the last logout.
		account, lookupErr := user.LookupId(uid)
		if lookupErr != nil {
			return nil, lookupErr
		}
		if _, err = os.Stat(filepath.Join("/var/lib/systemd/linger", account.Username)); err != nil {
			return nil, fmt.Errorf("account %s has no lingering user manager (loginctl enable-linger)", account.Username)
		}
	}
	cmd := exec.CommandContext(ctx, busctl, "--user")
	if os.Getenv("XDG_RUNTIME_DIR") == "" {
		cmd.Env = append(os.Environ(), "XDG_RUNTIME_DIR=/run/user/"+uid)
	}
	return cmd, nil
}

func markServiceWorker(cmd *exec.Cmd) {
	if name, _ := hostingService(); name != "" {
		cmd.Env = append(cmd.Environ(), leaveServiceEnv+"=1")
	}
}

// leaveHostingService runs in a marked worker before it starts other processes.
// A worker that cannot move still runs its job inside the service.
func leaveHostingService() {
	if os.Getenv(leaveServiceEnv) == "" {
		return
	}
	_ = os.Unsetenv(leaveServiceEnv)
	name, userManaged := hostingService()
	if name == "" {
		return
	}
	if err := moveToScope(userManaged); err != nil {
		diagnosticf("cx: this job ends if %s stops: %v\n", name, err)
	}
}

func moveToScope(userManaged bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), leaveServiceTimeout)
	defer cancel()
	cmd, err := scopeManager(ctx, userManaged)
	if err != nil {
		return err
	}
	pid := strconv.Itoa(os.Getpid())
	// Delegate keeps the kernel's OOM kill of one child from stopping the whole scope.
	cmd.Args = append(cmd.Args, "--quiet", "call",
		"org.freedesktop.systemd1", "/org/freedesktop/systemd1", "org.freedesktop.systemd1.Manager",
		"StartTransientUnit", "ssa(sv)a(sa(sv))", "cx-"+pid+"-"+rand.Text()+".scope", "fail",
		"4", "Description", "s", "cx worker", "PIDs", "au", "1", pid,
		"Delegate", "b", "true", "CollectMode", "s", "inactive-or-failed", "0")
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("start scope: %w: %s", err, brief(string(out)))
	}
	// The call returns once the request is queued, before the process moves.
	for {
		if name, _ := hostingService(); name == "" {
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.New("the service manager did not move the worker")
		case <-time.After(leaveServicePoll):
		}
	}
}

func serviceDoctor(ctx context.Context, f fields) {
	name, userManaged := hostingService()
	if name == "" {
		return
	}
	f["hosting_service"] = name
	if _, err := scopeManager(ctx, userManaged); err != nil {
		f["hosting_service_error"] = "jobs end when this service stops: " + err.Error()
	}
}
