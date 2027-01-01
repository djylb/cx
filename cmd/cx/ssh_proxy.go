package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// connectCancelGrace is how long a canceled client may take to leave before the
// node has answered.
const connectCancelGrace = 2 * time.Second

// endProcess asks a process to stop. Windows has no such request, so the
// process is killed there.
func endProcess(p *os.Process) error {
	if p.Signal(syscall.SIGTERM) == nil {
		return nil
	}
	return p.Kill()
}

// hasSocket reports whether a control master of this generation is listening.
func (m *sshMaster) hasSocket() bool {
	entries, err := os.ReadDir(filepath.Dir(m.state))
	if err != nil {
		return true // Unknown: leave the processes alone.
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "cm-") && strings.HasSuffix(entry.Name(), "-"+m.generation) {
			return true
		}
	}
	return false
}

// watchCancel makes cancellation remember the ProxyCommand of an SSH client.
// A killed client leaves it behind, and one whose remote side hangs never ends.
func (p *transportProcess) watchCancel() {
	cancel := p.Cancel
	if p.master.state == "" || cancel == nil {
		return
	}
	p.Cancel = func() error {
		// A control master keeps using the proxy of the client that started it.
		if !p.master.hasSocket() {
			p.proxies = childProcesses(p.Process.Pid)
		}
		err := cancel()
		// WaitDelay leaves the node time to clean up. A node that has not
		// answered has nothing to clean up.
		if p.WaitDelay > connectCancelGrace {
			p.unanswered = time.AfterFunc(connectCancelGrace, func() {
				if !p.answered.Load() {
					_ = p.Process.Kill()
					p.endProxies()
				}
			})
		}
		return err
	}
}

// endProxies runs after the client has exited.
func (p *transportProcess) endProxies() {
	if len(p.proxies) == 0 || p.master.hasSocket() {
		return
	}
	for _, child := range p.proxies {
		if !sameProcess(child.Start, processStart(child.PID)) {
			continue
		}
		if process, err := os.FindProcess(child.PID); err == nil {
			_ = endProcess(process)
		}
	}
}

func childProcesses(parent int) []process {
	start := processStart(parent)
	if start == 0 {
		return nil
	}
	var children []process
	var view inventory
	for _, p := range scanProcesses("", &view) {
		// Windows keeps the number of a parent that is gone, and can reuse it.
		if p.PPID == parent && p.Start >= start {
			children = append(children, p)
		}
	}
	return children
}

// endOnCancel lets a cx child process stop its own children.
func endOnCancel(cmd *exec.Cmd) { cmd.Cancel = func() error { return endProcess(cmd.Process) } }
