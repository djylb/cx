//go:build !windows

package main

import (
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"syscall"
)

func commandTokenElevated() (bool, error) {
	return false, fmt.Errorf("execution platform is %s; Windows process tokens are unavailable", runtime.GOOS)
}

// checkAdministratorPath has nothing to check: only Windows grants elevated
// jobs a separate administrator path policy.
//
//goland:noinspection GoUnusedParameter
func checkAdministratorPath(string) error { return nil }

// The app-server runs in its own process group so that a stall restart can kill its commands too.
func ownGroup(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
}
func killTree(cmd *exec.Cmd) {
	if cmd.Process != nil {
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		_ = cmd.Process.Kill()
	}
}

func ignoreHangup()                        { signal.Ignore(syscall.SIGHUP) }
func withoutConsole(*exec.Cmd)             {}
func detachWorker(cmd *exec.Cmd)           { cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true} }
func shellCommand(script string) *exec.Cmd { return exec.Command("/bin/sh", "-c", script) }

func jobExecutable(path, _ string) string {
	match, _ := exec.LookPath(path)
	return match
}

type commandTree struct{}

func startCommand(cmd *exec.Cmd, _ string) (commandTree, error) {
	ownGroup(cmd)
	if err := cmd.Start(); err != nil {
		return commandTree{}, err
	}
	// Covers every thread already in the new group; later children inherit it.
	_ = syscall.Setpriority(syscall.PRIO_PGRP, cmd.Process.Pid, jobNice)
	return commandTree{}, nil
}
func (*commandTree) cleanup() error                { return nil }
func commandExitCode(state *os.ProcessState) int64 { return int64(state.ExitCode()) }
