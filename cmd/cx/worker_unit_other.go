//go:build !linux

package main

import (
	"context"
	"os/exec"
)

// Only systemd ends a detached worker together with the service that hosted its submitter.

func markServiceWorker(*exec.Cmd)           {}
func leaveHostingService()                  {}
func serviceDoctor(context.Context, fields) {}
