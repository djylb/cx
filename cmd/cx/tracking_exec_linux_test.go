package main

import "testing"

func scanTestProcess(_ *testing.T, pid int, run string) process { return scanProcess(pid, run) }
