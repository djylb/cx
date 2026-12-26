package main

import "testing"

func TestCgroupService(t *testing.T) {
	for _, tc := range []struct {
		name, content, service string
		user                   bool
	}{
		{"login session", "0::/user.slice/user-0.slice/session-7.scope\n", "", false},
		{"system service", "0::/system.slice/gateway.service\n", "gateway.service", false},
		{"group below a service", "0::/system.slice/gateway.service/conn/3\n", "gateway.service", false},
		{"own scope", "0::/system.slice/cx-12-A.scope\n", "", false},
		{"scope below a user manager", "0::/user.slice/user-1000.slice/user@1000.service/app.slice/cx-12-A.scope\n", "", false},
		{"user service", "0::/user.slice/user-1000.slice/user@1000.service/app.slice/gateway.service\n", "gateway.service", true},
		{"hybrid hierarchy", "4:memory:/other.service\n1:name=systemd:/system.slice/gateway.service\n0::/\n", "gateway.service", false},
		{"container root", "0::/\n", "", false},
		{"empty", "", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if name, user := cgroupService(tc.content); name != tc.service || user != tc.user {
				t.Fatalf("got %q user=%t, want %q user=%t", name, user, tc.service, tc.user)
			}
		})
	}
}
