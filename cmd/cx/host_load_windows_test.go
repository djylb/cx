package main

import (
	"context"
	"testing"
)

func TestWindowsPlatformFacts(t *testing.T) {
	f := platformFacts(context.Background(), t.TempDir())
	total, _ := f["memory_total_bytes"].(uint64)
	available, _ := f["memory_available_bytes"].(uint64)
	usage, ok := f["cpu_usage_percent"].(int)
	if total < 1<<28 || available == 0 || available > total || !ok || usage < 0 || usage > 100 || f["cpu_model"] == nil {
		t.Fatal(f)
	}
}
