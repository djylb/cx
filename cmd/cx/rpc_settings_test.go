package main

import (
	"errors"
	"strings"
	"testing"
)

func TestTurnSettingsErrorNamesAlternative(t *testing.T) {
	refused := &rpcError{Code: -32600, Message: "turn settings updates require the step_model_switching feature"}
	if got := explainSettingsError(turnSettingsUpdate, refused); !strings.Contains(got.Error(), "--scope thread") {
		t.Fatalf("no alternative in %v", got)
	}
	other := &rpcError{Code: -32600, Message: "unknown model"}
	if got := explainSettingsError(turnSettingsUpdate, other); !errors.Is(got, other) {
		t.Fatalf("unrelated error changed: %v", got)
	}
}
