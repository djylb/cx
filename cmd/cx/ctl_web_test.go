package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func TestWebHandlerSharesQueriesAndRejectsForeignNames(t *testing.T) {
	loads := 0
	handler := webHandler("127.0.0.1:7717", func(context.Context) webState {
		loads++
		return webState{At: time.Now(), Hosts: []fields{{"host": "local"}}}
	})
	get := func(host, method, path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), method, "http://"+host+path, nil))
		return w
	}
	for _, host := range []string{"127.0.0.1:7717", "localhost:7717"} {
		if w := get(host, http.MethodGet, "/state"); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"host":"local"`) {
			t.Fatalf("%s: %d %s", host, w.Code, w.Body)
		}
	}
	if w := get("localhost:7717", http.MethodGet, "/"); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "<title>") {
		t.Fatalf("page: %d", w.Code)
	}
	if loads != 1 {
		t.Fatalf("queried the hosts %d times for requests moments apart", loads)
	}
	for _, request := range [][3]string{
		{"attacker.example:7717", http.MethodGet, "/state"},
		{"localhost:7717", http.MethodPost, "/state"},
		{"localhost:7717", http.MethodGet, "/other"},
	} {
		if w := get(request[0], request[1], request[2]); w.Code < 400 {
			t.Fatalf("%v: %d", request, w.Code)
		}
	}
}

func TestWebStateListsUnfinishedJobs(t *testing.T) {
	f := newControllerFixture(t)
	root := os.Getenv("CXRUN_STATE")
	waitFixture(t, root, "p/agent", status{Project: "p", Job: "agent", RunID: "agent", Engine: "opencode", Session: "fixture",
		State: "waiting", Finished: 1, Turn: "t1", LastCompleted: "t1", TurnStatus: "completed", CompletedStatus: "completed"})
	state := queryWebState(t.Context(), f.cx)
	b, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Jobs) != 1 || state.Jobs[0]["job"] != "agent" || state.Jobs[0]["status"] != "waiting" || state.Jobs[0]["host"] != "local" {
		t.Fatalf("jobs: %s", b)
	}
	if len(state.Hosts) != 1 || state.Hosts[0]["host"] != "local" || state.Hosts[0]["os"] == nil {
		t.Fatalf("hosts: %s", b)
	}
	cliOutput(t, 2, nil, f.cx, "web", "--port", "many")
	cliOutput(t, 2, nil, f.cx, "web", "extra")
}
