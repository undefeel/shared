package main

import (
	"encoding/json"
	"io"
	"net/http"
	"sync/atomic"
	"testing"

	"sharedir/internal/app"
)

func TestHistoryCLIJSONAndTypedErrors(t *testing.T) {
	const id = "0123456789abcdef0123456789abcdef"
	const name = "docs/file+draft.txt"
	var stale atomic.Bool
	status := app.Status{Running: true, History: &app.HistoryStatus{
		Generation: 0, Versions: 1, LogicalBytes: 6, LimitBytes: 10, FreeBytes: 20,
		ReserveBytes: 10, Blocked: false, ReasonCode: "", Reason: "",
	}}
	home, _ := startCommandSafetyFixture(t, status, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/history":
			query := r.URL.Query()
			if query.Get("generation") != "0" || query.Get("name") != name || query.Get("limit") != "50" {
				t.Errorf("history CLI query = %v", query)
			}
			_ = json.NewEncoder(w).Encode(app.HistoryListResponse{
				Generation: 0,
				Entries: []app.HistoryEntry{{
					ID: id, Name: name, Event: "replaced", CreatedAt: "2026-12-14T12:00:00Z",
					Size: 6, Protected: true, HasSnapshot: false, Changed: false,
				}},
				NextCursor: "",
			})
		case r.Method == http.MethodPost && r.URL.Path == "/history/restore":
			if stale.Load() {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusConflict)
				_, _ = io.WriteString(w, `{"error":{"code":"history_stale","message":"History generation or entry is stale."}}`)
				return
			}
			body, err := io.ReadAll(r.Body)
			if err != nil || string(body) != `{"generation":0,"id":"`+id+`","variant":"original"}` {
				t.Errorf("history restore body = %s, err=%v", body, err)
			}
			_ = json.NewEncoder(w).Encode(app.HistoryRestoreResponse{Name: "docs/file-restored-1.txt"})
		case r.Method == http.MethodPost && r.URL.Path == "/history/delete":
			body, err := io.ReadAll(r.Body)
			if err != nil || string(body) != `{"generation":0,"id":"`+id+`","confirm":true}` {
				t.Errorf("history delete body = %s, err=%v", body, err)
			}
			_ = json.NewEncoder(w).Encode(app.HistoryDeleteResponse{Deleted: true})
		default:
			http.NotFound(w, r)
		}
	})

	output, err := captureCommandStdout(t, func() error {
		return cmdHistory(home, []string{"list", "--generation", "0", "--name", name, "--json"})
	})
	if err != nil {
		t.Fatalf("history list --json: %v", err)
	}
	var page app.HistoryListResponse
	if err := json.Unmarshal([]byte(output), &page); err != nil || page.Generation != 0 || len(page.Entries) != 1 || page.Entries[0].Name != name {
		t.Fatalf("history list JSON = %s, parsed %#v, err=%v", output, page, err)
	}

	output, err = captureCommandStdout(t, func() error {
		return cmdHistory(home, []string{"restore", "--generation", "0", "--id", id, "--variant", "original", "--json"})
	})
	var restored app.HistoryRestoreResponse
	if err != nil || json.Unmarshal([]byte(output), &restored) != nil || restored.Name != "docs/file-restored-1.txt" {
		t.Fatalf("history restore --json = %s, parsed %+v, err=%v", output, restored, err)
	}

	output, err = captureCommandStdout(t, func() error {
		return cmdHistory(home, []string{"delete", "--generation", "0", "--id", id, "--confirm", "--json"})
	})
	var deleted app.HistoryDeleteResponse
	if err != nil || json.Unmarshal([]byte(output), &deleted) != nil || !deleted.Deleted {
		t.Fatalf("history delete --json = %s, parsed %+v, err=%v", output, deleted, err)
	}

	stale.Store(true)
	if code := diagnosticCode(t, cmdHistory(home, []string{"restore", "--generation", "0", "--id", id, "--variant", "original", "--json"})); code != "history_stale" {
		t.Fatalf("typed history error code = %s", code)
	}
}
