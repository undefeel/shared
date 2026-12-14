package main

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"sharedir/internal/app"
	"sharedir/internal/config"
	"sharedir/internal/folder"
)

func startCommandSafetyFixture(t *testing.T, status app.Status, handler func(http.ResponseWriter, *http.Request)) (string, *atomic.Int32) {
	t.Helper()
	home := t.TempDir()
	socket, err := config.SocketPath(home)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(socket), 0o700); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(status)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if handler == nil {
			http.NotFound(w, r)
			return
		}
		handler(w, r)
	})
	server := &http.Server{Handler: mux}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
	})
	return home, &calls
}

func captureCommandStdout(t *testing.T, run func() error) (string, error) {
	t.Helper()
	old := os.Stdout
	readEnd, writeEnd, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = writeEnd
	runErr := run()
	_ = writeEnd.Close()
	os.Stdout = old
	output, readErr := io.ReadAll(readEnd)
	_ = readEnd.Close()
	if readErr != nil {
		t.Fatal(readErr)
	}
	return string(output), runErr
}

func bytesRepeat(value byte, count int) []byte {
	result := make([]byte, count)
	for index := range result {
		result[index] = value
	}
	return result
}

func diagnosticCode(t *testing.T, err error) string {
	t.Helper()
	var diagnostic *commandDiagnostic
	if !errors.As(err, &diagnostic) {
		t.Fatalf("error = %v, want coded CLI diagnostic", err)
	}
	return diagnostic.Code
}

func TestHistoryCLIRequiresGenerationIdentityAndConfirmation(t *testing.T) {
	home, calls := startCommandSafetyFixture(t, app.Status{}, nil)
	bad := []struct {
		name string
		args []string
	}{
		{name: "generation zero must be explicit", args: []string{"list"}},
		{name: "canonical ID required", args: []string{"restore", "--generation", "0", "--id", strings.Repeat("A", 32), "--variant", "original"}},
		{name: "bad identity cannot delete", args: []string{"delete", "--generation", "0", "--id", strings.Repeat("A", 32), "--confirm"}},
		{name: "confirmation required", args: []string{"delete", "--generation", "0", "--id", "0123456789abcdef0123456789abcdef"}},
		{name: "true confirmation required", args: []string{"delete", "--generation", "0", "--id", "0123456789abcdef0123456789abcdef", "--confirm=false"}},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			if code := diagnosticCode(t, cmdHistory(home, tc.args)); code != "history_invalid" {
				t.Fatalf("diagnostic code = %s", code)
			}
		})
	}
	if calls.Load() != 0 {
		t.Fatalf("invalid history commands reached the control server %d times", calls.Load())
	}
}

func TestMassChangeCLIStatusPreflightAndPendingSemantics(t *testing.T) {
	t.Setenv("LC_ALL", "ru_RU.UTF-8")
	peer := strings.Repeat("A", 52)
	token := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	examples := make([]string, 10)
	for i := range examples {
		examples[i] = "sample/" + string(rune('a'+i))
	}
	status := app.Status{
		Running: true,
		History: &app.HistoryStatus{Generation: 0, Versions: 0, LogicalBytes: 0, LimitBytes: 0, FreeBytes: 0, ReserveBytes: 0, ReasonCode: "history_unavailable", Reason: "disk scan\nnot available"},
		MassChange: &folder.MassChangeStatus{
			Direction: "inbound", PeerID: peer, PeerName: "Peer\nname", State: "awaiting_decision",
			DeleteCount: 1001, ReplaceCount: 0, BaselineFiles: 5000,
			DeleteExamples: examples, ReplaceExamples: []string{}, Token: token,
			ReasonCode: "threshold_exceeded", Reason: "review this set\ncarefully",
		},
	}
	var posts atomic.Int32
	var polls atomic.Int32
	home, _ := startCommandSafetyFixture(t, status, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/mass-change/decision":
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Errorf("read decision request: %v", err)
			}
			want := `{"direction":"inbound","peer_id":"` + peer + `","decision":"approve","token":"` + token + `"}`
			if string(body) != want {
				t.Error("decision request did not match the typed request contract")
			}
			index := posts.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"request_id":"request-`+string(rune('0'+index))+`","state":"revalidating"}`)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/mass-change/decision/"):
			polls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"request_id":"request-2","state":"approved","error_code":""}`)
		default:
			http.NotFound(w, r)
		}
	})

	statusText, err := captureCommandStdout(t, func() error { return cmdStatus(home, nil) })
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if !strings.Contains(statusText, "Данные об истории недоступны") || strings.Contains(statusText, "0 байт") {
		t.Fatal("unavailable history summary was presented as numeric usage")
	}
	if !strings.Contains(statusText, "Токен решения: "+token) ||
		!strings.Contains(statusText, "sharedir mass-change approve --direction inbound --peer "+peer+" --token "+token) {
		t.Fatal("status omitted actionable decision instructions")
	}
	if got := strings.Count(statusText, "  \"sample/"); got != 10 {
		t.Fatalf("printed %d examples, want the bounded 10", got)
	}

	invalidPeer := []string{"approve", "--direction", "outbound", "--peer", peer, "--token", token, "--wait", "0"}
	if code := diagnosticCode(t, cmdMassChange(home, invalidPeer)); code != "mass_change_invalid" {
		t.Fatalf("direction/peer diagnostic = %s", code)
	}
	otherToken := base64.RawURLEncoding.EncodeToString(bytesRepeat(1, 32))
	mismatched := []string{"approve", "--direction", "inbound", "--peer", peer, "--token", otherToken, "--wait", "0", "--json"}
	if code := diagnosticCode(t, cmdMassChange(home, mismatched)); code != "mass_change_stale" {
		t.Fatalf("mismatched status diagnostic = %s", code)
	}
	if posts.Load() != 0 {
		t.Fatalf("stale decision reached server %d times", posts.Load())
	}

	nonAwaiting := status
	massStatus := *status.MassChange
	massStatus.State = "applying"
	massStatus.Token = ""
	nonAwaiting.MassChange = &massStatus
	nonAwaitingHome, nonAwaitingCalls := startCommandSafetyFixture(t, nonAwaiting, nil)
	if code := diagnosticCode(t, cmdMassChange(nonAwaitingHome, []string{"approve", "--direction", "inbound", "--peer", peer, "--token", token, "--wait", "0"})); code != "mass_change_stale" {
		t.Fatalf("non-awaiting state diagnostic = %s", code)
	}
	if nonAwaitingCalls.Load() != 0 {
		t.Fatalf("non-awaiting decision reached endpoint %d times", nonAwaitingCalls.Load())
	}

	pendingArgs := []string{"approve", "--direction", "inbound", "--peer", peer, "--token", token, "--wait", "0", "--json"}
	pendingOutput, err := captureCommandStdout(t, func() error { return cmdMassChange(home, pendingArgs) })
	if diagnosticCode(t, err) != "mass_change_pending" {
		t.Fatalf("wait-zero error = %v", err)
	}
	var pending app.MassChangeDecisionStatus
	if err := json.Unmarshal([]byte(pendingOutput), &pending); err != nil || pending.RequestID != "request-1" || pending.State != "pending" {
		t.Fatalf("wait-zero output = %q, parsed %+v, %v", pendingOutput, pending, err)
	}
	if polls.Load() != 0 {
		t.Fatalf("wait-zero polled %d times", polls.Load())
	}

	terminalArgs := []string{"approve", "--direction", "inbound", "--peer", peer, "--token", token, "--wait", "2s", "--json"}
	terminalOutput, err := captureCommandStdout(t, func() error { return cmdMassChange(home, terminalArgs) })
	if err != nil {
		t.Fatalf("terminal approval: %v", err)
	}
	var terminal app.MassChangeDecisionStatus
	if err := json.Unmarshal([]byte(terminalOutput), &terminal); err != nil || terminal.RequestID != "request-2" || terminal.State != "approved" {
		t.Fatalf("terminal output = %q, parsed %+v, %v", terminalOutput, terminal, err)
	}
	if posts.Load() != 2 || polls.Load() != 1 {
		t.Fatalf("request counts: posts=%d polls=%d", posts.Load(), polls.Load())
	}

	mismatchHome, _ := startCommandSafetyFixture(t, status, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/mass-change/decision":
			_, _ = io.ReadAll(r.Body)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"request_id":"request-3","state":"revalidating"}`)
		case r.Method == http.MethodGet && r.URL.Path == "/mass-change/decision/request-3":
			_, _ = io.WriteString(w, `{"request_id":"request-3","state":"approved","error_code":""}`)
		default:
			http.NotFound(w, r)
		}
	})
	mismatchOutput, mismatchErr := captureCommandStdout(t, func() error {
		return cmdMassChange(mismatchHome, []string{"decline", "--direction", "inbound", "--peer", peer, "--token", token, "--wait", "2s", "--json"})
	})
	if diagnosticCode(t, mismatchErr) != "mass_change_conflict" || !strings.Contains(mismatchOutput, `"state":"approved"`) {
		t.Fatalf("opposite terminal result output=%q error=%v", mismatchOutput, mismatchErr)
	}
}
func TestHistoryCLIJSONUsesZeroGenerationAndRefreshesActions(t *testing.T) {
	t.Setenv("LC_ALL", "C")
	const id = "0123456789abcdef0123456789abcdef"
	const fileName = "資料 dir/file & name?x=y.txt"
	var listCalls, restoreCalls, deleteCalls atomic.Int32
	home, _ := startCommandSafetyFixture(t, app.Status{Running: true}, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/history":
			listCalls.Add(1)
			query := r.URL.Query()
			if query.Get("generation") != "0" {
				t.Errorf("history generation query = %q", query.Get("generation"))
			}
			if query.Get("limit") == "2" && (query.Get("cursor") != "opaque-._~" || query.Get("name") != fileName) {
				t.Errorf("history filters were not preserved: %v", query)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"generation":0,"entries":[{"id":"`+id+`","name":"docs/file.txt","event":"replaced","created_at":"2026-12-14T12:00:00Z","size":4096,"protected":true,"has_snapshot":true,"changed":true}],"next_cursor":""}`)
		case r.Method == http.MethodPost && r.URL.Path == "/history/restore":
			restoreCalls.Add(1)
			body, _ := io.ReadAll(r.Body)
			original := `{"generation":0,"id":"` + id + `","variant":"original"}`
			snapshot := `{"generation":0,"id":"` + id + `","variant":"snapshot"}`
			if string(body) != original && string(body) != snapshot {
				t.Error("restore JSON did not match the typed request contract")
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"name":"docs/file-restored-1.txt"}`)
		case r.Method == http.MethodPost && r.URL.Path == "/history/delete":
			deleteCalls.Add(1)
			body, _ := io.ReadAll(r.Body)
			if want := `{"generation":0,"id":"` + id + `","confirm":true}`; string(body) != want {
				t.Errorf("delete JSON = %s, want %s", body, want)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"deleted":true}`)
		default:
			http.NotFound(w, r)
		}
	})

	listOutput, err := captureCommandStdout(t, func() error {
		return cmdHistory(home, []string{"list", "--generation", "0", "--limit", "2", "--cursor", "opaque-._~", "--name", fileName, "--json"})
	})
	if err != nil {
		t.Fatalf("history list: %v", err)
	}
	var page app.HistoryListResponse
	if err := json.Unmarshal([]byte(listOutput), &page); err != nil || page.Generation != 0 || len(page.Entries) != 1 {
		t.Fatalf("list output = %q, parsed %+v, %v", listOutput, page, err)
	}

	restoreOutput, err := captureCommandStdout(t, func() error {
		return cmdHistory(home, []string{"restore", "--generation", "0", "--id", id, "--variant", "original", "--json"})
	})
	if err != nil || strings.TrimSpace(restoreOutput) != `{"name":"docs/file-restored-1.txt"}` {
		t.Fatalf("restore output = %q, error %v", restoreOutput, err)
	}
	humanRestore, err := captureCommandStdout(t, func() error {
		return cmdHistory(home, []string{"restore", "--generation", "0", "--id", id, "--variant", "snapshot"})
	})
	if err != nil || !strings.Contains(humanRestore, "new synchronized file") {
		t.Fatalf("human restore output = %q, error %v", humanRestore, err)
	}

	deleteOutput, err := captureCommandStdout(t, func() error {
		return cmdHistory(home, []string{"delete", "--generation", "0", "--id", id, "--confirm", "--json"})
	})
	if err != nil || strings.TrimSpace(deleteOutput) != `{"deleted":true}` {
		t.Fatalf("delete output = %q, error %v", deleteOutput, err)
	}
	humanDelete, err := captureCommandStdout(t, func() error {
		return cmdHistory(home, []string{"delete", "--generation", "0", "--id", id, "--confirm"})
	})
	if err != nil || !strings.Contains(humanDelete, "both retained versions") || !strings.Contains(humanDelete, "late changes") {
		t.Fatalf("human delete output = %q, error %v", humanDelete, err)
	}
	if listCalls.Load() != 1 || restoreCalls.Load() != 2 || deleteCalls.Load() != 2 {
		t.Fatalf("fixture calls: lists=%d restores=%d deletes=%d", listCalls.Load(), restoreCalls.Load(), deleteCalls.Load())
	}
}
