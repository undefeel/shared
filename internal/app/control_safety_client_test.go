package app

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"sharedir/internal/config"
)

func startSafetyControlFixture(t *testing.T, handler http.Handler) *Ctl {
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
	server := &http.Server{Handler: handler}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
	})
	return NewCtl(home)
}

func TestHistoryCtlWireContract(t *testing.T) {
	const id = "0123456789abcdef0123456789abcdef"
	const name = "資料 dir/file & name?x=y.txt"
	const cursor = "next-._~"
	var calls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("GET /history", func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		query := r.URL.Query()
		if query.Get("generation") != "0" || query.Get("limit") != "2" || query.Get("cursor") != cursor || query.Get("name") != name {
			t.Errorf("decoded query = %v", query)
		}
		if len(query) != 4 {
			t.Errorf("unexpected query keys: %v", query)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"generation":0,"entries":[{"id":%q,"name":"docs/file.txt","event":"replaced","created_at":"2026-12-14T12:00:00Z","size":4096,"protected":true,"has_snapshot":true,"changed":true}],"next_cursor":""}`, id)
	})
	mux.HandleFunc("POST /history/restore", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read restore body: %v", err)
		}
		if got, want := string(body), `{"generation":0,"id":"`+id+`","variant":"snapshot"}`; got != want {
			t.Errorf("restore JSON = %s, want %s", got, want)
		}
		if r.Header.Get("Content-Type") != "application/json" {
			t.Errorf("restore Content-Type = %q", r.Header.Get("Content-Type"))
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"name":"docs/file-restored-1.txt"}`)
	})
	mux.HandleFunc("POST /history/delete", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read delete body: %v", err)
		}
		if got, want := string(body), `{"generation":0,"id":"`+id+`","confirm":true}`; got != want {
			t.Errorf("delete JSON = %s, want %s", got, want)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"deleted":true}`)
	})
	ctl := startSafetyControlFixture(t, mux)

	page, err := ctl.HistoryList(HistoryListRequest{Generation: 0, Limit: 2, Cursor: cursor, Name: name})
	if err != nil {
		t.Fatal(err)
	}
	if page.Generation != 0 || len(page.Entries) != 1 || page.Entries[0].ID != id || page.Entries[0].Size != 4096 {
		t.Fatalf("history page = %+v", page)
	}
	if calls.Load() != 1 {
		t.Fatalf("history list calls = %d", calls.Load())
	}
	restored, err := ctl.HistoryRestore(HistoryRestoreRequest{Generation: 0, ID: id, Variant: "snapshot"})
	if err != nil || restored.Name != "docs/file-restored-1.txt" {
		t.Fatalf("restore = %+v, %v", restored, err)
	}
	deleted, err := ctl.HistoryDelete(HistoryDeleteRequest{Generation: 0, ID: id, Confirm: true})
	if err != nil || deleted == nil || !deleted.Deleted {
		t.Fatalf("delete = %+v, %v", deleted, err)
	}
}

func TestHistoryCtlRejectsMalformedOrUnconfirmedReplies(t *testing.T) {
	var deleteCalls atomic.Int32
	var historyCalls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("GET /history", func(w http.ResponseWriter, _ *http.Request) {
		switch historyCalls.Add(1) {
		case 1:
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"generation":0,"entries":[],"next_cursor":""}`)
		case 2:
			_, _ = io.WriteString(w, `{"generation":0,"entries":[]}`)
		case 3:
			_, _ = io.WriteString(w, `{"generation":null,"entries":[],"next_cursor":""}`)
		default:
			_, _ = io.WriteString(w, `{"generation":0,"generation":0,"entries":[],"next_cursor":""}`)
		}
	})
	mux.HandleFunc("POST /history/restore", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"name":""}`)
	})
	mux.HandleFunc("POST /history/delete", func(w http.ResponseWriter, _ *http.Request) {
		if deleteCalls.Add(1) == 2 {
			w.Header().Set("Location", "/history/delete")
			w.WriteHeader(http.StatusTemporaryRedirect)
			return
		}
		_, _ = io.WriteString(w, `{"deleted":false}`)
	})
	ctl := startSafetyControlFixture(t, mux)

	if _, err := ctl.HistoryList(HistoryListRequest{Generation: 0, Limit: 1}); err == nil {
		t.Fatal("accepted HTTP 202 as a history page")
	} else {
		var controlErr *ControlError
		if !errors.As(err, &controlErr) || controlErr.Code != "control_unexpected_status" {
			t.Fatalf("HTTP 202 error = %v", err)
		}
	}
	if _, err := ctl.HistoryList(HistoryListRequest{Generation: 0, Limit: 1}); err == nil {
		t.Fatal("accepted history page missing next_cursor")
	}
	if _, err := ctl.HistoryList(HistoryListRequest{Generation: 0, Limit: 1}); err == nil {
		t.Fatal("accepted null generation as zero")
	}
	if _, err := ctl.HistoryList(HistoryListRequest{Generation: 0, Limit: 1}); err == nil {
		t.Fatal("accepted duplicate JSON fields")
	}
	if _, err := ctl.HistoryRestore(HistoryRestoreRequest{ID: "0123456789abcdef0123456789abcdef", Variant: "original"}); err == nil {
		t.Fatal("accepted restore with an empty result name")
	}
	if _, err := ctl.HistoryDelete(HistoryDeleteRequest{ID: "0123456789abcdef0123456789abcdef"}); err == nil {
		t.Fatal("accepted delete without explicit confirmation")
	}
	if _, err := ctl.HistoryRestore(HistoryRestoreRequest{ID: strings.Repeat("A", 32), Variant: "original"}); err == nil {
		t.Fatal("accepted noncanonical history identity")
	}
	if deleteCalls.Load() != 0 {
		t.Fatalf("unconfirmed delete reached server %d times", deleteCalls.Load())
	}
	if _, err := ctl.HistoryDelete(HistoryDeleteRequest{ID: "0123456789abcdef0123456789abcdef", Confirm: true}); err == nil {
		t.Fatal("accepted a delete reply without deleted=true")
	}
	if deleteCalls.Load() != 1 {
		t.Fatalf("confirmed delete calls = %d, want one", deleteCalls.Load())
	}
	if _, err := ctl.HistoryDelete(HistoryDeleteRequest{ID: "0123456789abcdef0123456789abcdef", Confirm: true}); err == nil || deleteCalls.Load() != 2 {
		t.Fatalf("redirect must not replay deletion: calls=%d err=%v", deleteCalls.Load(), err)
	}
}

func TestMassDecisionCtlLifecycleAndCorrelation(t *testing.T) {
	peer := strings.Repeat("A", 52)
	token := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	var polls atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("POST /mass-change/decision", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read decision body: %v", err)
		}
		want := `{"direction":"inbound","peer_id":"` + peer + `","decision":"approve","token":"` + token + `"}`
		if string(body) != want {
			t.Error("decision JSON did not match the typed request contract")
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, `{"request_id":"request-1","state":"revalidating"}`)
	})
	mux.HandleFunc("GET /mass-change/decision/request-1", func(w http.ResponseWriter, _ *http.Request) {
		poll := polls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if poll == 1 {
			_, _ = io.WriteString(w, `{"request_id":"request-1","state":"pending","error_code":""}`)
			return
		}
		_, _ = io.WriteString(w, `{"request_id":"request-1","state":"approved","error_code":""}`)
	})
	ctl := startSafetyControlFixture(t, mux)

	request := MassChangeDecisionRequest{Direction: "inbound", PeerID: peer, Decision: "approve", Token: token}
	accepted, err := ctl.RequestMassChange(context.Background(), request)
	if err != nil || accepted.RequestID != "request-1" || accepted.State != "revalidating" {
		t.Fatalf("accepted = %+v, %v", accepted, err)
	}
	first, err := ctl.MassChangeDecision(context.Background(), accepted.RequestID, time.Second)
	if err != nil || first.State != "pending" {
		t.Fatalf("first decision result = %+v, %v", first, err)
	}
	final, err := ctl.MassChangeDecision(context.Background(), accepted.RequestID, time.Second)
	if err != nil || final.State != "approved" {
		t.Fatalf("terminal decision result = %+v, %v", final, err)
	}
	if polls.Load() != 2 {
		t.Fatalf("poll count = %d, want 2", polls.Load())
	}
}

func TestMassDecisionCtlRejectsErrorsBrokenRepliesAndLongPolls(t *testing.T) {
	codes := []struct {
		name   string
		status int
		code   string
	}{
		{name: "stale", status: http.StatusConflict, code: "mass_change_stale"},
		{name: "conflict", status: http.StatusConflict, code: "mass_change_conflict"},
		{name: "unavailable", status: http.StatusServiceUnavailable, code: "mass_change_peer_unavailable"},
	}
	for _, tc := range codes {
		t.Run(tc.name, func(t *testing.T) {
			token := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
			mux := http.NewServeMux()
			mux.HandleFunc("POST /mass-change/decision", func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = fmt.Fprintf(w, `{"error":{"code":%q,"message":%q}}`, tc.code, token)
			})
			ctl := startSafetyControlFixture(t, mux)
			_, err := ctl.RequestMassChange(context.Background(), MassChangeDecisionRequest{Direction: "outbound", Decision: "approve", Token: token})
			var controlErr *ControlError
			if !errors.As(err, &controlErr) || controlErr.Code != tc.code {
				t.Fatalf("error = %v, want typed %s", err, tc.code)
			}
			if strings.Contains(err.Error(), token) {
				t.Fatal("server error echoed the actionable token")
			}
		})
	}

	t.Run("wrong request ID", func(t *testing.T) {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /mass-change/decision/request-1", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, `{"request_id":"request-2","state":"approved","error_code":""}`)
		})
		ctl := startSafetyControlFixture(t, mux)
		if _, err := ctl.MassChangeDecision(context.Background(), "request-1", time.Second); err == nil {
			t.Fatal("accepted terminal result for a different request ID")
		}
	})

	t.Run("old endpoint", func(t *testing.T) {
		mux := http.NewServeMux()
		ctl := startSafetyControlFixture(t, mux)
		_, err := ctl.HistoryList(HistoryListRequest{Generation: 0, Limit: 1})
		var controlErr *ControlError
		if !errors.As(err, &controlErr) || controlErr.Code != "control_unsupported" {
			t.Fatalf("old server error = %v, want control_unsupported", err)
		}
	})

	t.Run("remaining deadline", func(t *testing.T) {
		mux := http.NewServeMux()
		mux.HandleFunc("GET /mass-change/decision/request-1", func(_ http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		})
		ctl := startSafetyControlFixture(t, mux)
		started := time.Now()
		_, err := ctl.MassChangeDecision(context.Background(), "request-1", 40*time.Millisecond)
		if err == nil || time.Since(started) > 500*time.Millisecond {
			t.Fatalf("long poll error = %v, elapsed %s", err, time.Since(started))
		}
	})
}
