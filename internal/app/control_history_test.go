package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"sharedir/internal/config"
	"sharedir/internal/folder"
)

type historyControlFixture struct {
	d    *Daemon
	ctl  *Ctl
	home string
	root string
}

func newHistoryControlFixture(t *testing.T) *historyControlFixture {
	t.Helper()
	home := t.TempDir()
	root := filepath.Join(home, "root")
	if err := (&config.Config{Name: "history control test", Folder: root}).Save(home); err != nil {
		t.Fatal(err)
	}
	d, err := New(home, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	openFolder := func() *folder.Folder {
		f, err := folder.Open(root, filepath.Join(home, "index.json"), d.ID.Short(), d.Log)
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	d.folder = openFolder()
	t.Cleanup(func() {
		if d.folder != nil {
			if err := d.folder.Close(); err != nil {
				t.Errorf("close history control folder: %v", err)
			}
		}
	})

	listener, err := listenControl(home)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: d.controlHandler()}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
		_ = listener.Close()
	})
	return &historyControlFixture{d: d, ctl: NewCtl(home), home: home, root: root}
}

func (fx *historyControlFixture) reopen(t *testing.T) {
	t.Helper()
	if err := fx.d.folder.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := folder.Open(fx.root, filepath.Join(fx.home, "index.json"), fx.d.ID.Short(), fx.d.Log)
	if err != nil {
		t.Fatal(err)
	}
	fx.d.folder = f
}

func applyControlHistoryReplacement(t *testing.T, f *folder.Folder, name, previous, next string) {
	t.Helper()
	if _, _, ok := f.Lookup(name); !ok {
		filePath := filepath.Join(f.Root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(filePath), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filePath, []byte(previous), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := f.Scan(); err != nil {
			t.Fatal(err)
		}
	}
	current, _, ok := f.Lookup(name)
	if !ok || current.Deleted {
		t.Fatalf("history replacement source %q is absent: %+v", name, current)
	}
	record := current
	record.Version = current.Version.Copy()
	record.Version["history-control-peer"]++
	record.Size = int64(len(next))
	record.ModTime = time.Now().Add(time.Second).UnixNano()
	record.Deleted = false
	sum := sha256.Sum256([]byte(next))
	record.Hash = hex.EncodeToString(sum[:])
	fetch := func(_ context.Context, _ folder.FileInfo, w io.Writer) error {
		_, err := io.WriteString(w, next)
		return err
	}
	applied, failed := f.ApplyRemoteResults(context.Background(), "history-control-peer", []folder.FileInfo{record}, fetch, nil, nil)
	if applied != 1 || failed != 0 {
		t.Fatalf("accepted replacement = %d applied, %d failed", applied, failed)
	}
}

func rawHistoryControlRequest(t *testing.T, ctl *Ctl, method, requestPath, body string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, "http://sharedir"+requestPath, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := ctl.http.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, resp.Header, data
}

func assertHistoryControlError(t *testing.T, status int, headers http.Header, body []byte, wantStatus int, wantCode string) {
	t.Helper()
	var response struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if status != wantStatus || json.Unmarshal(body, &response) != nil || response.Error.Code != wantCode || response.Error.Message == "" {
		t.Fatalf("history error response status=%d body=%s, want status=%d code=%s", status, body, wantStatus, wantCode)
	}
	if got := headers.Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Fatalf("history error content type = %q", got)
	}
}

func requireControlError(t *testing.T, err error, code string, status int) {
	t.Helper()
	var controlErr *ControlError
	if !errors.As(err, &controlErr) || controlErr.Code != code || controlErr.StatusCode != status {
		t.Fatalf("control error = %#v (%v), want %s / %d", controlErr, err, code, status)
	}
}

func TestHistoryStatusReasonRedactsInternalDetails(t *testing.T) {
	const privateDetail = "/Users/example/.sharedir/history/token-secret"
	got := safeHistoryStatusReason(folder.HistoryStatus{
		Blocked: true, ReasonCode: "history_unavailable", Reason: privateDetail,
	})
	if strings.Contains(got, privateDetail) || strings.Contains(got, "token-secret") {
		t.Fatalf("status reason exposed an internal detail: %q", got)
	}
}

func TestHistoryControlUnixLifecycleStrictRequestsAndDeletion(t *testing.T) {
	fx := newHistoryControlFixture(t)
	const name = "docs/file+draft.txt"
	applyControlHistoryReplacement(t, fx.d.folder, name, "before", "current")

	page, err := fx.ctl.HistoryList(HistoryListRequest{Generation: 0, Limit: 50, Name: name})
	if err != nil || page.Generation != 0 || len(page.Entries) != 1 || page.Entries[0].Name != name || page.Entries[0].Event != "replaced" {
		t.Fatalf("generation-zero plus-name history = %#v, %v", page, err)
	}
	id := page.Entries[0].ID
	status, err := fx.ctl.Status()
	if err != nil || status.History == nil || status.History.Generation != 0 || status.History.Versions != 1 || status.History.Blocked {
		t.Fatalf("history status after accepted replacement = %+v, %v", status.History, err)
	}
	writesBeforeStatus := fx.d.folder.PersistenceStats()
	for range 3 {
		repeated, err := fx.ctl.Status()
		if err != nil || repeated.History == nil || *repeated.History != *status.History {
			t.Fatalf("cached history status changed on read: %+v, %v", repeated.History, err)
		}
	}
	if writesAfterStatus := fx.d.folder.PersistenceStats(); writesAfterStatus != writesBeforeStatus {
		t.Fatalf("status reads performed persistence: before=%+v after=%+v", writesBeforeStatus, writesAfterStatus)
	}

	badRequests := []struct {
		name       string
		method     string
		path       string
		body       string
		wantStatus int
	}{
		{name: "missing generation", method: http.MethodGet, path: "/history", wantStatus: http.StatusBadRequest},
		{name: "null generation", method: http.MethodGet, path: "/history?generation=null", wantStatus: http.StatusBadRequest},
		{name: "duplicate generation", method: http.MethodGet, path: "/history?generation=0&generation=0", wantStatus: http.StatusBadRequest},
		{name: "malformed query", method: http.MethodGet, path: "/history?generation=0;limit=1", wantStatus: http.StatusBadRequest},
		{name: "empty noncanonical name", method: http.MethodGet, path: "/history?generation=0&name=", wantStatus: http.StatusBadRequest},
		{name: "traversal name", method: http.MethodGet, path: "/history?generation=0&name=..%2Foutside", wantStatus: http.StatusBadRequest},
		{name: "limit above bound", method: http.MethodGet, path: "/history?generation=0&limit=51", wantStatus: http.StatusBadRequest},
		{name: "cursor above bound", method: http.MethodGet, path: "/history?generation=0&cursor=" + strings.Repeat("a", maxHistoryControlCursor+1), wantStatus: http.StatusBadRequest},
		{name: "invalid cursor alphabet", method: http.MethodGet, path: "/history?generation=0&cursor=%2F", wantStatus: http.StatusBadRequest},
		{name: "unexpected method", method: http.MethodPut, path: "/history?generation=0", wantStatus: http.StatusMethodNotAllowed},
		{name: "restore unexpected method", method: http.MethodGet, path: "/history/restore", wantStatus: http.StatusMethodNotAllowed},
		{name: "delete unexpected method", method: http.MethodGet, path: "/history/delete", wantStatus: http.StatusMethodNotAllowed},
		{name: "missing body generation", method: http.MethodPost, path: "/history/restore", body: `{"id":"` + id + `","variant":"original"}`, wantStatus: http.StatusBadRequest},
		{name: "null body generation", method: http.MethodPost, path: "/history/restore", body: `{"generation":null,"id":"` + id + `","variant":"original"}`, wantStatus: http.StatusBadRequest},
		{name: "unsupported variant", method: http.MethodPost, path: "/history/restore", body: `{"generation":0,"id":"` + id + `","variant":"latest"}`, wantStatus: http.StatusBadRequest},
		{name: "unknown body field", method: http.MethodPost, path: "/history/restore", body: `{"generation":0,"id":"` + id + `","variant":"original","extra":1}`, wantStatus: http.StatusBadRequest},
		{name: "duplicate confirmation field", method: http.MethodPost, path: "/history/delete", body: `{"generation":0,"id":"` + id + `","confirm":true,"confirm":true}`, wantStatus: http.StatusBadRequest},
		{name: "case alias field", method: http.MethodPost, path: "/history/delete", body: `{"generation":0,"Generation":0,"id":"` + id + `","confirm":true}`, wantStatus: http.StatusBadRequest},
		{name: "missing confirmation", method: http.MethodPost, path: "/history/delete", body: `{"generation":0,"id":"` + id + `"}`, wantStatus: http.StatusBadRequest},
		{name: "false confirmation", method: http.MethodPost, path: "/history/delete", body: `{"generation":0,"id":"` + id + `","confirm":false}`, wantStatus: http.StatusBadRequest},
		{name: "noncanonical ID", method: http.MethodPost, path: "/history/delete", body: `{"generation":0,"id":"` + strings.Repeat("A", 32) + `","confirm":true}`, wantStatus: http.StatusBadRequest},
		{name: "trailing JSON value", method: http.MethodPost, path: "/history/delete", body: `{"generation":0,"id":"` + id + `","confirm":true} {}`, wantStatus: http.StatusBadRequest},
		{name: "query on restore", method: http.MethodPost, path: "/history/restore?generation=0", body: `{"generation":0,"id":"` + id + `","variant":"original"}`, wantStatus: http.StatusBadRequest},
	}
	for _, tc := range badRequests {
		t.Run(tc.name, func(t *testing.T) {
			code, headers, body := rawHistoryControlRequest(t, fx.ctl, tc.method, tc.path, tc.body)
			assertHistoryControlError(t, code, headers, body, tc.wantStatus, string(folder.HistoryInvalid))
		})
	}
	// The request limit includes trailing whitespace and a newline; it cannot reach a mutation.
	validRestoreBody := `{"generation":0,"id":"` + id + `","variant":"original"}`
	overLimit := validRestoreBody + strings.Repeat(" ", maxHistoryControlBody-len(validRestoreBody)) + "\n"
	code, headers, body := rawHistoryControlRequest(t, fx.ctl, http.MethodPost, "/history/restore", overLimit)
	assertHistoryControlError(t, code, headers, body, http.StatusBadRequest, string(folder.HistoryInvalid))

	_, err = fx.ctl.HistoryRestore(HistoryRestoreRequest{Generation: 1, ID: id, Variant: "original"})
	requireControlError(t, err, string(folder.HistoryStale), http.StatusConflict)
	_, err = fx.ctl.HistoryDelete(HistoryDeleteRequest{Generation: 0, ID: strings.Repeat("f", 32), Confirm: true})
	requireControlError(t, err, string(folder.HistoryStale), http.StatusConflict)
	page, err = fx.ctl.HistoryList(HistoryListRequest{Generation: 0, Limit: 50, Name: name})
	if err != nil || len(page.Entries) != 1 || page.Entries[0].ID != id {
		t.Fatalf("invalid requests changed history: %#v, %v", page, err)
	}
	if got, err := os.ReadFile(filepath.Join(fx.root, filepath.FromSlash(name))); err != nil || string(got) != "current" {
		t.Fatalf("invalid requests changed the synchronized file: %q, %v", got, err)
	}
	currentBeforeRestore, _, ok := fx.d.folder.Lookup(name)
	if !ok {
		t.Fatal("current index entry disappeared before restore")
	}
	var observerCalls atomic.Int32
	fx.d.SetOnChange(func() { observerCalls.Add(1) })

	collision := filepath.Join(fx.root, "docs", "file+draft-restored-"+id[:12]+".txt")
	if err := os.WriteFile(collision, []byte("user data"), 0o600); err != nil {
		t.Fatal(err)
	}
	restored, err := fx.ctl.HistoryRestore(HistoryRestoreRequest{Generation: 0, ID: id, Variant: "original"})
	if err != nil || restored.Name == "" || restored.Name == name {
		t.Fatalf("restore = %+v, %v", restored, err)
	}
	if got, err := os.ReadFile(collision); err != nil || string(got) != "user data" {
		t.Fatalf("restore overwrote an existing sibling: %q, %v", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(fx.root, filepath.FromSlash(restored.Name))); err != nil || string(got) != "before" {
		t.Fatalf("restored original = %q, %v", got, err)
	}
	currentPath := filepath.Join(fx.root, filepath.FromSlash(name))
	restoredPath := filepath.Join(fx.root, filepath.FromSlash(restored.Name))
	currentInfo, currentErr := os.Stat(currentPath)
	restoredInfo, restoredErr := os.Stat(restoredPath)
	if currentErr != nil || restoredErr != nil || os.SameFile(currentInfo, restoredInfo) {
		t.Fatalf("restore did not create an independent sibling: current=%v restored=%v", currentErr, restoredErr)
	}
	page, err = fx.ctl.HistoryList(HistoryListRequest{Generation: 0, Limit: 50, Name: name})
	if err != nil || len(page.Entries) != 1 || page.Entries[0].ID != id {
		t.Fatalf("restore consumed the retained version: %#v, %v", page, err)
	}
	currentAfterRestore, _, ok := fx.d.folder.Lookup(name)
	if !ok || currentAfterRestore.Hash != currentBeforeRestore.Hash ||
		!reflect.DeepEqual(currentAfterRestore.Version, currentBeforeRestore.Version) {
		t.Fatalf("restore changed the existing synchronized version: before=%+v after=%+v", currentBeforeRestore, currentAfterRestore)
	}

	observerBeforeDelete := observerCalls.Load()
	if _, err := fx.ctl.HistoryDelete(HistoryDeleteRequest{Generation: 0, ID: id, Confirm: true}); err != nil {
		t.Fatal(err)
	}
	if observerCalls.Load() <= observerBeforeDelete {
		t.Fatal("manual deletion did not notify status observers")
	}
	status, err = fx.ctl.Status()
	if err != nil || status.History == nil || status.History.Generation != 0 || status.History.Versions != 0 || status.History.Blocked {
		t.Fatalf("history status after explicit deletion = %+v, %v", status.History, err)
	}
	page, err = fx.ctl.HistoryList(HistoryListRequest{Generation: 0, Limit: 50, Name: name})
	if err != nil || len(page.Entries) != 0 {
		t.Fatalf("deleted history remains listable: %#v, %v", page, err)
	}

	fx.reopen(t)
	if err := fx.d.folder.MaintainHistory(context.Background()); err != nil {
		t.Fatalf("history maintenance after reopen: %v", err)
	}
	status, err = fx.ctl.Status()
	if err != nil || status.History == nil || status.History.Generation != 0 || status.History.Versions != 0 || status.History.Blocked {
		t.Fatalf("history status after reopen = %+v, %v", status.History, err)
	}
	if got, err := os.ReadFile(currentPath); err != nil || string(got) != "current" {
		t.Fatalf("current file did not survive deletion and reopen: %q, %v", got, err)
	}
	if got, err := os.ReadFile(collision); err != nil || string(got) != "user data" {
		t.Fatalf("existing sibling did not survive deletion and reopen: %q, %v", got, err)
	}
	reopenedCurrent, _, ok := fx.d.folder.Lookup(name)
	if !ok || reopenedCurrent.Hash != currentBeforeRestore.Hash ||
		!reflect.DeepEqual(reopenedCurrent.Version, currentBeforeRestore.Version) {
		t.Fatalf("current version did not survive deletion and reopen: %+v", reopenedCurrent)
	}
	page, err = fx.ctl.HistoryList(HistoryListRequest{Generation: 0, Limit: 50, Name: name})
	if err != nil || len(page.Entries) != 0 {
		t.Fatalf("deleted version survived reopen: %#v, %v", page, err)
	}
}

func TestHistoryControlPostRenameFailureReturnsTypedNonSuccess(t *testing.T) {
	fx := newHistoryControlFixture(t)
	const name = "docs/file.txt"
	applyControlHistoryReplacement(t, fx.d.folder, name, "before", "current")
	page, err := fx.ctl.HistoryList(HistoryListRequest{Generation: 0, Limit: 50, Name: name})
	if err != nil || len(page.Entries) != 1 {
		t.Fatalf("history before restore = %#v, %v", page, err)
	}
	id := page.Entries[0].ID

	var notifications atomic.Int32
	fx.d.SetOnChange(func() { notifications.Add(1) })
	var flushes atomic.Int32
	fx.d.folder.SetPersistenceProbe(folder.PersistenceProbe{Fault: func(kind, phase string, _, _ uint64) error {
		if kind == "fsync" && phase == "history-restore" && flushes.Add(1) == 2 {
			return errors.New("injected private durability error")
		}
		return nil
	}})
	_, err = fx.ctl.HistoryRestore(HistoryRestoreRequest{Generation: 0, ID: id, Variant: "original"})
	requireControlError(t, err, string(folder.HistoryUnavailable), http.StatusServiceUnavailable)
	if strings.Contains(err.Error(), "injected private durability error") || strings.Contains(err.Error(), fx.root) {
		t.Fatalf("typed error exposed an internal detail: %v", err)
	}
	if notifications.Load() == 0 {
		t.Fatal("visible uncertain restore did not notify status observers")
	}
	entries, err := os.ReadDir(filepath.Join(fx.root, "docs"))
	if err != nil {
		t.Fatal(err)
	}
	foundRestored := false
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "file-restored-"+id[:12]) {
			foundRestored = true
			if got, err := os.ReadFile(filepath.Join(fx.root, "docs", entry.Name())); err != nil || string(got) != "before" {
				t.Fatalf("visible uncertain restore = %q, %v", got, err)
			}
		}
	}
	if !foundRestored {
		t.Fatal("post-rename durability failure lost the visible restored sibling")
	}
	if got, err := os.ReadFile(filepath.Join(fx.root, filepath.FromSlash(name))); err != nil || string(got) != "current" {
		t.Fatalf("uncertain restore overwrote the current user file: %q, %v", got, err)
	}
	status, err := fx.ctl.Status()
	if err != nil || status.History == nil || status.History.Blocked || status.History.Versions != 1 {
		t.Fatalf("history status after visible uncertain restore = %+v, %v", status.History, err)
	}
}

func TestHistoryControlPendingIntentBlocksConfirmedDelete(t *testing.T) {
	fx := newHistoryControlFixture(t)
	const name = "docs/file.txt"
	applyControlHistoryReplacement(t, fx.d.folder, name, "before", "first")
	page, err := fx.ctl.HistoryList(HistoryListRequest{Generation: 0, Limit: 50, Name: name})
	if err != nil || len(page.Entries) != 1 {
		t.Fatalf("history before pending intent = %#v, %v", page, err)
	}
	id := page.Entries[0].ID

	var failedG5 atomic.Bool
	failedG5.Store(true)
	fx.d.folder.SetPersistenceProbe(folder.PersistenceProbe{Fault: func(kind, phase string, _, _ uint64) error {
		if kind == "fsync" && phase == "G5" && failedG5.CompareAndSwap(true, false) {
			return errors.New("injected pending cleanup error")
		}
		return nil
	}})
	applyControlHistoryReplacement(t, fx.d.folder, name, "first", "latest")
	fx.d.folder.SetPersistenceProbe(folder.PersistenceProbe{})

	_, err = fx.ctl.HistoryDelete(HistoryDeleteRequest{Generation: 0, ID: id, Confirm: true})
	requireControlError(t, err, string(folder.HistoryUnavailable), http.StatusServiceUnavailable)
	if failedG5.Load() {
		t.Fatal("test did not leave the intended durable intent pending")
	}
	if got, err := os.ReadFile(filepath.Join(fx.root, filepath.FromSlash(name))); err != nil || string(got) != "latest" {
		t.Fatalf("pending-intent rejection changed user data: %q, %v", got, err)
	}
}
