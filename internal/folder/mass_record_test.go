package folder

import (
	"crypto/sha256"
	"encoding/base32"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func testMassRecord(dir string) *massRecord {
	token := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	return &massRecord{
		Schema: massRecordSchema,
		Status: MassChangeStatus{
			Direction: "outbound", State: "awaiting_decision", DeleteCount: 1, BaselineFiles: 4,
			DeleteExamples: []string{"old.txt"}, ReplaceExamples: []string{}, Token: token,
			ReasonCode: "threshold_exceeded", Reason: "This candidate exceeds the threshold.",
		},
		Source: "scan", StoreID: [16]byte{1},
		Binding:        rootBinding{Path: filepath.Join(dir, "root"), Device: 1, Inode: 2},
		BaselineDigest: sha256.Sum256([]byte("baseline")), CandidateDigest: sha256.Sum256([]byte("candidate")),
		SelectedDigest: sha256.Sum256([]byte("selected")),
	}
}

func TestMassRecordRoundTripAndDurableClear(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "index.json")
	f := &Folder{statePath: path}
	var dirSyncs int
	f.persistHooks.syncDir = func(d *os.File) error {
		dirSyncs++
		return syncDir(d)
	}
	token, err := newMassToken()
	if err != nil || !validMassToken(token) {
		t.Fatalf("new mass token = %q, %v", token, err)
	}
	record := testMassRecord(dir)
	if err := f.writeMassRecord(record); err != nil {
		t.Fatal(err)
	}
	if dirSyncs != 1 {
		t.Fatalf("write directory syncs = %d, want 1", dirSyncs)
	}

	// A new Folder instance models reopening the same private state directory.
	reopened := &Folder{statePath: path}
	got, err := reopened.readMassRecord()
	if err != nil {
		t.Fatal(err)
	}
	if got == nil || !reflect.DeepEqual(got, record) {
		t.Fatalf("reopened record mismatch: got %#v want %#v", got, record)
	}
	statusJSON, err := json.Marshal(MassChangeStatus{Direction: "outbound", State: "stale", DeleteExamples: []string{}, ReplaceExamples: []string{}})
	if err != nil {
		t.Fatal(err)
	}
	for _, omitted := range []string{"peer_id", "peer_name", "token"} {
		if strings.Contains(string(statusJSON), `"`+omitted+`"`) {
			t.Fatalf("empty %s was not omitted: %s", omitted, statusJSON)
		}
	}

	if err := f.writeMassRecord(nil); err != nil {
		t.Fatal(err)
	}
	if dirSyncs != 2 {
		t.Fatalf("clear directory syncs = %d, want 2", dirSyncs)
	}
	got, err = reopened.readMassRecord()
	if err != nil || got != nil {
		t.Fatalf("cleared record = %#v, %v; want nil, nil", got, err)
	}
}

func TestMassRecordRejectsMalformedAndUnsafeFiles(t *testing.T) {
	dir := t.TempDir()
	f := &Folder{statePath: filepath.Join(dir, "index.json")}
	valid, err := json.Marshal(testMassRecord(dir))
	if err != nil {
		t.Fatal(err)
	}
	var shortID map[string]json.RawMessage
	if err := json.Unmarshal(valid, &shortID); err != nil {
		t.Fatal(err)
	}
	shortID["store_id"] = json.RawMessage(`[1]`)
	shortIDJSON, err := json.Marshal(shortID)
	if err != nil {
		t.Fatal(err)
	}
	duplicateJSON := strings.Replace(string(valid), `"schema":1`, `"schema":1,"schema":1`, 1)
	if string(valid) == duplicateJSON {
		t.Fatal("could not construct duplicate-field input")
	}
	badState := testMassRecord(dir)
	badState.Status.State = "applying"
	badState.Status.Direction = "inbound"
	badState.Status.PeerID = testMassPeerID()
	badState.RemoteEpoch = "0123456789abcdef0123456789abcdef"
	badState.Source = "peer"
	badState.Decision = "approve"
	badState.RequestID = "request-1"
	badStateJSON, err := json.Marshal(badState)
	if err != nil {
		t.Fatal(err)
	}
	unsupported := testMassRecord(dir)
	unsupported.Schema++
	unsupportedJSON, err := json.Marshal(unsupported)
	if err != nil {
		t.Fatal(err)
	}
	counts := testMassRecord(dir)
	counts.Status.DeleteCount = counts.Status.BaselineFiles + 1
	countsJSON, err := json.Marshal(counts)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		data []byte
	}{
		{name: "trailing data", data: append(append([]byte(nil), valid...), []byte(` {}`)...)},
		{name: "duplicate fields", data: []byte(duplicateJSON)},
		{name: "unknown fields", data: append([]byte(nil), []byte(`{"unknown":true}`)...)},
		{name: "short fixed ID", data: shortIDJSON},
		{name: "unsupported schema", data: unsupportedJSON},
		{name: "impossible counts", data: countsJSON},
		{name: "inconsistent state", data: badStateJSON},
		{name: "oversize", data: make([]byte, massRecordMaxBytes+1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(f.massRecordPath(), tc.data, 0o600); err != nil {
				t.Fatal(err)
			}
			if got, err := f.readMassRecord(); err == nil || got != nil {
				t.Fatalf("read malformed record = %#v, %v; want error", got, err)
			}
		})
	}

	if err := os.Remove(f.massRecordPath()); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f.massRecordPath()+".target", valid, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(f.massRecordPath()+".target", f.massRecordPath()); err != nil {
		t.Fatal(err)
	}
	if got, err := f.readMassRecord(); err == nil || got != nil {
		t.Fatalf("read symlink = %#v, %v; want error", got, err)
	}
	if err := os.Remove(f.massRecordPath()); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(f.massRecordPath(), 0o700); err != nil {
		t.Fatal(err)
	}
	if got, err := f.readMassRecord(); err == nil || got != nil {
		t.Fatalf("read directory = %#v, %v; want error", got, err)
	}
}

func TestMassRecordWriteFailureAndUncertainRenameRetry(t *testing.T) {
	dir := t.TempDir()
	f := &Folder{statePath: filepath.Join(dir, "index.json")}
	oldRecord := testMassRecord(dir)
	if err := f.writeMassRecord(oldRecord); err != nil {
		t.Fatal(err)
	}
	newRecord := testMassRecord(dir)
	newRecord.Status.Reason = "A different candidate was durably evaluated."
	newRecord.CandidateDigest = sha256.Sum256([]byte("new candidate"))

	boom := errors.New("injected short write")
	shortPath := filepath.Join(dir, ".short-write-test")
	tmp, err := os.Create(shortPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.writeMassRecordData(shortPath, massRecordFailWriter{err: boom}, []byte("partial")); !errors.Is(err, boom) {
		t.Fatalf("injected record write error = %v, want %v", err, boom)
	}
	if err := tmp.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(shortPath); err != nil {
		t.Fatal(err)
	}
	got, err := f.readMassRecord()
	if err != nil || got == nil || got.CandidateDigest != oldRecord.CandidateDigest {
		t.Fatalf("pre-rename failure changed evidence: got %#v, %v", got, err)
	}

	dirSyncFailure := errors.New("injected parent sync failure")
	f.persistHooks.syncDir = func(*os.File) error { return dirSyncFailure }
	if err := f.writeMassRecord(newRecord); !errors.Is(err, dirSyncFailure) {
		t.Fatalf("post-rename sync error = %v, want %v", err, dirSyncFailure)
	}
	got, err = f.readMassRecord()
	if err != nil || got == nil || got.CandidateDigest != newRecord.CandidateDigest {
		t.Fatalf("post-rename evidence = %#v, %v; want new record", got, err)
	}

	// Reconcile the ambiguous result above, then retry with the observed record.
	f.persistHooks.syncDir = nil
	if err := f.writeMassRecord(got); err != nil {
		t.Fatalf("retry after reconciliation: %v", err)
	}
	got, err = f.readMassRecord()
	if err != nil || got == nil || got.CandidateDigest != newRecord.CandidateDigest {
		t.Fatalf("retried evidence = %#v, %v; want new record", got, err)
	}
}

type massRecordFailWriter struct{ err error }

func (w massRecordFailWriter) Write([]byte) (int, error) { return 0, w.err }

func testMassPeerID() string {
	return base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(make([]byte, 32))
}

var _ io.Writer = massRecordFailWriter{}
