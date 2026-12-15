package folder

import (
	"bytes"
	"crypto/sha256"
	"encoding/base32"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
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
	if err != nil || got == nil || got.CandidateDigest != oldRecord.CandidateDigest {
		t.Fatalf("post-rename rollback did not restore prior evidence: got %#v, %v", got, err)
	}

	// The error still requires a successful serialized retry before continuing.
	f.persistHooks.syncDir = nil
	if err := f.writeMassRecord(got); err != nil {
		t.Fatalf("retry after rollback: %v", err)
	}
	got, err = f.readMassRecord()
	if err != nil || got == nil || got.CandidateDigest != oldRecord.CandidateDigest {
		t.Fatalf("retried evidence = %#v, %v; want prior record", got, err)
	}
}

func TestMassDocumentRoundTripAndActiveOnlyPreservation(t *testing.T) {
	dir := t.TempDir()
	f := &Folder{statePath: filepath.Join(dir, "index.json")}
	input := testMassDocument(dir)
	want := cloneMassDocument(input)
	if err := f.writeMassDocument(input); err != nil {
		t.Fatal(err)
	}
	input.Fences[0] = testMassPeerIDIndex(9000)
	*input.MembershipEpoch = 999
	input.Active.Status.DeleteExamples[0] = "mutated-input.txt"
	// Document reads are defensive; mutating the input or returned references
	// must not mutate the returned or durable document.
	got, legacy, err := f.readMassDocument()
	if err != nil || legacy || !reflect.DeepEqual(got, want) {
		t.Fatalf("mutated writer input changed document = %#v, legacy=%v, err=%v", got, legacy, err)
	}
	got.Fences[0] = testMassPeerIDIndex(9001)
	*got.MembershipEpoch = 1000
	got.Active.Status.DeleteExamples[0] = "mutated-read.txt"
	got, legacy, err = f.readMassDocument()
	if err != nil || legacy || !reflect.DeepEqual(got, want) {
		t.Fatalf("mutated read changed document = %#v, legacy=%v, err=%v", got, legacy, err)
	}

	replacement := cloneMassRecord(want.Active)
	replacement.Status.Reason = "A replacement candidate."
	replacement.CandidateDigest = sha256.Sum256([]byte("replacement"))
	if err := f.writeMassRecord(replacement); err != nil {
		t.Fatal(err)
	}
	wantReplaced := cloneMassDocument(want)
	wantReplaced.Active = cloneMassRecord(replacement)
	replacement.Status.DeleteExamples[0] = "mutated-replacement.txt"
	got, legacy, err = f.readMassDocument()
	if err != nil || legacy || !reflect.DeepEqual(got, wantReplaced) || *got.MembershipEpoch != *want.MembershipEpoch {
		t.Fatalf("active-only replace changed document fields or epoch: %#v, legacy=%v, err=%v", got, legacy, err)
	}

	if err := f.writeMassRecord(nil); err != nil {
		t.Fatal(err)
	}
	reopened := &Folder{statePath: f.statePath}
	got, legacy, err = reopened.readMassDocument()
	wantCleared := cloneMassDocument(wantReplaced)
	wantCleared.Active = nil
	wantCleared.MembershipEpoch = nil
	if err != nil || legacy || !reflect.DeepEqual(got, wantCleared) {
		t.Fatalf("active-only clear = %#v, legacy=%v, err=%v; want %#v", got, legacy, err, wantCleared)
	}

	wantCleared.Fences = []string{}
	wantCleared.RemovalIntent = ""
	if err := reopened.writeMassDocument(wantCleared); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(f.massRecordPath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("empty document was not removed: %v", err)
	}
}

func TestMassDocumentV1MigrationPreservesProtection(t *testing.T) {
	tests := []struct {
		name         string
		record       *massRecord
		wantState    string
		wantSource   string
		wantDecision string
		wantEpoch    uint64
	}{
		{
			name:         "applying becomes interrupted",
			record:       testLegacyInboundRecord(t.TempDir(), "applying", "peer", "approve"),
			wantState:    "interrupted_apply",
			wantSource:   "interrupted_apply",
			wantDecision: "approve",
			wantEpoch:    17,
		},
		{
			name:         "waiting history becomes interrupted",
			record:       testLegacyInboundRecord(t.TempDir(), "waiting_for_history", "peer", "approve"),
			wantState:    "interrupted_apply",
			wantSource:   "interrupted_apply",
			wantDecision: "approve",
			wantEpoch:    17,
		},
		{
			name:         "interrupted source survives stale state",
			record:       testLegacyInboundRecord(t.TempDir(), "stale", "interrupted_apply", ""),
			wantState:    "interrupted_apply",
			wantSource:   "interrupted_apply",
			wantDecision: "approve",
			wantEpoch:    17,
		},
		{
			name:         "decline remains exact protection",
			record:       testLegacyInboundRecord(t.TempDir(), "declined", "peer", "decline"),
			wantState:    "declined",
			wantSource:   "peer",
			wantDecision: "decline",
			wantEpoch:    17,
		},
		{
			name:         "interrupted decline remains declined",
			record:       testLegacyInboundRecord(t.TempDir(), "declined", "interrupted_apply", "decline"),
			wantState:    "declined",
			wantSource:   "interrupted_apply",
			wantDecision: "decline",
			wantEpoch:    17,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			record := cloneMassRecord(tc.record)
			record.Binding.Path = filepath.Join(dir, "root")
			legacyBytes, err := json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, "index.json")
			f := &Folder{statePath: path}
			if err := os.WriteFile(f.massRecordPath(), legacyBytes, 0o600); err != nil {
				t.Fatal(err)
			}
			legacyDoc, legacy, err := f.readMassDocument()
			if err != nil || !legacy || legacyDoc.Active == nil {
				t.Fatalf("read legacy document = %#v, legacy=%v, err=%v", legacyDoc, legacy, err)
			}
			onDisk, err := os.ReadFile(f.massRecordPath())
			if err != nil || !reflect.DeepEqual(onDisk, legacyBytes) {
				t.Fatalf("legacy read rewrote file: err=%v", err)
			}
			migrated, err := migrateMassDocumentV1(legacyDoc, tc.wantEpoch)
			if err != nil {
				t.Fatal(err)
			}
			if err := f.writeMassDocument(migrated); err != nil {
				t.Fatal(err)
			}
			reopened := &Folder{statePath: path}
			got, wasLegacy, err := reopened.readMassDocument()
			if err != nil || wasLegacy || got.Active == nil {
				t.Fatalf("read migrated document = %#v, legacy=%v, err=%v", got, wasLegacy, err)
			}
			active := got.Active
			if active.Status.State != tc.wantState || active.Source != tc.wantSource ||
				active.Decision != tc.wantDecision || active.RequestID != "" || active.Status.Token != "" ||
				got.MembershipEpoch == nil || *got.MembershipEpoch != tc.wantEpoch {
				t.Fatalf("migrated protection = %#v, epoch=%v", active, got.MembershipEpoch)
			}
			if active.CandidateDigest != record.CandidateDigest || active.SelectedDigest != record.SelectedDigest {
				t.Fatal("migration changed active evidence digests")
			}
		})
	}

	dir := t.TempDir()
	record := testLegacyInboundRecord(dir, "awaiting_decision", "peer", "")
	f := &Folder{statePath: filepath.Join(dir, "index.json")}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(f.massRecordPath(), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	active, err := f.readMassRecord()
	if err != nil || active == nil || active.Status.State != "stale" || active.Status.Token != "" {
		t.Fatalf("legacy active-only read retained an actionable token: %#v, %v", active, err)
	}
}

func TestMassDocumentStrictCapacityAndPreservation(t *testing.T) {
	dir := t.TempDir()
	f := &Folder{statePath: filepath.Join(dir, "index.json")}
	baseline := testMassDocument(dir)
	if err := f.writeMassDocument(baseline); err != nil {
		t.Fatal(err)
	}
	valid, err := json.Marshal(baseline)
	if err != nil {
		t.Fatal(err)
	}
	duplicate := bytes.Replace(valid, []byte(`"schema":2`), []byte(`"schema":2,"schema":2`), 1)
	alias := bytes.Replace(valid, []byte(`"schema":2`), []byte(`"Schema":2`), 1)
	nestedAlias := bytes.Replace(valid, []byte(`"direction":"outbound"`), []byte(`"Direction":"outbound"`), 1)
	duplicateNested := bytes.Replace(valid, []byte(`"direction":"outbound"`), []byte(`"direction":"outbound","direction":"outbound"`), 1)
	trailing := append(append([]byte(nil), valid...), []byte(` {}`)...)
	unknown := bytes.Replace(valid, []byte(`"fences":`), []byte(`"unknown":true,"fences":`), 1)
	badFenceDoc := cloneMassDocument(baseline)
	badFenceDoc.Fences[0] = "a" + badFenceDoc.Fences[0][1:]
	badFence, err := json.Marshal(badFenceDoc)
	if err != nil {
		t.Fatal(err)
	}
	nullEpoch := bytes.Replace(valid, []byte(`"membership_epoch":42`), []byte(`"membership_epoch":null`), 1)
	cases := []struct {
		name string
		data []byte
	}{
		{name: "duplicate top-level key", data: duplicate},
		{name: "case alias", data: alias},
		{name: "nested case alias", data: nestedAlias},
		{name: "duplicate nested key", data: duplicateNested},
		{name: "trailing JSON", data: trailing},
		{name: "unknown key", data: unknown},
		{name: "noncanonical fence ID", data: badFence},
		{name: "null active epoch", data: nullEpoch},
		{name: "missing active epoch", data: bytes.Replace(valid, []byte(`,"membership_epoch":42`), nil, 1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := decodeMassDocument(tc.data); err == nil {
				t.Fatal("malformed document decoded")
			}
		})
	}

	ids := testMassPeerIDList(massDocumentMaxFences + 1)
	atLimit := &massDocument{Schema: massDocumentSchema, Fences: append([]string{}, ids[:massDocumentMaxFences]...)}
	limitDir := t.TempDir()
	limitFolder := &Folder{statePath: filepath.Join(limitDir, "index.json")}
	if err := limitFolder.writeMassDocument(atLimit); err != nil {
		t.Fatalf("write at fence limit: %v", err)
	}
	got, legacy, err := limitFolder.readMassDocument()
	if err != nil || legacy || len(got.Fences) != massDocumentMaxFences {
		t.Fatalf("read at fence limit = %d, legacy=%v, err=%v", len(got.Fences), legacy, err)
	}

	before := cloneMassDocument(baseline)
	beforeBytes, err := os.ReadFile(f.massRecordPath())
	if err != nil {
		t.Fatal(err)
	}
	overLimit := &massDocument{Schema: massDocumentSchema, Fences: append([]string{}, ids...)}
	if err := f.writeMassDocument(overLimit); !errors.Is(err, ErrMassDocumentCapacity) {
		t.Fatalf("4097-fence write error = %v, want capacity error", err)
	}
	got, legacy, err = f.readMassDocument()
	if err != nil || legacy || !reflect.DeepEqual(got, before) {
		t.Fatalf("capacity rejection changed evidence: got=%#v legacy=%v err=%v", got, legacy, err)
	}
	afterBytes, err := os.ReadFile(f.massRecordPath())
	if err != nil || !bytes.Equal(afterBytes, beforeBytes) {
		t.Fatalf("capacity rejection changed persisted bytes: err=%v", err)
	}

	target := cloneMassDocument(baseline)
	target.Active.Status.DeleteExamples = []string{strings.Repeat("a", massRecordMaxBytes)}
	if err := f.writeMassDocument(target); !errors.Is(err, ErrMassDocumentCapacity) {
		t.Fatalf("oversized encoded write error = %v, want capacity error", err)
	}
	got, legacy, err = f.readMassDocument()
	if err != nil || legacy || !reflect.DeepEqual(got, before) {
		t.Fatalf("byte-capacity rejection changed evidence: got=%#v legacy=%v err=%v", got, legacy, err)
	}
	afterBytes, err = os.ReadFile(f.massRecordPath())
	if err != nil || !bytes.Equal(afterBytes, beforeBytes) {
		t.Fatalf("byte-capacity rejection changed persisted bytes: err=%v", err)
	}

	oversizedFolder := &Folder{statePath: filepath.Join(t.TempDir(), "index.json")}
	if err := os.WriteFile(oversizedFolder.massRecordPath(), make([]byte, massRecordMaxBytes+1), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := oversizedFolder.readMassDocument(); !errors.Is(err, ErrMassDocumentCapacity) {
		t.Fatalf("oversized read error = %v, want capacity error", err)
	}
}

func TestMassDocumentFaultRecoveryPreservesEvidence(t *testing.T) {
	dir := t.TempDir()
	f := &Folder{statePath: filepath.Join(dir, "index.json")}
	oldDoc := testMassDocument(dir)
	if err := f.writeMassDocument(oldDoc); err != nil {
		t.Fatal(err)
	}
	oldBytes, err := os.ReadFile(f.massRecordPath())
	if err != nil {
		t.Fatal(err)
	}
	nextDoc := cloneMassDocument(oldDoc)
	nextDoc.Active.CandidateDigest = sha256.Sum256([]byte("next candidate"))
	preRenameErr := errors.New("injected temp sync failure")
	f.persistHooks.syncFile = func(*os.File) error { return preRenameErr }
	if err := f.writeMassDocument(nextDoc); !errors.Is(err, preRenameErr) {
		t.Fatalf("pre-rename write error = %v, want %v", err, preRenameErr)
	}
	reopened := &Folder{statePath: f.statePath}
	got, legacy, err := reopened.readMassDocument()
	if err != nil || legacy || !reflect.DeepEqual(got, oldDoc) {
		t.Fatalf("pre-rename restart evidence = %#v, legacy=%v, err=%v", got, legacy, err)
	}
	gotBytes, err := os.ReadFile(f.massRecordPath())
	if err != nil || !bytes.Equal(gotBytes, oldBytes) {
		t.Fatalf("pre-rename failure changed persisted bytes: err=%v", err)
	}

	f.persistHooks.syncFile = nil
	postRenameErr := errors.New("injected directory sync failure")
	postRenameSyncs := 0
	f.persistHooks.syncDir = func(d *os.File) error {
		postRenameSyncs++
		if postRenameSyncs == 1 {
			return postRenameErr
		}
		return syncDir(d)
	}
	if err := f.writeMassDocument(nextDoc); !errors.Is(err, postRenameErr) {
		t.Fatalf("post-rename write error = %v, want %v", err, postRenameErr)
	}
	if postRenameSyncs != 2 {
		t.Fatalf("post-rename sync attempts = %d, want initial write plus rollback", postRenameSyncs)
	}
	reopened = &Folder{statePath: f.statePath}
	got, legacy, err = reopened.readMassDocument()
	if err != nil || legacy || !reflect.DeepEqual(got, oldDoc) {
		t.Fatalf("post-rename restart did not restore prior evidence: %#v, legacy=%v, err=%v", got, legacy, err)
	}
	gotBytes, err = os.ReadFile(f.massRecordPath())
	if err != nil || !bytes.Equal(gotBytes, oldBytes) {
		t.Fatalf("post-rename rollback changed persisted bytes: err=%v", err)
	}

	for _, withFences := range []bool{false, true} {
		name := "without dormant fences"
		if withFences {
			name = "with dormant fences"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			prior := testMassDocument(dir)
			if !withFences {
				prior.Fences = []string{}
				prior.RemovalIntent = ""
			}
			folder := newMassGateTestFolder(t, dir)
			t.Cleanup(func() { _ = folder.Close() })
			epoch := folder.store.state.Control.PeerSetEpoch
			prior.MembershipEpoch = &epoch
			prior.Active.StoreID = folder.store.state.StoreID
			prior.Active.Binding = folder.binding
			prior.Active.ConfirmedGeneration = folder.confirmedGeneration
			prior.Active.BaselineGeneration = folder.durableGeneration
			folder.mu.Lock()
			folder.massRecord = cloneMassRecord(prior.Active)
			folder.massDoc = cloneMassDocument(prior)
			folder.mu.Unlock()
			if err := folder.writeMassDocument(prior); err != nil {
				t.Fatal(err)
			}
			dirSyncs := 0
			folder.persistHooks.syncDir = func(d *os.File) error {
				dirSyncs++
				if dirSyncs == 1 {
					return postRenameErr
				}
				return syncDir(d)
			}

			folder.scanMu.Lock()
			folder.saveMu.Lock()
			err := folder.persistMassRecordLocked(nil)
			folder.saveMu.Unlock()
			folder.scanMu.Unlock()
			requireMassChangeCode(t, err, MassChangeCodePersistence)
			if dirSyncs != 2 {
				t.Fatalf("directory sync attempts = %d, want failed publication and durable rollback", dirSyncs)
			}
			folder.mu.Lock()
			faulted := folder.massFault
			folder.mu.Unlock()
			if !faulted {
				t.Fatal("ambiguous clear did not retain the persistence fault latch")
			}

			reopened := &Folder{statePath: folder.statePath}
			got, legacy, err := reopened.readMassDocument()
			if err != nil || legacy || !reflect.DeepEqual(got, prior) {
				t.Fatalf("transaction rollback = %#v, legacy=%v, err=%v; want %#v", got, legacy, err, prior)
			}

			folder.scanMu.Lock()
			folder.saveMu.Lock()
			_, err = folder.ensureMassReadyLocked()
			folder.saveMu.Unlock()
			folder.scanMu.Unlock()
			requireMassChangeCode(t, err, MassChangeCodePersistence)
			folder.scanMu.Lock()
			folder.saveMu.Lock()
			reconciled, err := folder.ensureMassReadyLocked()
			folder.saveMu.Unlock()
			folder.scanMu.Unlock()
			if err != nil || !massRecordsEqual(reconciled, prior.Active) {
				t.Fatalf("post-ambiguity reconciliation = %#v, %v", reconciled, err)
			}
		})
	}
}

func TestMassDocumentReadsActualBytesAfterRestoredMtime(t *testing.T) {
	for _, corrupt := range []bool{false, true} {
		name := "valid same-size edit"
		if corrupt {
			name = "corrupt same-size edit"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			f := &Folder{
				statePath:   filepath.Join(dir, "index.json"),
				massEnabled: true,
				massWake:    make(chan struct{}, 1),
			}
			prior := testMassDocument(dir)
			f.massRecord = cloneMassRecord(prior.Active)
			if err := f.writeMassDocument(prior); err != nil {
				t.Fatal(err)
			}
			if _, _, err := f.readMassDocument(); err != nil {
				t.Fatalf("warm read: %v", err)
			}
			oldInfo, err := os.Stat(f.massRecordPath())
			if err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(f.massRecordPath())
			if err != nil {
				t.Fatal(err)
			}
			after := append([]byte(nil), before...)
			if corrupt {
				after[0] = '!'
			} else {
				after = bytes.Replace(after, []byte("This candidate"), []byte("That candidate"), 1)
				if bytes.Equal(after, before) || len(after) != len(before) {
					t.Fatal("could not construct a valid same-size edit")
				}
			}
			rewriteMassDocumentInPlace(t, f.massRecordPath(), after, oldInfo.ModTime())
			freshInfo, err := os.Stat(f.massRecordPath())
			if err != nil || !os.SameFile(oldInfo, freshInfo) || oldInfo.Size() != freshInfo.Size() ||
				!oldInfo.ModTime().Equal(freshInfo.ModTime()) {
				t.Fatalf("test edit did not preserve file identity, size, and mtime: %v", err)
			}

			got, legacy, readErr := f.readMassDocument()
			if corrupt {
				if readErr == nil || got != nil {
					t.Fatalf("corrupt bytes read as %#v, legacy=%v, err=%v", got, legacy, readErr)
				}
			} else if readErr != nil || legacy || got.Active.Status.Reason != "That candidate exceeds the threshold." {
				t.Fatalf("same-size edit was not read: %#v, legacy=%v, err=%v", got, legacy, readErr)
			}

			assertDecisionRejectsDiskState := func(candidate *Folder) {
				candidate.scanMu.Lock()
				candidate.saveMu.Lock()
				_, err := candidate.ensureMassReadyLocked()
				candidate.saveMu.Unlock()
				candidate.scanMu.Unlock()
				requireMassChangeCode(t, err, MassChangeCodePersistence)
			}
			assertDecisionRejectsDiskState(f)
			fresh := &Folder{
				statePath:   filepath.Join(dir, "index.json"),
				massEnabled: true,
				massRecord:  cloneMassRecord(prior.Active),
			}
			if corrupt {
				if _, _, err := fresh.readMassDocument(); err == nil {
					t.Fatal("fresh folder accepted corrupt same-size bytes")
				}
				if err := fresh.writeMassRecord(nil); err == nil {
					t.Fatal("write replaced corrupt evidence")
				}
				persisted, err := os.ReadFile(fresh.massRecordPath())
				if err != nil || !bytes.Equal(persisted, after) {
					t.Fatalf("corrupt evidence changed after rejected write: %v", err)
				}
			} else {
				loaded, legacy, err := fresh.readMassDocument()
				if err != nil || legacy || loaded.Active.Status.Reason != "That candidate exceeds the threshold." {
					t.Fatalf("fresh folder missed same-size edit: %#v, legacy=%v, err=%v", loaded, legacy, err)
				}
			}
			assertDecisionRejectsDiskState(fresh)
		})
	}
}

func rewriteMassDocumentInPlace(t *testing.T, path string, data []byte, mtime time.Time) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	n, err := file.WriteAt(data, 0)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, mtime, mtime); err != nil {
		t.Fatal(err)
	}
}

func testMassDocument(dir string) *massDocument {
	ids := testMassPeerIDList(3)
	epoch := uint64(42)
	return &massDocument{
		Schema:          massDocumentSchema,
		Active:          testMassRecord(dir),
		MembershipEpoch: &epoch,
		RemovalIntent:   ids[2],
		Fences:          append([]string{}, ids[:2]...),
	}
}

func testLegacyInboundRecord(dir, state, source, decision string) *massRecord {
	record := testMassRecord(dir)
	record.Status.Direction = "inbound"
	record.Status.PeerID = testMassPeerID()
	record.Status.PeerName = "peer"
	record.Status.Token = ""
	record.Source = "peer"
	record.RemoteEpoch = "0123456789abcdef0123456789abcdef"
	record.RemoteCursor = 3
	record.RequestID = ""
	record.Decision = ""
	record.Result = ""
	record.Status.State = state
	switch state {
	case "awaiting_decision":
		record.Status.Token = base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	case "approval_requested", "applying", "waiting_for_history":
		record.RequestID = "request-1"
		record.Decision = decision
	case "declined":
		record.RequestID = "request-1"
		record.Decision = decision
	case "interrupted_apply":
		record.Source = "interrupted_apply"
		record.Decision = "approve"
	}
	if source == "interrupted_apply" {
		record.Source = source
	}
	if decision != "" {
		record.Decision = decision
	}
	if state == "stale" {
		record.Status.Token = ""
		record.RequestID = "request-1"
	}
	return record
}

func testMassPeerIDList(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		var raw [32]byte
		binary.BigEndian.PutUint32(raw[28:], uint32(i))
		ids[i] = base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(raw[:])
	}
	sort.Strings(ids)
	return ids
}

func testMassPeerIDIndex(n int) string {
	var raw [32]byte
	binary.BigEndian.PutUint32(raw[28:], uint32(n))
	return base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(raw[:])
}

type massRecordFailWriter struct{ err error }

func (w massRecordFailWriter) Write([]byte) (int, error) { return 0, w.err }

func testMassPeerID() string {
	return base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(make([]byte, 32))
}

var _ io.Writer = massRecordFailWriter{}
