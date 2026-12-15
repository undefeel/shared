package folder

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

type historyAPIFixture struct {
	folder    *Folder
	dir       *os.File
	root      string
	statePath string
}

func newHistoryAPIFixture(t *testing.T) *historyAPIFixture {
	t.Helper()
	base := t.TempDir()
	root := filepath.Join(base, "root")
	statePath := filepath.Join(base, "index.json")
	if err := os.Mkdir(root, 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := Open(root, statePath, "history-test", log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	fx := &historyAPIFixture{folder: f, root: root, statePath: statePath}
	t.Cleanup(func() {
		if fx.dir != nil {
			_ = fx.dir.Close()
		}
		if fx.folder != nil {
			_ = fx.folder.Close()
		}
	})
	f.scanMu.Lock()
	f.saveMu.Lock()
	dir, err := f.openHistoryDir(true)
	f.saveMu.Unlock()
	f.scanMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	fx.dir = dir
	return fx
}

func (fx *historyAPIFixture) reopen(t *testing.T) {
	t.Helper()
	if fx.dir != nil {
		_ = fx.dir.Close()
		fx.dir = nil
	}
	if err := fx.folder.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := Open(fx.root, fx.statePath, "history-test", log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	fx.folder = f
	dir, err := f.openHistoryDir(false)
	if err != nil {
		t.Fatal(err)
	}
	fx.dir = dir
}

func (fx historyAPIFixture) add(t *testing.T, id historyID, name, before, carrier string, snapshot bool, exec bool, state string, createdAt int64) (historyManifest, string, string) {
	t.Helper()
	root := fx.folder.Root
	historyPath := filepath.Join(root, historyDir)
	mode := os.FileMode(0o640)
	if exec {
		mode |= 0o100
	}
	carrierPath := filepath.Join(historyPath, id.carrierLeaf())
	carrierID := writeHistoryAPIObject(t, carrierPath, carrier, mode)
	beforeSum := sha256.Sum256([]byte(before))
	info, err := os.Stat(carrierPath)
	if err != nil {
		t.Fatal(err)
	}
	m := historyManifest{
		Schema: historyManifestSchema, ID: id, StoreID: fx.folder.store.state.StoreID,
		TxID: [16]byte{1, id[0]}, Ordinal: int(id[0]), Binding: fx.folder.binding,
		ConfirmedGeneration: fx.folder.ConfirmedGeneration(),
		Before: FileInfo{Name: name, Disk: name, Size: int64(len(before)), ModTime: info.ModTime().UnixNano(), Exec: exec,
			Hash: hex.EncodeToString(beforeSum[:]), Version: Vector{"peer": 1}},
		Event: "replaced", CreatedAt: createdAt, Carrier: carrierID, State: state,
	}
	snapshotPath := ""
	if snapshot {
		snapshotPath = filepath.Join(historyPath, id.snapshotLeaf())
		m.Snapshot = writeHistoryAPIObject(t, snapshotPath, before, 0o600)
	}
	writeHistoryAPIManifest(t, historyPath, m)
	return m, carrierPath, snapshotPath
}

func writeHistoryAPIObject(t *testing.T, path, body string, mode os.FileMode) captureIdentity {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	var st unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &st); err != nil {
		t.Fatal(err)
	}
	return captureIdentity{Device: uint64(st.Dev), Inode: uint64(st.Ino)}
}

func writeHistoryAPIManifest(t *testing.T, dir string, m historyManifest) {
	t.Helper()
	data, err := json.Marshal(historyManifestToJSON(m))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, m.ID.manifestLeaf()), data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func requireHistoryError(t *testing.T, err error, code HistoryErrorCode) {
	t.Helper()
	var historyErr *HistoryOperationError
	if !errors.As(err, &historyErr) || historyErr.Code != code {
		t.Fatalf("error = %v, want history code %q", err, code)
	}
}

func TestHistoryListPaginationAndGeneration(t *testing.T) {
	fx := newHistoryAPIFixture(t)
	created := int64(1_750_000_123_987_000_000)
	fx.add(t, historyID{1}, "docs/a.txt", "base-a", "edit-a", true, false, "retained", created)
	fx.add(t, historyID{2}, "docs/b.txt", "base-b", "base-b", true, true, "retained", created)
	fx.add(t, historyID{3}, "docs/a.txt", "old-a", "old-a", true, false, "protected-conflict", created-1_000_000_000)
	fx.add(t, historyID{4}, "docs/ab.txt", "base-ab", "base-ab", false, false, "retained", created-2_000_000_000)

	first, err := fx.folder.ListHistory(context.Background(), 0, "", "", 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Entries) != 2 || first.Entries[0].ID != (historyID{1}).String() || first.Entries[1].ID != (historyID{2}).String() || first.NextCursor == "" {
		t.Fatalf("first page = %#v", first)
	}
	if first.Entries[0].CreatedAt != time.Unix(0, created).UTC().Truncate(time.Second).Format(time.RFC3339) || !first.Entries[0].Changed || !first.Entries[0].Protected || first.Entries[0].Size != int64(len("edit-a")) {
		t.Fatalf("history entry contract = %#v", first.Entries[0])
	}
	encoded, err := json.Marshal(first)
	if err != nil {
		t.Fatal(err)
	}
	var jsonPage map[string]any
	if err := json.Unmarshal(encoded, &jsonPage); err != nil {
		t.Fatal(err)
	}
	entry := jsonPage["entries"].([]any)[0].(map[string]any)
	for _, key := range []string{"id", "name", "event", "created_at", "size", "protected", "has_snapshot", "changed"} {
		if _, ok := entry[key]; !ok {
			t.Errorf("JSON history entry omitted %q: %s", key, encoded)
		}
	}
	if len(encoded) > maxHistoryPageBytes {
		t.Fatalf("encoded page has %d bytes", len(encoded))
	}
	var typed *HistoryOperationError
	if !errors.As(historyErrorf(HistoryInvalid, "bad request"), &typed) || typed.Code != HistoryInvalid {
		t.Fatal("history errors are not typed")
	}
	errorJSON, err := json.Marshal(typed)
	if err != nil {
		t.Fatal(err)
	}
	var envelope map[string]any
	if err := json.Unmarshal(errorJSON, &envelope); err != nil {
		t.Fatal(err)
	}
	if envelope["code"] != string(HistoryInvalid) || envelope["message"] != "bad request" || len(envelope) != 2 {
		t.Fatalf("history error envelope = %s", errorJSON)
	}

	second, err := fx.folder.ListHistory(context.Background(), 0, "", first.NextCursor, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(second.Entries) != 2 || second.Entries[0].ID != (historyID{3}).String() || second.Entries[1].ID != (historyID{4}).String() || second.NextCursor != "" {
		t.Fatalf("second page = %#v", second)
	}
	filtered, err := fx.folder.ListHistory(context.Background(), 0, "docs/a.txt", "", 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(filtered.Entries) != 2 || filtered.Entries[0].ID != (historyID{1}).String() || filtered.Entries[1].ID != (historyID{3}).String() {
		t.Fatalf("exact path filter included a prefix or wrong order: %#v", filtered.Entries)
	}
	if _, err := fx.folder.ListHistory(context.Background(), 0, "docs/a.txt/../ab.txt", "", 50); err == nil {
		t.Fatal("accepted a noncanonical filter path")
	}
	if _, err := fx.folder.ListHistory(context.Background(), 0, "docs/a.txt", first.NextCursor, 2); err == nil {
		t.Fatal("accepted a cursor bound to another path filter")
	}
	if _, err := fx.folder.ListHistory(context.Background(), 0, "", first.NextCursor+"!", 2); err == nil {
		t.Fatal("malformed cursor restarted listing")
	}
	if _, err := fx.folder.ListHistory(context.Background(), 0, "", "", maxHistoryPageLimit+1); err == nil {
		t.Fatal("accepted a page limit above the upper bound")
	}

	fx.folder.scanMu.Lock()
	blockErr := fx.folder.blockRoot("test_confirmation", "history API generation test")
	fx.folder.scanMu.Unlock()
	var blocked *RootError
	if !errors.As(blockErr, &blocked) {
		t.Fatalf("confirmation setup error = %v", blockErr)
	}
	if err := fx.folder.Confirm(blocked.Token, "rebind", fx.folder.Root); err != nil {
		t.Fatal(err)
	}
	currentGeneration := fx.folder.ConfirmedGeneration()
	if currentGeneration == 0 {
		t.Fatal("confirmation did not advance generation")
	}
	_, err = fx.folder.RestoreHistory(context.Background(), currentGeneration, (historyID{1}).String(), "original")
	requireHistoryError(t, err, HistoryStale)
	_, err = fx.folder.ListHistory(context.Background(), 0, "", first.NextCursor, 2)
	requireHistoryError(t, err, HistoryStale)
	_, err = fx.folder.ListHistory(context.Background(), currentGeneration, "", first.NextCursor, 2)
	requireHistoryError(t, err, HistoryInvalid)

	large := newHistoryAPIFixture(t)
	longName := strings.Join([]string{
		strings.Repeat("a", 240), strings.Repeat("b", 240), strings.Repeat("c", 240),
		strings.Repeat("d", 240), strings.Repeat("e", 240), strings.Repeat("f", 240),
		strings.Repeat("g", 240), strings.Repeat("h", 240), strings.Repeat("i", 240),
		strings.Repeat("j", 240), strings.Repeat("k", 240), strings.Repeat("l", 240),
	}, "/")
	for i := range maxHistoryPageLimit {
		id := historyID{byte(i + 1), byte(i >> 8)}
		large.add(t, id, longName, "x", "x", false, false, "retained", created+int64(i))
	}
	bounded, err := large.folder.ListHistory(context.Background(), 0, "", "", maxHistoryPageLimit)
	if err != nil {
		t.Fatal(err)
	}
	boundedJSON, err := json.Marshal(bounded)
	if err != nil {
		t.Fatal(err)
	}
	if len(boundedJSON) > maxHistoryPageBytes || len(bounded.Entries) >= maxHistoryPageLimit || bounded.NextCursor == "" {
		t.Fatalf("byte-bounded page = %d bytes, %d entries, cursor %q", len(boundedJSON), len(bounded.Entries), bounded.NextCursor)
	}
}

func TestHistoryRestoreVariantsAndSafety(t *testing.T) {
	fx := newHistoryAPIFixture(t)
	id := historyID{11}
	manifest, carrierPath, snapshotPath := fx.add(t, id, "docs/file.txt", "old bytes", "old bytes", true, true, "retained", time.Now().UnixNano())
	carrier, err := os.OpenFile(carrierPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := carrier.WriteAt([]byte("new bytes"), 0); err != nil {
		t.Fatal(err)
	}
	originalName, err := fx.folder.RestoreHistory(context.Background(), 0, id.String(), "original")
	if err != nil {
		t.Fatal(err)
	}
	snapshotName, err := fx.folder.RestoreHistory(context.Background(), 0, id.String(), "snapshot")
	if err != nil {
		t.Fatal(err)
	}
	originalPath := filepath.Join(fx.folder.Root, filepath.FromSlash(originalName))
	snapshotRestoredPath := filepath.Join(fx.folder.Root, filepath.FromSlash(snapshotName))
	if got, err := os.ReadFile(originalPath); err != nil || string(got) != "new bytes" {
		t.Fatalf("original restore = %q, err=%v", got, err)
	}
	if got, err := os.ReadFile(snapshotRestoredPath); err != nil || string(got) != "old bytes" {
		t.Fatalf("snapshot restore = %q, err=%v", got, err)
	}
	for _, restored := range []string{originalPath, snapshotRestoredPath} {
		info, err := os.Stat(restored)
		if err != nil || info.Mode().Perm()&0o100 == 0 {
			t.Fatalf("restored Exec mode for %s = %v, err=%v", restored, info, err)
		}
	}
	carrierInfo, _ := os.Stat(carrierPath)
	originalInfo, _ := os.Stat(originalPath)
	snapshotInfo, _ := os.Stat(snapshotPath)
	restoredSnapshotInfo, _ := os.Stat(snapshotRestoredPath)
	if os.SameFile(carrierInfo, originalInfo) || os.SameFile(snapshotInfo, restoredSnapshotInfo) || os.SameFile(originalInfo, restoredSnapshotInfo) {
		t.Fatal("restore reused a history inode")
	}
	if err := fx.folder.Scan(); err != nil {
		t.Fatal(err)
	}
	indexed := make(map[string]FileInfo)
	for _, file := range mustSnapshotFiles(t, fx.folder) {
		indexed[file.Name] = file
	}
	for name, body := range map[string]string{originalName: "new bytes", snapshotName: "old bytes"} {
		fi, ok := indexed[name]
		if !ok || fi.Hash != historyAPIHash(body) || !fi.Exec {
			t.Fatalf("restored file %q did not become normal scan content: %#v (present %v)", name, fi, ok)
		}
	}
	remaining, err := fx.folder.ListHistory(context.Background(), 0, "docs/file.txt", "", 10)
	if err != nil || len(remaining.Entries) != 1 || remaining.Entries[0].ID != manifest.ID.String() {
		t.Fatalf("restore consumed history: page=%#v err=%v", remaining, err)
	}
	_ = carrier.Close()

	// The naming allocator skips both an exact target and a case-folded collision.
	collisionID := historyID{12}
	fx.add(t, collisionID, "docs/name.txt", "content", "content", false, false, "retained", time.Now().UnixNano())
	leaf := "name-restored-" + collisionID.String()[:12] + ".txt"
	exactCollision := filepath.Join(fx.folder.Root, "docs", leaf)
	caseCollision := filepath.Join(fx.folder.Root, "docs", strings.ToUpper("name-restored-"+collisionID.String()[:12]+"-2.txt"))
	if err := os.MkdirAll(filepath.Dir(exactCollision), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(exactCollision, []byte("keep exact"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(caseCollision, []byte("keep case"), 0o600); err != nil {
		t.Fatal(err)
	}
	collisionName, err := fx.folder.RestoreHistory(context.Background(), 0, collisionID.String(), "original")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(collisionName, "name-restored-"+collisionID.String()[:12]+"-3.txt") {
		t.Fatalf("collision-safe name = %q", collisionName)
	}
	if got, _ := os.ReadFile(exactCollision); string(got) != "keep exact" {
		t.Fatalf("exact collision was overwritten: %q", got)
	}
	if got, _ := os.ReadFile(caseCollision); string(got) != "keep case" {
		t.Fatalf("case-fold collision was overwritten: %q", got)
	}

	// Missing nested parents are created, while symlink parents are rejected.
	missingID := historyID{13}
	fx.add(t, missingID, "missing/deep/file.txt", "nested", "nested", false, false, "retained", time.Now().UnixNano())
	missingName, err := fx.folder.RestoreHistory(context.Background(), 0, missingID.String(), "original")
	if err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(fx.folder.Root, filepath.FromSlash(missingName))); err != nil || string(got) != "nested" {
		t.Fatalf("missing-parent restore = %q, err=%v", got, err)
	}
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "sentinel"), []byte("untouched"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(fx.folder.Root, "linked")); err != nil {
		t.Fatal(err)
	}
	linkID := historyID{14}
	fx.add(t, linkID, "linked/file.txt", "safe", "safe", false, false, "retained", time.Now().UnixNano())
	_, err = fx.folder.RestoreHistory(context.Background(), 0, linkID.String(), "original")
	requireHistoryError(t, err, HistoryUnavailable)
	if got, readErr := os.ReadFile(filepath.Join(outside, "sentinel")); readErr != nil || string(got) != "untouched" {
		t.Fatalf("symlink target changed: %q err=%v", got, readErr)
	}
	if entries, readErr := os.ReadDir(outside); readErr != nil || len(entries) != 1 {
		t.Fatalf("restore escaped through symlink: entries=%v err=%v", entries, readErr)
	}

	// Missing and forged snapshots/carriers are never used as fallbacks.
	noSnapshotID := historyID{15}
	fx.add(t, noSnapshotID, "none.txt", "body", "body", false, false, "retained", time.Now().UnixNano())
	_, err = fx.folder.RestoreHistory(context.Background(), 0, noSnapshotID.String(), "snapshot")
	requireHistoryError(t, err, HistoryUnavailable)
	forgedID := historyID{16}
	forgedManifest, _, forgedSnapshot := fx.add(t, forgedID, "forged.txt", "trusted", "trusted", true, false, "retained", time.Now().UnixNano())
	if err := os.Remove(forgedSnapshot); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(forgedSnapshot, []byte("forged!"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = fx.folder.RestoreHistory(context.Background(), 0, forgedID.String(), "snapshot")
	requireHistoryError(t, err, HistoryUnavailable)
	forgedCarrierID := historyID{17}
	_, forgedCarrier, _ := fx.add(t, forgedCarrierID, "forged-carrier.txt", "trusted", "trusted", false, false, "retained", time.Now().UnixNano())
	if err := os.Remove(forgedCarrier); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(forgedCarrier, []byte("trusted"), 0o640); err != nil {
		t.Fatal(err)
	}
	_, err = fx.folder.RestoreHistory(context.Background(), 0, forgedCarrierID.String(), "original")
	requireHistoryError(t, err, HistoryUnavailable)
	_ = forgedManifest
}

func TestHistoryRestoreInterruptionAndStability(t *testing.T) {
	t.Run("pre-publish failure cleans only stage", func(t *testing.T) {
		fx := newHistoryAPIFixture(t)
		id := historyID{21}
		_, carrierPath, _ := fx.add(t, id, "docs/file.txt", "source", "source", true, false, "retained", time.Now().UnixNano())
		fx.folder.persistHooks.probe.Fault = func(kind, phase string, _, _ uint64) error {
			if kind == "fsync" && phase == "history-restore" {
				return errors.New("injected stage sync failure")
			}
			return nil
		}
		name, err := fx.folder.RestoreHistory(context.Background(), 0, id.String(), "original")
		if err == nil || name != "" {
			t.Fatalf("restore = %q, %v; wanted pre-publish failure", name, err)
		}
		requireHistoryError(t, err, HistoryUnavailable)
		if _, err := os.Lstat(filepath.Join(fx.folder.Root, "docs", "file-restored-"+id.String()[:12]+".txt")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("failed restore exposed a public file: %v", err)
		}
		if got, err := os.ReadFile(carrierPath); err != nil || string(got) != "source" {
			t.Fatalf("source changed: %q err=%v", got, err)
		}
		fx.reopen(t)
		if err := fx.folder.Scan(); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("same-size stage edit during flush does not publish", func(t *testing.T) {
		fx := newHistoryAPIFixture(t)
		id := historyID{24}
		_, carrierPath, _ := fx.add(t, id, "docs/file.txt", "original", "original", true, false, "retained", time.Now().UnixNano())
		fired := false
		fx.folder.persistHooks.probe.Flush = func(kind, phase string, _, _ uint64) {
			if kind != "fsync" || phase != "history-restore" || fired {
				return
			}
			entries, err := os.ReadDir(filepath.Join(fx.folder.Root, "docs"))
			if err != nil {
				t.Errorf("reading restore parent at flush barrier: %v", err)
				return
			}
			for _, entry := range entries {
				if !strings.HasPrefix(entry.Name(), tmpPrefix+"history-restore-") {
					continue
				}
				stage, err := os.OpenFile(filepath.Join(fx.folder.Root, "docs", entry.Name()), os.O_WRONLY, 0)
				if err != nil {
					t.Errorf("opening restore stage at flush barrier: %v", err)
					return
				}
				n, writeErr := stage.WriteAt([]byte("tampered"), 0)
				closeErr := stage.Close()
				if writeErr != nil || closeErr != nil || n != len("tampered") {
					t.Errorf("editing stage = %d bytes, write %v, close %v", n, writeErr, closeErr)
					return
				}
				fired = true
				return
			}
			t.Error("restore stage was absent at flush barrier")
		}
		name, err := fx.folder.RestoreHistory(context.Background(), 0, id.String(), "original")
		if !fired {
			t.Fatal("flush barrier did not edit the private stage")
		}
		if err == nil || name != "" {
			t.Fatalf("restore = %q, %v; wanted changed-stage failure", name, err)
		}
		requireHistoryError(t, err, HistoryUnavailable)
		if _, err := os.Lstat(filepath.Join(fx.folder.Root, "docs", "file-restored-"+id.String()[:12]+".txt")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("changed stage exposed a public file: %v", err)
		}
		if got, err := os.ReadFile(carrierPath); err != nil || string(got) != "original" {
			t.Fatalf("source changed: %q err=%v", got, err)
		}
		leftovers, err := os.ReadDir(filepath.Join(fx.folder.Root, "docs"))
		if err != nil {
			t.Fatal(err)
		}
		for _, entry := range leftovers {
			if strings.HasPrefix(entry.Name(), tmpPrefix+"history-restore-") {
				t.Fatalf("private stage leaked after rejected edit: %q", entry.Name())
			}
		}

	})

	t.Run("cancellation and changing carrier do not publish", func(t *testing.T) {
		for _, changeSource := range []bool{false, true} {
			name := "cancel"
			if changeSource {
				name = "changing source"
			}
			t.Run(name, func(t *testing.T) {
				fx := newHistoryAPIFixture(t)
				id := historyID{22}
				_, carrierPath, _ := fx.add(t, id, "docs/file.txt", "original", "original", true, false, "retained", time.Now().UnixNano())
				carrier, err := os.OpenFile(carrierPath, os.O_RDWR, 0)
				if err != nil {
					t.Fatal(err)
				}
				defer carrier.Close()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				fired := false
				fx.folder.persistHooks.probe.Flush = func(kind, phase string, _, _ uint64) {
					if kind != "fsync" || phase != "history-restore" || fired {
						return
					}
					fired = true
					if changeSource {
						if _, err := carrier.WriteAt([]byte("changed!"), 0); err != nil {
							t.Errorf("changing open carrier: %v", err)
						}
					} else {
						cancel()
					}
				}
				_, err = fx.folder.RestoreHistory(ctx, 0, id.String(), "original")
				if err == nil {
					t.Fatal("restore published after cancellation or source change")
				}
				requireHistoryError(t, err, HistoryUnavailable)
				if _, err := os.Lstat(filepath.Join(fx.folder.Root, "docs", "file-restored-"+id.String()[:12]+".txt")); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("interrupted restore exposed a public file: %v", err)
				}
				fx.reopen(t)
				if err := fx.folder.Scan(); err != nil {
					t.Fatal(err)
				}
			})
		}
	})

	t.Run("post-rename sync failure preserves visible copy", func(t *testing.T) {
		fx := newHistoryAPIFixture(t)
		id := historyID{23}
		_, carrierPath, _ := fx.add(t, id, "docs/file.txt", "source", "source", true, false, "retained", time.Now().UnixNano())
		setHistoryPolicyVolume(fx.folder, 1<<40, 2<<40)
		volume := fx.folder.historyPolicy.volume
		var volumeReads atomic.Int32
		fx.folder.historyPolicy.volume = func(root *os.File) (historyPolicyVolume, error) {
			volumeReads.Add(1)
			return volume(root)
		}
		flushes := 0
		fx.folder.persistHooks.probe.Fault = func(kind, phase string, _, _ uint64) error {
			if kind == "fsync" && phase == "history-restore" {
				flushes++
				if flushes == 2 {
					return errors.New("injected parent sync failure")
				}
			}
			return nil
		}
		name, err := fx.folder.RestoreHistory(context.Background(), 0, id.String(), "original")
		if err == nil || name == "" {
			t.Fatalf("restore = %q, %v; wanted visible uncertain result", name, err)
		}
		requireHistoryError(t, err, HistoryUnavailable)
		if got := volumeReads.Load(); got < 2 {
			t.Fatalf("visible uncertain restore refreshed volume %d times, want admission and reconciliation refreshes", got)
		}
		if got, readErr := os.ReadFile(filepath.Join(fx.folder.Root, filepath.FromSlash(name))); readErr != nil || string(got) != "source" {
			t.Fatalf("post-rename copy = %q err=%v", got, readErr)
		}
		if got, readErr := os.ReadFile(carrierPath); readErr != nil || string(got) != "source" {
			t.Fatalf("history source = %q err=%v", got, readErr)
		}
		fx.reopen(t)
		if err := fx.folder.Scan(); err != nil {
			t.Fatal(err)
		}
		files := mustSnapshotFiles(t, fx.folder)
		found := false
		for _, file := range files {
			if file.Name == name && file.Hash == historyAPIHash("source") {
				found = true
			}
		}
		if !found {
			t.Fatalf("reopened scan did not index restored file %q", name)
		}
	})
}

func mustSnapshotFiles(t *testing.T, f *Folder) []FileInfo {
	t.Helper()
	files, _ := f.Snapshot()
	return files
}

func historyAPIHash(body string) string {
	sum := sha256.Sum256([]byte(body))
	return hex.EncodeToString(sum[:])
}
