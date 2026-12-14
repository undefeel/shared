package folder

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"golang.org/x/sys/unix"
)

type historyInventoryFixture struct {
	folder *Folder
	dir    *os.File
	path   string
}

func newHistoryInventoryFixture(t *testing.T) historyInventoryFixture {
	t.Helper()
	path := t.TempDir()
	dir, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dir.Close() })
	var st unix.Stat_t
	if err := unix.Fstat(int(dir.Fd()), &st); err != nil {
		t.Fatal(err)
	}
	storeID := [16]byte{1, 2, 3}
	f := &Folder{
		binding:             rootBinding{Path: path, Device: uint64(st.Dev), Inode: uint64(st.Ino)},
		confirmedGeneration: 7,
		store:               &indexStore{state: storeSnapshot{StoreID: storeID}},
	}
	return historyInventoryFixture{folder: f, dir: dir, path: path}
}

func (fx historyInventoryFixture) add(t *testing.T, id historyID, name string, before, carrier string, snapshot *string, exec bool, state string, generation uint64, createdAt int64) (historyManifest, string, string) {
	t.Helper()
	mode := os.FileMode(0o600)
	if exec {
		mode = 0o700
	}
	carrierLeaf := id.carrierLeaf()
	carrierPath := filepath.Join(fx.path, carrierLeaf)
	carrierID := writeHistoryInventoryObject(t, carrierPath, carrier, mode)
	beforeHash := historyInventoryHash(before)
	m := historyManifest{
		Schema:              historyManifestSchema,
		ID:                  id,
		StoreID:             fx.folder.store.state.StoreID,
		TxID:                [16]byte{4, byte(id[0])},
		Ordinal:             int(id[0]),
		Binding:             fx.folder.binding,
		ConfirmedGeneration: generation,
		Before: FileInfo{
			Name: name, Disk: name, Size: int64(len(before)), Exec: exec,
			Hash: beforeHash, Version: Vector{"peer": 1},
		},
		Event: "replaced", CreatedAt: createdAt,
		Carrier: carrierID, State: state,
	}
	snapshotPath := ""
	if snapshot != nil {
		snapshotPath = filepath.Join(fx.path, id.snapshotLeaf())
		m.Snapshot = writeHistoryInventoryObject(t, snapshotPath, *snapshot, 0o600)
	}
	writeHistoryInventoryManifest(t, fx.path, m)
	return m, carrierPath, snapshotPath
}

func writeHistoryInventoryObject(t *testing.T, path, body string, mode os.FileMode) captureIdentity {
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

func writeHistoryInventoryManifest(t *testing.T, dir string, m historyManifest) {
	t.Helper()
	data, err := json.Marshal(historyManifestToJSON(m))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, m.ID.manifestLeaf()), data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func historyInventoryHash(body string) string {
	hash := sha256.Sum256([]byte(body))
	return hex.EncodeToString(hash[:])
}

func TestHistoryInventoryAccountingAndRepeatability(t *testing.T) {
	fx := newHistoryInventoryFixture(t)
	identical := "same"
	_, samePath, _ := fx.add(t, historyID{1}, "same.txt", identical, identical, &identical, false, "retained", 7, 100)
	// Scan uses the owner's execute bit, not group-only execute permission.
	if err := os.Chmod(samePath, 0o610); err != nil {
		t.Fatal(err)
	}

	before := "base"
	diverged, carrierPath, _ := fx.add(t, historyID{2}, "same.txt", before, before, &before, true, "protected-conflict", 6, 300)
	carrier, err := os.OpenFile(carrierPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer carrier.Close()
	originalInfo, err := carrier.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := carrier.WriteAt([]byte("late"), 0); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(carrierPath, originalInfo.ModTime(), originalInfo.ModTime()); err != nil {
		t.Fatal(err)
	}

	noSnapshotBefore := "base"
	_, noSnapshotPath, _ := fx.add(t, historyID{3}, "no-cow.txt", noSnapshotBefore, noSnapshotBefore, nil, true, "protected-conflict", 7, 200)
	lateWriter, err := os.OpenFile(noSnapshotPath, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer lateWriter.Close()
	noSnapshotInfo, err := lateWriter.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lateWriter.WriteAt([]byte("late"), 0); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(noSnapshotPath, noSnapshotInfo.ModTime(), noSnapshotInfo.ModTime()); err != nil {
		t.Fatal(err)
	}

	items, usage, err := fx.folder.historyInventory(fx.dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 3 || items[0].Manifest.ID != (historyID{2}) || items[1].Manifest.ID != (historyID{3}) || items[2].Manifest.ID != (historyID{1}) {
		t.Fatalf("newest-first inventory order = %#v", []historyID{items[0].Manifest.ID, items[1].Manifest.ID, items[2].Manifest.ID})
	}
	if items[0].CarrierHash != historyInventoryHash("late") || !items[0].Changed || !items[0].StaleGeneration || items[0].LogicalBytes != 8 {
		t.Fatalf("diverged stale carrier = %#v", items[0])
	}
	if items[1].CarrierHash != historyInventoryHash("late") || !items[1].Changed || items[1].StaleGeneration || items[1].LogicalBytes != 4 {
		t.Fatalf("no-CoW late-write carrier = %#v", items[1])
	}
	if items[2].Changed || items[2].LogicalBytes != 4 {
		t.Fatalf("identical snapshot accounting = %#v", items[2])
	}
	if usage.Bytes != 16 || usage.Counts["same.txt"] != 2 || usage.Counts["no-cow.txt"] != 1 {
		t.Fatalf("history usage = %#v, want 16 bytes and per-path version counts", usage)
	}

	repeated, repeatedUsage, err := fx.folder.historyInventory(fx.dir)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(repeated, items) || !reflect.DeepEqual(repeatedUsage, usage) {
		t.Fatalf("repeated inventory differs:\nfirst %#v %#v\nnext  %#v %#v", items, usage, repeated, repeatedUsage)
	}
	if entries, err := fx.dir.ReadDir(1); err != nil || len(entries) != 1 {
		t.Fatalf("inventory consumed caller directory stream: entries=%v err=%v", entries, err)
	}
	if diverged.State != "protected-conflict" {
		t.Fatal("late-write fixture did not retain protected-conflict state")
	}
}

func TestHistoryItemRejectsUntrustedState(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*testing.T, historyInventoryFixture, historyManifest, string, string)
	}{
		{
			name: "wrong root binding",
			mutate: func(t *testing.T, fx historyInventoryFixture, m historyManifest, _, _ string) {
				m.Binding.Path = filepath.Join(fx.path, "elsewhere")
				writeHistoryInventoryManifest(t, fx.path, m)
			},
		},
		{
			name: "wrong store ID",
			mutate: func(t *testing.T, fx historyInventoryFixture, m historyManifest, _, _ string) {
				m.StoreID[0]++
				writeHistoryInventoryManifest(t, fx.path, m)
			},
		},
		{
			name: "future generation",
			mutate: func(t *testing.T, fx historyInventoryFixture, m historyManifest, _, _ string) {
				m.ConfirmedGeneration++
				writeHistoryInventoryManifest(t, fx.path, m)
			},
		},
		{
			name: "deleting record",
			mutate: func(t *testing.T, fx historyInventoryFixture, m historyManifest, _, _ string) {
				m.State = "deleting"
				writeHistoryInventoryManifest(t, fx.path, m)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := newHistoryInventoryFixture(t)
			m, carrier, snapshot := fx.add(t, historyID{9}, "item.txt", "body", "body", nil, false, "retained", 7, 100)
			tc.mutate(t, fx, m, carrier, snapshot)
			items, usage, err := fx.folder.historyInventory(fx.dir)
			if err == nil || items != nil || usage.Bytes != 0 || len(usage.Counts) != 0 {
				t.Fatalf("untrusted manifest was treated as capacity: items=%#v usage=%#v err=%v", items, usage, err)
			}
		})
	}
}

func TestHistoryInventoryFailsClosedForInvalidObjects(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*testing.T, historyInventoryFixture, historyManifest, string, string)
	}{
		{
			name: "carrier inode changed",
			mutate: func(t *testing.T, fx historyInventoryFixture, m historyManifest, carrier, _ string) {
				old, err := os.Open(carrier)
				if err != nil {
					t.Fatal(err)
				}
				defer old.Close()
				if err := os.Remove(carrier); err != nil {
					t.Fatal(err)
				}
				writeHistoryInventoryObject(t, carrier, "body", 0o600)
			},
		},
		{
			name: "required carrier missing",
			mutate: func(t *testing.T, _ historyInventoryFixture, _ historyManifest, carrier, _ string) {
				if err := os.Remove(carrier); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "promised snapshot missing",
			mutate: func(t *testing.T, _ historyInventoryFixture, _ historyManifest, _, snapshot string) {
				if err := os.Remove(snapshot); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "snapshot symlink",
			mutate: func(t *testing.T, fx historyInventoryFixture, _ historyManifest, _, snapshot string) {
				if err := os.Remove(snapshot); err != nil {
					t.Fatal(err)
				}
				target := filepath.Join(fx.path, "outside")
				if err := os.WriteFile(target, []byte("body"), 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, snapshot); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "corrupt manifest",
			mutate: func(t *testing.T, fx historyInventoryFixture, m historyManifest, _, _ string) {
				if err := os.WriteFile(filepath.Join(fx.path, m.ID.manifestLeaf()), []byte("{"), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "malformed reserved manifest leaf",
			mutate: func(t *testing.T, fx historyInventoryFixture, _ historyManifest, _, _ string) {
				if err := os.WriteFile(filepath.Join(fx.path, "manifest-bad.json"), []byte("{}"), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := newHistoryInventoryFixture(t)
			snapshot := "body"
			m, carrier, snapshotPath := fx.add(t, historyID{10}, "item.txt", "body", "body", &snapshot, false, "retained", 7, 100)
			tc.mutate(t, fx, m, carrier, snapshotPath)
			items, usage, err := fx.folder.historyInventory(fx.dir)
			if err == nil || items != nil || usage.Bytes != 0 || len(usage.Counts) != 0 {
				t.Fatalf("invalid history objects were treated as capacity: items=%#v usage=%#v err=%v", items, usage, err)
			}
		})
	}
}
