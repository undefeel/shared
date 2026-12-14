package folder

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func historyManifestFixture(id historyID, event string, snapshot captureIdentity) historyManifest {
	return historyManifest{
		Schema: historyManifestSchema, ID: id,
		StoreID: [16]byte{1, 2}, TxID: [16]byte{3, 4}, Ordinal: 2,
		Binding:             rootBinding{Path: "/history-root", Device: 11, Inode: 12},
		ConfirmedGeneration: 7,
		Before: FileInfo{
			Name: "caf\u00e9/document.txt", Disk: "cafe\u0301/document.txt",
			Size: 4097, ModTime: 123456789, Exec: true,
			Hash: strings.Repeat("a7", 32), Version: Vector{"peer-a": 4, "peer-b": 9},
		},
		Event: event, CreatedAt: 987654321, Carrier: captureIdentity{Device: 11, Inode: 13},
		Snapshot: snapshot, State: "retained",
	}
}

func historyManifestDir(t *testing.T) (*Folder, *os.File, string) {
	t.Helper()
	path := t.TempDir()
	dir, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dir.Close() })
	return &Folder{}, dir, path
}

func TestHistoryIDCanonical(t *testing.T) {
	id, err := newHistoryID()
	if err != nil {
		t.Fatal(err)
	}
	text := id.String()
	if len(text) != 32 || text != strings.ToLower(text) {
		t.Fatalf("non-canonical ID %q", text)
	}
	parsed, err := parseHistoryID(text)
	if err != nil || parsed != id {
		t.Fatalf("parse round trip = %v, %v", parsed, err)
	}
	if _, err = parseHistoryID(strings.ToUpper(strings.Repeat("a", 32))); err == nil {
		t.Fatal("accepted uppercase history ID")
	}
	if _, err = parseHistoryID(text[:31]); err == nil {
		t.Fatal("accepted short history ID")
	}
	if id.carrierLeaf() != "carrier-"+text || id.snapshotLeaf() != "snapshot-"+text || id.stageLeaf() != "stage-"+text || id.manifestLeaf() != "manifest-"+text+".json" {
		t.Fatal("history leaves are not deterministic")
	}
}

func TestHistoryManifestRoundtripAndReplay(t *testing.T) {
	t.Run("initial root generation", func(t *testing.T) {
		f, dir, _ := historyManifestDir(t)
		m := historyManifestFixture(historyID{1}, "deleted", captureIdentity{})
		m.ConfirmedGeneration = 0
		if err := f.writeHistoryManifest(dir, m); err != nil {
			t.Fatal(err)
		}
		if got, err := f.readHistoryManifest(dir, m.ID); err != nil || got.ConfirmedGeneration != 0 {
			t.Fatalf("initial generation: %d, %v", got.ConfirmedGeneration, err)
		}
	})
	f, dir, _ := historyManifestDir(t)
	snapshot := captureIdentity{Device: 11, Inode: 14}
	cases := []struct {
		name     string
		event    string
		snapshot captureIdentity
	}{
		{name: "deleted with snapshot", event: "deleted", snapshot: snapshot},
		{name: "replaced without snapshot", event: "replaced"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			id, err := newHistoryID()
			if err != nil {
				t.Fatal(err)
			}
			m := historyManifestFixture(id, tc.event, tc.snapshot)
			fault := errors.New("final directory sync fault")
			calls := 0
			f.persistHooks.syncDir = func(d *os.File) error {
				calls++
				if err := syncDir(d); err != nil {
					return err
				}
				if calls == 1 {
					return fault
				}
				return nil
			}
			if err := f.writeHistoryManifest(dir, m); !errors.Is(err, fault) {
				t.Fatalf("first write error = %v", err)
			}
			got, err := f.readHistoryManifest(dir, id)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, m) {
				t.Fatalf("round trip lost manifest data:\n got %#v\nwant %#v", got, m)
			}
			if err = f.writeHistoryManifest(dir, m); err != nil {
				t.Fatalf("exact replay did not reflush successfully: %v", err)
			}
			if calls != 2 {
				t.Fatalf("directory sync calls = %d, want 2", calls)
			}
		})
	}
}

func TestHistoryManifestRejectsCollisionsAndMalformedFiles(t *testing.T) {
	f, dir, root := historyManifestDir(t)
	id, err := newHistoryID()
	if err != nil {
		t.Fatal(err)
	}
	m := historyManifestFixture(id, "replaced", captureIdentity{})
	if err = f.writeHistoryManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	leaf := id.manifestLeaf()
	original, err := os.ReadFile(filepath.Join(root, leaf))
	if err != nil {
		t.Fatal(err)
	}
	divergent := m
	divergent.StoreID[0]++
	if err = f.writeHistoryManifest(dir, divergent); err == nil {
		t.Fatal("accepted divergent metadata at an occupied leaf")
	}
	after, err := os.ReadFile(filepath.Join(root, leaf))
	if err != nil || !reflect.DeepEqual(after, original) {
		t.Fatalf("divergent collision changed existing bytes: %v", err)
	}

	badPathID, err := newHistoryID()
	if err != nil {
		t.Fatal(err)
	}
	badPath := historyManifestFixture(badPathID, "deleted", captureIdentity{})
	badPath.Before.Disk = "../outside"
	if err = f.writeHistoryManifest(dir, badPath); err == nil {
		t.Fatal("accepted a cross-path source record")
	}

	other, err := newHistoryID()
	if err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "outside")
	if err = os.WriteFile(outside, []byte("untouched"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(outside, filepath.Join(root, other.manifestLeaf())); err != nil {
		t.Fatal(err)
	}
	if err = f.writeHistoryManifest(dir, historyManifestFixture(other, "deleted", captureIdentity{})); err == nil {
		t.Fatal("followed or replaced a symlink manifest")
	}
	if got, e := os.ReadFile(outside); e != nil || string(got) != "untouched" {
		t.Fatalf("symlink target changed: %q, %v", got, e)
	}
	if info, e := os.Lstat(filepath.Join(root, other.manifestLeaf())); e != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("symlink leaf was not preserved: %v", e)
	}

	malformed, err := newHistoryID()
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(root, malformed.manifestLeaf()), []byte(`{"schema":1,"id":"`+malformed.String()+`"} trailing`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err = f.readHistoryManifest(dir, malformed); err == nil {
		t.Fatal("accepted malformed trailing manifest data")
	}

	unknownSchema, err := newHistoryID()
	if err != nil {
		t.Fatal(err)
	}
	unknown := historyManifestFixture(unknownSchema, "deleted", captureIdentity{})
	unknown.Schema++
	if err = os.WriteFile(filepath.Join(root, unknownSchema.manifestLeaf()), mustHistoryJSON(t, unknown), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err = f.readHistoryManifest(dir, unknownSchema); err == nil {
		t.Fatal("accepted unknown schema")
	}

	wrongLeaf, err := newHistoryID()
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(root, wrongLeaf.manifestLeaf()), mustHistoryJSON(t, historyManifestFixture(unknownSchema, "deleted", captureIdentity{})), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err = f.readHistoryManifest(dir, wrongLeaf); err == nil {
		t.Fatal("accepted a manifest whose ID differs from its derived leaf")
	}
}

func TestHistoryManifestStateReplacementFailureAndStaleness(t *testing.T) {
	f, dir, _ := historyManifestDir(t)
	id, err := newHistoryID()
	if err != nil {
		t.Fatal(err)
	}
	old := historyManifestFixture(id, "replaced", captureIdentity{Device: 11, Inode: 14})
	if err = f.writeHistoryManifest(dir, old); err != nil {
		t.Fatal(err)
	}
	next := old
	next.State = "protected-conflict"

	altered := next
	altered.TxID[0]++
	if err = f.replaceHistoryManifest(dir, old, altered); err == nil {
		t.Fatal("accepted replacement with altered identity")
	}
	stale := old
	stale.Before.Size++
	if err = f.replaceHistoryManifest(dir, stale, next); err == nil {
		t.Fatal("accepted stale expected record")
	}
	got, err := f.readHistoryManifest(dir, id)
	if err != nil || !reflect.DeepEqual(got, old) {
		t.Fatalf("rejected replacement changed old record: %v", err)
	}

	marshalFault := errors.New("manifest encoding fault")
	f.persistHooks.marshal = func(any) ([]byte, error) { return nil, marshalFault }
	if err = f.replaceHistoryManifest(dir, old, next); !errors.Is(err, marshalFault) {
		t.Fatalf("manifest encoding error = %v", err)
	}
	f.persistHooks.marshal = nil
	got, err = f.readHistoryManifest(dir, id)
	if err != nil || !reflect.DeepEqual(got, old) {
		t.Fatalf("encoding failure did not preserve old record: %v", err)
	}

	flushFault := errors.New("manifest file flush fault")
	f.persistHooks.probe.Fault = func(kind, phase string, _, _ uint64) error {
		if kind == "fsync" && phase == "history-manifest" {
			return flushFault
		}
		return nil
	}
	if err = f.replaceHistoryManifest(dir, old, next); !errors.Is(err, flushFault) {
		t.Fatalf("file flush error = %v", err)
	}
	f.persistHooks.probe.Fault = nil
	got, err = f.readHistoryManifest(dir, id)
	if err != nil || !reflect.DeepEqual(got, old) {
		t.Fatalf("file flush failure did not preserve old record: %v", err)
	}

	dirFault := errors.New("manifest directory flush fault")
	calls := 0
	f.persistHooks.syncDir = func(d *os.File) error {
		calls++
		if err := syncDir(d); err != nil {
			return err
		}
		if calls == 1 {
			return dirFault
		}
		return nil
	}
	if err = f.replaceHistoryManifest(dir, old, next); !errors.Is(err, dirFault) {
		t.Fatalf("directory flush error = %v", err)
	}
	got, err = f.readHistoryManifest(dir, id)
	if err != nil || !reflect.DeepEqual(got, next) {
		t.Fatalf("directory flush failure left no valid new record: %v", err)
	}
	if err = f.replaceHistoryManifest(dir, old, next); err != nil {
		t.Fatalf("exact replacement replay failed: %v", err)
	}
}

func mustHistoryJSON(t *testing.T, m historyManifest) []byte {
	t.Helper()
	b, err := json.Marshal(historyManifestToJSON(m))
	if err != nil {
		t.Fatal(err)
	}
	return b
}
