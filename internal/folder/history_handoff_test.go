package folder

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type historyApplyFixture struct {
	f           *Folder
	root        string
	statePath   string
	before      FileInfo
	remote      FileInfo
	deleted     bool
	closeFolder func() error
}

func newHistoryApplyFixture(t *testing.T, deleted bool) historyApplyFixture {
	t.Helper()
	base := t.TempDir()
	root, statePath := filepath.Join(base, "root"), filepath.Join(base, "index.json")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	f, err := Open(root, statePath, "A", nil)
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	closeFolder := func() error {
		if closed {
			return nil
		}
		closed = true
		return f.Close()
	}
	t.Cleanup(func() {
		if !closed {
			_ = closeFolder()
		}
	})
	filePath := filepath.Join(root, "x")
	if err = os.WriteFile(filePath, []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	mtime := time.Unix(100, 0)
	if err = os.Chtimes(filePath, mtime, mtime); err != nil {
		t.Fatal(err)
	}
	if err = f.Scan(); err != nil {
		t.Fatal(err)
	}
	before, _, ok := f.Lookup("x")
	if !ok || before.Deleted {
		t.Fatalf("seed file missing: %+v", before)
	}
	version := before.Version.Copy()
	version["peer"]++
	remote := incoming("new", version, int64(time.Unix(200, 0).UnixNano()))
	remote.Name = "x"
	if deleted {
		remote = before
		remote.Version = version
		remote.Deleted = true
		remote.Hash = ""
		remote.Size = 0
		remote.Disk = ""
		remote.StoreDeletedAt = 0
	}
	return historyApplyFixture{f: f, root: root, statePath: statePath, before: before, remote: remote, deleted: deleted, closeFolder: closeFolder}
}

func applyHistoryRemote(t *testing.T, fixture historyApplyFixture) {
	t.Helper()
	fetch := bodyFetch("new")
	if fixture.deleted {
		fetch = nil
	}
	applied, failed := fixture.f.ApplyRemote(context.Background(), "peer", []FileInfo{fixture.remote}, fetch, nil)
	if applied != 1 || failed != 0 {
		t.Fatalf("apply returned %d/%d", applied, failed)
	}
}

func historyManifests(t *testing.T, f *Folder) []historyManifest {
	t.Helper()
	dir, err := f.openHistoryDir(false)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	entries, err := os.ReadDir(filepath.Join(f.Root, historyDir))
	if err != nil {
		t.Fatal(err)
	}
	var manifests []historyManifest
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "manifest-") || !strings.HasSuffix(name, ".json") {
			continue
		}
		id, err := parseHistoryID(strings.TrimSuffix(strings.TrimPrefix(name, "manifest-"), ".json"))
		if err != nil {
			t.Fatal(err)
		}
		manifest, err := f.readHistoryManifest(dir, id)
		if err != nil {
			t.Fatal(err)
		}
		manifests = append(manifests, manifest)
	}
	return manifests
}

func readGroupIntent(t *testing.T, f *Folder) groupIntent {
	t.Helper()
	data, err := os.ReadFile(f.intentPath())
	if err != nil {
		t.Fatal(err)
	}
	var g groupIntent
	if err = json.Unmarshal(data, &g); err != nil {
		t.Fatal(err)
	}
	return g
}

func assertSingleHistoryManifest(t *testing.T, f *Folder) historyManifest {
	t.Helper()
	manifests := historyManifests(t, f)
	if len(manifests) != 1 {
		t.Fatalf("found %d history manifests, want exactly one", len(manifests))
	}
	return manifests[0]
}

func TestHistoryApplyRetainsLateWritesOnCapturedInode(t *testing.T) {
	for _, deleted := range []bool{false, true} {
		name := "replacement"
		if deleted {
			name = "deletion"
		}
		t.Run(name, func(t *testing.T) {
			fixture := newHistoryApplyFixture(t, deleted)
			held, err := os.OpenFile(filepath.Join(fixture.root, "x"), os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer held.Close()
			dev, ino, err := fileDevice(held)
			if err != nil {
				t.Fatal(err)
			}
			original := captureIdentity{Device: dev, Inode: ino}

			applyHistoryRemote(t, fixture)
			manifest := assertSingleHistoryManifest(t, fixture.f)
			if manifest.Event != historyEvent(groupIntentEntry{After: &fixture.remote}) || manifest.Before.Hash != fixture.before.Hash || manifest.Carrier != original {
				t.Fatalf("history manifest does not describe the captured original: %+v", manifest)
			}
			if manifest.State != "retained" {
				t.Fatalf("history state = %q", manifest.State)
			}
			if n, err := held.WriteAt([]byte("late"), 0); err != nil || n != len("late") {
				t.Fatalf("late write %d: %v", n, err)
			}
			if err = held.Sync(); err != nil {
				t.Fatal(err)
			}
			if err = held.Close(); err != nil {
				t.Fatal(err)
			}
			if err = fixture.closeFolder(); err != nil {
				t.Fatal(err)
			}
			reopened, err := Open(fixture.root, fixture.statePath, "A", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			accepted, _, ok := reopened.Lookup("x")
			if !ok || accepted.Deleted != deleted {
				t.Fatalf("reopened record = %+v, want Deleted=%v", accepted, deleted)
			}
			if !deleted && accepted.Hash != fixture.remote.Hash {
				t.Fatalf("reopened replacement hash = %s, want %s", accepted.Hash, fixture.remote.Hash)
			}
			if deleted {
				if _, err = os.Stat(filepath.Join(fixture.root, "x")); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("deleted target remains: %v", err)
				}
			} else if body, readErr := os.ReadFile(filepath.Join(fixture.root, "x")); readErr != nil || string(body) != "new" {
				t.Fatalf("replacement target %q: %v", body, readErr)
			}

			carrierPath := filepath.Join(fixture.root, historyDir, manifest.ID.carrierLeaf())
			carrier, err := os.Open(carrierPath)
			if err != nil {
				t.Fatal(err)
			}
			carrierID, err := historyFileIdentity(carrier)
			carrierBody, readErr := io.ReadAll(carrier)
			carrier.Close()
			if err != nil || readErr != nil || carrierID != original || string(carrierBody) != "late" {
				t.Fatalf("late carrier id/body = %+v/%q, errors=%v/%v", carrierID, carrierBody, err, readErr)
			}
			if manifest.Snapshot != (captureIdentity{}) {
				dir, dirErr := reopened.openHistoryDir(false)
				if dirErr != nil {
					t.Fatal(dirErr)
				}
				snapshot, snapshotErr := openHistoryIdentity(dir, manifest.ID.snapshotLeaf(), manifest.Snapshot)
				if snapshotErr == nil {
					var snapshotBody []byte
					snapshotBody, snapshotErr = io.ReadAll(snapshot)
					snapshot.Close()
					if snapshotErr == nil && string(snapshotBody) != "old" {
						snapshotErr = errors.New("snapshot does not contain pre-change bytes")
					}
				}
				dir.Close()
				if snapshotErr != nil {
					t.Fatal(snapshotErr)
				}
			}
		})
	}
}

func interruptHistoryApply(t *testing.T, when string) (historyApplyFixture, groupIntent, error) {
	t.Helper()
	fixture := newHistoryApplyFixture(t, false)
	fault := errors.New("injected G5 history interruption")
	fired := false
	fixture.f.SetPersistenceProbe(PersistenceProbe{Fault: func(kind, phase string, _, _ uint64) error {
		if fired || kind != "fsync" {
			return nil
		}
		if when == "carrier" && phase == "G5" {
			g, err := readGroupIntentForProbe(fixture.f)
			if err != nil || len(g.Entries) != 1 || g.Entries[0].History == nil {
				return nil
			}
			entry := g.Entries[0]
			_, sourceErr := os.Stat(filepath.Join(fixture.root, entry.Capture))
			_, carrierErr := os.Stat(filepath.Join(fixture.root, historyDir, entry.History.ID.carrierLeaf()))
			if errors.Is(sourceErr, os.ErrNotExist) && carrierErr == nil {
				fired = true
				return fault
			}
		}
		if when == "manifest" && phase == "history-manifest" {
			entries, err := os.ReadDir(filepath.Join(fixture.root, historyDir))
			if err != nil {
				return nil
			}
			for _, entry := range entries {
				if strings.HasPrefix(entry.Name(), "manifest-") && strings.HasSuffix(entry.Name(), ".json") {
					fired = true
					return fault
				}
			}
		}
		return nil
	}})
	applied, failed := fixture.f.ApplyRemote(context.Background(), "peer", []FileInfo{fixture.remote}, bodyFetch("new"), nil)
	if applied != 1 || failed != 0 {
		t.Fatalf("interrupted apply returned %d/%d", applied, failed)
	}
	if !fired {
		t.Fatalf("did not reach requested %s interruption", when)
	}
	return fixture, readGroupIntent(t, fixture.f), fault
}

func readGroupIntentForProbe(f *Folder) (groupIntent, error) {
	data, err := os.ReadFile(f.intentPath())
	if err != nil {
		return groupIntent{}, err
	}
	var g groupIntent
	err = json.Unmarshal(data, &g)
	return g, err
}

func TestHistoryHandoffInterruptedG5ResumesAndFailsClosed(t *testing.T) {
	t.Run("carrier move retries live", func(t *testing.T) {
		fixture, g, _ := interruptHistoryApply(t, "carrier")
		if _, err := os.Stat(fixture.f.intentPath()); err != nil {
			t.Fatalf("intent missing after carrier interruption: %v", err)
		}
		if _, err := os.Stat(filepath.Join(fixture.root, historyDir, g.Entries[0].History.ID.manifestLeaf())); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("manifest installed before carrier barrier: %v", err)
		}
		fixture.f.SetPersistenceProbe(PersistenceProbe{})
		if err := fixture.f.SetPeers([]string{"peer"}); err != nil {
			t.Fatal("live cleanup retry:", err)
		}
		if _, err := os.Stat(fixture.f.intentPath()); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("intent remains after retry: %v", err)
		}
		manifest := assertSingleHistoryManifest(t, fixture.f)
		if manifest.ID != g.Entries[0].History.ID {
			t.Fatalf("retry installed another history item: %+v", manifest)
		}
	})

	t.Run("manifest installation recovers on reopen", func(t *testing.T) {
		fixture, g, _ := interruptHistoryApply(t, "manifest")
		if _, err := os.Stat(fixture.f.intentPath()); err != nil {
			t.Fatalf("intent missing after manifest interruption: %v", err)
		}
		manifest := assertSingleHistoryManifest(t, fixture.f)
		if manifest.ID != g.Entries[0].History.ID {
			t.Fatalf("wrong installed manifest: %+v", manifest)
		}
		if err := fixture.closeFolder(); err != nil {
			t.Fatal(err)
		}
		reopened, err := Open(fixture.root, fixture.statePath, "A", nil)
		if err != nil {
			t.Fatal("startup handoff recovery:", err)
		}
		defer reopened.Close()
		if _, err = os.Stat(reopened.intentPath()); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("intent remains after reopen: %v", err)
		}
		if recovered := assertSingleHistoryManifest(t, reopened); recovered.ID != g.Entries[0].History.ID {
			t.Fatalf("recovery installed duplicate manifest: %+v", recovered)
		}
	})

	t.Run("wrong carrier identity is preserved", func(t *testing.T) {
		fixture, g, _ := interruptHistoryApply(t, "carrier")
		id := g.Entries[0].History.ID
		carrierPath := filepath.Join(fixture.root, historyDir, id.carrierLeaf())
		held, err := os.Open(carrierPath)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.Remove(carrierPath); err != nil {
			held.Close()
			t.Fatal(err)
		}
		if err = os.WriteFile(carrierPath, []byte("wrong"), 0600); err != nil {
			held.Close()
			t.Fatal(err)
		}
		if err = fixture.f.SetPeers([]string{"peer"}); err == nil {
			held.Close()
			t.Fatal("accepted mismatched history carrier")
		}
		if _, err = os.Stat(fixture.f.intentPath()); err != nil {
			held.Close()
			t.Fatalf("mismatched carrier evidence lost its intent: %v", err)
		}
		if body, readErr := os.ReadFile(carrierPath); readErr != nil || string(body) != "wrong" {
			held.Close()
			t.Fatalf("mismatched carrier was removed or overwritten: %q %v", body, readErr)
		}
		_ = held.Close()
	})

	t.Run("missing promised snapshot is preserved as pending", func(t *testing.T) {
		fixture, g, _ := interruptHistoryApply(t, "carrier")
		ticket := g.Entries[0].History
		if ticket.Snapshot == (captureIdentity{}) {
			t.Skip("filesystem reported unsupported CoW; no snapshot was promised")
		}
		snapshotPath := filepath.Join(fixture.root, historyDir, ticket.ID.snapshotLeaf())
		if err := os.Remove(snapshotPath); err != nil {
			t.Fatal(err)
		}
		if err := fixture.f.SetPeers([]string{"peer"}); err == nil {
			t.Fatal("accepted a missing promised snapshot")
		}
		if _, err := os.Stat(fixture.f.intentPath()); err != nil {
			t.Fatalf("missing snapshot did not keep pending marker: %v", err)
		}
		if _, err := os.Stat(filepath.Join(fixture.root, historyDir, ticket.ID.carrierLeaf())); err != nil {
			t.Fatalf("carrier was deleted after snapshot mismatch: %v", err)
		}
	})
}

func TestHistoryHandoffCompatibilityAndMalformedTicket(t *testing.T) {
	t.Run("pre-ticket completed cleanup evidence remains accepted", func(t *testing.T) {
		f, j := journalFixture(t, 3)
		j.Before.Size = 3
		j.After.Size = 3
		if err := os.Remove(f.intentPath()); err != nil {
			t.Fatal(err)
		}
		state := f.store.state
		state.Files = []storeFile{*recoveryFile(j.After)}
		g := groupIntent{Schema: storeSchema, StoreID: state.StoreID, TxID: [16]byte{88}, BaseGeneration: state.Generation - 1, Generation: state.Generation,
			ConfirmedGeneration: f.confirmedGeneration, Binding: f.binding, Clock: state.Clock,
			Entries: []groupIntentEntry{{Target: j.Target, Capture: j.Capture, Before: j.Before, After: j.After, Identity: j.Identity}}}
		if err := os.Remove(filepath.Join(f.Root, j.Capture)); err != nil {
			t.Fatal(err)
		}
		frame := storeFrame{Kind: "Commit", TxID: g.TxID, PreviousGeneration: g.BaseGeneration, Generation: g.Generation, Clock: g.Clock,
			Operations: []storeOperation{{Name: "a", Before: storeDigest(*recoveryFile(j.Before)), After: recoveryFile(j.After)}}}
		if err := f.writeGroupRecovery(g); err != nil {
			t.Fatal(err)
		}
		if err := f.recoverGroup(g, state, &frame); err != nil {
			t.Fatal("old completed capture cleanup was not accepted:", err)
		}
		if _, err := os.Stat(f.intentPath()); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("pre-ticket marker remains: %v", err)
		}
		if _, err := os.Lstat(filepath.Join(f.Root, historyDir)); errors.Is(err, os.ErrNotExist) {
			return
		} else if err != nil {
			t.Fatal(err)
		}
		if manifests := historyManifests(t, f); len(manifests) != 0 {
			t.Fatalf("invented history from absent legacy capture: %+v", manifests)
		}
	})

	t.Run("malformed new ticket cannot enter legacy cleanup", func(t *testing.T) {
		f, j := journalFixture(t, 1)
		if err := os.Remove(f.intentPath()); err != nil {
			t.Fatal(err)
		}
		state := f.store.state
		g := groupIntent{Schema: groupIntentHistorySchema, StoreID: state.StoreID, TxID: [16]byte{89}, BaseGeneration: state.Generation, Generation: state.Generation + 1,
			ConfirmedGeneration: f.confirmedGeneration, Binding: f.binding, Clock: state.Clock,
			Entries: []groupIntentEntry{{Target: j.Target, Capture: j.Capture, Before: j.Before, After: j.After, Identity: j.Identity,
				History: &historyTicket{ID: historyID{9}, CreatedAt: 1, Event: "deleted"}}}}
		withoutTicket := g
		withoutTicket.Entries = append([]groupIntentEntry(nil), g.Entries...)
		withoutTicket.Entries[0].History = nil
		if err := withoutTicket.validate(f.binding, f.confirmedGeneration); err == nil {
			t.Fatal("accepted new-schema ordinary capture without a history ticket")
		}
		data, err := json.Marshal(g)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(f.intentPath(), data, 0600); err != nil {
			t.Fatal(err)
		}
		if err = f.recoverApplyIntent(); err == nil {
			t.Fatal("accepted malformed new-schema ticket")
		}
		if _, err = os.Stat(filepath.Join(f.Root, j.Capture)); err != nil {
			t.Fatalf("malformed ticket changed captured original: %v", err)
		}
		if _, err = os.Stat(filepath.Join(f.Root, "a")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("malformed ticket changed target: %v", err)
		}
		if _, err = os.Stat(f.intentPath()); err != nil {
			t.Fatalf("malformed intent evidence removed: %v", err)
		}
	})
}
