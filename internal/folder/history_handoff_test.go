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
			carrierID, err := historyFileIdentity(carrier, deviceMap{})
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
				snapshot, snapshotErr := openHistoryIdentity(dir, manifest.ID.snapshotLeaf(), manifest.Snapshot, deviceMap{})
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
		f.scanMu.Lock()
		err = f.recoverApplyIntent()
		f.scanMu.Unlock()
		if err == nil {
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

func TestHistoryUnreferencedStageBlocksAndPreservesSubstitution(t *testing.T) {
	fixture := newHistoryApplyFixture(t, false)
	id, err := newHistoryID()
	if err != nil {
		t.Fatal(err)
	}
	dir, err := fixture.f.openHistoryDir(true)
	if err != nil {
		t.Fatal(err)
	}
	if err = dir.Close(); err != nil {
		t.Fatal(err)
	}
	stagePath := filepath.Join(fixture.root, historyDir, id.stageLeaf())
	if err = os.WriteFile(stagePath, []byte("first stage"), 0600); err != nil {
		t.Fatal(err)
	}
	old, err := os.Open(stagePath)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(stagePath); err != nil {
		old.Close()
		t.Fatal(err)
	}
	if err = os.WriteFile(stagePath, []byte("substituted object"), 0600); err != nil {
		old.Close()
		t.Fatal(err)
	}
	substituted, err := os.Stat(stagePath)
	if err != nil {
		old.Close()
		t.Fatal(err)
	}
	if err = old.Close(); err != nil {
		t.Fatal(err)
	}
	if err = fixture.closeFolder(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(fixture.root, fixture.statePath, "A", nil)
	if err != nil {
		t.Fatal("open with ambiguous stage:", err)
	}
	defer reopened.Close()
	blocked := reopened.Blocked()
	if blocked == nil || blocked.Code != "history_stage_ambiguous" || !strings.Contains(blocked.Message, "preserved") {
		t.Fatalf("ambiguous stage did not persist an actionable block: %+v", blocked)
	}
	after, err := os.Stat(stagePath)
	if err != nil || !os.SameFile(substituted, after) {
		t.Fatalf("substituted stage was removed or replaced: %v", err)
	}
	body, err := os.ReadFile(stagePath)
	if err != nil || string(body) != "substituted object" {
		t.Fatalf("substituted stage changed: %q %v", body, err)
	}
}

func TestHistoryCancellationRemovesOwnedStage(t *testing.T) {
	fixture := newHistoryApplyFixture(t, false)
	st := step{l: &fixture.before, r: fixture.remote, act: take}
	demand, footprint, _, err := stepNeedsHistoryAdmission(context.Background(), st)
	if err != nil {
		t.Fatal(err)
	}
	st.history, err = fixture.f.reserveHistory(context.Background(), []historyDemand{demand}, footprint)
	if err != nil {
		t.Fatal(err)
	}
	staged, err := fixture.f.stageApply(context.Background(), st, bodyFetch("new"))
	if err != nil {
		fixture.f.releaseHistoryReservation(st.history)
		t.Fatal(err)
	}
	staged.reservation = st.history
	if staged.history == nil {
		staged.close(fixture.f)
		t.Fatal("live replacement did not retain its history ticket")
	}
	stagePath := filepath.Join(fixture.root, historyDir, staged.history.ID.stageLeaf())
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = fixture.f.submitApply(ctx, "peer", fixture.f.ConfirmedGeneration(), st, staged); !errors.Is(err, context.Canceled) {
		staged.close(fixture.f)
		fixture.f.DrainApply()
		t.Fatalf("canceled submission returned %v", err)
	}
	staged.close(fixture.f)
	fixture.f.DrainApply()
	if staged.history.Snapshot != (captureIdentity{}) {
		if _, err = os.Lstat(stagePath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("canceled stage remains: %v", err)
		}
	}
}

func TestHistoryEqualContentDoesNotCreateSnapshot(t *testing.T) {
	fixture := newHistoryApplyFixture(t, false)
	remote := fixture.before
	remote.Version = fixture.before.Version.Copy()
	remote.Version["peer"]++
	remote.ModTime++
	local, err := fixture.f.root.openRead("x")
	if err != nil {
		t.Fatal(err)
	}
	info, err := local.Stat()
	if err != nil {
		local.Close()
		t.Fatal(err)
	}
	ticket, err := fixture.f.stageHistorySnapshot(step{l: &fixture.before, r: remote, act: take}, "x", fixture.before.Hash, local, info)
	local.Close()
	if err != nil {
		t.Fatal(err)
	}
	if ticket == nil {
		t.Fatal("expected an ordinary capture ticket")
	}
	if ticket.Snapshot != (captureIdentity{}) || ticket.stage != nil {
		t.Fatalf("equal-content update created a CoW snapshot: %+v", ticket.Snapshot)
	}
	stagePath := filepath.Join(fixture.root, historyDir, ticket.ID.stageLeaf())
	if _, err = os.Lstat(stagePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("equal-content update left a stage: %v", err)
	}
	ticket.close(fixture.f)
}

func TestHistoryRollbackConflictRetainsTicketForReplayCleanup(t *testing.T) {
	fixture := newHistoryApplyFixture(t, false)
	f := fixture.f
	local, err := f.root.openRead("x")
	if err != nil {
		t.Fatal(err)
	}
	info, err := local.Stat()
	if err != nil {
		local.Close()
		t.Fatal(err)
	}
	ticket, err := f.stageHistorySnapshot(step{l: &fixture.before, r: fixture.remote, act: take}, "x", fixture.before.Hash, local, info)
	if err != nil {
		local.Close()
		t.Fatal(err)
	}
	identity, err := historyFileIdentity(local, deviceMap{})
	local.Close()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if ticket.stage != nil {
			_ = ticket.stage.Close()
		}
		if ticket.dir != nil {
			_ = ticket.dir.Close()
		}
	}()
	held, err := os.OpenFile(filepath.Join(fixture.root, "x"), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if held != nil {
			_ = held.Close()
		}
	}()
	c, err := f.root.prepareCapture("x")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.savedIdentity = &identity
	state := f.store.state
	g := groupIntent{
		Schema: groupIntentHistorySchema, StoreID: state.StoreID, TxID: [16]byte{91},
		BaseGeneration: state.Generation, Generation: state.Generation + 1,
		ConfirmedGeneration: f.confirmedGeneration, Binding: f.binding, Clock: state.Clock,
		Entries: []groupIntentEntry{{
			Target: "x", Capture: c.Recovery, Before: &fixture.before, After: &fixture.remote,
			Identity: identity, History: ticket,
		}},
	}
	if err = f.writeGroupRecovery(g); err != nil {
		t.Fatal(err)
	}
	if err = c.take(); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(fixture.root, "x"), []byte("new"), 0600); err != nil {
		t.Fatal(err)
	}
	historyDirFile, err := f.openHistoryDir(false)
	if err != nil {
		t.Fatal(err)
	}
	historyInfo, err := historyDirFile.Stat()
	if err != nil {
		historyDirFile.Close()
		t.Fatal(err)
	}
	if err = historyDirFile.Close(); err != nil {
		t.Fatal(err)
	}
	historySyncs := 0
	f.persistHooks.syncDir = func(dir *os.File) error {
		info, statErr := dir.Stat()
		if statErr != nil {
			return statErr
		}
		if os.SameFile(historyInfo, info) {
			historySyncs++
			if historySyncs == 1 {
				return errors.New("interrupt after rollback stage unlink")
			}
		}
		return syncDir(dir)
	}
	if err = f.recoverGroup(g, state, nil); err == nil {
		t.Fatal("recovery ignored the injected post-rename interruption")
	}
	f.persistHooks.syncDir = nil
	pending := readGroupIntent(t, f)
	if ticket.Snapshot != (captureIdentity{}) {
		if _, err = os.Lstat(filepath.Join(fixture.root, historyDir, ticket.ID.stageLeaf())); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("interrupted rollback did not unlink the stage first: %v", err)
		}
	}
	if pending.Entries[0].History == nil || pending.Entries[0].Conflict == "" {
		t.Fatalf("rollback conflict lost its durable ticket: %+v", pending.Entries[0])
	}
	conflictPath := filepath.Join(fixture.root, filepath.FromSlash(pending.Entries[0].Conflict))
	if _, err = os.Stat(conflictPath); err != nil {
		t.Fatalf("rollback did not protect the captured original: %v", err)
	}
	if ticket.stage != nil {
		_ = ticket.stage.Close()
		ticket.stage = nil
	}
	if ticket.dir != nil {
		_ = ticket.dir.Close()
		ticket.dir = nil
	}
	if err = fixture.closeFolder(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(fixture.root, fixture.statePath, "A", nil)
	if err != nil {
		t.Fatal("replay of rollback conflict:", err)
	}
	defer reopened.Close()
	if blocked := reopened.Blocked(); blocked != nil {
		t.Fatalf("rollback replay blocked the root: %+v", blocked)
	}
	if ticket.Snapshot != (captureIdentity{}) {
		stagePath := filepath.Join(fixture.root, historyDir, ticket.ID.stageLeaf())
		if _, err = os.Lstat(stagePath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("rollback replay left a valid private stage: %v", err)
		}
		for _, leaf := range []string{ticket.ID.snapshotLeaf(), ticket.ID.manifestLeaf(), ticket.ID.carrierLeaf()} {
			if _, err = os.Lstat(filepath.Join(fixture.root, historyDir, leaf)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("rollback replay finalized ordinary history %q: %v", leaf, err)
			}
		}
	}
	if n, writeErr := held.WriteAt([]byte("late"), 0); writeErr != nil || n != 4 {
		t.Fatalf("late write through captured descriptor: %d %v", n, writeErr)
	}
	if err = held.Sync(); err != nil {
		t.Fatal(err)
	}
	if err = held.Close(); err != nil {
		t.Fatal(err)
	}
	held = nil
	if body, readErr := os.ReadFile(conflictPath); readErr != nil || string(body) != "late" {
		t.Fatalf("rollback conflict lost late writes: %q %v", body, readErr)
	}
	if body, readErr := os.ReadFile(filepath.Join(fixture.root, "x")); readErr != nil || string(body) != "new" {
		t.Fatalf("rollback changed the replacement target: %q %v", body, readErr)
	}
}

func TestHistoryRollbackPartialCleanupReopensWithoutDuplicateConflicts(t *testing.T) {
	fixture := newHistoryApplyFixture(t, false)
	f := fixture.f
	if err := os.WriteFile(filepath.Join(fixture.root, "y"), []byte("old-y"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	beforeY, _, ok := f.Lookup("y")
	if !ok || beforeY.Deleted {
		t.Fatal("second rollback source missing")
	}
	versionY := beforeY.Version.Copy()
	versionY["peer"]++
	afterY := incoming("new-y", versionY, int64(time.Unix(200, 0).UnixNano()))
	afterY.Name = "y"

	type rollbackItem struct {
		before   FileInfo
		after    FileInfo
		ticket   *historyTicket
		capture  *capture
		identity captureIdentity
	}
	makeItem := func(name string, before, after FileInfo) *rollbackItem {
		t.Helper()
		local, err := f.root.openRead(name)
		if err != nil {
			t.Fatal(err)
		}
		info, err := local.Stat()
		if err != nil {
			local.Close()
			t.Fatal(err)
		}
		ticket, err := f.stageHistorySnapshot(step{l: &before, r: after, act: take}, name, before.Hash, local, info)
		if err != nil {
			local.Close()
			t.Fatal(err)
		}
		identity, err := historyFileIdentity(local, deviceMap{})
		local.Close()
		if err != nil {
			t.Fatal(err)
		}
		c, err := f.root.prepareCapture(name)
		if err != nil {
			ticket.close(f)
			t.Fatal(err)
		}
		c.savedIdentity = &identity
		item := &rollbackItem{before: before, after: after, ticket: ticket, capture: c, identity: identity}
		t.Cleanup(func() {
			if item.ticket.stage != nil {
				_ = item.ticket.stage.Close()
			}
			if item.ticket.dir != nil {
				_ = item.ticket.dir.Close()
			}
			_ = item.capture.Close()
		})
		return item
	}
	items := []*rollbackItem{
		makeItem("x", fixture.before, fixture.remote),
		makeItem("y", beforeY, afterY),
	}
	held, err := os.OpenFile(filepath.Join(fixture.root, "x"), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if held != nil {
			_ = held.Close()
		}
	}()
	state := f.store.state
	g := groupIntent{
		Schema: groupIntentHistorySchema, StoreID: state.StoreID, TxID: [16]byte{92},
		BaseGeneration: state.Generation, Generation: state.Generation + 1,
		ConfirmedGeneration: f.confirmedGeneration, Binding: f.binding, Clock: state.Clock,
	}
	for _, item := range items {
		g.Entries = append(g.Entries, groupIntentEntry{
			Target: item.before.Name, Capture: item.capture.Recovery,
			Before: &item.before, After: &item.after, Identity: item.identity, History: item.ticket,
		})
	}
	if err = f.writeGroupRecovery(g); err != nil {
		t.Fatal(err)
	}
	for i, item := range items {
		if err = item.capture.take(); err != nil {
			t.Fatal(err)
		}
		body := "new"
		if i == 1 {
			body = "new-y"
		}
		if err = os.WriteFile(filepath.Join(fixture.root, item.before.Name), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	dir, err := f.openHistoryDir(false)
	if err != nil {
		t.Fatal(err)
	}
	dirInfo, err := dir.Stat()
	if err != nil {
		dir.Close()
		t.Fatal(err)
	}
	if err = dir.Close(); err != nil {
		t.Fatal(err)
	}
	historySyncs := 0
	f.persistHooks.syncDir = func(d *os.File) error {
		info, statErr := d.Stat()
		if statErr != nil {
			return statErr
		}
		if os.SameFile(dirInfo, info) {
			historySyncs++
			if historySyncs == 1 {
				return errors.New("interrupt after first rollback stage unlink")
			}
		}
		return syncDir(d)
	}
	if err = f.recoverGroup(g, state, nil); err == nil {
		t.Fatal("recovery ignored the partial-cleanup interruption")
	}
	f.persistHooks.syncDir = nil
	if historySyncs != 1 {
		t.Fatalf("history cleanup sync count %d, want one interrupted flush", historySyncs)
	}
	pending := readGroupIntent(t, f)
	if len(pending.Entries) != 2 {
		t.Fatalf("partial cleanup intent has %d entries", len(pending.Entries))
	}
	conflicts := make(map[string]string, len(items))
	for i, item := range items {
		entry := pending.Entries[i]
		if entry.History == nil || entry.Conflict == "" {
			t.Fatalf("partial cleanup lost ticket or conflict: %+v", entry)
		}
		conflicts[item.before.Name] = filepath.Join(fixture.root, filepath.FromSlash(entry.Conflict))
		if i == 0 && item.ticket.Snapshot != (captureIdentity{}) {
			if _, err = os.Lstat(filepath.Join(fixture.root, historyDir, item.ticket.ID.stageLeaf())); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("first stage was not unlinked before interruption: %v", err)
			}
		}
		if i == 1 && item.ticket.Snapshot != (captureIdentity{}) {
			if _, err = os.Lstat(filepath.Join(fixture.root, historyDir, item.ticket.ID.stageLeaf())); err != nil {
				t.Fatalf("second stage did not remain for replay: %v", err)
			}
		}
		if item.ticket.stage != nil {
			_ = item.ticket.stage.Close()
			item.ticket.stage = nil
		}
		if item.ticket.dir != nil {
			_ = item.ticket.dir.Close()
			item.ticket.dir = nil
		}
	}
	if err = fixture.closeFolder(); err != nil {
		t.Fatal(err)
	}
	verifyReplay := func(folder *Folder) {
		t.Helper()
		if blocked := folder.Blocked(); blocked != nil {
			t.Fatalf("rollback replay blocked the root: %+v", blocked)
		}
		if _, statErr := os.Stat(folder.intentPath()); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("rollback replay left intent: %v", statErr)
		}
		for i, item := range items {
			body, readErr := os.ReadFile(conflicts[item.before.Name])
			want := "old"
			if i == 1 {
				want = "old-y"
			}
			if readErr != nil || string(body) != want {
				t.Fatalf("protected original %s: %q %v", item.before.Name, body, readErr)
			}
			targetBody, readErr := os.ReadFile(filepath.Join(fixture.root, item.before.Name))
			wantTarget := "new"
			if i == 1 {
				wantTarget = "new-y"
			}
			if readErr != nil || string(targetBody) != wantTarget {
				t.Fatalf("replacement target %s: %q %v", item.before.Name, targetBody, readErr)
			}
			prefix := item.before.Name + ".sync-conflict-recovery-"
			count := 0
			entries, readErr := os.ReadDir(fixture.root)
			if readErr != nil {
				t.Fatal(readErr)
			}
			for _, entry := range entries {
				if strings.HasPrefix(entry.Name(), prefix) {
					count++
				}
			}
			if count != 1 {
				t.Fatalf("found %d conflicts for %s, want exactly one", count, item.before.Name)
			}
			if item.ticket.Snapshot != (captureIdentity{}) {
				stagePath := filepath.Join(fixture.root, historyDir, item.ticket.ID.stageLeaf())
				if _, statErr := os.Lstat(stagePath); !errors.Is(statErr, os.ErrNotExist) {
					t.Fatalf("rollback replay left stage for %s: %v", item.before.Name, statErr)
				}
			}
		}
		if manifests := historyManifests(t, folder); len(manifests) != 0 {
			t.Fatalf("rollback replay created ordinary history: %+v", manifests)
		}
	}
	first, err := Open(fixture.root, fixture.statePath, "A", nil)
	if err != nil {
		t.Fatal("first replay after partial cleanup:", err)
	}
	verifyReplay(first)
	if err = first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := Open(fixture.root, fixture.statePath, "A", nil)
	if err != nil {
		t.Fatal("repeated reopen after rollback cleanup:", err)
	}
	verifyReplay(second)
	defer second.Close()
	if n, writeErr := held.WriteAt([]byte("late"), 0); writeErr != nil || n != 4 {
		t.Fatalf("late write through held original descriptor: %d %v", n, writeErr)
	}
	if err = held.Sync(); err != nil {
		t.Fatal(err)
	}
	if err = held.Close(); err != nil {
		t.Fatal(err)
	}
	held = nil
	if body, readErr := os.ReadFile(conflicts["x"]); readErr != nil || string(body) != "late" {
		t.Fatalf("late write did not remain on the protected inode: %q %v", body, readErr)
	}
}
func TestHistoryInventoryWaitsForRegisteredStageWithoutHoldingStageLock(t *testing.T) {
	fixture := newHistoryApplyFixture(t, false)
	dir, err := fixture.f.openHistoryDir(true)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	id := historyID{14}
	leaf := id.stageLeaf()
	stagePath := filepath.Join(fixture.root, historyDir, leaf)
	if err := os.WriteFile(stagePath, []byte("private stage"), 0o600); err != nil {
		t.Fatal(err)
	}
	identity, exists, err := historyLeafIdentity(dir, leaf, deviceMap{})
	if err != nil || !exists {
		t.Fatalf("stage identity = %#v, exists=%v, err=%v", identity, exists, err)
	}
	fixture.f.saveMu.Lock()
	key, err := fixture.f.historyPolicyKeyLocked()
	fixture.f.saveMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	settled := make(chan struct{})
	fixture.f.historyStageMu.Lock()
	fixture.f.historyStages = make(map[historyID]historyStageRegistration)
	fixture.f.historyStages[id] = historyStageRegistration{
		key: key, binding: key.binding, settled: settled,
	}
	fixture.f.historyStageMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		close(started)
		_, inventoryErr := fixture.f.historyInventoryEntriesLocked(ctx, dir, &key)
		result <- inventoryErr
	}()
	<-started
	select {
	case err := <-result:
		t.Fatalf("inventory did not wait for live stage identity: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	updated := make(chan struct{})
	go func() {
		fixture.f.historyStageMu.Lock()
		registration := fixture.f.historyStages[id]
		registration.identity = identity
		registration.ready = true
		close(registration.settled)
		registration.settled = nil
		fixture.f.historyStages[id] = registration
		fixture.f.historyStageMu.Unlock()
		close(updated)
	}()
	select {
	case <-updated:
	case <-ctx.Done():
		t.Fatal("live stage update deadlocked on inventory lock")
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("inventory after stage registration completed: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("inventory deadlocked while waiting for a live stage")
	}
	fixture.f.historyStageMu.Lock()
	delete(fixture.f.historyStages, id)
	fixture.f.historyStageMu.Unlock()
	if err := os.Remove(stagePath); err != nil {
		t.Fatal(err)
	}
}
