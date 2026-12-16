package folder

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func newHistoryGCFixture(t *testing.T) historyInventoryFixture {
	t.Helper()
	fx := newHistoryInventoryFixture(t)
	fx.folder.Root = fx.path
	fx.folder.statePath = filepath.Join(t.TempDir(), "index.snapshot")
	return fx
}

func addHistoryGCTestRecord(t *testing.T, fx historyInventoryFixture, id historyID, event string, generation uint64, createdAt int64, before, carrier string, withSnapshot bool, state string) (historyManifest, string, string) {
	t.Helper()
	var snapshot *string
	if withSnapshot {
		snapshot = &before
	}
	m, carrierPath, snapshotPath := fx.add(t, id, "docs/"+id.String()+".txt", before, carrier, snapshot, false, state, generation, createdAt)
	m.Event = event
	writeHistoryInventoryManifest(t, fx.path, m)
	return m, carrierPath, snapshotPath
}

func historyPathExists(path string) bool {
	_, err := os.Lstat(path)
	return err == nil
}

func TestHistoryCollectRetentionAndCadence(t *testing.T) {
	fx := newHistoryGCFixture(t)
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	sevenDays := 7 * 24 * time.Hour
	thirtyDays := 30 * 24 * time.Hour

	remove7, carrier7, snapshot7 := addHistoryGCTestRecord(t, fx, historyID{1}, "replaced", 7, now.Add(-sevenDays).UnixNano(), "version7", "version7", true, "retained")
	_, carrier7Late, snapshot7Late := addHistoryGCTestRecord(t, fx, historyID{2}, "replaced", 7, now.Add(-sevenDays).Add(time.Nanosecond).UnixNano(), "version2", "version2", true, "retained")
	remove30, carrier30, snapshot30 := addHistoryGCTestRecord(t, fx, historyID{3}, "deleted", 7, now.Add(-thirtyDays).UnixNano(), "version3", "version3", true, "retained")
	_, carrier30Late, snapshot30Late := addHistoryGCTestRecord(t, fx, historyID{4}, "deleted", 7, now.Add(-thirtyDays).Add(time.Nanosecond).UnixNano(), "version4", "version4", true, "retained")
	stale, staleCarrier, staleSnapshot := addHistoryGCTestRecord(t, fx, historyID{5}, "replaced", 6, now.Add(-10*sevenDays).UnixNano(), "version5", "version5", true, "retained")
	_, protectedCarrier, protectedSnapshot := addHistoryGCTestRecord(t, fx, historyID{6}, "replaced", 7, now.Add(-10*sevenDays).UnixNano(), "version6", "version6", true, "protected-conflict")
	changed, changedCarrier, changedSnapshot := addHistoryGCTestRecord(t, fx, historyID{7}, "replaced", 7, now.Add(-sevenDays).UnixNano(), "samebody", "samebody", true, "retained")

	lateWriter, err := os.OpenFile(changedCarrier, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer lateWriter.Close()
	beforeWrite, err := lateWriter.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lateWriter.WriteAt([]byte("X"), 0); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(changedCarrier, beforeWrite.ModTime(), beforeWrite.ModTime()); err != nil {
		t.Fatal(err)
	}
	staleWriter, err := os.OpenFile(staleCarrier, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	staleStat, err := staleWriter.Stat()
	if err != nil {
		_ = staleWriter.Close()
		t.Fatal(err)
	}
	if _, err := staleWriter.WriteAt([]byte("X"), 0); err != nil {
		_ = staleWriter.Close()
		t.Fatal(err)
	}
	if err := os.Chtimes(staleCarrier, staleStat.ModTime(), staleStat.ModTime()); err != nil {
		_ = staleWriter.Close()
		t.Fatal(err)
	}
	if err := staleWriter.Close(); err != nil {
		t.Fatal(err)
	}

	deleted, err := fx.folder.collectHistory(fx.dir, now)
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 2 {
		t.Fatalf("deleted versions = %d, want exact 7d and 30d entries", deleted)
	}
	for _, path := range []string{carrier7, snapshot7, filepath.Join(fx.path, remove7.ID.manifestLeaf()), carrier30, snapshot30, filepath.Join(fx.path, remove30.ID.manifestLeaf())} {
		if historyPathExists(path) {
			t.Fatalf("expired object remains: %s", path)
		}
	}
	for _, path := range []string{carrier7Late, snapshot7Late, carrier30Late, snapshot30Late, staleCarrier, staleSnapshot, protectedCarrier, protectedSnapshot, changedCarrier, changedSnapshot} {
		if !historyPathExists(path) {
			t.Fatalf("protected or unexpired object was removed: %s", path)
		}
	}
	changedAfter, err := fx.folder.readHistoryManifest(fx.dir, changed.ID)
	if err != nil || changedAfter.State != "protected-conflict" {
		t.Fatalf("same-size late edit was not durably protected: %#v, %v", changedAfter, err)
	}
	staleAfter, err := fx.folder.readHistoryManifest(fx.dir, stale.ID)
	if err != nil || staleAfter.State != "retained" {
		t.Fatalf("stale-generation change was promoted to protected: %#v, %v", staleAfter, err)
	}
	cursor, _, hasCursor, err := fx.folder.readHistoryGCCursor(fx.dir)
	if err != nil || !hasCursor || cursor != now.UnixNano() {
		t.Fatalf("successful pass cursor = %d, present=%t, err=%v", cursor, hasCursor, err)
	}

	_, nextCarrier, nextSnapshot := addHistoryGCTestRecord(t, fx, historyID{8}, "replaced", 7, now.Add(-10*sevenDays).UnixNano(), "nextpass", "nextpass", true, "retained")
	if deleted, err = fx.folder.collectHistory(fx.dir, now.Add(24*time.Hour-time.Minute)); err != nil || deleted != 0 {
		t.Fatalf("23h59m pass = %d, %v", deleted, err)
	}
	if !historyPathExists(nextCarrier) || !historyPathExists(nextSnapshot) {
		t.Fatal("collection ran before the 24-hour boundary")
	}
	if deleted, err = fx.folder.collectHistory(fx.dir, now.Add(-time.Hour)); err != nil || deleted != 0 {
		t.Fatalf("clock rollback pass = %d, %v", deleted, err)
	}
	if deleted, err = fx.folder.collectHistory(fx.dir, now.Add(24*time.Hour)); err != nil || deleted != 3 {
		t.Fatalf("24-hour boundary pass = %d, %v", deleted, err)
	}

	_, malformedCarrier, malformedSnapshot := addHistoryGCTestRecord(t, fx, historyID{9}, "replaced", 7, now.Add(-10*sevenDays).UnixNano(), "malformed", "malformed", true, "retained")
	if err := os.WriteFile(filepath.Join(fx.path, historyGCCursorLeaf), []byte("not-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err = fx.folder.collectHistory(fx.dir, now.Add(48*time.Hour)); err == nil {
		t.Fatal("malformed GC cursor authorized a deletion")
	}
	if !historyPathExists(malformedCarrier) || !historyPathExists(malformedSnapshot) {
		t.Fatal("malformed cursor pass removed history data")
	}
}

func TestHistoryDeleteRecoveryAfterCommittedDecision(t *testing.T) {
	t.Run("replay after authorization before first unlink", func(t *testing.T) {
		fx := newHistoryGCFixture(t)
		now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
		m, carrier, snapshot := addHistoryGCTestRecord(t, fx, historyID{21}, "replaced", 7, now.Add(-7*24*time.Hour).UnixNano(), "recoverme", "recoverme", true, "retained")
		unrelated := filepath.Join(fx.path, "unrelated.keep")
		if err := os.WriteFile(unrelated, []byte("leave me"), 0o600); err != nil {
			t.Fatal(err)
		}
		fault := errors.New("crash after durable deletion decision")
		calls := 0
		fx.folder.persistHooks.syncDir = func(dir *os.File) error {
			calls++
			if err := syncDir(dir); err != nil {
				return err
			}
			if calls == 3 {
				return fault
			}
			return nil
		}
		if _, err := fx.folder.collectHistory(fx.dir, now); !errors.Is(err, fault) {
			t.Fatalf("interrupted collection error = %v", err)
		}
		deleting, err := fx.folder.readHistoryManifest(fx.dir, m.ID)
		if err != nil || deleting.State != "deleting" || !historyPathExists(carrier) || !historyPathExists(snapshot) {
			t.Fatalf("durable decision boundary = %#v, carrier=%t snapshot=%t err=%v", deleting, historyPathExists(carrier), historyPathExists(snapshot), err)
		}

		statePath := fx.folder.statePath
		binding := fx.folder.binding
		storeID := fx.folder.store.state.StoreID
		generation := fx.folder.confirmedGeneration
		root := fx.folder.Root
		_ = fx.dir.Close()
		reopenedDir, err := os.Open(fx.path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reopenedDir.Close() })
		reopened := &Folder{
			Root: root, statePath: statePath, binding: binding, confirmedGeneration: generation,
			store: &indexStore{state: storeSnapshot{StoreID: storeID}},
		}
		if err := reopened.recoverHistoryDeletes(reopenedDir); err != nil {
			t.Fatal(err)
		}
		if historyPathExists(carrier) || historyPathExists(snapshot) || historyPathExists(filepath.Join(fx.path, m.ID.manifestLeaf())) {
			t.Fatal("replay did not remove the authorized version")
		}
		if got, err := os.ReadFile(unrelated); err != nil || string(got) != "leave me" {
			t.Fatalf("unrelated history file changed: %q, %v", got, err)
		}
		if err := reopened.recoverHistoryDeletes(reopenedDir); err != nil {
			t.Fatalf("second replay was not idempotent: %v", err)
		}
		items, usage, err := reopened.historyInventory(reopenedDir)
		if err != nil || len(items) != 0 || usage.Bytes != 0 {
			t.Fatalf("inventory after replay = %#v %#v, %v", items, usage, err)
		}
	})

	t.Run("second crash after protected transition", func(t *testing.T) {
		fx := newHistoryGCFixture(t)
		now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
		m, carrier, snapshot := addHistoryGCTestRecord(t, fx, historyID{22}, "replaced", 7, now.Add(-7*24*time.Hour).UnixNano(), "lateedit", "lateedit", true, "retained")
		writer, err := os.OpenFile(carrier, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer writer.Close()
		beforeWrite, err := writer.Stat()
		if err != nil {
			t.Fatal(err)
		}
		fault := errors.New("crash after protected manifest replacement")
		calls := 0
		fx.folder.persistHooks.syncDir = func(dir *os.File) error {
			calls++
			if err := syncDir(dir); err != nil {
				return err
			}
			if calls == 4 {
				if _, err := writer.WriteAt([]byte("X"), 0); err != nil {
					return err
				}
				if err := os.Chtimes(carrier, beforeWrite.ModTime(), beforeWrite.ModTime()); err != nil {
					return err
				}
			}
			if calls == 8 {
				return fault
			}
			return nil
		}
		if _, err := fx.folder.collectHistory(fx.dir, now); !errors.Is(err, fault) {
			t.Fatalf("second crash injection error = %v", err)
		}
		partial, err := fx.folder.readHistoryManifest(fx.dir, m.ID)
		if err != nil || partial.State != "protected-conflict" || partial.Snapshot != (captureIdentity{}) || historyPathExists(snapshot) || !historyPathExists(carrier) {
			t.Fatalf("partial protected transition = %#v, carrier=%t snapshot=%t err=%v", partial, historyPathExists(carrier), historyPathExists(snapshot), err)
		}

		statePath := fx.folder.statePath
		binding := fx.folder.binding
		storeID := fx.folder.store.state.StoreID
		generation := fx.folder.confirmedGeneration
		root := fx.folder.Root
		_ = fx.dir.Close()
		reopenedDir, err := os.Open(fx.path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reopenedDir.Close() })
		reopened := &Folder{
			Root: root, statePath: statePath, binding: binding, confirmedGeneration: generation,
			store: &indexStore{state: storeSnapshot{StoreID: storeID}},
		}
		if err := reopened.recoverHistoryDeletes(reopenedDir); !errors.Is(err, errHistoryDeletePreserved) {
			t.Fatalf("replay did not report preserved carrier ambiguity: %v", err)
		}
		items, usage, err := reopened.historyInventory(reopenedDir)
		if err != nil || len(items) != 1 || items[0].Manifest.State != "protected-conflict" || items[0].Manifest.Snapshot != (captureIdentity{}) || usage.Bytes != int64(len("lateedit")) {
			t.Fatalf("inventory after second replay = %#v %#v, %v", items, usage, err)
		}
		if !historyPathExists(carrier) || historyPathExists(historyDeleteLeaf(m.ID)) {
			t.Fatal("second replay removed protected bytes or stranded deletion evidence")
		}
	})
}

func TestHistoryDeleteIdentityAndExplicitAuthority(t *testing.T) {
	t.Run("replacement inode", func(t *testing.T) {
		fx := newHistoryGCFixture(t)
		now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
		_, carrier, snapshot := addHistoryGCTestRecord(t, fx, historyID{31}, "replaced", 7, now.Add(-7*24*time.Hour).UnixNano(), "before1", "before1", true, "retained")
		replacement := filepath.Join(fx.path, "replacement")
		if err := os.WriteFile(replacement, []byte("before1"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(replacement, carrier); err != nil {
			t.Fatal(err)
		}
		if _, err := fx.folder.collectHistory(fx.dir, now); err == nil {
			t.Fatal("replacement inode passed automatic inventory verification")
		}
		if got, err := os.ReadFile(carrier); err != nil || string(got) != "before1" || !historyPathExists(snapshot) {
			t.Fatalf("replacement data or snapshot changed: %q, %v", got, err)
		}
	})

	t.Run("unaccounted missing snapshot", func(t *testing.T) {
		fx := newHistoryGCFixture(t)
		now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
		_, carrier, snapshot := addHistoryGCTestRecord(t, fx, historyID{32}, "replaced", 7, now.Add(-7*24*time.Hour).UnixNano(), "before2", "before2", true, "retained")
		if err := os.Remove(snapshot); err != nil {
			t.Fatal(err)
		}
		if _, err := fx.folder.collectHistory(fx.dir, now); err == nil {
			t.Fatal("missing promised snapshot was treated as an authorized deletion")
		}
		if !historyPathExists(carrier) {
			t.Fatal("missing snapshot caused the surviving carrier to be removed")
		}
	})

	t.Run("symlink and transient persistence error", func(t *testing.T) {
		fx := newHistoryGCFixture(t)
		now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
		_, carrier, snapshot := addHistoryGCTestRecord(t, fx, historyID{33}, "replaced", 7, now.Add(-7*24*time.Hour).UnixNano(), "before3", "before3", true, "retained")
		outside := filepath.Join(t.TempDir(), "outside")
		if err := os.WriteFile(outside, []byte("outside bytes"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(carrier); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, carrier); err != nil {
			t.Fatal(err)
		}
		if _, err := fx.folder.collectHistory(fx.dir, now); err == nil {
			t.Fatal("symlink carrier passed no-follow inventory")
		}
		if got, err := os.ReadFile(outside); err != nil || string(got) != "outside bytes" || !historyPathExists(snapshot) {
			t.Fatalf("symlink target or snapshot changed: %q, %v", got, err)
		}

		faultFixture := newHistoryGCFixture(t)
		_, faultCarrier, faultSnapshot := addHistoryGCTestRecord(t, faultFixture, historyID{34}, "replaced", 7, now.Add(-7*24*time.Hour).UnixNano(), "before4", "before4", true, "retained")
		fault := errors.New("temporary history persistence failure")
		faultFixture.folder.persistHooks.probe.Fault = func(kind, phase string, _, _ uint64) error {
			if kind == "fsync" && phase == historyDeletePersistPhase {
				return fault
			}
			return nil
		}
		if _, err := faultFixture.folder.collectHistory(faultFixture.dir, now); !errors.Is(err, fault) {
			t.Fatalf("persistence fault = %v", err)
		}
		m, err := faultFixture.folder.readHistoryManifest(faultFixture.dir, historyID{34})
		if err != nil || m.State != "retained" || !historyPathExists(faultCarrier) || !historyPathExists(faultSnapshot) {
			t.Fatalf("transient error removed or changed history: %#v, %v", m, err)
		}
	})

	t.Run("explicit protected delete only for exact ID", func(t *testing.T) {
		fx := newHistoryGCFixture(t)
		m, carrier, snapshot := addHistoryGCTestRecord(t, fx, historyID{35}, "replaced", 7, time.Now().Add(-30*24*time.Hour).UnixNano(), "original", "changed!", true, "protected-conflict")
		wrongID := historyID{36}
		if err := fx.folder.deleteHistoryItem(fx.dir, wrongID); err == nil {
			t.Fatal("explicit deletion accepted an unrelated ID")
		}
		if !historyPathExists(carrier) || !historyPathExists(snapshot) {
			t.Fatal("wrong ID deleted protected data")
		}
		generation := fx.folder.confirmedGeneration
		fx.folder.confirmedGeneration++
		if err := fx.folder.deleteHistoryItem(fx.dir, m.ID); err == nil {
			t.Fatal("explicit deletion accepted a stale generation")
		}
		if !historyPathExists(carrier) || !historyPathExists(snapshot) {
			t.Fatal("stale generation deleted protected data")
		}
		fx.folder.confirmedGeneration = generation
		if err := fx.folder.deleteHistoryItem(fx.dir, m.ID); err != nil {
			t.Fatal(err)
		}
		for _, path := range []string{carrier, snapshot, filepath.Join(fx.path, m.ID.manifestLeaf())} {
			if historyPathExists(path) {
				t.Fatalf("explicit deletion left authorized object %s", path)
			}
		}
		items, _, err := fx.folder.historyInventory(fx.dir)
		if err != nil || len(items) != 0 {
			t.Fatalf("inventory after explicit delete = %#v, %v", items, err)
		}
	})

	t.Run("late write after snapshot removal is protected", func(t *testing.T) {
		fx := newHistoryGCFixture(t)
		now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
		m, carrier, snapshot := addHistoryGCTestRecord(t, fx, historyID{37}, "replaced", 7, now.Add(-7*24*time.Hour).UnixNano(), "latewrite", "latewrite", true, "retained")
		writer, err := os.OpenFile(carrier, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer writer.Close()
		beforeWrite, err := writer.Stat()
		if err != nil {
			t.Fatal(err)
		}
		calls := 0
		fx.folder.persistHooks.syncDir = func(dir *os.File) error {
			calls++
			if err := syncDir(dir); err != nil {
				return err
			}
			if calls == 4 {
				if _, err := writer.WriteAt([]byte("X"), 0); err != nil {
					return err
				}
				return os.Chtimes(carrier, beforeWrite.ModTime(), beforeWrite.ModTime())
			}
			return nil
		}
		if _, err := fx.folder.collectHistory(fx.dir, now); !errors.Is(err, errHistoryDeletePreserved) {
			t.Fatalf("late write was not surfaced as preserved: %v", err)
		}
		protected, err := fx.folder.readHistoryManifest(fx.dir, m.ID)
		if err != nil || protected.State != "protected-conflict" || protected.Snapshot != (captureIdentity{}) {
			t.Fatalf("late-write transition = %#v, %v", protected, err)
		}
		if !historyPathExists(carrier) || historyPathExists(snapshot) || historyPathExists(filepath.Join(fx.path, historyDeleteLeaf(m.ID))) {
			t.Fatal("late edit was deleted or left a stranded authorization marker")
		}
		items, usage, err := fx.folder.historyInventory(fx.dir)
		if err != nil || len(items) != 1 || items[0].Manifest.State != "protected-conflict" || usage.Bytes != int64(len("latewrite")) {
			t.Fatalf("inventory after late-write protection = %#v %#v, %v", items, usage, err)
		}
		var st unix.Stat_t
		if err := unix.Fstatat(int(fx.dir.Fd()), m.ID.carrierLeaf(), &st, unix.AT_SYMLINK_NOFOLLOW); err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG {
			t.Fatalf("surviving carrier is not a regular file: %v", err)
		}
	})
}

func TestHistoryDeleteReplayRejectsChangedAuthority(t *testing.T) {
	for _, operation := range []string{"gc", "manual"} {
		for _, authority := range []string{"generation", "store", "binding"} {
			t.Run(operation+"/"+authority, func(t *testing.T) {
				fx := newHistoryGCFixture(t)
				now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
				m, _, _ := addHistoryGCTestRecord(t, fx, historyID{41}, "replaced", 7, now.Add(-7*24*time.Hour).UnixNano(), "authority", "authority", true, "retained")
				fault := errors.New("stop after committed deletion authorization")
				calls := 0
				fx.folder.persistHooks.syncDir = func(dir *os.File) error {
					calls++
					if err := syncDir(dir); err != nil {
						return err
					}
					if calls == 3 {
						return fault
					}
					return nil
				}
				var startErr error
				if operation == "gc" {
					_, startErr = fx.folder.collectHistory(fx.dir, now)
				} else {
					startErr = fx.folder.deleteHistoryItem(fx.dir, m.ID)
				}
				if !errors.Is(startErr, fault) {
					t.Fatalf("interrupted %s deletion = %v", operation, startErr)
				}
				marker, markerFile, err := fx.folder.readHistoryDeleteMarker(fx.dir, m.ID)
				if err != nil {
					t.Fatal(err)
				}
				if err := markerFile.Close(); err != nil {
					t.Fatal(err)
				}
				if !marker.Committed {
					t.Fatal("injected interruption did not leave committed authorization")
				}

				paths := []string{
					filepath.Join(fx.path, m.ID.carrierLeaf()),
					filepath.Join(fx.path, m.ID.snapshotLeaf()),
					filepath.Join(fx.path, m.ID.manifestLeaf()),
					filepath.Join(fx.path, historyDeleteLeaf(m.ID)),
				}
				before := make([][]byte, len(paths))
				for i, path := range paths {
					before[i], err = os.ReadFile(path)
					if err != nil {
						t.Fatalf("read pre-replay artifact %s: %v", path, err)
					}
				}

				originalGeneration := fx.folder.confirmedGeneration
				originalStoreID := fx.folder.store.state.StoreID
				originalBinding := fx.folder.binding
				switch authority {
				case "generation":
					fx.folder.confirmedGeneration++
				case "store":
					changedStoreID := originalStoreID
					changedStoreID[0] ^= 0xff
					fx.folder.store.state.StoreID = changedStoreID
				case "binding":
					fx.folder.binding.Inode++
				}

				var replayErr error
				if operation == "gc" {
					_, replayErr = fx.folder.collectHistory(fx.dir, now)
				} else {
					replayErr = fx.folder.deleteHistoryItem(fx.dir, m.ID)
				}
				if replayErr == nil {
					t.Fatalf("%s replay accepted changed %s authority", operation, authority)
				}
				for i, path := range paths {
					after, readErr := os.ReadFile(path)
					if readErr != nil || !bytes.Equal(after, before[i]) {
						t.Fatalf("changed authority altered artifact %s: %v", path, readErr)
					}
				}

				fx.folder.confirmedGeneration = originalGeneration
				fx.folder.store.state.StoreID = originalStoreID
				fx.folder.binding = originalBinding
				if err := fx.folder.recoverHistoryDeletes(fx.dir); err != nil {
					t.Fatalf("recovery after restoring authority: %v", err)
				}
				for _, path := range paths {
					if historyPathExists(path) {
						t.Fatalf("restored-authority recovery left %s", path)
					}
				}
			})
		}
	}
}

func TestHistoryDeleteSnapshotRevalidation(t *testing.T) {
	fx := newHistoryGCFixture(t)
	m, _, snapshot := addHistoryGCTestRecord(t, fx, historyID{42}, "replaced", 7, time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC).UnixNano(), "snapshot", "carrier", true, "retained")
	expected, err := inspectHistoryDeleteObject(fx.dir, m.ID.snapshotLeaf(), m.Snapshot, fx.folder.deviceMap())
	if err != nil {
		t.Fatal(err)
	}
	writer, err := os.OpenFile(snapshot, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	beforeWrite, err := writer.Stat()
	if err != nil {
		_ = writer.Close()
		t.Fatal(err)
	}
	if _, err := writer.WriteAt([]byte("X"), 0); err != nil {
		_ = writer.Close()
		t.Fatal(err)
	}
	if err := os.Chtimes(snapshot, beforeWrite.ModTime(), beforeWrite.ModTime()); err != nil {
		_ = writer.Close()
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if err := unlinkVerifiedHistorySnapshot(fx.dir, expected, fx.folder.deviceMap()); err == nil {
		t.Fatal("snapshot edit after the earlier observation was unlinked")
	}
	if got, err := os.ReadFile(snapshot); err != nil || string(got) != "Xnapshot" {
		t.Fatalf("changed snapshot was not preserved: %q, %v", got, err)
	}
}
