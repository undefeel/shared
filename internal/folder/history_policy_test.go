package folder

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func addHistoryPolicyManifest(t *testing.T, fx *historyAPIFixture, id historyID, before FileInfo, carrier string) (historyManifest, string) {
	t.Helper()
	carrierPath := filepath.Join(fx.folder.Root, historyDir, id.carrierLeaf())
	carrierID := writeHistoryAPIObject(t, carrierPath, carrier, 0o640)
	manifest := historyManifest{
		Schema: historyManifestSchema, ID: id, StoreID: fx.folder.store.state.StoreID,
		TxID: [16]byte{1, id[0]}, Ordinal: int(id[0]), Binding: fx.folder.binding,
		ConfirmedGeneration: fx.folder.ConfirmedGeneration(), Before: before,
		Event: "replaced", CreatedAt: time.Now().UnixNano(), Carrier: carrierID, State: "retained",
	}
	writeHistoryAPIManifest(t, filepath.Join(fx.folder.Root, historyDir), manifest)
	return manifest, carrierPath
}

func historyPolicyTestDemand(name string, bytes int64) historyDemand {
	return historyDemand{
		Name: name, Bytes: bytes,
		Before: FileInfo{Name: name, Size: 1, Hash: strings.Repeat("0", 64), Version: Vector{"peer": 1}},
	}
}

func setHistoryPolicyVolume(f *Folder, available, total uint64) {
	f.historyPolicy.volume = func(*os.File) (historyPolicyVolume, error) {
		floor := total / 10
		if total%10 != 0 {
			floor++
		}
		return historyPolicyVolume{available: available, total: total, floor: floor}, nil
	}
}
func TestHistoryPolicyFirstDemandCreatesVerifiedDirectoryAfterOpen(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "root")
	if err := os.Mkdir(root, 0o755); err != nil {
		t.Fatal(err)
	}
	folder, err := Open(root, filepath.Join(base, "index.json"), "history-policy-test", log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	defer folder.Close()
	setHistoryPolicyVolume(folder, 110, 1000)
	historyDirPath := filepath.Join(root, historyDir)
	if err := folder.MaintainHistory(context.Background()); err != nil {
		t.Fatalf("maintenance on empty startup: %v", err)
	}
	if _, err := os.Lstat(historyDirPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("empty startup created history storage: %v", err)
	}

	undercharged := historyPolicyTestDemand("docs/first.txt", 1)
	undercharged.Bytes = 0
	if _, err := folder.reserveHistory(context.Background(), []historyDemand{undercharged}, 6); err == nil {
		t.Fatal("accepted a reservation smaller than the original")
	}
	if _, err := os.Lstat(historyDirPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rejected demand created history storage: %v", err)
	}
	first, err := folder.reserveHistory(context.Background(), []historyDemand{historyPolicyTestDemand("docs/first.txt", 1)}, 6)
	if err != nil {
		t.Fatalf("first destructive admission failed: %v", err)
	}
	defer folder.releaseHistoryReservation(first)
	if _, err := os.Lstat(historyDirPath); err != nil {
		t.Fatalf("first admission did not create owned history storage: %v", err)
	}
	if _, err := folder.reserveHistory(context.Background(), []historyDemand{historyPolicyTestDemand("docs/second.txt", 1)}, 6); err == nil {
		t.Fatal("directory creation reset the first reservation's budget lifetime")
	} else {
		requireHistoryError(t, err, HistoryCapacity)
	}
	folder.releaseHistoryReservation(first)
	retry, err := folder.reserveHistory(context.Background(), []historyDemand{historyPolicyTestDemand("docs/second.txt", 1)}, 10)
	if err != nil {
		t.Fatalf("released reservation did not permit exact-floor retry: %v", err)
	}
	folder.releaseHistoryReservation(retry)
}

func TestHistoryPolicyDoesNotForgetMissingKnownDirectory(t *testing.T) {
	fixture := newHistoryAPIFixture(t)
	setHistoryPolicyVolume(fixture.folder, 1<<40, 2<<40)

	receipt, err := fixture.folder.reserveHistory(context.Background(), nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	fixture.folder.releaseHistoryReservation(receipt)
	historyPath := filepath.Join(fixture.root, historyDir)
	if err := os.RemoveAll(historyPath); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.folder.reserveHistory(context.Background(), nil, 0); err == nil {
		t.Fatal("missing previously inventoried history directory was adopted as empty")
	} else {
		requireHistoryError(t, err, HistoryUnavailable)
	}
	if _, err := os.Lstat(historyPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing known history directory was recreated: %v", err)
	}
	if status := fixture.folder.HistoryStatus(); !status.Blocked {
		t.Fatalf("missing known history directory did not block policy: %#v", status)
	}
}

func TestHistoryPolicySharedReservationsAndStatus(t *testing.T) {
	t.Run("cached inventory", historyPolicyCachesVerifiedInventoryAndStatus)
	t.Run("concurrent reservations", historyPolicyConcurrentReservationsShareCapacity)
}

func TestHistoryMaintenanceGCFailureBlocksCachedStatus(t *testing.T) {
	fx := newHistoryAPIFixture(t)
	setHistoryPolicyVolume(fx.folder, 1<<40, 2<<40)
	fx.add(t, historyID{6}, "docs/file.txt", "before", "before", true, false, "retained", time.Now().UnixNano())

	var inspections, volumeReads atomic.Int32
	fx.folder.historyPolicy.inspect = func(f *Folder, dir *os.File, manifest historyManifest) (historyItem, error) {
		inspections.Add(1)
		return f.inspectHistoryItem(dir, manifest)
	}
	volume := fx.folder.historyPolicy.volume
	fx.folder.historyPolicy.volume = func(root *os.File) (historyPolicyVolume, error) {
		volumeReads.Add(1)
		return volume(root)
	}
	receipt, err := fx.folder.reserveHistory(context.Background(), nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	fx.folder.releaseHistoryReservation(receipt)
	before := fx.folder.HistoryStatus()
	if before.Blocked || before.Versions != 1 || before.LogicalBytes != 6 {
		t.Fatalf("verified history status = %#v", before)
	}

	fault := errors.New("injected GC cursor persistence failure")
	fx.folder.SetPersistenceProbe(PersistenceProbe{Fault: func(kind, phase string, _, _ uint64) error {
		if kind == "fsync" && phase == historyGCCursorPhase {
			return fault
		}
		return nil
	}})
	if err := fx.folder.MaintainHistory(context.Background()); !errors.Is(err, fault) {
		t.Fatalf("maintenance error = %v, want injected persistence failure", err)
	}
	blocked := fx.folder.HistoryStatus()
	if !blocked.Blocked || blocked.ReasonCode == "" || blocked.Versions != before.Versions || blocked.LogicalBytes != before.LogicalBytes {
		t.Fatalf("failed maintenance status = %#v, want blocked with verified usage", blocked)
	}
	beforeStatusReads := [2]int32{inspections.Load(), volumeReads.Load()}
	_ = fx.folder.HistoryStatus()
	_ = fx.folder.HistoryStatus()
	if inspections.Load() != beforeStatusReads[0] || volumeReads.Load() != beforeStatusReads[1] {
		t.Fatal("cached history status performed inventory or volume I/O")
	}

	fx.folder.SetPersistenceProbe(PersistenceProbe{})
	if err := fx.folder.MaintainHistory(context.Background()); err != nil {
		t.Fatalf("maintenance retry: %v", err)
	}
	recovered := fx.folder.HistoryStatus()
	if recovered.Blocked || recovered.Versions != before.Versions || recovered.LogicalBytes != before.LogicalBytes {
		t.Fatalf("status after successful maintenance retry = %#v", recovered)
	}
}

func TestWriteAccountingConcurrentHistoryPublishAndGC(t *testing.T) {
	fx := newHistoryAPIFixture(t)
	f := fx.folder
	setHistoryPolicyVolume(f, 1<<40, 2<<40)
	now := time.Now()
	var clock atomic.Int64
	clock.Store(now.UnixNano())
	var measurement PersistenceMeasurement
	probe := measurement.Probe()
	probe.ClockNow = func() time.Time {
		return time.Unix(0, clock.Load())
	}
	f.SetPersistenceProbe(probe)
	expired := historyID{88}
	fx.add(t, expired, "expired/file.txt", "old history", "old history", false, false, "retained", now.Add(-8*24*time.Hour).UnixNano())

	name := "docs/published.txt"
	path := filepath.Join(f.Root, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("before"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	current, _, ok := f.Lookup(name)
	if !ok || current.Deleted {
		t.Fatalf("published file missing from index: %+v", current)
	}
	next := []byte("after publication")
	digest := sha256.Sum256(next)
	record := current
	record.Version = current.Version.Copy()
	record.Version["accounting-writer"]++
	record.Size = int64(len(next))
	record.ModTime = time.Now().Add(time.Second).UnixNano()
	record.Hash = hex.EncodeToString(digest[:])
	record.Deleted = false
	before := f.WriteStats()
	clock.Store(now.Add(31 * 24 * time.Hour).UnixNano())

	start := make(chan struct{})
	results := make(chan error, 2)
	go func() {
		<-start
		fetch := func(_ context.Context, _ FileInfo, w io.Writer) error {
			_, err := w.Write(next)
			return err
		}
		applied, failed := f.ApplyRemoteResults(context.Background(), "accounting-writer", []FileInfo{record}, fetch, nil, nil)
		if applied != 1 || failed != 0 {
			results <- errors.New("concurrent history publish did not apply exactly one file")
			return
		}
		results <- nil
	}()
	go func() {
		<-start
		results <- f.MaintainHistory(context.Background())
	}()

	snapshotStop, snapshotDone := make(chan struct{}), make(chan struct{})
	var snapshotFailed atomic.Bool
	go func() {
		defer close(snapshotDone)
		previous := f.WriteStats()
		for {
			current := f.WriteStats()
			if !writeStatsMonotonic(previous, current) {
				snapshotFailed.Store(true)
			}
			previous = current
			_ = f.HistoryStatus()
			_, _ = measurement.Snapshot()
			select {
			case <-snapshotStop:
				return
			default:
			}
		}
	}()
	close(start)
	for range 2 {
		if err := <-results; err != nil {
			t.Error(err)
		}
	}
	close(snapshotStop)
	<-snapshotDone
	if snapshotFailed.Load() {
		t.Fatal("concurrent write snapshots were not monotonic")
	}
	after := f.WriteStats()
	measuredBytes, _ := measurement.Snapshot()
	if after.HistoryMetadataBytes <= before.HistoryMetadataBytes ||
		measuredBytes[historyGCCursorPhase] == 0 || measuredBytes[historyDeletePersistPhase] == 0 {
		t.Fatalf("history GC/delete metadata writes were not counted: before=%+v after=%+v probe=%v", before, after, measuredBytes)
	}
	if after.IndexBytes != before.IndexBytes {
		t.Fatalf("history GC/delete bytes leaked into index accounting: before=%+v after=%+v", before, after)
	}
	if after.HistoryContentBytes != before.HistoryContentBytes {
		t.Fatalf("GC counted deleted history content as writes: before=%+v after=%+v", before, after)
	}
	page, err := f.ListHistory(context.Background(), f.HistoryStatus().Generation, "expired/file.txt", "", 50)
	if err != nil || len(page.Entries) != 0 {
		t.Fatalf("expired history entry remains after concurrent GC: %#v, %v", page, err)
	}

	persistenceBefore, writesBefore := f.PersistenceStats(), f.WriteStats()
	measuredBytes, measuredGroups := measurement.Snapshot()
	for range 100 {
		_ = f.WriteStats()
		_ = f.HistoryStatus()
		_, _ = measurement.Snapshot()
	}
	afterBytes, afterGroups := measurement.Snapshot()
	if f.PersistenceStats() != persistenceBefore || f.WriteStats() != writesBefore ||
		measuredGroups != afterGroups || !reflect.DeepEqual(measuredBytes, afterBytes) {
		t.Fatal("write/history snapshots changed persistence counters")
	}
}

func writeStatsMonotonic(before, after WriteStats) bool {
	return after.IndexBytes >= before.IndexBytes &&
		after.JournalBytes >= before.JournalBytes &&
		after.IntentBytes >= before.IntentBytes &&
		after.HistoryMetadataBytes >= before.HistoryMetadataBytes &&
		after.HistoryContentBytes >= before.HistoryContentBytes &&
		after.MassDecisionBytes >= before.MassDecisionBytes &&
		after.CloneFallbackBytes >= before.CloneFallbackBytes &&
		after.CoWCloneBytes >= before.CoWCloneBytes &&
		after.DeltaPatchBytes >= before.DeltaPatchBytes &&
		after.DeltaPayloadBytes >= before.DeltaPayloadBytes &&
		after.DeltaNetworkBytesAvoided >= before.DeltaNetworkBytesAvoided &&
		after.FullBodyStagingBytes >= before.FullBodyStagingBytes &&
		after.SingleFetchPayloadBytes >= before.SingleFetchPayloadBytes &&
		after.BatchPayloadBytes >= before.BatchPayloadBytes &&
		after.DurableGroups >= before.DurableGroups &&
		after.FsyncAttempts >= before.FsyncAttempts &&
		after.FullSyncAttempts >= before.FullSyncAttempts &&
		after.BarrierFsyncAttempts >= before.BarrierFsyncAttempts &&
		after.FlushFailures >= before.FlushFailures
}

func TestHistoryPolicyRecoveryAndRebind(t *testing.T) {
	t.Run("interrupted deletion", historyPolicyRecoversInterruptedDeletionBeforeDueGC)
	t.Run("receipt lifetime", historyPolicyReservationReleaseAfterRebindIsLifetimeLocal)
}

func historyPolicyCachesVerifiedInventoryAndStatus(t *testing.T) {
	fx := newHistoryAPIFixture(t)
	setHistoryPolicyVolume(fx.folder, 1<<40, 2<<40)
	manifest, _, _ := fx.add(t, historyID{1}, "docs/file.txt", "before", "before", true, false, "retained", time.Now().UnixNano())

	var inspections, volumeReads atomic.Int32
	fx.folder.historyPolicy.inspect = func(f *Folder, dir *os.File, manifest historyManifest) (historyItem, error) {
		inspections.Add(1)
		return f.inspectHistoryItem(dir, manifest)
	}
	volume := fx.folder.historyPolicy.volume
	fx.folder.historyPolicy.volume = func(root *os.File) (historyPolicyVolume, error) {
		volumeReads.Add(1)
		return volume(root)
	}

	receipt, err := fx.folder.reserveHistory(context.Background(), []historyDemand{{Name: manifest.Before.Name, Bytes: 6, Before: manifest.Before}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	fx.folder.releaseHistoryReservation(receipt)
	if got := inspections.Load(); got != 1 {
		t.Fatalf("initial verified body inspections = %d, want 1", got)
	}
	beforeVolumeReads := volumeReads.Load()
	status := fx.folder.HistoryStatus()
	if status.Blocked || status.Versions != 1 || status.LogicalBytes != 6 || status.Generation != 0 {
		t.Fatalf("cached status = %#v", status)
	}
	if got := volumeReads.Load(); got != beforeVolumeReads {
		t.Fatalf("status queried volume %d additional times", got-beforeVolumeReads)
	}

	receipt, err = fx.folder.reserveHistory(context.Background(), []historyDemand{historyPolicyTestDemand("docs/other.txt", 1)}, 0)
	if err != nil {
		t.Fatal(err)
	}
	fx.folder.releaseHistoryReservation(receipt)
	if got := inspections.Load(); got != 1 {
		t.Fatalf("unchanged admission rehashed bodies: inspections = %d", got)
	}
}

func historyPolicyConcurrentReservationsShareCapacity(t *testing.T) {
	t.Run("free floor", func(t *testing.T) {
		fx := newHistoryAPIFixture(t)
		setHistoryPolicyVolume(fx.folder, 110, 1000)
		type result struct {
			receipt *historyReservationReceipt
			err     error
		}
		start := make(chan struct{})
		results := make(chan result, 2)
		var wg sync.WaitGroup
		for _, name := range []string{"docs/a.txt", "docs/b.txt"} {
			wg.Add(1)
			go func(name string) {
				defer wg.Done()
				<-start
				receipt, err := fx.folder.reserveHistory(context.Background(), []historyDemand{historyPolicyTestDemand(name, 1)}, 6)
				results <- result{receipt: receipt, err: err}
			}(name)
		}
		close(start)
		wg.Wait()
		close(results)

		admitted := 0
		for result := range results {
			if result.err == nil {
				admitted++
				fx.folder.releaseHistoryReservation(result.receipt)
				fx.folder.releaseHistoryReservation(result.receipt)
				continue
			}
			var opErr *HistoryOperationError
			if !errors.As(result.err, &opErr) || opErr.Code != HistoryCapacity {
				t.Fatalf("competing reservation error = %v, want history_capacity", result.err)
			}
		}
		if admitted != 1 {
			t.Fatalf("admitted %d competing downloads, want exactly one", admitted)
		}
		retry, err := fx.folder.reserveHistory(context.Background(), []historyDemand{historyPolicyTestDemand("docs/retry.txt", 1)}, 10)
		if err != nil {
			t.Fatalf("exact free-floor reservation after release failed: %v", err)
		}
		fx.folder.releaseHistoryReservation(retry)
	})

	t.Run("fifth path slot", func(t *testing.T) {
		fx := newHistoryAPIFixture(t)
		setHistoryPolicyVolume(fx.folder, 1<<40, 2<<40)
		var before FileInfo
		for i := byte(1); i <= 4; i++ {
			manifest, _, _ := fx.add(t, historyID{i}, "docs/slot.txt", "old", "old", false, false, "retained", time.Now().UnixNano())
			before = manifest.Before
		}
		first, err := fx.folder.reserveHistory(context.Background(), []historyDemand{{Name: "docs/slot.txt", Bytes: 3, Before: before}}, 0)
		if err != nil {
			t.Fatalf("fifth path version rejected: %v", err)
		}
		if _, err = fx.folder.reserveHistory(context.Background(), []historyDemand{{Name: "docs/slot.txt", Bytes: 3, Before: before}}, 0); err == nil {
			t.Fatal("sixth path version was admitted")
		} else {
			var opErr *HistoryOperationError
			if !errors.As(err, &opErr) || opErr.Code != HistoryCapacity {
				t.Fatalf("sixth path version error = %v, want history_capacity", err)
			}
		}
		fx.folder.releaseHistoryReservation(first)
	})
}

func historyPolicyRecoversInterruptedDeletionBeforeDueGC(t *testing.T) {
	fx := newHistoryAPIFixture(t)
	setHistoryPolicyVolume(fx.folder, 1<<40, 2<<40)
	id := historyID{7}
	now := time.Now().UTC().Truncate(time.Second)
	_, _, _ = fx.add(t, id, "docs/old.txt", "old", "old", true, false, "retained", now.Add(-40*24*time.Hour).UnixNano())

	fx.folder.scanMu.Lock()
	fx.folder.saveMu.Lock()
	if err := fx.folder.writeHistoryGCCursor(fx.dir, 0, captureIdentity{}, false, now.UnixNano()); err != nil {
		fx.folder.saveMu.Unlock()
		fx.folder.scanMu.Unlock()
		t.Fatal(err)
	}
	fx.folder.saveMu.Unlock()
	fx.folder.scanMu.Unlock()
	cached, err := fx.folder.reserveHistory(context.Background(), nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	fx.folder.releaseHistoryReservation(cached)

	fault := errors.New("interrupted committed history deletion")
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
	fx.folder.scanMu.Lock()
	fx.folder.saveMu.Lock()
	deleteErr := fx.folder.deleteHistoryItem(fx.dir, id)
	fx.folder.saveMu.Unlock()
	fx.folder.scanMu.Unlock()
	if !errors.Is(deleteErr, fault) {
		t.Fatalf("interrupted deletion error = %v", deleteErr)
	}

	fx.reopen(t)
	setHistoryPolicyVolume(fx.folder, 1<<40, 2<<40)
	fx.folder.persistHooks.probe.ClockNow = func() time.Time { return now.Add(time.Second) }
	if err := fx.folder.MaintainHistory(context.Background()); err != nil {
		t.Fatalf("maintenance did not replay deletion before checking the daily cursor: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(fx.folder.Root, historyDir, id.manifestLeaf())); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("committed deletion manifest remains after maintenance: %v", err)
	}
	status := fx.folder.HistoryStatus()
	if status.Blocked || status.Versions != 0 || status.LogicalBytes != 0 {
		t.Fatalf("status after durable recovery = %#v", status)
	}
}

func TestHistoryReservationSettlementUsesOriginalIdentityAndCommittedUsage(t *testing.T) {
	t.Run("new ID with changed carrier settles real usage", func(t *testing.T) {
		fx := newHistoryAPIFixture(t)
		setHistoryPolicyVolume(fx.folder, 1<<40, 2<<40)
		before := FileInfo{Name: "docs/change.txt", Disk: "docs/change.txt", Size: 3, ModTime: 123, Hash: historyAPIHash("old"), Version: Vector{"peer": 1}}
		receipt, err := fx.folder.reserveHistory(context.Background(), []historyDemand{{Name: before.Name, Bytes: 3, Before: before}}, 0)
		if err != nil {
			t.Fatal(err)
		}
		manifest, carrier := addHistoryPolicyManifest(t, fx, historyID{41}, before, "old")
		if err := os.WriteFile(carrier, []byte("late carrier"), 0o640); err != nil {
			t.Fatal(err)
		}
		fx.folder.scanMu.Lock()
		fx.folder.saveMu.Lock()
		err = fx.folder.settleHistoryReservationLocked(context.Background(), receipt, []historyID{manifest.ID})
		fx.folder.saveMu.Unlock()
		fx.folder.scanMu.Unlock()
		if err != nil {
			t.Fatalf("valid G5 settlement rejected changed carrier bytes: %v", err)
		}
		fx.folder.releaseHistoryReservation(receipt)
		status := fx.folder.HistoryStatus()
		if status.Blocked || status.Versions != 1 || status.LogicalBytes != int64(len("late carrier")) {
			t.Fatalf("settled status did not account actual carrier bytes: %#v", status)
		}
		overQuota := int64(historyMaxLogicalBytes) - status.LogicalBytes + 1
		if _, err := fx.folder.reserveHistory(context.Background(), []historyDemand{{Name: before.Name, Bytes: overQuota, Before: before}}, 0); err == nil {
			t.Fatal("actual changed carrier usage was omitted from subsequent admission")
		} else {
			requireHistoryError(t, err, HistoryCapacity)
		}
	})

	t.Run("preexisting ID cannot settle a new version", func(t *testing.T) {
		fx := newHistoryAPIFixture(t)
		setHistoryPolicyVolume(fx.folder, 1<<40, 2<<40)
		before := FileInfo{Name: "docs/existing.txt", Disk: "docs/existing.txt", Size: 4, ModTime: 123, Hash: historyAPIHash("same"), Version: Vector{"peer": 1}}
		oldManifest, _ := addHistoryPolicyManifest(t, fx, historyID{51}, before, "same")
		receipt, err := fx.folder.reserveHistory(context.Background(), []historyDemand{{Name: before.Name, Bytes: 4, Before: before}}, 0)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = addHistoryPolicyManifest(t, fx, historyID{52}, before, "same")
		fx.folder.scanMu.Lock()
		fx.folder.saveMu.Lock()
		err = fx.folder.settleHistoryReservationLocked(context.Background(), receipt, []historyID{oldManifest.ID})
		fx.folder.saveMu.Unlock()
		fx.folder.scanMu.Unlock()
		if err == nil {
			t.Fatal("preexisting same-name/same-size ID settled as new G5 output")
		}
		fx.folder.releaseHistoryReservation(receipt)
		status := fx.folder.HistoryStatus()
		if status.Versions != 2 || status.LogicalBytes != 8 {
			t.Fatalf("settlement failure forgot real retained usage: %#v", status)
		}
		if _, err := fx.folder.reserveHistory(context.Background(), []historyDemand{{Name: before.Name, Bytes: int64(historyMaxLogicalBytes - 7), Before: before}}, 0); err == nil {
			t.Fatal("failed settlement released retained bytes from capacity accounting")
		} else {
			requireHistoryError(t, err, HistoryCapacity)
		}
	})
}

func TestDeleteHistoryRequiresConfirmationAndPreservesLateWrite(t *testing.T) {
	t.Run("confirmation generation and capacity", func(t *testing.T) {
		fx := newHistoryAPIFixture(t)
		setHistoryPolicyVolume(fx.folder, 1<<40, 2<<40)
		var before FileInfo
		for i := byte(1); i <= 5; i++ {
			manifest, _, _ := fx.add(t, historyID{i}, "docs/slot.txt", "old", "old", false, false, "retained", time.Now().UnixNano())
			before = manifest.Before
		}
		if err := fx.folder.DeleteHistory(context.Background(), 0, historyID{1}.String(), false); err == nil {
			t.Fatal("unconfirmed deletion succeeded")
		} else {
			requireHistoryError(t, err, HistoryInvalid)
		}
		if err := fx.folder.DeleteHistory(context.Background(), 1, historyID{1}.String(), true); err == nil {
			t.Fatal("stale-generation deletion succeeded")
		} else {
			requireHistoryError(t, err, HistoryStale)
		}
		if !historyPathExists(filepath.Join(fx.folder.Root, historyDir, historyID{1}.carrierLeaf())) {
			t.Fatal("rejected deletion removed its carrier")
		}
		if err := fx.folder.DeleteHistory(context.Background(), 0, historyID{1}.String(), true); err != nil {
			t.Fatalf("confirmed deletion failed: %v", err)
		}
		status := fx.folder.HistoryStatus()
		if status.Blocked || status.Versions != 4 || status.LogicalBytes != 12 {
			t.Fatalf("status after confirmed deletion = %#v", status)
		}
		receipt, err := fx.folder.reserveHistory(context.Background(), []historyDemand{{Name: "docs/slot.txt", Bytes: 3, Before: before}}, 0)
		if err != nil {
			t.Fatalf("deleted slot did not become available: %v", err)
		}
		fx.folder.releaseHistoryReservation(receipt)
		if err := fx.folder.DeleteHistory(context.Background(), 0, historyID{1}.String(), true); err == nil {
			t.Fatal("repeated deletion of a missing ID succeeded")
		} else {
			requireHistoryError(t, err, HistoryStale)
		}
	})

	t.Run("late carrier write remains accounted", func(t *testing.T) {
		fx := newHistoryAPIFixture(t)
		setHistoryPolicyVolume(fx.folder, 1<<40, 2<<40)
		id := historyID{9}
		_, carrierPath, snapshotPath := fx.add(t, id, "docs/late.txt", "latewrite", "latewrite", true, false, "retained", time.Now().UnixNano())
		seed, err := fx.folder.reserveHistory(context.Background(), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		fx.folder.releaseHistoryReservation(seed)
		writer, err := os.OpenFile(carrierPath, os.O_RDWR, 0)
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
				return os.Chtimes(carrierPath, beforeWrite.ModTime(), beforeWrite.ModTime())
			}
			return nil
		}
		if err := fx.folder.DeleteHistory(context.Background(), 0, id.String(), true); err == nil {
			t.Fatal("late carrier edit was reported deleted")
		} else {
			requireHistoryError(t, err, HistoryUnavailable)
		}
		if !historyPathExists(carrierPath) || historyPathExists(snapshotPath) {
			t.Fatal("late-write recovery did not preserve the carrier and remove the private snapshot")
		}
		status := fx.folder.HistoryStatus()
		if status.Versions != 1 || status.LogicalBytes != int64(len("latewrite")) {
			t.Fatalf("late-write capacity evidence was lost: %#v", status)
		}
	})
}

func historyPolicyReservationReleaseAfterRebindIsLifetimeLocal(t *testing.T) {
	fx := newHistoryAPIFixture(t)
	setHistoryPolicyVolume(fx.folder, 1<<40, 2<<40)
	receipt, err := fx.folder.reserveHistory(context.Background(), []historyDemand{historyPolicyTestDemand("docs/old.txt", 1)}, 0)
	if err != nil {
		t.Fatal(err)
	}
	oldKey := receipt.key
	fx.folder.scanMu.Lock()
	fx.folder.saveMu.Lock()
	key, err := fx.folder.historyPolicyKeyLocked()
	if err != nil {
		fx.folder.saveMu.Unlock()
		fx.folder.scanMu.Unlock()
		t.Fatal(err)
	}
	key.generation++
	newBudget, _ := fx.folder.historyPolicy.forKey(key)
	fx.folder.saveMu.Unlock()
	fx.folder.scanMu.Unlock()
	used := historyUsage{Bytes: int64(historyMaxLogicalBytes - 1)}
	newReceipt, err := newBudget.reserve(used, []historyDemand{{Name: "docs/new.txt", Bytes: 1}}, 0, 1<<40, 2<<40)
	if err != nil {
		t.Fatal(err)
	}
	fx.folder.releaseHistoryReservation(receipt)
	fx.folder.releaseHistoryReservation(receipt)
	if receipt.key != oldKey {
		t.Fatal("receipt binding changed after rebind")
	}
	if _, err := newBudget.reserve(used, []historyDemand{{Name: "docs/another.txt", Bytes: 1}}, 0, 1<<40, 2<<40); !errors.Is(err, errHistoryTotalLimit) {
		t.Fatalf("old receipt release changed the new lifetime: %v", err)
	}
	newReceipt.release()
}
