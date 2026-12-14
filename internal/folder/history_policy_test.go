package folder

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func setHistoryPolicyVolume(f *Folder, available, total uint64) {
	f.historyPolicy.volume = func(*os.File) (historyPolicyVolume, error) {
		floor := total / 10
		if total%10 != 0 {
			floor++
		}
		return historyPolicyVolume{available: available, total: total, floor: floor}, nil
	}
}
func TestHistoryPolicySharedReservationsAndStatus(t *testing.T) {
	t.Run("cached inventory", historyPolicyCachesVerifiedInventoryAndStatus)
	t.Run("concurrent reservations", historyPolicyConcurrentReservationsShareCapacity)
}

func TestHistoryPolicyRecoveryAndRebind(t *testing.T) {
	t.Run("interrupted deletion", historyPolicyRecoversInterruptedDeletionBeforeDueGC)
	t.Run("receipt lifetime", historyPolicyReservationReleaseAfterRebindIsLifetimeLocal)
}

func historyPolicyCachesVerifiedInventoryAndStatus(t *testing.T) {
	fx := newHistoryAPIFixture(t)
	setHistoryPolicyVolume(fx.folder, 1<<40, 2<<40)
	fx.add(t, historyID{1}, "docs/file.txt", "before", "before", true, false, "retained", time.Now().UnixNano())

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

	receipt, err := fx.folder.reserveHistory(context.Background(), []historyDemand{{Name: "docs/file.txt", Bytes: 6}}, 0)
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

	receipt, err = fx.folder.reserveHistory(context.Background(), []historyDemand{{Name: "docs/other.txt", Bytes: 1}}, 0)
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
				receipt, err := fx.folder.reserveHistory(context.Background(), []historyDemand{{Name: name, Bytes: 1}}, 6)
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
		retry, err := fx.folder.reserveHistory(context.Background(), []historyDemand{{Name: "docs/retry.txt", Bytes: 1}}, 10)
		if err != nil {
			t.Fatalf("exact free-floor reservation after release failed: %v", err)
		}
		fx.folder.releaseHistoryReservation(retry)
	})

	t.Run("fifth path slot", func(t *testing.T) {
		fx := newHistoryAPIFixture(t)
		setHistoryPolicyVolume(fx.folder, 1<<40, 2<<40)
		for i := byte(1); i <= 4; i++ {
			fx.add(t, historyID{i}, "docs/slot.txt", "old", "old", false, false, "retained", time.Now().UnixNano())
		}
		first, err := fx.folder.reserveHistory(context.Background(), []historyDemand{{Name: "docs/slot.txt", Bytes: 3}}, 0)
		if err != nil {
			t.Fatalf("fifth path version rejected: %v", err)
		}
		if _, err = fx.folder.reserveHistory(context.Background(), []historyDemand{{Name: "docs/slot.txt", Bytes: 3}}, 0); err == nil {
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

func TestDeleteHistoryRequiresConfirmationAndPreservesLateWrite(t *testing.T) {
	t.Run("confirmation generation and capacity", func(t *testing.T) {
		fx := newHistoryAPIFixture(t)
		setHistoryPolicyVolume(fx.folder, 1<<40, 2<<40)
		for i := byte(1); i <= 5; i++ {
			fx.add(t, historyID{i}, "docs/slot.txt", "old", "old", false, false, "retained", time.Now().UnixNano())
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
		receipt, err := fx.folder.reserveHistory(context.Background(), []historyDemand{{Name: "docs/slot.txt", Bytes: 3}}, 0)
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
	receipt, err := fx.folder.reserveHistory(context.Background(), []historyDemand{{Name: "docs/old.txt", Bytes: 1}}, 0)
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
