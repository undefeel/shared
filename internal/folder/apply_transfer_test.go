package folder

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func openTransferTestFolder(t *testing.T) (*Folder, string, string, func() error) {
	t.Helper()
	base := t.TempDir()
	root, state := filepath.Join(base, "root"), filepath.Join(base, "index.json")
	f, err := Open(root, state, "A", nil)
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	var closeErr error
	closeFolder := func() error {
		once.Do(func() { closeErr = f.Close() })
		return closeErr
	}
	t.Cleanup(func() {
		if err := closeFolder(); err != nil {
			t.Errorf("close transfer folder: %v", err)
		}
	})
	return f, root, state, closeFolder
}

func transferTempPaths(root string) ([]string, error) {
	var paths []string
	err := filepath.WalkDir(root, func(name string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() && strings.HasPrefix(entry.Name(), tmpPrefix) {
			paths = append(paths, name)
		}
		return nil
	})
	return paths, err
}

func assertNoTransferTemps(t *testing.T, root string) {
	t.Helper()
	paths, err := transferTempPaths(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) != 0 {
		t.Fatalf("staging files remain: %v", paths)
	}
}

func TestApplyVerifiedNestedStageTransferAndChangedOwners(t *testing.T) {
	t.Run("nested transfer bypasses unsupported clone", func(t *testing.T) {
		f, root, state, closeFolder := openTransferTestFolder(t)
		var cloneCalls atomic.Int32
		f.root.cloneOpsOverride = &cloneFileOps{
			cloneAt: func(*os.File, *os.File, string) (bool, error) {
				cloneCalls.Add(1)
				return false, unix.EOPNOTSUPP
			},
			clone: func(*os.File, *os.File) error {
				cloneCalls.Add(1)
				return unix.EOPNOTSUPP
			},
			openRegularAt: openRegularAt,
		}
		body := "nested transfer body"
		r := incoming(body, Vector{"B": 1}, time.Unix(200, 0).UnixNano())
		r.Name, r.Exec = "nested/received", true
		before := f.WriteStats()
		applied, failed := f.ApplyRemote(context.Background(), "B", []FileInfo{r}, bodyFetch(body), nil)
		if applied != 1 || failed != 0 {
			t.Fatalf("apply=%d failed=%d", applied, failed)
		}
		if cloneCalls.Load() != 0 {
			t.Fatalf("clone operations called %d times for eligible transfer", cloneCalls.Load())
		}
		after := f.WriteStats()
		if got := after.FullBodyStagingBytes - before.FullBodyStagingBytes; got != uint64(len(body)) {
			t.Fatalf("staging bytes=%d, want one payload write (%d)", got, len(body))
		}
		if got := after.CloneFallbackBytes - before.CloneFallbackBytes; got != 0 {
			t.Fatalf("fallback bytes=%d, want none", got)
		}
		filePath := filepath.Join(root, "nested", "received")
		got, err := os.ReadFile(filePath)
		if err != nil || string(got) != body {
			t.Fatalf("published body=%q err=%v", got, err)
		}
		hash := sha256.Sum256([]byte(body))
		info, err := os.Stat(filePath)
		if err != nil || info.Size() != int64(len(body)) || info.Mode().Perm() != 0o755 {
			t.Fatalf("published mode/size=%v err=%v", info, err)
		}
		if hex.EncodeToString(hash[:]) != r.Hash {
			t.Fatalf("test record hash=%s, computed=%s", r.Hash, hex.EncodeToString(hash[:]))
		}
		indexed, _, ok := f.Lookup(r.Name)
		if !ok || indexed.Hash != r.Hash || indexed.Size != int64(len(body)) || !indexed.Exec || indexed.ModTime != info.ModTime().UnixNano() {
			t.Fatalf("published record=%+v, ok=%v", indexed, ok)
		}
		assertNoTransferTemps(t, root)
		if err := closeFolder(); err != nil {
			t.Fatal(err)
		}
		reopened, err := Open(root, state, "A", nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reopened.Close() })
		if err := reopened.Scan(); err != nil {
			t.Fatal(err)
		}
		reopenedRecord, _, ok := reopened.Lookup(r.Name)
		if !ok || reopenedRecord.Hash != r.Hash || reopenedRecord.Size != int64(len(body)) || !reopenedRecord.Exec {
			t.Fatalf("reopened record=%+v, ok=%v", reopenedRecord, ok)
		}
		assertNoTransferTemps(t, root)
	})

	for _, tc := range []struct {
		name        string
		replacement bool
	}{
		{name: "same-size replacement inode", replacement: true},
		{name: "in-place edit after fetch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, root, _, _ := openTransferTestFolder(t)
			body := "body"
			r := incoming(body, Vector{"B": 1}, time.Unix(200, 0).UnixNano())
			r.Name = "requested"
			st := step{r: r, act: take}
			prepared, err := f.stageApply(context.Background(), st, bodyFetch(body))
			if err != nil {
				t.Fatal(err)
			}
			defer prepared.close(f)
			tmpPath := filepath.Join(root, prepared.tmp)
			if tc.replacement {
				if err := os.Remove(tmpPath); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(tmpPath, []byte("evil"), 0o600); err != nil {
					t.Fatal(err)
				}
			} else if err := os.WriteFile(tmpPath, []byte("evil"), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := f.applyStaged(context.Background(), "B", f.ConfirmedGeneration(), st, prepared); !errors.Is(err, errCloneChanged) {
				t.Fatalf("apply error=%v, want owned-source mismatch", err)
			}
			prepared.close(f)
			if _, err := os.Lstat(filepath.Join(root, r.Name)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("requested target was published: %v", err)
			}
			if tc.replacement {
				if got, err := os.ReadFile(tmpPath); err != nil || string(got) != "evil" {
					t.Fatalf("unrelated replacement was cleaned: body=%q err=%v", got, err)
				}
			} else {
				prepared.close(f)
				if _, err := os.Lstat(tmpPath); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("owned edited stage remains: %v", err)
				}
			}
		})
	}
}

func TestApplyTransferIntentRecoveryAndCollision(t *testing.T) {
	t.Run("cancel before intent cleans nested transfer", func(t *testing.T) {
		f, root, _, _ := openTransferTestFolder(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		f.SetPersistenceProbe(PersistenceProbe{Fault: func(_, phase string, _, _ uint64) error {
			if phase == "G1" {
				cancel()
			}
			return nil
		}})
		r := incoming("body", Vector{"B": 1}, time.Unix(200, 0).UnixNano())
		r.Name = "nested/requested"
		applied, failed := f.ApplyRemote(ctx, "B", []FileInfo{r}, bodyFetch("body"), nil)
		if applied != 0 || failed != 1 {
			t.Fatalf("canceled apply=%d failed=%d", applied, failed)
		}
		if _, err := os.Stat(f.intentPath()); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("canceled transfer wrote intent: %v", err)
		}
		if _, err := os.Lstat(filepath.Join(root, filepath.FromSlash(r.Name))); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("canceled transfer published target: %v", err)
		}
		assertNoTransferTemps(t, root)
	})

	t.Run("last writable interval revalidated before intent", func(t *testing.T) {
		fixture := newHistoryApplyFixture(t, false)
		f := fixture.f
		mutated := false
		f.SetPersistenceProbe(PersistenceProbe{Fault: func(_, phase string, _, _ uint64) error {
			if phase != "G1" || mutated {
				return nil
			}
			entries, err := os.ReadDir(f.Root)
			if err != nil {
				return err
			}
			for _, entry := range entries {
				if strings.HasPrefix(entry.Name(), tmpPrefix) && !strings.HasPrefix(entry.Name(), tmpPrefix+"capture-") {
					mutated = true
					return os.WriteFile(filepath.Join(f.Root, entry.Name()), []byte("bad"), 0o600)
				}
			}
			return errors.New("incoming stage missing at G1")
		}})
		applied, failed := f.ApplyRemote(context.Background(), "peer", []FileInfo{fixture.remote}, bodyFetch("new"), nil)
		if applied != 0 || failed != 1 || !mutated {
			t.Fatalf("apply=%d failed=%d mutated=%v", applied, failed, mutated)
		}
		if got, err := os.ReadFile(filepath.Join(fixture.root, "x")); err != nil || string(got) != "old" {
			t.Fatalf("old user body=%q err=%v", got, err)
		}
		if _, err := os.Stat(f.intentPath()); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("pre-intent content mismatch left intent: %v", err)
		}
		if status := f.HistoryStatus(); status.Versions != 0 {
			t.Fatalf("failed group published history: %+v", status)
		}
		assertNoTransferTemps(t, fixture.root)
		f.SetPersistenceProbe(PersistenceProbe{})
		applied, failed = f.ApplyRemote(context.Background(), "peer", []FileInfo{fixture.remote}, bodyFetch("new"), nil)
		if applied != 1 || failed != 0 {
			t.Fatalf("retry apply=%d failed=%d", applied, failed)
		}
		if status := f.HistoryStatus(); status.Versions != 1 {
			t.Fatalf("retry history=%+v, want one preserved old version", status)
		}
	})

	t.Run("G3a intent retains stage through recovery", func(t *testing.T) {
		fixture := newHistoryApplyFixture(t, false)
		f := fixture.f
		f.SetPersistenceProbe(PersistenceProbe{Fault: func(_, phase string, _, _ uint64) error {
			if phase == "G3a" {
				return errors.New("injected directory flush failure")
			}
			return nil
		}})
		applied, failed := f.ApplyRemote(context.Background(), "peer", []FileInfo{fixture.remote}, bodyFetch("new"), nil)
		if applied != 0 || failed != 1 {
			t.Fatalf("apply=%d failed=%d", applied, failed)
		}
		if _, err := os.Stat(f.intentPath()); err != nil {
			t.Fatalf("post-G2 intent missing: %v", err)
		}
		temps, err := transferTempPaths(fixture.root)
		if err != nil {
			t.Fatal(err)
		}
		incomingStillPresent := false
		for _, name := range temps {
			if !strings.HasPrefix(filepath.Base(name), tmpPrefix+"capture-") {
				incomingStillPresent = true
			}
		}
		if !incomingStillPresent {
			t.Fatalf("transferred incoming stage was removed before recovery: %v", temps)
		}
		if err := fixture.closeFolder(); err != nil {
			t.Fatal(err)
		}
		reopened, err := Open(fixture.root, fixture.statePath, "A", nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reopened.Close() })
		if got, err := os.ReadFile(filepath.Join(fixture.root, "x")); err != nil || string(got) != "old" {
			t.Fatalf("recovered old body=%q err=%v", got, err)
		}
		if _, err := os.Stat(reopened.intentPath()); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("recovery left intent: %v", err)
		}
		assertNoTransferTemps(t, fixture.root)
		if err := reopened.Scan(); err != nil {
			t.Fatal(err)
		}
		applied, failed = reopened.ApplyRemote(context.Background(), "peer", []FileInfo{fixture.remote}, bodyFetch("new"), nil)
		if applied != 1 || failed != 0 {
			t.Fatalf("retry after recovery=%d failed=%d", applied, failed)
		}
		if got, err := os.ReadFile(filepath.Join(fixture.root, "x")); err != nil || string(got) != "new" {
			t.Fatalf("retried body=%q err=%v", got, err)
		}
		if status := reopened.HistoryStatus(); status.Versions != 1 {
			t.Fatalf("recovered retry history=%+v", status)
		}
	})

	t.Run("destination collision is preserved", func(t *testing.T) {
		f, root, _, _ := openTransferTestFolder(t)
		var collisionPath string
		var collisionInfo os.FileInfo
		f.root.transferOpsOverride = func(from *os.File, source string, to *os.File, target string) error {
			foreign, err := openRegularAt(to, target, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL, 0o600)
			if err != nil {
				return err
			}
			if _, err = io.WriteString(foreign, "foreign"); err != nil {
				_ = foreign.Close()
				return err
			}
			collisionInfo, err = foreign.Stat()
			_ = foreign.Close()
			if err != nil {
				return err
			}
			collisionPath = filepath.Join(root, "nested", target)
			return renameNoReplace(from, source, to, target)
		}
		r := incoming("body", Vector{"B": 1}, time.Unix(200, 0).UnixNano())
		r.Name = "nested/requested"
		var outcome error
		_, failed := f.ApplyRemoteResults(context.Background(), "B", []FileInfo{r}, bodyFetch("body"), nil, func(_ FileInfo, err error) {
			outcome = err
		})
		if failed != 1 || !errors.Is(outcome, unix.EEXIST) {
			t.Fatalf("failed=%d outcome=%v, want collision", failed, outcome)
		}
		currentInfo, err := os.Stat(collisionPath)
		if err != nil || !os.SameFile(collisionInfo, currentInfo) {
			t.Fatalf("collision inode changed: before=%v after=%v err=%v", collisionInfo, currentInfo, err)
		}
		if got, err := os.ReadFile(collisionPath); err != nil || string(got) != "foreign" {
			t.Fatalf("collision body=%q err=%v", got, err)
		}
		if _, err := os.Lstat(filepath.Join(root, filepath.FromSlash(r.Name))); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("collision published requested target: %v", err)
		}
	})
}

func TestReuseTransferKeepsDonorIndependent(t *testing.T) {
	for _, forceFallback := range []bool{false, true} {
		name := "transfer"
		if forceFallback {
			name = "cross-device fallback"
		}
		t.Run(name, func(t *testing.T) {
			f, root, _, _ := openTransferTestFolder(t)
			body := "shared source payload"
			donorPath := filepath.Join(root, "donor")
			if err := os.WriteFile(donorPath, []byte(body), 0o640); err != nil {
				t.Fatal(err)
			}
			donorTime := time.Unix(100, 0)
			if err := os.Chtimes(donorPath, donorTime, donorTime); err != nil {
				t.Fatal(err)
			}
			if err := f.Scan(); err != nil {
				t.Fatal(err)
			}
			donorBefore, err := os.Stat(donorPath)
			if err != nil {
				t.Fatal(err)
			}
			f.root.cloneOpsOverride = &cloneFileOps{
				cloneAt:       func(*os.File, *os.File, string) (bool, error) { return false, unix.EOPNOTSUPP },
				clone:         func(*os.File, *os.File) error { return unix.EOPNOTSUPP },
				openRegularAt: openRegularAt,
			}
			if forceFallback {
				f.root.transferOpsOverride = func(*os.File, string, *os.File, string) error { return unix.EXDEV }
			}
			r := incoming(body, Vector{"B": 1}, time.Unix(200, 0).UnixNano())
			r.Name = "nested/copy"
			var fetchCalls atomic.Int32
			before := f.WriteStats()
			applied, failed := f.ApplyRemote(context.Background(), "B", []FileInfo{r}, func(context.Context, FileInfo, io.Writer) error {
				fetchCalls.Add(1)
				return errors.New("reuse unexpectedly fetched remote body")
			}, nil)
			if applied != 1 || failed != 0 || fetchCalls.Load() != 0 {
				t.Fatalf("apply=%d failed=%d fetches=%d", applied, failed, fetchCalls.Load())
			}
			donorAfter, err := os.Stat(donorPath)
			if err != nil || !os.SameFile(donorBefore, donorAfter) || donorAfter.Mode().Perm() != donorBefore.Mode().Perm() || !donorAfter.ModTime().Equal(donorBefore.ModTime()) {
				t.Fatalf("donor metadata changed: before=%v after=%v err=%v", donorBefore, donorAfter, err)
			}
			if got, err := os.ReadFile(donorPath); err != nil || string(got) != body {
				t.Fatalf("donor body=%q err=%v", got, err)
			}
			if got, err := os.ReadFile(filepath.Join(root, "nested", "copy")); err != nil || string(got) != body {
				t.Fatalf("reused target=%q err=%v", got, err)
			}
			stats := f.WriteStats()
			wantFallback := uint64(len(body))
			if forceFallback {
				wantFallback *= 2
			}
			if got := stats.CloneFallbackBytes - before.CloneFallbackBytes; got != wantFallback {
				t.Fatalf("clone fallback bytes=%d, want %d", got, wantFallback)
			}
			if got := stats.FullBodyStagingBytes - before.FullBodyStagingBytes; got != 0 {
				t.Fatalf("reuse wrote full-body staging bytes=%d", got)
			}
			assertNoTransferTemps(t, root)
		})
	}
}
