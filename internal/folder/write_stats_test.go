package folder

import (
	"bytes"
	"context"
	"errors"
	"golang.org/x/sys/unix"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestWriteAccountingShortRetryMetadataAndFlush(t *testing.T) {
	base := t.TempDir()
	f, err := Open(filepath.Join(base, "root"), filepath.Join(base, "index.json"), "me", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	beforeMetadata := f.WriteStats()
	dir, err := f.openHistoryDir(true)
	if err != nil {
		t.Fatal(err)
	}
	if err := dir.Close(); err != nil {
		t.Fatal(err)
	}
	afterMetadata := f.WriteStats()
	if afterMetadata.HistoryMetadataBytes <= beforeMetadata.HistoryMetadataBytes || afterMetadata.FsyncAttempts <= beforeMetadata.FsyncAttempts {
		t.Fatalf("history owner write was not observed: before=%+v after=%+v", beforeMetadata, afterMetadata)
	}

	var observedBytes, observedCalls int
	f.SetPersistenceProbe(PersistenceProbe{Write: func(kind, _ string, n int, _ error) {
		if kind == "intent" {
			observedBytes += n
			observedCalls++
		}
	}})
	beforeWrite := f.WriteStats()
	if n, err := f.persistHooks.write("intent", "intent", shortPersistenceWriter{}, []byte("data")); n != 2 || !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short write = %d, %v", n, err)
	}
	var retry bytes.Buffer
	if n, err := f.persistHooks.write("intent", "intent", &retry, []byte("data")); n != 4 || err != nil {
		t.Fatalf("retry write = %d, %v", n, err)
	}
	afterWrite := f.WriteStats()
	if got := afterWrite.IntentBytes - beforeWrite.IntentBytes; got != 6 {
		t.Fatalf("intent bytes=%d, want accepted bytes 6", got)
	}
	if observedBytes != 6 || observedCalls != 2 || f.PersistenceStats().Bytes == 0 {
		t.Fatalf("probe/runtime write observations differ: bytes=%d calls=%d persistence=%+v", observedBytes, observedCalls, f.PersistenceStats())
	}

	file, err := os.CreateTemp(t.TempDir(), "flush")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	beforeFlush := f.WriteStats()
	if err := f.persistHooks.fsyncOnly(file, "accounting-test"); err != nil {
		t.Fatal(err)
	}
	afterFlush := f.WriteStats()
	if afterFlush.FsyncAttempts != beforeFlush.FsyncAttempts+1 || afterFlush.FlushFailures != beforeFlush.FlushFailures {
		t.Fatalf("flush accounting = before %+v, after %+v", beforeFlush, afterFlush)
	}

	boom := errors.New("injected flush failure")
	f.SetPersistenceProbe(PersistenceProbe{Fault: func(_, _ string, _, _ uint64) error { return boom }})
	beforeFlush = f.WriteStats()
	if err := f.persistHooks.fsyncOnly(file, "accounting-failure"); !errors.Is(err, boom) {
		t.Fatalf("faulted flush = %v", err)
	}
	afterFlush = f.WriteStats()
	if afterFlush.FsyncAttempts != beforeFlush.FsyncAttempts+1 || afterFlush.FlushFailures != beforeFlush.FlushFailures+1 {
		t.Fatalf("failed flush accounting = before %+v, after %+v", beforeFlush, afterFlush)
	}
}

func TestWriteAccountingCloneFallbackAndCloneSuccess(t *testing.T) {
	base := t.TempDir()
	f, err := Open(filepath.Join(base, "root"), filepath.Join(base, "index.json"), "me", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	src, err := os.CreateTemp(t.TempDir(), "short-source")
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	if _, err := src.WriteString("abc"); err != nil {
		t.Fatal(err)
	}
	dst, err := os.CreateTemp(t.TempDir(), "short-destination")
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()

	before := f.WriteStats()
	err = cloneIntoWithAccounting(src, dst, 5, func(*os.File, *os.File) error { return unix.EXDEV }, f.persistHooks.writeAccounting)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("short fallback error=%v, want EOF", err)
	}
	after := f.WriteStats()
	if got := after.CloneFallbackBytes - before.CloneFallbackBytes; got != 3 {
		t.Fatalf("fallback bytes=%d, want partial count 3", got)
	}
	if got := after.CoWCloneBytes - before.CoWCloneBytes; got != 0 {
		t.Fatalf("CoW bytes after failed fallback=%d, want 0", got)
	}

	if _, err := src.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	cloned, err := os.CreateTemp(t.TempDir(), "injected-clone")
	if err != nil {
		t.Fatal(err)
	}
	defer cloned.Close()
	before = f.WriteStats()
	err = cloneIntoWithAccounting(src, cloned, 3, func(src, dst *os.File) error {
		_, err := io.Copy(dst, src)
		return err
	}, f.persistHooks.writeAccounting)
	if err != nil {
		t.Fatal(err)
	}
	after = f.WriteStats()
	if got := after.CloneFallbackBytes - before.CloneFallbackBytes; got != 0 {
		t.Fatalf("fallback bytes after injected clone=%d, want 0", got)
	}
	if got := after.CoWCloneBytes - before.CoWCloneBytes; got != 3 {
		t.Fatalf("injected CoW bytes=%d, want 3", got)
	}

	if err := os.WriteFile(filepath.Join(f.Root, "cow-source"), []byte("abc"), 0600); err != nil {
		t.Fatal(err)
	}
	cloneSource, err := f.root.openRead("cow-source")
	if err != nil {
		t.Fatal(err)
	}
	defer cloneSource.Close()
	before = f.WriteStats()
	ops := cloneFileOps{
		cloneAt: func(src, parent *os.File, leaf string) (bool, error) {
			fd, err := unix.Openat(int(parent.Fd()), leaf, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC, 0600)
			if err != nil {
				return false, err
			}
			dst := os.NewFile(uintptr(fd), leaf)
			if _, err := io.Copy(dst, src); err != nil {
				_ = dst.Close()
				return false, err
			}
			if err := dst.Close(); err != nil {
				return false, err
			}
			return true, nil
		},
		clone:         platformClone,
		openRegularAt: openRegularAt,
	}
	cloneDst, err := f.root.cloneFileWithOps(cloneSource, "cow-copy", 3, ops, f.persistHooks.writeAccounting)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(cloneDst)
	if err != nil || string(body) != "abc" {
		t.Fatalf("injected clone body=%q err=%v", body, err)
	}
	if err := cloneDst.Close(); err != nil {
		t.Fatal(err)
	}
	after = f.WriteStats()
	if got := after.CloneFallbackBytes - before.CloneFallbackBytes; got != 0 {
		t.Fatalf("fallback bytes after injected cloneAt=%d, want 0", got)
	}
	if got := after.CoWCloneBytes - before.CoWCloneBytes; got != 3 {
		t.Fatalf("injected cloneAt CoW bytes=%d, want 3", got)
	}
}

func TestPersistenceMeasurementProbeKeepsRuntimeAccounting(t *testing.T) {
	base := t.TempDir()
	f, err := Open(filepath.Join(base, "root"), filepath.Join(base, "index.json"), "me", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	var measurement PersistenceMeasurement
	f.SetPersistenceProbe(measurement.Probe())
	before := f.WriteStats()
	var destination bytes.Buffer
	if n, err := f.persistHooks.write("intent", "temporary", &destination, []byte("data")); n != 4 || err != nil {
		t.Fatalf("instrumented write = %d, %v", n, err)
	}
	f.persistHooks.phase("tx", "G5")
	after := f.WriteStats()
	byKind, groups := measurement.Snapshot()
	if got := byKind["intent"]; got != 4 || groups != 1 {
		t.Fatalf("probe snapshot = %v, groups=%d", byKind, groups)
	}
	if after.IntentBytes-before.IntentBytes != 4 || after.DurableGroups-before.DurableGroups != 1 {
		t.Fatalf("runtime accounting was replaced or counted twice: before=%+v after=%+v", before, after)
	}
}

func TestWriteAccountingHistoryRestoreCopy(t *testing.T) {
	base := t.TempDir()
	f, err := Open(filepath.Join(base, "root"), filepath.Join(base, "index.json"), "me", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	body := []byte("retained history bytes")
	source, err := os.CreateTemp(t.TempDir(), "history-source")
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if _, err := source.Write(body); err != nil {
		t.Fatal(err)
	}
	stage, err := os.CreateTemp(t.TempDir(), "history-stage")
	if err != nil {
		t.Fatal(err)
	}
	defer stage.Close()

	before := f.WriteStats()
	if err := copyHistoryRestoreStage(context.Background(), source, stage, int64(len(body)), f.persistHooks.writeAccounting); err != nil {
		t.Fatal(err)
	}
	after := f.WriteStats()
	if got := after.HistoryContentBytes - before.HistoryContentBytes; got != uint64(len(body)) {
		t.Fatalf("history materialization bytes=%d, want %d", got, len(body))
	}
	if after.CloneFallbackBytes != before.CloneFallbackBytes || after.FullBodyStagingBytes != before.FullBodyStagingBytes {
		t.Fatalf("history materialization was double-counted: before=%+v after=%+v", before, after)
	}
}

func TestWriteAccountingFolderIsolationRebindAndNoOpScan(t *testing.T) {
	base := t.TempDir()
	firstRoot := filepath.Join(base, "first")
	open := func(name string) *Folder {
		t.Helper()
		root := filepath.Join(base, name)
		stateDir := filepath.Join(base, name+"-state")
		if err := os.MkdirAll(stateDir, 0o700); err != nil {
			t.Fatal(err)
		}
		f, err := Open(root, filepath.Join(stateDir, "index.json"), "me", nil)
		if err != nil {
			t.Fatal(err)
		}
		return f
	}
	first, second := open("first"), open("second")
	defer first.Close()
	defer second.Close()
	secondBefore := second.WriteStats()

	setErr := first.SetConfiguredRoot(filepath.Join(base, "temporarily-unavailable"))
	var rootErr *RootError
	if !errors.As(setErr, &rootErr) || rootErr.Code != "root_changed" {
		t.Fatalf("SetConfiguredRoot = %v, want root_changed", setErr)
	}
	if err := first.Confirm(first.Blocked().Token, "reset", firstRoot); err != nil {
		t.Fatalf("reset confirmation: %v", err)
	}
	candidate := filepath.Join(base, "candidate")
	if err := os.MkdirAll(candidate, 0o700); err != nil {
		t.Fatal(err)
	}
	setErr = first.SetConfiguredRoot(candidate)
	if !errors.As(setErr, &rootErr) || rootErr.Code != "root_changed" {
		t.Fatalf("candidate SetConfiguredRoot = %v, want root_changed", setErr)
	}
	if err := first.Confirm(first.Blocked().Token, "rebind", candidate); err != nil {
		t.Fatalf("rebind confirmation: %v", err)
	}
	if second.WriteStats() != secondBefore {
		t.Fatalf("first Folder writes leaked into second: before=%+v after=%+v", secondBefore, second.WriteStats())
	}

	firstNoOp, secondNoOp := first.WriteStats(), second.WriteStats()
	if err := first.Scan(); err != nil {
		t.Fatal(err)
	}
	if err := second.Scan(); err != nil {
		t.Fatal(err)
	}
	if first.WriteStats() != firstNoOp || second.WriteStats() != secondNoOp {
		t.Fatalf("no-op scans changed write totals: first=%+v/%+v second=%+v/%+v", firstNoOp, first.WriteStats(), secondNoOp, second.WriteStats())
	}

	start, done := make(chan struct{}), make(chan struct{})
	var saves sync.WaitGroup
	for _, f := range []*Folder{first, second} {
		saves.Add(1)
		go func(f *Folder) {
			defer saves.Done()
			<-start
			for range 8 {
				f.mu.Lock()
				f.clock++
				f.mu.Unlock()
				if err := f.save(); err != nil {
					t.Errorf("save: %v", err)
					return
				}
			}
		}(f)
	}
	var snapshots sync.WaitGroup
	for _, f := range []*Folder{first, second} {
		snapshots.Add(1)
		go func(f *Folder) {
			defer snapshots.Done()
			for {
				select {
				case <-done:
					return
				default:
					_ = f.WriteStats()
				}
			}
		}(f)
	}
	firstBeforeSaves, secondBeforeSaves := first.WriteStats(), second.WriteStats()
	close(start)
	saves.Wait()
	close(done)
	snapshots.Wait()
	if first.WriteStats().JournalBytes <= firstBeforeSaves.JournalBytes || second.WriteStats().JournalBytes <= secondBeforeSaves.JournalBytes {
		t.Fatalf("concurrent saves not independently observed: first=%+v second=%+v", first.WriteStats(), second.WriteStats())
	}
}
