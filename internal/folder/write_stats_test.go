package folder

import (
	"bytes"
	"errors"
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
