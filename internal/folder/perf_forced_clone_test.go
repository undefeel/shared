package folder

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// TestPerfForcedUnsupportedCloneWorkloads drives the normal download, delta,
// history, and staged-apply path while this Folder's root clone operations
// report EOPNOTSUPP. The writes are real; the clone failure is an isolated
// simulation, not a Linux or unsupported-filesystem measurement.
func TestPerfForcedUnsupportedCloneWorkloads(t *testing.T) {
	if os.Getenv("SHAREDIR_PERF") != "1" {
		t.Skip("set SHAREDIR_PERF=1")
	}

	t.Run("nested_new_body", func(t *testing.T) {
		f := newForcedClonePerfFolder(t)
		defer f.Close()
		body := forcedClonePerfBody(73<<10, 11)
		name := "new/nested/received.bin"
		record := forcedClonePerfRecord(name, body, Vector{"B": 1}, time.Now().UnixNano())
		before := f.WriteStats()
		started := time.Now()
		applied, failed := f.ApplyRemoteResults(context.Background(), "B", []FileInfo{record}, forcedClonePerfFetcher(body), nil, nil)
		elapsed := time.Since(started)
		stats := forcedClonePerfStats(before, f.WriteStats())
		if applied != 1 || failed != 0 {
			t.Fatalf("nested new-body apply=%d failed=%d", applied, failed)
		}
		verifyForcedClonePerfFile(t, f, record, body)
		if stats.SingleFetchPayloadBytes != uint64(len(body)) || stats.FullBodyStagingBytes != uint64(len(body)) ||
			stats.CloneFallbackBytes != uint64(len(body)) || stats.DeltaPayloadBytes != 0 || stats.DeltaPatchBytes != 0 || stats.DurableGroups != 1 {
			t.Fatalf("nested new-body accounting=%+v, body=%d", stats, len(body))
		}
		printForcedClonePerfResult("nested_new_body", elapsed, stats)
	})

	t.Run("delta_update", func(t *testing.T) {
		f := newForcedClonePerfFolder(t)
		defer f.Close()
		const size = 9 << 20
		name := "delta/nested/large.bin"
		base := forcedClonePerfBody(size, 29)
		path := filepath.Join(f.Root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, base, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := f.Scan(); err != nil {
			t.Fatal(err)
		}
		current, _, ok := f.Lookup(name)
		if !ok || current.Deleted {
			t.Fatalf("delta base missing from index: %+v", current)
		}
		target := bytes.Clone(base)
		for i := range DeltaBlockSize {
			target[i] = ^target[i]
		}
		version := current.Version.Copy()
		if version == nil {
			version = make(Vector)
		}
		version["B"]++
		record := forcedClonePerfRecord(name, target, version, current.ModTime+1)
		fullCalls := 0
		delta := func(_ context.Context, req DeltaRequest, emit func(DeltaBlock) error) error {
			if req.Name != name || req.BaseSize != int64(len(base)) || req.TargetSize != int64(len(target)) {
				return fmt.Errorf("unexpected delta request for %q: base=%d target=%d", req.Name, req.BaseSize, req.TargetSize)
			}
			return emit(DeltaBlock{Offset: 0, Data: target[:DeltaBlockSize]})
		}
		fetch := func(_ context.Context, _ FileInfo, w io.Writer) error {
			fullCalls++
			n, err := w.Write(target)
			if err == nil && n != len(target) {
				return io.ErrShortWrite
			}
			return err
		}
		before := f.WriteStats()
		started := time.Now()
		applied, failed := f.ApplyRemoteResults(WithDeltaFetcher(context.Background(), delta), "B", []FileInfo{record}, fetch, nil, nil)
		elapsed := time.Since(started)
		stats := forcedClonePerfStats(before, f.WriteStats())
		if applied != 1 || failed != 0 || fullCalls != 0 {
			t.Fatalf("delta apply=%d failed=%d full-body-retries=%d", applied, failed, fullCalls)
		}
		verifyForcedClonePerfFile(t, f, record, target)
		if stats.CloneFallbackBytes != 2*uint64(len(base)) || stats.DeltaPayloadBytes != uint64(DeltaBlockSize) ||
			stats.DeltaPatchBytes != uint64(DeltaBlockSize) || stats.DeltaNetworkBytesAvoided != uint64(len(target)-DeltaBlockSize) ||
			stats.FullBodyStagingBytes != 0 || stats.SingleFetchPayloadBytes != 0 || stats.DurableGroups != 1 {
			t.Fatalf("delta accounting=%+v, base=%d block=%d", stats, len(base), DeltaBlockSize)
		}
		printForcedClonePerfResult("delta_update", elapsed, stats)
	})
}

func newForcedClonePerfFolder(t *testing.T) *Folder {
	t.Helper()
	base := t.TempDir()
	f, err := Open(filepath.Join(base, "root"), filepath.Join(base, "index.json"), "forced-clone", nil)
	if err != nil {
		t.Fatal(err)
	}
	ops := cloneFileOps{
		cloneAt:       func(*os.File, *os.File, string) (bool, error) { return false, unix.EOPNOTSUPP },
		clone:         func(*os.File, *os.File) error { return unix.EOPNOTSUPP },
		openRegularAt: openRegularAt,
	}
	f.root.cloneOpsOverride = &ops
	if err := f.Scan(); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	return f
}

func forcedClonePerfBody(size int, seed byte) []byte {
	body := make([]byte, size)
	for i := range body {
		body[i] = byte((i*31 + i/257 + int(seed)) % 251)
	}
	return body
}

func forcedClonePerfRecord(name string, body []byte, version Vector, modTime int64) FileInfo {
	sum := sha256.Sum256(body)
	return FileInfo{Name: name, Hash: hex.EncodeToString(sum[:]), Size: int64(len(body)), ModTime: modTime, Version: version}
}

func forcedClonePerfFetcher(body []byte) Fetcher {
	return func(_ context.Context, _ FileInfo, w io.Writer) error {
		n, err := w.Write(body)
		if err == nil && n != len(body) {
			return io.ErrShortWrite
		}
		return err
	}
}

func verifyForcedClonePerfFile(t *testing.T, f *Folder, want FileInfo, body []byte) {
	t.Helper()
	got, _, ok := f.Lookup(want.Name)
	if !ok || got.Deleted || got.Hash != want.Hash || got.Size != want.Size || !reflect.DeepEqual(got.Version, want.Version) {
		t.Fatalf("final indexed record=%+v, want=%+v, found=%v", got, want, ok)
	}
	data, err := os.ReadFile(filepath.Join(f.Root, filepath.FromSlash(want.Name)))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	if !bytes.Equal(data, body) || hex.EncodeToString(sum[:]) != want.Hash {
		t.Fatalf("final file hash=%s, want=%s, bytes_equal=%v", hex.EncodeToString(sum[:]), want.Hash, bytes.Equal(data, body))
	}
}

func forcedClonePerfStats(before, after WriteStats) WriteStats {
	return WriteStats{
		HistoryMetadataBytes:     after.HistoryMetadataBytes - before.HistoryMetadataBytes,
		HistoryContentBytes:      after.HistoryContentBytes - before.HistoryContentBytes,
		CloneFallbackBytes:       after.CloneFallbackBytes - before.CloneFallbackBytes,
		CoWCloneBytes:            after.CoWCloneBytes - before.CoWCloneBytes,
		DeltaPatchBytes:          after.DeltaPatchBytes - before.DeltaPatchBytes,
		DeltaPayloadBytes:        after.DeltaPayloadBytes - before.DeltaPayloadBytes,
		DeltaNetworkBytesAvoided: after.DeltaNetworkBytesAvoided - before.DeltaNetworkBytesAvoided,
		FullBodyStagingBytes:     after.FullBodyStagingBytes - before.FullBodyStagingBytes,
		SingleFetchPayloadBytes:  after.SingleFetchPayloadBytes - before.SingleFetchPayloadBytes,
		BatchPayloadBytes:        after.BatchPayloadBytes - before.BatchPayloadBytes,
		DurableGroups:            after.DurableGroups - before.DurableGroups,
		FsyncAttempts:            after.FsyncAttempts - before.FsyncAttempts,
		FullSyncAttempts:         after.FullSyncAttempts - before.FullSyncAttempts,
		BarrierFsyncAttempts:     after.BarrierFsyncAttempts - before.BarrierFsyncAttempts,
		FlushFailures:            after.FlushFailures - before.FlushFailures,
	}
}

func printForcedClonePerfResult(name string, elapsed time.Duration, stats WriteStats) {
	fmt.Printf("forced-unsupported-clone host_os=%s simulation=per-folder-EOPNOTSUPP case=%s elapsed=%s payload_single=%d payload_batch=%d payload_delta=%d staging=%d fallback=%d patch=%d history_content=%d cow_logical_excluded=%d delta_savings_excluded=%d fsync=%d fullsync=%d barrier_fsync=%d flush_failures=%d durable_groups=%d\n",
		runtime.GOOS, name, elapsed, stats.SingleFetchPayloadBytes, stats.BatchPayloadBytes, stats.DeltaPayloadBytes,
		stats.FullBodyStagingBytes, stats.CloneFallbackBytes, stats.DeltaPatchBytes, stats.HistoryContentBytes,
		stats.CoWCloneBytes, stats.DeltaNetworkBytesAvoided, stats.FsyncAttempts, stats.FullSyncAttempts,
		stats.BarrierFsyncAttempts, stats.FlushFailures, stats.DurableGroups)
}
