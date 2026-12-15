package folder

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func downloadRecord(body string, size int64) FileInfo {
	r := incoming(body, Vector{"B": 1}, time.Now().Add(time.Hour).UnixNano())
	r.Size = size
	r.Name = "downloaded"
	return r
}

func assertDownloadFailedCleanly(t *testing.T, n *node, r FileInfo, fetch Fetcher, progress ...Progress) {
	t.Helper()
	before, seq := n.f.Snapshot()
	var p Progress
	if len(progress) != 0 {
		p = progress[0]
	}
	_, failed := n.f.ApplyRemote(context.Background(), "B", []FileInfo{r}, fetch, p)
	if failed != 1 {
		t.Fatalf("failed = %d, want 1", failed)
	}
	after, afterSeq := n.f.Snapshot()
	if !reflect.DeepEqual(before, after) || seq != afterSeq {
		t.Fatalf("index changed: before=%+v/%d after=%+v/%d", before, seq, after, afterSeq)
	}
	if _, err := os.Lstat(filepath.Join(n.f.Root, r.Name)); !os.IsNotExist(err) {
		t.Fatalf("target should be absent, stat error = %v", err)
	}
	entries, err := os.ReadDir(n.f.Root)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if len(entry.Name()) >= len(tmpPrefix) && entry.Name()[:len(tmpPrefix)] == tmpPrefix {
			t.Fatalf("temporary file was not cleaned: %q", entry.Name())
		}
	}
}

func TestDownloadSizesAndFailures(t *testing.T) {
	cases := []struct {
		name, hashBody, body string
		size                 int64
		kind                 string
	}{
		{"negative", "", "", -1, "negative"},
		{"zero", "", "", 0, "success"},
		{"short", "four", "four", 5, "body"},
		{"oversize", "four", "four", 3, "oversize"},
		{"max_int64", "", "", int64(^uint64(0) >> 1), "max"},
		{"hash", "else", "body", 4, "body"},
		{"fetch", "body", "", 4, "fetch"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			n := applySeed(t)
			defer n.f.Close()
			r := downloadRecord(tc.hashBody, tc.size)
			fetch := bodyFetch(tc.body)
			switch tc.kind {
			case "negative":
				fetch = func(context.Context, FileInfo, io.Writer) error { t.Fatal("invalid size reached Fetcher"); return nil }
			case "oversize":
				fetch = func(_ context.Context, _ FileInfo, w io.Writer) error { _, _ = io.WriteString(w, tc.body); return nil }
			case "fetch":
				fetch = func(context.Context, FileInfo, io.Writer) error { return errors.New("fetch failed") }
			}
			if tc.kind == "success" {
				_, failed := n.f.ApplyRemote(context.Background(), "B", []FileInfo{r}, fetch, nil)
				if failed != 0 {
					t.Fatalf("failed = %d, want 0", failed)
				}
				if b, err := os.ReadFile(filepath.Join(n.f.Root, r.Name)); err != nil || len(b) != 0 {
					t.Fatalf("downloaded body=%q, err=%v", b, err)
				}
			} else if tc.kind == "max" {
				p := &planRecorder{}
				assertDownloadFailedCleanly(t, n, r, fetch, p)
				if p.files != 1 || p.bytes != r.Size {
					t.Fatalf("plan = (%d files, %d bytes), want (1, %d)", p.files, p.bytes, r.Size)
				}
			} else {
				assertDownloadFailedCleanly(t, n, r, fetch)
			}
		})
	}
}

type planRecorder struct {
	files int
	bytes int64
}

func (p *planRecorder) Plan(files int, bytes int64) { p.files, p.bytes = files, bytes }
func (*planRecorder) Done(FileInfo, Event, int64)   {}

func TestDownloadWriteAccounting(t *testing.T) {
	n := newNode(t, "A")
	defer n.f.Close()
	before := n.f.WriteStats()

	exact := incoming("body", Vector{"B": 1}, 200e9)
	exact.Name = "exact"
	if _, failed := n.f.ApplyRemote(context.Background(), "B", []FileInfo{exact}, bodyFetch("body"), nil); failed != 0 {
		t.Fatalf("exact download failed %d records", failed)
	}

	short := incoming("abcd", Vector{"B": 1}, 200e9)
	short.Name = "short"
	if _, failed := n.f.ApplyRemote(context.Background(), "B", []FileInfo{short}, bodyFetch("abc"), nil); failed != 1 {
		t.Fatalf("short download failures=%d, want 1", failed)
	}

	overlong := incoming("wxyz", Vector{"B": 1}, 200e9)
	overlong.Name = "overlong"
	if _, failed := n.f.ApplyRemote(context.Background(), "B", []FileInfo{overlong}, bodyFetch("body-extra"), nil); failed != 1 {
		t.Fatalf("overlong download failures=%d, want 1", failed)
	}

	retry := incoming("rtry", Vector{"B": 1}, 200e9)
	retry.Name = "retry"
	fetchErr := errors.New("fetch failed")
	failingFetch := func(_ context.Context, _ FileInfo, w io.Writer) error {
		if _, err := io.WriteString(w, "ab"); err != nil {
			return err
		}
		return fetchErr
	}
	if _, failed := n.f.ApplyRemote(context.Background(), "B", []FileInfo{retry}, failingFetch, nil); failed != 1 {
		t.Fatalf("failed download failures=%d, want 1", failed)
	}
	if _, failed := n.f.ApplyRemote(context.Background(), "B", []FileInfo{retry}, bodyFetch("rtry"), nil); failed != 0 {
		t.Fatalf("retried download failures=%d, want 0", failed)
	}

	after := n.f.WriteStats()
	if got := after.FullBodyStagingBytes - before.FullBodyStagingBytes; got != 17 {
		t.Fatalf("full-body staging bytes=%d, want 17 accepted bytes", got)
	}
	if got := after.SingleFetchPayloadBytes - before.SingleFetchPayloadBytes; got != 23 {
		t.Fatalf("single-fetch payload bytes=%d, want 23 delivered bytes", got)
	}
	if after.BatchPayloadBytes != before.BatchPayloadBytes {
		t.Fatalf("batch payload changed on ordinary fetch: before=%d after=%d", before.BatchPayloadBytes, after.BatchPayloadBytes)
	}
}

func TestDownloadRejectsSubstitutedTemp(t *testing.T) {
	for _, streamErr := range []bool{false, true} {
		t.Run(fmt.Sprintf("stream_error_%v", streamErr), func(t *testing.T) {
			n := newNode(t, "A")
			defer n.f.Close()
			r := incoming("body", Vector{"B": 1}, 200e9)
			replacement := []byte("unrelated replacement")
			fetchErr := errors.New("fetch failed")

			fetch := func(_ context.Context, _ FileInfo, w io.Writer) error {
				if _, err := io.WriteString(w, "body"); err != nil {
					return err
				}
				entries, err := os.ReadDir(n.f.Root)
				if err != nil {
					return err
				}
				var tempPath string
				for _, entry := range entries {
					if len(entry.Name()) >= len(tmpPrefix) && entry.Name()[:len(tmpPrefix)] == tmpPrefix {
						tempPath = filepath.Join(n.f.Root, entry.Name())
						break
					}
				}
				if tempPath == "" {
					return errors.New("missing staging leaf")
				}
				if err := os.Remove(tempPath); err != nil {
					return err
				}
				if err := os.WriteFile(tempPath, replacement, 0600); err != nil {
					return err
				}
				if streamErr {
					return fetchErr
				}
				return nil
			}

			stage, err := n.f.download(context.Background(), n.f.root, r, fetch)
			if stage != nil || err == nil {
				t.Fatalf("download returned stage=%v, err=%v; want rejected substituted leaf", stage, err)
			}
			if !errors.Is(err, errCloneChanged) {
				t.Fatalf("download error=%v, want identity mismatch", err)
			}
			if streamErr && !errors.Is(err, fetchErr) {
				t.Fatalf("download error=%v, lost original fetch error", err)
			}
			entries, err := os.ReadDir(n.f.Root)
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, entry := range entries {
				if len(entry.Name()) >= len(tmpPrefix) && entry.Name()[:len(tmpPrefix)] == tmpPrefix {
					got, readErr := os.ReadFile(filepath.Join(n.f.Root, entry.Name()))
					if readErr == nil && string(got) == string(replacement) {
						found = true
						break
					}
				}
			}
			if !found {
				t.Fatal("replacement leaf bytes were removed")
			}
		})
	}
}

func TestDownloadSyncFailureCleansTemp(t *testing.T) {
	n := applySeed(t)
	defer n.f.Close()
	r := downloadRecord("body", 4)
	n.f.SetPersistenceProbe(PersistenceProbe{Fault: func(_, phase string, _, _ uint64) error {
		if phase == "G1" {
			return errors.New("sync failed")
		}
		return nil
	}})
	assertDownloadFailedCleanly(t, n, r, bodyFetch("body"))
}

func TestDownloadCloseFailureCleansTemp(t *testing.T) {
	n := applySeed(t)
	defer n.f.Close()
	r := downloadRecord("body", 4)
	oldClose := closeDownloadedFile
	closeDownloadedFile = func(file *os.File) error {
		_ = file.Close()
		return errors.New("close failed")
	}
	t.Cleanup(func() { closeDownloadedFile = oldClose })
	assertDownloadFailedCleanly(t, n, r, bodyFetch("body"))
	stats := n.f.WriteStats()
	if stats.FullBodyStagingBytes != 4 || stats.SingleFetchPayloadBytes != 4 {
		t.Fatalf("close-failed download stats=%+v, want 4 staged and 4 delivered bytes", stats)
	}
}
