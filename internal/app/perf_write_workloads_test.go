package app

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"sharedir/internal/folder"
	"sharedir/internal/transport"
)

const writeWorkloadUnchangedPaths = 16

type writeWorkloadObservation struct {
	deltaRequests      atomic.Int64
	fullBodyRequests   atomic.Int64
	deltaResponseBytes atomic.Int64
}

func (o *writeWorkloadObservation) reset() {
	o.deltaRequests.Store(0)
	o.fullBodyRequests.Store(0)
	o.deltaResponseBytes.Store(0)
}

func writeWorkloadServer(t testing.TB, owner, peer *Daemon, observation *writeWorkloadObservation) *httptest.Server {
	t.Helper()
	allowed := func(id string) bool { return id == peer.ID.ID }
	handler := (&transport.Server{Folder: owner.folder, State: folderPeerState{owner.folder}, Allowed: allowed}).Handler()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/delta":
			observation.deltaRequests.Add(1)
			handler.ServeHTTP(&deltaCountingWriter{ResponseWriter: w, count: &observation.deltaResponseBytes}, r)
		case "/file", "/files":
			observation.fullBodyRequests.Add(1)
			handler.ServeHTTP(w, r)
		default:
			handler.ServeHTTP(w, r)
		}
	}))
	srv.EnableHTTP2 = true
	srv.TLS = transport.ServerTLS(owner.ID, allowed, nil)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

type writeWorkloadFixture struct {
	source, receiver *Daemon
	measurement      *folder.PersistenceMeasurement
	observation      *writeWorkloadObservation
	client           *transport.Client
	ctx              context.Context
	addr             string
}

func newWriteWorkloadFixture(t *testing.T, extra map[string][]byte) *writeWorkloadFixture {
	t.Helper()
	base := t.TempDir()
	var measurement folder.PersistenceMeasurement
	source := perfDaemon(t, base, "source", nil)
	receiver := perfDaemon(t, base, "receiver", &measurement)
	requireNoError(t, source.folder.SetPeers([]string{receiver.ID.ID}))
	requireNoError(t, receiver.folder.SetPeers([]string{source.ID.ID}))
	for i := range writeWorkloadUnchangedPaths {
		name := filepath.Join("unchanged", fmt.Sprintf("live-%02d.txt", i))
		body := []byte(fmt.Sprintf("stable workload path %02d\n", i))
		writeWorkloadFile(t, source.folder.Root, name, body)
	}
	for name, body := range extra {
		writeWorkloadFile(t, source.folder.Root, name, body)
	}
	mustScan(t, source.folder)

	observation := &writeWorkloadObservation{}
	srv := writeWorkloadServer(t, source, receiver, observation)
	client := perfClient(t, receiver, source)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	addr := strings.TrimPrefix(srv.URL, "https://")
	perfTransfer(t, ctx, receiver, source, client, addr, true)
	f := &writeWorkloadFixture{
		source: source, receiver: receiver, measurement: &measurement,
		observation: observation, client: client, ctx: ctx, addr: addr,
	}
	f.verifyTree(t)
	observation.reset()
	return f
}

func writeWorkloadFile(t testing.TB, root, name string, body []byte) {
	t.Helper()
	path := filepath.Join(root, name)
	mustMkdirAll(t, filepath.Dir(path), 0700)
	writeTestFile(t, path, body, 0600)
}

func (f *writeWorkloadFixture) transfer(t testing.TB) {
	t.Helper()
	perfTransfer(t, f.ctx, f.receiver, f.source, f.client, f.addr, false)
}

func (f *writeWorkloadFixture) verifyTree(t testing.TB) {
	t.Helper()
	sourceState, _, _ := f.source.folder.DurableState()
	receiverState, _, _ := f.receiver.folder.DurableState()
	expected := make([]folder.FileInfo, 0, len(sourceState))
	got := make([]folder.FileInfo, 0, len(receiverState))
	byName := make(map[string]folder.FileInfo, len(receiverState))
	for _, fi := range sourceState {
		if !fi.Deleted {
			expected = append(expected, fi)
		}
	}
	for _, fi := range receiverState {
		if !fi.Deleted {
			got = append(got, fi)
			byName[fi.Name] = fi
		}
	}
	if len(got) != len(expected) {
		t.Fatalf("receiver live paths=%d, source live paths=%d", len(got), len(expected))
	}
	for i, want := range expected {
		if got[i].Name != want.Name {
			t.Fatalf("receiver path %q, want %q", got[i].Name, want.Name)
		}
	}
	perfVerify(t, f.receiver, expected, byName)
}

type writeWorkloadResult struct {
	elapsed time.Duration
	size    int64
	bytes   map[string]uint64
	groups  uint64
}

// measureWriteWorkload keeps setup outside the operation and verification outside
// elapsed time; the final persistence snapshot follows verification.
func measureWriteWorkload(t *testing.T, name string, measurement *folder.PersistenceMeasurement, logicalSize int64, operation, verify func()) writeWorkloadResult {
	t.Helper()
	beforeBytes, beforeGroups := measurement.Snapshot()
	started := time.Now()
	operation()
	elapsed := time.Since(started)
	verify()
	afterBytes, afterGroups := measurement.Snapshot()
	result := writeWorkloadResult{
		elapsed: elapsed,
		size:    logicalSize,
		bytes:   persistenceByteDelta(beforeBytes, afterBytes),
		groups:  afterGroups - beforeGroups,
	}
	fmt.Printf("write-workload case=%s elapsed=%s logical_file_size=%dB partial_index_persistence_bytes_by_kind={%s} durable_group_delta=%d [partial index/persistence data; NOT SSD writes]\n",
		name, result.elapsed, result.size, formatPersistenceBytes(result.bytes), result.groups)
	return result
}

func persistenceByteDelta(before, after map[string]uint64) map[string]uint64 {
	delta := make(map[string]uint64, len(after))
	for kind, total := range after {
		if total > before[kind] {
			delta[kind] = total - before[kind]
		}
	}
	return delta
}

func formatPersistenceBytes(byKind map[string]uint64) string {
	kinds := make([]string, 0, len(byKind))
	for kind := range byKind {
		kinds = append(kinds, kind)
	}
	sort.Strings(kinds)
	parts := make([]string, 0, len(kinds))
	for _, kind := range kinds {
		parts = append(parts, fmt.Sprintf("%s:%d", kind, byKind[kind]))
	}
	return strings.Join(parts, ",")
}

func deterministicWorkloadBody(size int, seed byte) []byte {
	body := make([]byte, size)
	for i := range body {
		body[i] = byte((i*31 + i/257 + int(seed)) % 251)
	}
	return body
}

func TestPerfWriteWorkloads(t *testing.T) {
	if os.Getenv("SHAREDIR_PERF") != "1" {
		t.Skip("set SHAREDIR_PERF=1")
	}

	t.Run("receive_nested_new_file", func(t *testing.T) {
		f := newWriteWorkloadFixture(t, nil)
		name := filepath.Join("new", "nested", "received.bin")
		body := deterministicWorkloadBody(73<<10, 11)
		measureWriteWorkload(t, "receive_nested_new_file", f.measurement, int64(len(body)), func() {
			writeWorkloadFile(t, f.source.folder.Root, name, body)
			mustScan(t, f.source.folder)
			f.transfer(t)
		}, func() {
			f.verifyTree(t)
			requireFileContents(t, filepath.Join(f.receiver.folder.Root, name), body, "received nested file")
		})
	})

	t.Run("delta_single_block_change", func(t *testing.T) {
		name := filepath.Join("delta", "large.bin")
		baseBody := deterministicWorkloadBody(9<<20, 29)
		targetBody := bytes.Clone(baseBody)
		const changedBlock = 3 << 20
		for i := changedBlock; i < changedBlock+(1<<20); i++ {
			targetBody[i] = ^targetBody[i]
		}
		f := newWriteWorkloadFixture(t, map[string][]byte{name: baseBody})
		measureWriteWorkload(t, "delta_single_block_change", f.measurement, int64(len(targetBody)), func() {
			writeWorkloadFile(t, f.source.folder.Root, name, targetBody)
			mustScan(t, f.source.folder)
			f.transfer(t)
		}, func() {
			f.verifyTree(t)
			requireFileContents(t, filepath.Join(f.receiver.folder.Root, name), targetBody, "delta-updated file")
		})
		deltas := f.observation.deltaRequests.Load()
		fullBodies := f.observation.fullBodyRequests.Load()
		t.Logf("delta observation: delta_requests=%d full_body_requests=%d delta_response_body_bytes=%d", deltas, fullBodies, f.observation.deltaResponseBytes.Load())
		if deltas == 0 {
			t.Fatal("delta endpoint was not observed")
		}
		if fullBodies != 0 {
			t.Fatalf("delta update fell back to full body endpoint: requests=%d", fullBodies)
		}
	})

	t.Run("rename_reuses_unchanged_content", func(t *testing.T) {
		oldName := filepath.Join("move", "old.bin")
		newName := filepath.Join("move", "renamed.bin")
		donorName := filepath.Join("unchanged", "reuse-donor.bin")
		body := deterministicWorkloadBody(512<<10, 47)
		f := newWriteWorkloadFixture(t, map[string][]byte{oldName: body, donorName: body})
		measureWriteWorkload(t, "rename_reuses_unchanged_content", f.measurement, int64(len(body)), func() {
			if err := os.Rename(filepath.Join(f.source.folder.Root, oldName), filepath.Join(f.source.folder.Root, newName)); err != nil {
				t.Fatal(err)
			}
			mustScan(t, f.source.folder)
			f.transfer(t)
		}, func() {
			f.verifyTree(t)
			requireFileContents(t, filepath.Join(f.receiver.folder.Root, newName), body, "renamed file")
			if _, err := os.Lstat(filepath.Join(f.receiver.folder.Root, oldName)); !os.IsNotExist(err) {
				t.Fatalf("old receiver path still exists or cannot be checked: %v", err)
			}
		})
		bodyRequests := f.observation.fullBodyRequests.Load()
		t.Logf("content reuse observation: full_body_requests=%d", bodyRequests)
		if bodyRequests != 0 {
			t.Fatalf("rename fetched full content instead of reusing receiver content: requests=%d", bodyRequests)
		}
	})
}
