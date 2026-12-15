package app

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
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
	if source.folder.MassProtectionEnabled() || receiver.folder.MassProtectionEnabled() {
		t.Fatal("direct loopback fixture unexpectedly enabled mass admission")
	}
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
func (f *writeWorkloadFixture) transferMeasured(t testing.TB, samples *[]time.Duration) {
	t.Helper()
	started := time.Now()
	f.transfer(t)
	*samples = append(*samples, time.Since(started))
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
	elapsed            time.Duration
	fixtureFileBytes   int64
	bytes              map[string]uint64
	folderStats        folder.WriteStats
	activityStats      ActivityWriteStats
	groups             uint64
	publicationP95     time.Duration
	publicationSamples int
}

// measureWriteWorkload excludes setup and verification from both measurements.
// Each publication sample starts before the loopback IndexSince request and ends
// after the receiver's durable apply group returns; source scan time is excluded.
func measureWriteWorkload(t *testing.T, name string, f *writeWorkloadFixture, logicalSize int64, operation func(*[]time.Duration), verify func()) writeWorkloadResult {
	t.Helper()
	beforeBytes, beforeGroups := f.measurement.Snapshot()
	beforeStats := f.receiver.folder.WriteStats()
	beforeActivity := f.receiver.act.WriteStats()
	started := time.Now()
	var publication []time.Duration
	operation(&publication)
	elapsed := time.Since(started)
	afterBytes, afterGroups := f.measurement.Snapshot()
	afterStats := f.receiver.folder.WriteStats()
	afterActivity := f.receiver.act.WriteStats()
	verify()
	result := writeWorkloadResult{
		elapsed:            elapsed,
		fixtureFileBytes:   logicalSize,
		bytes:              persistenceByteDelta(beforeBytes, afterBytes),
		folderStats:        writeStatsDelta(beforeStats, afterStats),
		activityStats:      activityStatsDelta(beforeActivity, afterActivity),
		groups:             afterGroups - beforeGroups,
		publicationSamples: len(publication),
	}
	if result.publicationSamples > 0 {
		sort.Slice(publication, func(i, j int) bool { return publication[i] < publication[j] })
		p95 := (95*len(publication)+99)/100 - 1
		result.publicationP95 = publication[p95]
	}
	if result.groups != result.folderStats.DurableGroups {
		t.Fatalf("probe/runtime durable group deltas differ: probe=%d runtime=%d", result.groups, result.folderStats.DurableGroups)
	}
	p95, spread := "not_applicable", "not_applicable"
	if result.publicationSamples > 0 {
		p95 = result.publicationP95.String()
		spread = fmt.Sprintf("%s..%s", publication[0], publication[len(publication)-1])
	}
	fmt.Printf("write-workload case=%s elapsed=%s fixture_file_bytes=%d publication_p95=%s publication_samples=%d publication_spread=%s probe_persistence_bytes_by_kind={%s} runtime_write_delta=%+v activity_write_delta=%+v logical_write_bytes=%d durable_group_delta=%d [logical application writes; not physical SSD/NAND writes]\\n",
		name, result.elapsed, result.fixtureFileBytes, p95, result.publicationSamples, spread, formatPersistenceBytes(result.bytes),
		result.folderStats, result.activityStats, logicalWriteBytes(result.folderStats, result.activityStats), result.groups)
	return result
}

func durationP95(values []time.Duration) time.Duration {
	if len(values) == 0 {
		return 0
	}
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	return values[(95*len(values)+99)/100-1]
}

func writeStatsDelta(before, after folder.WriteStats) folder.WriteStats {
	return folder.WriteStats{
		IndexBytes:               after.IndexBytes - before.IndexBytes,
		JournalBytes:             after.JournalBytes - before.JournalBytes,
		IntentBytes:              after.IntentBytes - before.IntentBytes,
		HistoryMetadataBytes:     after.HistoryMetadataBytes - before.HistoryMetadataBytes,
		HistoryContentBytes:      after.HistoryContentBytes - before.HistoryContentBytes,
		MassDecisionBytes:        after.MassDecisionBytes - before.MassDecisionBytes,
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

func activityStatsDelta(before, after ActivityWriteStats) ActivityWriteStats {
	return ActivityWriteStats{
		Bytes:         after.Bytes - before.Bytes,
		WriteAttempts: after.WriteAttempts - before.WriteAttempts,
		WriteFailures: after.WriteFailures - before.WriteFailures,
	}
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

func activityEventsEqual(left, right []Event) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		a, b := left[i], right[i]
		if !a.Time.Equal(b.Time) || a.Kind != b.Kind || a.Name != b.Name || a.Peer != b.Peer || a.Size != b.Size {
			return false
		}
	}
	return true
}

func runActivityPersistenceTrace(t *testing.T, path string, interval, duration time.Duration, changes map[time.Duration]int64) (ActivityWriteStats, int) {
	t.Helper()
	act := loadActivity(path)
	start := time.Now()
	flushCalls := 0
	for elapsed := time.Duration(0); elapsed <= duration; elapsed += 250 * time.Millisecond {
		if size, ok := changes[elapsed]; ok {
			act.add(Event{
				Time: start.Add(elapsed), Kind: "in", Name: fmt.Sprintf("trace-%d", elapsed), Peer: "trace-peer", Size: size,
			})
		}
		if elapsed > 0 && elapsed%interval == 0 {
			act.flush()
			flushCalls++
		}
	}
	// Mirrors watchLoop's orderly-shutdown flush after its periodic writer stops.
	act.flush()
	flushCalls++
	persisted := loadActivity(path)
	wantDays, wantEvents := act.snapshot(1, keepEvents)
	gotDays, gotEvents := persisted.snapshot(1, keepEvents)
	if !reflect.DeepEqual(gotDays, wantDays) || !activityEventsEqual(gotEvents, wantEvents) {
		t.Fatalf("activity trace failed to persist equivalent content: days=%+v/%+v events=%d/%d",
			gotDays, wantDays, len(gotEvents), len(wantEvents))
	}
	return act.WriteStats(), flushCalls
}

func TestPerfWriteWorkloads(t *testing.T) {
	if os.Getenv("SHAREDIR_PERF") != "1" {
		t.Skip("set SHAREDIR_PERF=1")
	}
	fmt.Println("write-workload note: direct cases run with mass admission disabled; a separate case measures protected publication with complete-snapshot evidence.")
	t.Run("group_batch_limits", runPerfGroupBatchLimits)

	t.Run("activity_persistence_schedule", func(t *testing.T) {
		type traceCase struct {
			name     string
			duration time.Duration
			changes  map[time.Duration]int64
		}
		cases := []traceCase{
			{
				name: "sustained", duration: 5 * time.Minute,
				changes: make(map[time.Duration]int64, 1200),
			},
			{
				name: "sparse", duration: 182 * time.Second,
				changes: map[time.Duration]int64{
					0: 1, 15 * time.Second: 2, 75 * time.Second: 3, 181 * time.Second: 4,
				},
			},
			{name: "idle", duration: 182 * time.Second, changes: map[time.Duration]int64{}},
		}
		for i := range 1200 {
			cases[0].changes[time.Duration(i)*250*time.Millisecond] = 1
		}
		for repetition := range 3 {
			for _, interval := range []time.Duration{2 * time.Second, time.Minute} {
				for _, trace := range cases {
					t.Run(fmt.Sprintf("%s_%s_rep%d", trace.name, interval, repetition+1), func(t *testing.T) {
						stats, flushCalls := runActivityPersistenceTrace(t,
							filepath.Join(t.TempDir(), "activity.json"), interval, trace.duration, trace.changes)
						fmt.Printf("activity-workload case=%s interval=%s repetition=%d flush_calls=%d write_stats=%+v logical_activity_bytes=%d\n",
							trace.name, interval, repetition+1, flushCalls, stats, stats.Bytes)
					})
				}
			}
		}
	})

	const samples = 5
	t.Run("idle_repeated_scan_and_status", func(t *testing.T) {
		f := newWriteWorkloadFixture(t, nil)
		before := f.receiver.folder.PersistenceStats()
		result := measureWriteWorkload(t, "idle_repeated_scan_and_status", f, 0, func(_ *[]time.Duration) {
			for range samples {
				mustScan(t, f.receiver.folder)
				status := f.receiver.Status()
				if !status.Running || status.WriteAccounting == nil {
					t.Fatalf("status omitted live write accounting: %+v", status)
				}
			}
		}, func() { f.verifyTree(t) })
		if after := f.receiver.folder.PersistenceStats(); after != before {
			t.Fatalf("idle scans and status queries persisted writes: before=%+v after=%+v", before, after)
		}
		if result.groups != 0 || result.folderStats != (folder.WriteStats{}) || result.activityStats != (ActivityWriteStats{}) {
			t.Fatalf("idle scans and status queries changed write accounting: %+v", result)
		}
	})

	t.Run("small_file_bursts", func(t *testing.T) {
		f := newWriteWorkloadFixture(t, nil)
		const filesPerSample = 8
		const fileSize = 11 << 10
		var inputBytes int64
		measureWriteWorkload(t, "small_file_bursts", f, int64(samples*filesPerSample*fileSize), func(publications *[]time.Duration) {
			for sample := range samples {
				for i := range filesPerSample {
					body := deterministicWorkloadBody(fileSize, byte(sample*filesPerSample+i))
					name := filepath.Join("burst", fmt.Sprintf("sample-%02d", sample), fmt.Sprintf("file-%02d.bin", i))
					writeWorkloadFile(t, f.source.folder.Root, name, body)
					inputBytes += int64(len(body))
				}
				mustScan(t, f.source.folder)
				f.transferMeasured(t, publications)
			}
		}, func() { f.verifyTree(t) })
		if inputBytes != int64(samples*filesPerSample*fileSize) {
			t.Fatalf("small-file input bytes=%d", inputBytes)
		}
	})

	t.Run("single_new_body", func(t *testing.T) {
		f := newWriteWorkloadFixture(t, nil)
		const bodySize = 73 << 10
		bodies := make([][]byte, samples)
		for sample := range samples {
			bodies[sample] = deterministicWorkloadBody(bodySize, byte(11+sample))
		}
		measureWriteWorkload(t, "single_new_body", f, samples*int64(bodySize), func(publications *[]time.Duration) {
			for sample := range samples {
				name := filepath.Join("new", "nested", fmt.Sprintf("received-%02d.bin", sample))
				writeWorkloadFile(t, f.source.folder.Root, name, bodies[sample])
				mustScan(t, f.source.folder)
				f.transferMeasured(t, publications)
			}
		}, func() {
			f.verifyTree(t)
			for sample := range samples {
				name := filepath.Join("new", "nested", fmt.Sprintf("received-%02d.bin", sample))
				requireFileContents(t, filepath.Join(f.receiver.folder.Root, name), bodies[sample], "received single body")
			}
		})
	})

	t.Run("rename_reuses_unchanged_content", func(t *testing.T) {
		const bodySize = 512 << 10
		body := deterministicWorkloadBody(bodySize, 47)
		extra := make(map[string][]byte, 2*samples)
		for sample := range samples {
			extra[filepath.Join("move", fmt.Sprintf("old-%02d.bin", sample))] = body
			extra[filepath.Join("unchanged", fmt.Sprintf("reuse-donor-%02d.bin", sample))] = body
		}
		f := newWriteWorkloadFixture(t, extra)
		measureWriteWorkload(t, "rename_reuses_unchanged_content", f, samples*int64(len(body)), func(publications *[]time.Duration) {
			for sample := range samples {
				oldName := filepath.Join("move", fmt.Sprintf("old-%02d.bin", sample))
				newName := filepath.Join("move", fmt.Sprintf("renamed-%02d.bin", sample))
				if err := os.Rename(filepath.Join(f.source.folder.Root, oldName), filepath.Join(f.source.folder.Root, newName)); err != nil {
					t.Fatal(err)
				}
				mustScan(t, f.source.folder)
				f.transferMeasured(t, publications)
			}
		}, func() {
			f.verifyTree(t)
			for sample := range samples {
				newName := filepath.Join("move", fmt.Sprintf("renamed-%02d.bin", sample))
				requireFileContents(t, filepath.Join(f.receiver.folder.Root, newName), body, "reused renamed file")
			}
		})
		if got := f.observation.fullBodyRequests.Load(); got != 0 {
			t.Fatalf("rename/reuse requested full body payloads: %d", got)
		}
	})

	t.Run("delta_one_block_1_mib_update", func(t *testing.T) {
		name := filepath.Join("delta", "large.bin")
		baseBody := deterministicWorkloadBody(9<<20, 29)
		targetBody := bytes.Clone(baseBody)
		f := newWriteWorkloadFixture(t, map[string][]byte{name: baseBody})
		result := measureWriteWorkload(t, "delta_one_block_1_mib_update", f, samples*int64(len(targetBody)), func(publications *[]time.Duration) {
			for sample := range samples {
				changedBlock := sample * folder.DeltaBlockSize
				for i := changedBlock; i < changedBlock+folder.DeltaBlockSize; i++ {
					targetBody[i] = ^targetBody[i]
				}
				writeWorkloadFile(t, f.source.folder.Root, name, targetBody)
				mustScan(t, f.source.folder)
				f.transferMeasured(t, publications)
			}
		}, func() {
			f.verifyTree(t)
			requireFileContents(t, filepath.Join(f.receiver.folder.Root, name), targetBody, "delta-updated file")
		})
		if got := f.observation.deltaRequests.Load(); got != samples {
			t.Fatalf("delta requests=%d, want %d", got, samples)
		}
		if got := f.observation.fullBodyRequests.Load(); got != 0 {
			t.Fatalf("delta update used full-body requests=%d", got)
		}
		if want := uint64(samples * folder.DeltaBlockSize); result.folderStats.DeltaPayloadBytes != want || result.folderStats.DeltaPatchBytes != want {
			t.Fatalf("delta payload/patch bytes=%d/%d, want %d", result.folderStats.DeltaPayloadBytes, result.folderStats.DeltaPatchBytes, want)
		}
		if want := uint64(samples * ((9 << 20) - folder.DeltaBlockSize)); result.folderStats.DeltaNetworkBytesAvoided != want {
			t.Fatalf("verified delta network savings=%d, want %d", result.folderStats.DeltaNetworkBytesAvoided, want)
		}
		if result.folderStats.SingleFetchPayloadBytes != 0 || result.folderStats.FullBodyStagingBytes != 0 {
			t.Fatalf("successful delta was counted as a full body: %+v", result.folderStats)
		}
		t.Logf("delta observation: requests=%d full_body_requests=%d response_bytes=%d", f.observation.deltaRequests.Load(), f.observation.fullBodyRequests.Load(), f.observation.deltaResponseBytes.Load())
	})

	t.Run("delete_and_history_restore", func(t *testing.T) {
		const bodySize = 64 << 10
		extra := make(map[string][]byte, samples)
		bodies := make([][]byte, samples)
		names := make([]string, samples)
		var total int64
		for sample := range samples {
			name := filepath.Join("history", fmt.Sprintf("deleted-%02d.bin", sample))
			body := deterministicWorkloadBody(bodySize, byte(101+sample))
			names[sample], bodies[sample], extra[name] = name, body, body
			total += int64(len(body))
		}
		f := newWriteWorkloadFixture(t, extra)
		reverseObservation := &writeWorkloadObservation{}
		reverseServer := writeWorkloadServer(t, f.receiver, f.source, reverseObservation)
		reverseClient := perfClient(t, f.source, f.receiver)
		reverseAddr := strings.TrimPrefix(reverseServer.URL, "https://")
		measureWriteWorkload(t, "delete_and_history_restore", f, total, func(publications *[]time.Duration) {
			for sample, name := range names {
				if err := os.Remove(filepath.Join(f.source.folder.Root, name)); err != nil {
					t.Fatal(err)
				}
				mustScan(t, f.source.folder)
				f.transferMeasured(t, publications)
				if _, err := os.Lstat(filepath.Join(f.receiver.folder.Root, name)); !os.IsNotExist(err) {
					t.Fatalf("deleted receiver path remains or cannot be checked: %v", err)
				}

				history := f.receiver.folder.HistoryStatus()
				page, err := f.receiver.folder.ListHistory(f.ctx, history.Generation, name, "", 50)
				requireNoError(t, err)
				if len(page.Entries) != 1 {
					t.Fatalf("history entries for %q=%d, want 1", name, len(page.Entries))
				}
				restored, err := f.receiver.folder.RestoreHistory(f.ctx, history.Generation, page.Entries[0].ID, "original")
				requireNoError(t, err)
				requireFileContents(t, filepath.Join(f.receiver.folder.Root, filepath.FromSlash(restored)), bodies[sample], "restored history content")
				mustScan(t, f.receiver.folder)
			}
		}, func() {
			perfTransfer(t, f.ctx, f.source, f.receiver, reverseClient, reverseAddr, false)
			f.verifyTree(t)
		})
	})

	t.Run("protected_receiver_publication", func(t *testing.T) {
		f := newWriteWorkloadFixture(t, nil)
		if err := f.receiver.folder.EnableMassProtection(); err != nil {
			t.Fatal(err)
		}
		if !f.receiver.folder.MassProtectionEnabled() {
			t.Fatal("protected measurement did not enable receiver admission")
		}

		timingOrigin := time.Now()
		var sampleStartedAt, g1At, g2At, g5At atomic.Int64
		probe := f.measurement.Probe()
		previousPhase := probe.Phase
		probe.Phase = func(txID, phase string) {
			previousPhase(txID, phase)
			at := time.Since(timingOrigin).Nanoseconds()
			switch phase {
			case "G1":
				g1At.Store(at)
			case "G2":
				g2At.Store(at)
			case "G5":
				g5At.Store(at)
			}
		}
		f.receiver.folder.SetPersistenceProbe(probe)

		const bodySize = 73 << 10
		bodies := make([][]byte, samples)
		for sample := range samples {
			bodies[sample] = deterministicWorkloadBody(bodySize, byte(11+sample))
		}
		startToG2, g1ToG2, g2ToG5 := make([]time.Duration, 0, samples), make([]time.Duration, 0, samples), make([]time.Duration, 0, samples)
		measureWriteWorkload(t, "protected_receiver_publication", f, samples*int64(bodySize), func(publications *[]time.Duration) {
			for sample := range samples {
				name := filepath.Join("new", "nested", fmt.Sprintf("protected-%02d.bin", sample))
				writeWorkloadFile(t, f.source.folder.Root, name, bodies[sample])
				mustScan(t, f.source.folder)

				g1At.Store(0)
				g2At.Store(0)
				g5At.Store(0)
				started := time.Now()
				sampleStartedAt.Store(started.Sub(timingOrigin).Nanoseconds())
				idx, err := f.client.IndexSince(f.ctx, f.addr, "", 0, "")
				requireNoError(t, err)
				if !completeInboundIndex(idx) {
					t.Fatalf("protected publication did not receive a complete reset index: %+v", idx)
				}
				admission, evidence, err := f.receiver.folder.AssessInboundSnapshot(
					f.source.ID.ID, "source", f.source.ID.Short(), idx.StoreEpoch, idx.Cursor,
					idx.Reset, completeInboundIndex(idx), false, idx.Files,
				)
				requireNoError(t, err)
				if admission.State != folder.MassChangeAllowed || admission.Counts.DeleteCount != 0 ||
					admission.Counts.ReplaceCount != 0 || evidence == nil || evidence.Permit() != nil {
					t.Fatalf("protected test expected no-dwell allowed evidence: admission=%+v evidence=%v", admission, evidence != nil)
				}
				var incoming folder.FileInfo
				for _, record := range idx.Files {
					if record.Name == filepath.ToSlash(name) {
						incoming = record
						break
					}
				}
				if incoming.Name == "" {
					t.Fatalf("complete index omitted protected body %q", name)
				}
				queue := newPeerQueue()
				peerID := f.source.ID.ID
				if !queue.accept(peerID, idx.StoreEpoch, idx.Cursor, idx.Reset, []folder.FileInfo{incoming}) {
					t.Fatal("protected work was not accepted into the peer queue")
				}
				due := queue.due(peerID, time.Now(), 64)
				if len(due) != 1 {
					t.Fatalf("protected due records=%d, want one", len(due))
				}
				applied, failed, invalidated, historyBlocked := f.receiver.applyPeerDueWithEvidence(
					f.ctx, f.client, f.addr, peerID, f.source.ID.Short(), idx.StoreEpoch, idx.Cursor,
					due, queue, nil, evidence,
				)
				if applied != 1 || failed != 0 || invalidated || historyBlocked {
					t.Fatalf("protected apply=%d failed=%d invalidated=%v history_blocked=%v", applied, failed, invalidated, historyBlocked)
				}
				complete, err := f.receiver.folder.CompleteInboundSnapshot(
					evidence, idx.Reset, completeInboundIndex(idx), false, idx.Files,
				)
				requireNoError(t, err)
				if !complete {
					t.Fatal("protected full snapshot did not complete after publication")
				}
				g1, g2, g5 := g1At.Load(), g2At.Load(), g5At.Load()
				if g1 == 0 || g2 == 0 || g5 == 0 || g1 > g2 || g2 > g5 {
					t.Fatalf("missing or reordered G1/G2/G5 markers: %d/%d/%d", g1, g2, g5)
				}
				startToG2 = append(startToG2, time.Duration(g2-sampleStartedAt.Load()))
				g1ToG2 = append(g1ToG2, time.Duration(g2-g1))
				g2ToG5 = append(g2ToG5, time.Duration(g5-g2))
				*publications = append(*publications, time.Since(started))
			}
		}, func() { f.verifyTree(t) })
		fmt.Printf("protected-pre-g2 evidence=actual-complete-reset admission=allowed samples=%d start-to-G2-p95=%s G1-to-G2-p95=%s G2-to-G5-p95=%s\n",
			samples, durationP95(startToG2), durationP95(g1ToG2), durationP95(g2ToG5))
	})
}

func runConcurrentApplyBatch(t *testing.T, f *writeWorkloadFixture, round, fileCount, bodySize int, publications *[]time.Duration) {
	t.Helper()
	prefix := fmt.Sprintf("group-batch/round-%02d/", round)
	bodies := make(map[string][]byte, fileCount)
	for i := range fileCount {
		body := deterministicWorkloadBody(bodySize, byte((round*fileCount+i)%251))
		id := uint64(round*fileCount + i)
		for offset := range 8 {
			body[offset] = byte(id >> (8 * offset))
		}
		name := filepath.Join(prefix, fmt.Sprintf("file-%03d.bin", i))
		bodies[filepath.ToSlash(name)] = body
		writeWorkloadFile(t, f.source.folder.Root, name, body)
	}
	mustScan(t, f.source.folder)

	snapshot, _ := f.source.folder.Snapshot()
	records := make([]folder.FileInfo, 0, fileCount)
	for _, record := range snapshot {
		if strings.HasPrefix(record.Name, filepath.ToSlash(prefix)) {
			records = append(records, record)
		}
	}
	if len(records) != fileCount {
		t.Fatalf("group workload indexed %d files, want %d", len(records), fileCount)
	}

	start := make(chan struct{})
	durations := make([]time.Duration, len(records))
	errs := make(chan error, len(records))
	var workers sync.WaitGroup
	fetch := folder.Fetcher(func(_ context.Context, record folder.FileInfo, dst io.Writer) error {
		body := bodies[record.Name]
		if body == nil {
			return fmt.Errorf("missing group workload body for %q", record.Name)
		}
		_, err := dst.Write(body)
		return err
	})
	for i, record := range records {
		workers.Add(1)
		go func(i int, record folder.FileInfo) {
			defer workers.Done()
			<-start
			began := time.Now()
			var applyErr error
			applied, failed := f.receiver.folder.ApplyRemoteResults(
				f.ctx, f.source.ID.ID, []folder.FileInfo{record}, fetch, nil,
				func(_ folder.FileInfo, err error) {
					if applyErr == nil {
						applyErr = err
					}
				},
			)
			durations[i] = time.Since(began)
			if applied != 1 || failed != 0 {
				errs <- fmt.Errorf("ApplyRemote(%s) applied=%d failed=%d error=%v", record.Name, applied, failed, applyErr)
			}
		}(i, record)
	}
	close(start)
	workers.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	*publications = append(*publications, durations...)
}

func runPerfGroupBatchLimits(t *testing.T) {
	cases := []struct {
		name      string
		fileCount int
		bodySize  int
		rounds    int
	}{
		{name: "group_delay", fileCount: 8, bodySize: 1 << 10, rounds: 5},
		{name: "group_count", fileCount: 129, bodySize: 1 << 10, rounds: 3},
		{name: "group_bytes", fileCount: 5, bodySize: 9 << 20, rounds: 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newWriteWorkloadFixture(t, nil)
			result := measureWriteWorkload(t, tc.name, f, int64(tc.rounds*tc.fileCount*tc.bodySize),
				func(publications *[]time.Duration) {
					for round := range tc.rounds {
						runConcurrentApplyBatch(t, f, round, tc.fileCount, tc.bodySize, publications)
					}
				},
				func() { f.verifyTree(t) },
			)
			t.Logf("group workload=%s requests_per_round=%d rounds=%d body_bytes_per_request=%d durable_groups=%d fsync=%d fullsync=%d p95=%s samples=%d",
				tc.name, tc.fileCount, tc.rounds, tc.bodySize, result.groups, result.folderStats.FsyncAttempts,
				result.folderStats.FullSyncAttempts, result.publicationP95, result.publicationSamples)
		})
	}
}
