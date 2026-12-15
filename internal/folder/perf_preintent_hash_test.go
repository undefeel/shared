package folder

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"

	"sharedir/internal/identity"
)

// This harness measures one real, fully protected replacement per sample: a
// complete reset assessment, explicit ordinary admission (MassChangeAllowed,
// no permit), a real Fetcher body, actual private staging, a real history
// version, a durable group intent, and verified final bytes and history.
//
// It reports observed costs. It does not assert a performance threshold and
// never extrapolates to sizes it did not run. Run with SHAREDIR_PERF=1.

const (
	perfPreIntentPeer       = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	perfPreIntentEpoch      = "0123456789abcdef0123456789abcdef"
	perfPreIntentSupport    = 16
	perfPreIntentTargets    = 3
	perfPreIntentWarmups    = 2
	perfPreIntentSamples    = 10
	perfPreIntentCalibrate  = 5
	perfPreIntentMaxPerPath = historyMaxVersionsPerPath
)

// perfPreIntentFlush records one hooked durability syscall attempt. Persistence
// hooks fire immediately before the syscall, so a flush-to-next-flush interval
// approximates that syscall plus loop bookkeeping.
type perfPreIntentFlush struct {
	at    time.Time
	kind  string
	phase string
}

type perfPreIntentStage struct {
	begin             time.Time
	marks             [5]time.Time // G1..G5
	flushes           []perfPreIntentFlush
	competitor        time.Duration
	competitorStarted bool
}

type perfPreIntentRecorder struct {
	mu      sync.Mutex
	cur     *perfPreIntentStage
	folder  *Folder
	compete bool
	wg      sync.WaitGroup
}

func (r *perfPreIntentRecorder) probe() PersistenceProbe {
	return PersistenceProbe{
		Phase: func(_, phase string) { r.phase(phase) },
		Flush: func(kind, phase string, _, _ uint64) { r.flush(kind, phase) },
	}
}

func (r *perfPreIntentRecorder) phase(phase string) {
	now := time.Now()
	r.mu.Lock()
	st := r.cur
	if st == nil {
		r.mu.Unlock()
		return
	}
	index := -1
	switch phase {
	case "G1":
		index = 0
	case "G2":
		index = 1
	case "G3":
		index = 2
	case "G4":
		index = 3
	case "G5":
		index = 4
	}
	start := index == 0 && r.compete && !st.competitorStarted
	if index >= 0 {
		st.marks[index] = now
	}
	if start {
		st.competitorStarted = true
	}
	r.mu.Unlock()
	if start {
		r.startCompetitor(st)
	}
}

// startCompetitor deterministically launches one lock-bound public operation
// while the group holds scanMu/saveMu. The hook waits until the goroutine is
// about to enter the lock, so no sleep decides the overlap.
func (r *perfPreIntentRecorder) startCompetitor(st *perfPreIntentStage) {
	attempting := make(chan struct{})
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		close(attempting)
		start := time.Now()
		r.folder.DurableCursor()
		elapsed := time.Since(start)
		r.mu.Lock()
		st.competitor = elapsed
		r.mu.Unlock()
	}()
	<-attempting
}

func (r *perfPreIntentRecorder) flush(kind, phase string) {
	now := time.Now()
	r.mu.Lock()
	if r.cur != nil {
		r.cur.flushes = append(r.cur.flushes, perfPreIntentFlush{at: now, kind: kind, phase: phase})
	}
	r.mu.Unlock()
}

type perfPreIntentSample struct {
	staging    time.Duration
	locked     time.Duration
	intent     time.Duration
	mutate     time.Duration
	publish    time.Duration
	finish     time.Duration
	total      time.Duration
	syncApprox time.Duration
	bracketed  int
	fsync      int
	fullsync   int
	competitor time.Duration
}

type perfPreIntentCase struct {
	t            *testing.T
	f            *Folder
	size         int
	peerID       string
	decisionPeer string
	targets      []string
	serials      map[string][]int
}

func newPerfPreIntentCase(t *testing.T, size int) *perfPreIntentCase {
	t.Helper()
	base := t.TempDir()
	f, err := Open(filepath.Join(base, "root"), filepath.Join(base, "index.json"), "local", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.EnableMassProtection(); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.SetPeers([]string{perfPreIntentPeer}); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	c := &perfPreIntentCase{
		t: t, f: f, size: size, peerID: perfPreIntentPeer,
		decisionPeer: identity.ShortID(perfPreIntentPeer),
		serials:      make(map[string][]int, perfPreIntentTargets),
	}
	for i := range perfPreIntentTargets {
		c.targets = append(c.targets, fmt.Sprintf("perf/pre-intent-%02d.bin", i))
	}
	for i := range perfPreIntentSupport {
		name := fmt.Sprintf("support/documents-%02d.txt", i)
		body := []byte(fmt.Sprintf("steady support document %02d\n", i))
		if err := c.write(name, body); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
	}
	for _, name := range c.targets {
		if err := c.write(name, perfPreIntentBody(size, name, 0)); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
	}
	if err := f.Scan(); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if !f.MassProtectionEnabled() {
		_ = f.Close()
		t.Fatal("mass protection did not stay enabled")
	}
	return c
}

func (c *perfPreIntentCase) close() { _ = c.f.Close() }

func (c *perfPreIntentCase) write(name string, body []byte) error {
	path := filepath.Join(c.f.Root, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(path, body, 0o600); err != nil {
		return err
	}
	// Mass evidence compares microseconds exactly; keep the fixture aligned.
	stamp := time.UnixMicro(time.Now().UnixMicro()).Add(time.Duration(len(name)) * time.Microsecond)
	return os.Chtimes(path, stamp, stamp)
}

// perfPreIntentBody produces incompressible bytes that are unique to one path
// and version, so every sample takes the real download and staging path rather
// than reusing bytes already published under another name.
func perfPreIntentBody(size int, name string, serial int) []byte {
	body := make([]byte, size)
	seed := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%d", name, serial)))
	x := binary.LittleEndian.Uint64(seed[:8]) | 1
	for i := 0; i+8 <= size; i += 8 {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		binary.LittleEndian.PutUint64(body[i:], x)
	}
	for i := size &^ 7; i < size; i++ {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		body[i] = byte(x)
	}
	return body
}

func perfPreIntentVersion(local FileInfo) Vector {
	version := local.Version.Copy()
	version["remote"]++
	return version
}

func perfPreIntentSplit(records []FileInfo, name string) ([]FileInfo, FileInfo, int) {
	sort.Slice(records, func(i, j int) bool { return records[i].Name < records[j].Name })
	for i := range records {
		if records[i].Name == name {
			return records, records[i], i
		}
	}
	return records, FileInfo{}, -1
}

// apply performs one protected replacement and verifies its durable outcome.
// A competitor sample also runs one lock-bound operation from the G1 hook.
func (c *perfPreIntentCase) apply(index int, compete bool) perfPreIntentSample {
	c.t.Helper()
	name := c.targets[index%len(c.targets)]
	serial := len(c.serials[name]) + 1
	if len(c.serials[name]) >= perfPreIntentMaxPerPath {
		c.t.Fatalf("%q already holds %d history versions", name, len(c.serials[name]))
	}
	body := perfPreIntentBody(c.size, name, serial)
	sum := sha256.Sum256(body)

	records, local, at := perfPreIntentSplit(c.snapshot(), name)
	if at < 0 || local.Deleted {
		c.t.Fatalf("target %q is missing from the index", name)
	}
	candidate := make([]FileInfo, len(records))
	for i := range records {
		candidate[i] = records[i]
		candidate[i].Version = records[i].Version.Copy()
	}
	target := &candidate[at]
	target.Hash = hex.EncodeToString(sum[:])
	target.Size = int64(len(body))
	target.ModTime = local.ModTime
	target.Version = perfPreIntentVersion(local)

	admission, evidence, err := c.f.AssessInboundSnapshot(c.peerID, "perf peer", c.decisionPeer, perfPreIntentEpoch, 0, true, true, false, candidate)
	if err != nil {
		c.t.Fatalf("assessment for %q: %v", name, err)
	}
	if admission.State != MassChangeAllowed || evidence == nil || evidence.Permit() != nil {
		c.t.Fatalf("admission for %q = %+v, evidence=%v", name, admission, evidence != nil)
	}
	if admission.Counts.BaselineFiles != perfPreIntentSupport+perfPreIntentTargets ||
		admission.Counts.ReplaceCount != 1 || admission.Counts.DeleteCount != 0 {
		c.t.Fatalf("admission counts for %q = %+v", name, admission.Counts)
	}
	want := *target
	ctx := WithInboundSnapshot(context.Background(), evidence)
	fetch := func(_ context.Context, fi FileInfo, w io.Writer) error {
		if fi.Name != name {
			return fmt.Errorf("unexpected fetch for %q", fi.Name)
		}
		_, err := w.Write(body)
		return err
	}
	stage := &perfPreIntentStage{}
	recorder := &perfPreIntentRecorder{cur: stage, folder: c.f, compete: compete}
	before := c.f.WriteStats()
	c.f.SetPersistenceProbe(recorder.probe())
	start := time.Now()
	stage.begin = start
	var applyErr error
	applied, failed := c.f.ApplyRemoteResults(ctx, c.decisionPeer, candidate, fetch, nil, func(_ FileInfo, err error) {
		if err != nil && applyErr == nil {
			applyErr = err
		}
	})
	total := time.Since(start)
	recorder.wg.Wait()
	c.f.SetPersistenceProbe(PersistenceProbe{})
	after := c.f.WriteStats()
	if applied != 1 || failed != 0 || applyErr != nil {
		c.t.Fatalf("replacement %q applied=%d failed=%d err=%v", name, applied, failed, applyErr)
	}
	for i, mark := range stage.marks {
		if mark.IsZero() {
			c.t.Fatalf("replacement %q never reached phase G%d", name, i+1)
		}
	}
	offset := filepath.Join(c.f.Root, filepath.FromSlash(name))
	got, err := os.ReadFile(offset)
	if err != nil {
		c.t.Fatalf("read %q: %v", name, err)
	}
	if !bytes.Equal(got, body) {
		c.t.Fatalf("published bytes for %q differ from the fetched body", name)
	}
	published, _, ok := c.f.Lookup(name)
	if !ok || published.Deleted || published.Hash != want.Hash || published.Size != want.Size ||
		published.ModTime != want.ModTime || !reflect.DeepEqual(published.Version, want.Version) {
		c.t.Fatalf("published record for %q = %+v, want %+v", name, published, want)
	}
	c.serials[name] = append(c.serials[name], serial)

	sample := perfPreIntentSample{
		staging:    stage.marks[0].Sub(start),
		locked:     stage.marks[1].Sub(stage.marks[0]),
		intent:     stage.marks[2].Sub(stage.marks[1]),
		mutate:     stage.marks[3].Sub(stage.marks[2]),
		publish:    stage.marks[4].Sub(stage.marks[3]),
		total:      total,
		competitor: stage.competitor,
	}
	sample.syncApprox, sample.bracketed = perfPreIntentSync(stage.flushes)
	for _, flush := range stage.flushes {
		switch flush.kind {
		case "fsync":
			sample.fsync++
		case "FULLFSYNC":
			sample.fullsync++
		}
	}
	sample.finish = total - sample.staging - sample.locked - sample.intent - sample.mutate - sample.publish
	fmt.Printf("preintent-hash-sample case=replace_%dMiB sample=%d staging_ms=%.3f locked_ms=%.3f intent_ms=%.3f mutate_ms=%.3f publish_ms=%.3f tail_ms=%.3f sync_ms=%.3f fsync=%d fullsync=%d fsync_delta=%d fullsync_delta=%d\n",
		c.size>>20, index,
		perfPreIntentMS(sample.staging), perfPreIntentMS(sample.locked), perfPreIntentMS(sample.intent),
		perfPreIntentMS(sample.mutate), perfPreIntentMS(sample.publish), perfPreIntentMS(sample.finish),
		perfPreIntentMS(sample.syncApprox), sample.fsync, sample.fullsync,
		after.FsyncAttempts-before.FsyncAttempts, after.FullSyncAttempts-before.FullSyncAttempts,
	)
	return sample
}

func (c *perfPreIntentCase) snapshot() []FileInfo {
	records, _ := c.f.Snapshot()
	return records
}

// perfPreIntentSync sums intervals between consecutive flush attempts inside a
// phase. Hooks fire before each syscall, so each interval measures one sync
// plus loop bookkeeping; the final flush of a phase stays unbracketed.
func perfPreIntentSync(flushes []perfPreIntentFlush) (time.Duration, int) {
	var total time.Duration
	bracketed := 0
	for i := 0; i < len(flushes); i++ {
		j := i + 1
		for j < len(flushes) && flushes[j].phase != flushes[i].phase {
			j++
		}
		if j >= len(flushes) {
			continue
		}
		total += flushes[j].at.Sub(flushes[i].at)
		bracketed++
	}
	return total, bracketed
}

// hashPass measures the real stableHash cost of one full pass over the named
// published file. The first call is reported separately: it may pay cold-cache
// cost that the repeated in-run passes did not.
func (c *perfPreIntentCase) hashPass(name string) (median, first time.Duration) {
	c.t.Helper()
	root, err := c.f.pinRoot()
	if err != nil {
		c.t.Fatal(err)
	}
	defer root.Close()
	file, err := root.openRead(name)
	if err != nil {
		c.t.Fatal(err)
	}
	defer file.Close()
	durations := make([]time.Duration, 0, perfPreIntentCalibrate)
	for i := range perfPreIntentCalibrate + 1 {
		if _, err := file.Seek(0, 0); err != nil {
			c.t.Fatal(err)
		}
		started := time.Now()
		if _, _, _, err := stableHash(file); err != nil {
			c.t.Fatal(err)
		}
		elapsed := time.Since(started)
		if i == 0 {
			first = elapsed
			continue
		}
		durations = append(durations, elapsed)
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	return durations[len(durations)/2], first
}

// verifyHistory checks that every apply on a target left exactly one retained
// version, then restores the newest preimage and compares its bytes.
func (c *perfPreIntentCase) verifyHistory(name string) {
	c.t.Helper()
	generation := c.f.ConfirmedGeneration()
	page, err := c.f.ListHistory(context.Background(), generation, name, "", maxHistoryPageLimit)
	if err != nil {
		c.t.Fatalf("history page for %q: %v", name, err)
	}
	var entries []HistoryEntry
	for _, entry := range page.Entries {
		if entry.Name == name {
			entries = append(entries, entry)
		}
	}
	serials := c.serials[name]
	if len(entries) != len(serials) {
		c.t.Fatalf("history versions for %q = %d, want %d", name, len(entries), len(serials))
	}
	for _, entry := range entries {
		if entry.Size != int64(c.size) {
			c.t.Fatalf("history version of %q has size %d, want %d", name, entry.Size, c.size)
		}
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].CreatedAt > entries[j].CreatedAt })
	restored, err := c.f.RestoreHistory(context.Background(), generation, entries[0].ID, "original")
	if err != nil {
		c.t.Fatalf("restore newest preimage of %q: %v", name, err)
	}
	defer func() {
		_ = os.Remove(filepath.Join(c.f.Root, filepath.FromSlash(restored)))
	}()
	path := filepath.Join(c.f.Root, filepath.FromSlash(restored))
	data, err := os.ReadFile(path)
	if err != nil {
		c.t.Fatalf("read restored preimage of %q: %v", name, err)
	}
	if want := perfPreIntentBody(c.size, name, serials[len(serials)-2]); !bytes.Equal(data, want) {
		c.t.Fatalf("restored preimage of %q does not match the previous body", name)
	}
}

func perfPreIntentMS(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}

type perfPreIntentSpread struct {
	min, median, p95, max time.Duration
}

func perfPreIntentSpreadOf(values []time.Duration) perfPreIntentSpread {
	if len(values) == 0 {
		return perfPreIntentSpread{}
	}
	sorted := append([]time.Duration(nil), values...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	rank := (95*len(sorted) + 99) / 100
	if rank < 1 {
		rank = 1
	}
	return perfPreIntentSpread{
		min:    sorted[0],
		median: sorted[len(sorted)/2],
		p95:    sorted[rank-1],
		max:    sorted[len(sorted)-1],
	}
}

func (s perfPreIntentSpread) String() string {
	return fmt.Sprintf("%.3f/%.3f/%.3f/%.3f", perfPreIntentMS(s.min), perfPreIntentMS(s.median), perfPreIntentMS(s.p95), perfPreIntentMS(s.max))
}

// Full-size hash passes per protected replacement. Counts come from the
// per-call-site trace recorded in plan/reviews/07-14-hashing.md, which used a
// temporary stableHash probe (removed before commit). Recount them from the
// call sites whenever this flow changes.
const (
	perfPreIntentLockFreeLocal  = 2 // reuse.go:77 candidate probe, apply_stage.go:287 stageApply
	perfPreIntentLockedLocal    = 2 // mass_inbound.go:851 disk preimage, history_handoff.go:721 source before G2
	perfPreIntentLockedIncoming = 2 // apply_stage.go:111 openVerifiedSource, apply_stage.go:203 verifyIncomingFile
	perfPreIntentPostLocal      = 1 // apply.go:660 captured preimage before publication
)

func (c *perfPreIntentCase) report(measured []perfPreIntentSample, rival perfPreIntentSample, calibration, first time.Duration, clone bool) {
	var staging, locked, intent, mutate, publish, tail, total, sync []time.Duration
	var fsyncs, fullsyncs []int
	for _, sample := range measured {
		staging = append(staging, sample.staging)
		locked = append(locked, sample.locked)
		intent = append(intent, sample.intent)
		mutate = append(mutate, sample.mutate)
		publish = append(publish, sample.publish)
		tail = append(tail, sample.finish)
		total = append(total, sample.total)
		sync = append(sync, sample.syncApprox)
		fsyncs = append(fsyncs, sample.fsync)
		fullsyncs = append(fullsyncs, sample.fullsync)
	}
	historyObjects := 1 // the renamed original
	if clone {
		historyObjects = 2 // original plus the CoW snapshot, each inspected in full
	}
	lockedHash := time.Duration(perfPreIntentLockedLocal+perfPreIntentLockedIncoming) * calibration
	postHash := time.Duration(perfPreIntentPostLocal+historyObjects) * calibration
	totalHash := time.Duration(perfPreIntentLockFreeLocal+perfPreIntentLockedLocal+perfPreIntentLockedIncoming+perfPreIntentPostLocal+historyObjects) * calibration
	lockedSpread := perfPreIntentSpreadOf(locked)
	mutateSpread := perfPreIntentSpreadOf(mutate)
	tailSpread := perfPreIntentSpreadOf(tail)
	caseName := fmt.Sprintf("replace_%dMiB", c.size>>20)
	fmt.Printf("preintent-hash case=%s size_bytes=%d measured=%d warmups=%d targets=%d history_versions_per_path_max=%d host_os=%s host_arch=%s go=%s cow_clone=%v history_objects_per_version=%d\n",
		caseName, c.size, len(measured), perfPreIntentWarmups, len(c.targets), perfPreIntentMaxPerPath,
		runtime.GOOS, runtime.GOARCH, runtime.Version(), clone, historyObjects)
	fmt.Printf("preintent-hash case=%s staging_ms=%s locked_G1_G2_ms=%s intent_G2_G3_ms=%s mutate_G3_G4_ms=%s publish_G4_G5_ms=%s tail_ms=%s total_apply_ms=%s sync_ms_approx=%s\n",
		caseName, perfPreIntentSpreadOf(staging), lockedSpread, perfPreIntentSpreadOf(intent),
		mutateSpread, perfPreIntentSpreadOf(publish), tailSpread,
		perfPreIntentSpreadOf(total), perfPreIntentSpreadOf(sync))
	fmt.Printf("preintent-hash case=%s fsync_calls min=%d median=%d max=%d fullsync_calls min=%d median=%d max=%d hash_pass_ms median=%.3f first=%.3f\n",
		caseName, perfPreIntentMinInt(fsyncs), perfPreIntentMedianInt(fsyncs), perfPreIntentMaxInt(fsyncs),
		perfPreIntentMinInt(fullsyncs), perfPreIntentMedianInt(fullsyncs), perfPreIntentMaxInt(fullsyncs),
		perfPreIntentMS(calibration), perfPreIntentMS(first))
	fmt.Printf("preintent-hash case=%s passes lockfree_local=%d locked_preintent_local=%d locked_preintent_incoming=%d postintent_local=%d postintent_history_objects=%d total=%d\n",
		caseName, perfPreIntentLockFreeLocal, perfPreIntentLockedLocal, perfPreIntentLockedIncoming,
		perfPreIntentPostLocal, historyObjects,
		perfPreIntentLockFreeLocal+perfPreIntentLockedLocal+perfPreIntentLockedIncoming+perfPreIntentPostLocal+historyObjects)
	fmt.Printf("preintent-hash case=%s est_hash_ms lockfree=%.3f locked_preintent=%.3f postintent=%.3f total=%.3f locked_hash_share_of_G1_G2=%.1f%% locked_nonhash_ms=%.3f mutate_nonhash_ms=%.3f tail_nonhash_ms=%.3f competitor_ms=%.3f competitor_note=%s\n",
		caseName,
		perfPreIntentMS(time.Duration(perfPreIntentLockFreeLocal)*calibration), perfPreIntentMS(lockedHash),
		perfPreIntentMS(postHash), perfPreIntentMS(totalHash),
		perfPreIntentPercent(lockedHash, lockedSpread.median), perfPreIntentMS(lockedSpread.median-lockedHash),
		perfPreIntentMS(mutateSpread.median-calibration), perfPreIntentMS(tailSpread.median-time.Duration(historyObjects)*calibration),
		perfPreIntentMS(rival.competitor), "DurableCursor launched at the G1 hook")
}

func perfPreIntentSortedInts(values []int) []int {
	sorted := append([]int(nil), values...)
	sort.Ints(sorted)
	return sorted
}

func perfPreIntentMinInt(values []int) int {
	if len(values) == 0 {
		return 0
	}
	return perfPreIntentSortedInts(values)[0]
}

func perfPreIntentMedianInt(values []int) int {
	if len(values) == 0 {
		return 0
	}
	sorted := perfPreIntentSortedInts(values)
	return sorted[len(sorted)/2]
}

func perfPreIntentMaxInt(values []int) int {
	if len(values) == 0 {
		return 0
	}
	sorted := perfPreIntentSortedInts(values)
	return sorted[len(sorted)-1]
}

func perfPreIntentPercent(part, whole time.Duration) float64 {
	if whole <= 0 {
		return 0
	}
	return 100 * float64(part) / float64(whole)
}

func TestPerfPreIntentHash(t *testing.T) {
	if os.Getenv("SHAREDIR_PERF") != "1" {
		t.Skip("set SHAREDIR_PERF=1")
	}
	for _, size := range []int{1 << 20, 8 << 20, 16 << 20} {
		size := size
		t.Run(fmt.Sprintf("replace_%dMiB", size>>20), func(t *testing.T) {
			c := newPerfPreIntentCase(t, size)
			defer c.close()
			samples := make([]perfPreIntentSample, 0, perfPreIntentSamples)
			for i := range perfPreIntentWarmups {
				c.apply(i, false)
			}
			for i := perfPreIntentWarmups; i < perfPreIntentWarmups+perfPreIntentSamples; i++ {
				samples = append(samples, c.apply(i, false))
			}
			rival := c.apply(perfPreIntentWarmups+perfPreIntentSamples, true)
			for _, name := range c.targets {
				c.verifyHistory(name)
			}
			calibration, first := c.hashPass(c.targets[0])
			clone := c.f.WriteStats().CoWCloneBytes > 0
			c.report(samples, rival, calibration, first, clone)
		})
	}
}
