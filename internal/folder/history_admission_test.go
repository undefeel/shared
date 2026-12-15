package folder

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestIncomingHistoryCapacityDenialPrecedesFetch(t *testing.T) {
	for _, batch := range []bool{false, true} {
		name := "single"
		if batch {
			name = "batch"
		}
		t.Run(name, func(t *testing.T) {
			fixture := newHistoryApplyFixture(t, false)
			setHistoryPolicyVolume(fixture.f, 100, 1000)
			var fetches atomic.Int32
			var outcomeErr error
			outcome := func(_ FileInfo, err error) { outcomeErr = err }
			var applied, failed int
			var batchErr error
			if batch {
				applied, failed, batchErr = fixture.f.ApplyRemoteBatch(
					context.Background(), "peer", []FileInfo{fixture.remote},
					func(context.Context) (map[string][]byte, error) {
						fetches.Add(1)
						return map[string][]byte{"x": []byte("new")}, nil
					}, nil, outcome,
				)
			} else {
				applied, failed = fixture.f.ApplyRemoteResults(
					context.Background(), "peer", []FileInfo{fixture.remote},
					func(_ context.Context, _ FileInfo, w io.Writer) error {
						fetches.Add(1)
						_, err := w.Write([]byte("new"))
						return err
					}, nil, outcome,
				)
			}
			if applied != 0 || failed != 1 {
				t.Fatalf("apply returned %d/%d, want 0/1", applied, failed)
			}
			if got := fetches.Load(); got != 0 {
				t.Fatalf("fetch calls = %d, want none before history admission", got)
			}
			var historyErr *HistoryOperationError
			if !errors.As(outcomeErr, &historyErr) || historyErr.Code != HistoryCapacity {
				t.Fatalf("outcome error = %v, want typed %s", outcomeErr, HistoryCapacity)
			}
			if batch && (!errors.As(batchErr, &historyErr) || historyErr.Code != HistoryCapacity) {
				t.Fatalf("batch error = %v, want typed %s", batchErr, HistoryCapacity)
			}
			body, err := os.ReadFile(filepath.Join(fixture.root, "x"))
			if err != nil {
				t.Fatal(err)
			}
			if string(body) != "old" {
				t.Fatalf("target after denied apply = %q, want original", body)
			}
			got, _, ok := fixture.f.Lookup("x")
			if !ok || !reflect.DeepEqual(got.Version, fixture.before.Version) || got.Hash != fixture.before.Hash {
				t.Fatalf("index after denied apply = %#v, want original %#v", got, fixture.before)
			}
		})
	}
}

func TestIncomingDeleteHistoryCapacityDenialPrecedesApply(t *testing.T) {
	fixture := newHistoryApplyFixture(t, true)
	setHistoryPolicyVolume(fixture.f, 99, 1000)
	var fetches atomic.Int32
	var outcomeErr error
	applied, failed := fixture.f.ApplyRemoteResults(
		context.Background(), "peer", []FileInfo{fixture.remote},
		func(_ context.Context, _ FileInfo, _ io.Writer) error {
			fetches.Add(1)
			return nil
		}, nil, func(_ FileInfo, err error) { outcomeErr = err },
	)
	if applied != 0 || failed != 1 {
		t.Fatalf("delete apply = %d/%d, want 0/1", applied, failed)
	}
	if got := fetches.Load(); got != 0 {
		t.Fatalf("delete body fetches = %d, want none", got)
	}
	var historyErr *HistoryOperationError
	if !errors.As(outcomeErr, &historyErr) || historyErr.Code != HistoryCapacity {
		t.Fatalf("delete outcome error = %v, want typed %s", outcomeErr, HistoryCapacity)
	}
	body, err := os.ReadFile(filepath.Join(fixture.root, "x"))
	if err != nil || string(body) != "old" {
		t.Fatalf("target after denied delete = %q, err=%v", body, err)
	}
	got, _, ok := fixture.f.Lookup("x")
	if !ok || got.Deleted || !reflect.DeepEqual(got.Version, fixture.before.Version) {
		t.Fatalf("index after denied delete = %#v, want original %#v", got, fixture.before)
	}
}

func TestIncomingAbsentPathBecomingDestructiveFailsClosed(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "root")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	f, err := Open(root, filepath.Join(base, "index.json"), "A", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := f.Close(); err != nil {
			t.Errorf("close folder: %v", err)
		}
	})
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	setHistoryPolicyVolume(f, 1<<40, 2<<40)
	remote := incoming("new", Vector{"peer": 1}, time.Unix(200, 0).UnixNano())
	remote.Name = "x"
	var outcomeErr error
	applied, failed := f.ApplyRemoteResults(context.Background(), "peer", []FileInfo{remote},
		func(_ context.Context, _ FileInfo, w io.Writer) error {
			if err := os.WriteFile(filepath.Join(root, "x"), []byte("intruder"), 0600); err != nil {
				return err
			}
			_, err := w.Write([]byte("new"))
			return err
		}, nil, func(_ FileInfo, err error) { outcomeErr = err })
	if applied != 0 || failed != 1 {
		t.Fatalf("late-path apply = %d/%d, want 0/1", applied, failed)
	}
	var historyErr *HistoryOperationError
	if !errors.As(outcomeErr, &historyErr) || historyErr.Code != HistoryUnavailable {
		t.Fatalf("late-path outcome error = %v, want typed %s", outcomeErr, HistoryUnavailable)
	}
	body, err := os.ReadFile(filepath.Join(root, "x"))
	if err != nil || string(body) != "intruder" {
		t.Fatalf("foreign file after failed apply = %q, err=%v", body, err)
	}
	if _, _, ok := f.Lookup("x"); ok {
		t.Fatal("late target appeared in the index after failed apply")
	}
}

func TestIncomingHistoryFifthVersionAdmissionAndSixthDenial(t *testing.T) {
	fixture := newHistoryApplyFixture(t, false)
	dir, err := fixture.f.openHistoryDir(true)
	if err != nil {
		t.Fatal(err)
	}
	if err := dir.Close(); err != nil {
		t.Fatal(err)
	}
	apiFixture := &historyAPIFixture{folder: fixture.f}
	for id := byte(1); id <= 4; id++ {
		addHistoryPolicyManifest(t, apiFixture, historyID{id}, fixture.before, "old")
	}
	setHistoryPolicyVolume(fixture.f, 1<<40, 2<<40)

	var fetches atomic.Int32
	firstApplied, firstFailed := fixture.f.ApplyRemoteResults(
		context.Background(), "peer", []FileInfo{fixture.remote},
		func(_ context.Context, _ FileInfo, w io.Writer) error {
			fetches.Add(1)
			_, err := w.Write([]byte("new"))
			return err
		}, nil, nil,
	)
	if firstApplied != 1 || firstFailed != 0 {
		t.Fatalf("fifth version apply = %d/%d, want 1/0", firstApplied, firstFailed)
	}
	if manifests := historyManifests(t, fixture.f); len(manifests) != 5 {
		t.Fatalf("history after fifth version = %d, want 5", len(manifests))
	}
	beforeSixth, _, ok := fixture.f.Lookup("x")
	if !ok {
		t.Fatal("live file missing after fifth version")
	}
	version := beforeSixth.Version.Copy()
	version["peer"]++
	sixth := incoming("latest", version, time.Unix(300, 0).UnixNano())
	sixth.Name = "x"
	var outcomeErr error
	secondApplied, secondFailed := fixture.f.ApplyRemoteResults(
		context.Background(), "peer", []FileInfo{sixth},
		func(_ context.Context, _ FileInfo, w io.Writer) error {
			fetches.Add(1)
			_, err := w.Write([]byte("latest"))
			return err
		}, nil, func(_ FileInfo, err error) { outcomeErr = err },
	)
	if secondApplied != 0 || secondFailed != 1 {
		t.Fatalf("sixth version apply = %d/%d, want 0/1", secondApplied, secondFailed)
	}
	if got := fetches.Load(); got != 1 {
		t.Fatalf("fetches after sixth version denial = %d, want only the fifth-version fetch", got)
	}
	var historyErr *HistoryOperationError
	if !errors.As(outcomeErr, &historyErr) || historyErr.Code != HistoryCapacity {
		t.Fatalf("sixth-version outcome error = %v, want typed %s", outcomeErr, HistoryCapacity)
	}
	body, err := os.ReadFile(filepath.Join(fixture.root, "x"))
	if err != nil || string(body) != "new" {
		t.Fatalf("target after sixth-version denial = %q, err=%v", body, err)
	}
	current, _, ok := fixture.f.Lookup("x")
	if !ok || !reflect.DeepEqual(current.Version, beforeSixth.Version) || current.Hash != beforeSixth.Hash {
		t.Fatalf("index after sixth-version denial = %#v, want %#v", current, beforeSixth)
	}
}

func TestIncomingBatchSingleAndRestoreShareHistoryAdmissions(t *testing.T) {
	fixture := newHistoryApplyFixture(t, false)
	for _, name := range []string{"y", "z", "w"} {
		if err := os.WriteFile(filepath.Join(fixture.root, name), []byte("old"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := fixture.f.Scan(); err != nil {
		t.Fatal(err)
	}
	remote := func(name string) FileInfo {
		before, _, ok := fixture.f.Lookup(name)
		if !ok || before.Deleted {
			t.Fatalf("seed file %q missing", name)
		}
		version := before.Version.Copy()
		version["peer"]++
		record := incoming("new", version, time.Unix(200, 0).UnixNano())
		record.Name = name
		return record
	}
	seedApplied, seedFailed := fixture.f.ApplyRemoteResults(context.Background(), "peer", []FileInfo{remote("w")}, bodyFetch("new"), nil, nil)
	if seedApplied != 1 || seedFailed != 0 {
		t.Fatalf("restore fixture apply = %d/%d, want 1/0", seedApplied, seedFailed)
	}
	var restoreID historyID
	for _, manifest := range historyManifests(t, fixture.f) {
		if manifest.Before.Name == "w" {
			restoreID = manifest.ID
		}
	}
	if restoreID == (historyID{}) {
		t.Fatal("seed history item for restore is missing")
	}
	batchRecords := []FileInfo{remote("x"), remote("y")}
	singleRecord := remote("z")
	singleRecord = incoming("single", singleRecord.Version, time.Unix(200, 0).UnixNano())
	singleRecord.Name = "z"
	setHistoryPolicyVolume(fixture.f, 1<<40, 2<<40)

	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	fetchesReady := make(chan struct{})
	releaseFetches := make(chan struct{})
	var readyCount atomic.Int32
	arrive := func(ctx context.Context) error {
		if readyCount.Add(1) == 2 {
			close(fetchesReady)
		}
		select {
		case <-releaseFetches:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	type result struct {
		applied int
		failed  int
		err     error
	}
	type outcome struct {
		name string
		err  error
	}
	batchResult, singleResult := make(chan result, 1), make(chan result, 1)
	outcomes := make(chan outcome, 3)
	notify := func(fi FileInfo, err error) { outcomes <- outcome{name: fi.Name, err: err} }
	var fetches atomic.Int32
	go func() {
		applied, failed, err := fixture.f.ApplyRemoteBatch(ctx, "peer", batchRecords, func(ctx context.Context) (map[string][]byte, error) {
			fetches.Add(1)
			if err := arrive(ctx); err != nil {
				return nil, err
			}
			return map[string][]byte{"x": []byte("new"), "y": []byte("new")}, nil
		}, nil, notify)
		batchResult <- result{applied: applied, failed: failed, err: err}
	}()
	go func() {
		applied, failed := fixture.f.ApplyRemoteResults(ctx, "peer", []FileInfo{singleRecord}, func(ctx context.Context, _ FileInfo, w io.Writer) error {
			fetches.Add(1)
			if err := arrive(ctx); err != nil {
				return err
			}
			_, err := w.Write([]byte("single"))
			return err
		}, nil, notify)
		singleResult <- result{applied: applied, failed: failed}
	}()
	select {
	case <-fetchesReady:
	case got := <-batchResult:
		cancel()
		close(releaseFetches)
		<-singleResult
		t.Fatalf("batch returned before fetch: %#v", got)
	case got := <-singleResult:
		cancel()
		close(releaseFetches)
		<-batchResult
		t.Fatalf("single returned before fetch: %#v", got)
	case <-ctx.Done():
		close(releaseFetches)
		<-batchResult
		<-singleResult
		t.Fatalf("incoming operations did not reach fetch after admission: %v", ctx.Err())
	}
	// Both incoming receipts remain active while RestoreHistory admits and publishes its own staged copy.
	restoredName, restoreErr := fixture.f.RestoreHistory(ctx, fixture.f.ConfirmedGeneration(), restoreID.String(), "original")
	if restoreErr != nil || restoredName == "" {
		t.Fatalf("overlapping history restore = %q, %v", restoredName, restoreErr)
	}
	restored, err := os.ReadFile(filepath.Join(fixture.root, filepath.FromSlash(restoredName)))
	if err != nil || string(restored) != "old" {
		t.Fatalf("restored history body = %q, err=%v", restored, err)
	}
	close(releaseFetches)

	for label, ch := range map[string]<-chan result{"batch": batchResult, "single": singleResult} {
		select {
		case got := <-ch:
			if got.err != nil || got.applied == 0 || got.failed != 0 {
				t.Fatalf("%s apply = %#v", label, got)
			}
			want := 1
			if label == "batch" {
				want = 2
			}
			if got.applied != want {
				t.Fatalf("%s applied = %d, want %d", label, got.applied, want)
			}
		case <-ctx.Done():
			t.Fatalf("%s apply timed out: %v", label, ctx.Err())
		}
	}
	if got := fetches.Load(); got != 2 {
		t.Fatalf("fetch calls = %d, want one batch and one single", got)
	}
	seen := map[string]bool{}
	for range 3 {
		select {
		case got := <-outcomes:
			if got.err != nil || seen[got.name] {
				t.Fatalf("outcome = %#v, prior names %v", got, seen)
			}
			seen[got.name] = true
		case <-ctx.Done():
			t.Fatalf("missing per-record apply outcome: %v", ctx.Err())
		}
	}
	for _, name := range []string{"x", "y", "z"} {
		if !seen[name] {
			t.Fatalf("missing outcome for %q", name)
		}
	}
	if manifests := historyManifests(t, fixture.f); len(manifests) != 4 {
		t.Fatalf("committed history versions = %d, want 4 including the restore seed", len(manifests))
	}
}

func TestIncomingHistorySettlementSurvivesG5CleanupFailure(t *testing.T) {
	fixture := newHistoryApplyFixture(t, false)
	setHistoryPolicyVolume(fixture.f, 1<<40, 2<<40)
	var failG5 atomic.Bool
	failG5.Store(true)
	injected := errors.New("injected G5 directory sync failure")
	fixture.f.SetPersistenceProbe(PersistenceProbe{Fault: func(kind, phase string, _, _ uint64) error {
		if kind == "fsync" && phase == "G5" && failG5.CompareAndSwap(true, false) {
			return injected
		}
		return nil
	}})
	var callbackErr error
	applied, failed := fixture.f.ApplyRemoteResults(context.Background(), "peer", []FileInfo{fixture.remote}, bodyFetch("new"), nil,
		func(_ FileInfo, err error) { callbackErr = err })
	if applied != 1 || failed != 0 || callbackErr != nil {
		t.Fatalf("durable apply = %d/%d, callback error %v; want committed success", applied, failed, callbackErr)
	}
	if failG5.Load() {
		t.Fatalf("injected G5 fault was not reached: %v", injected)
	}
	body, err := os.ReadFile(filepath.Join(fixture.root, "x"))
	if err != nil || string(body) != "new" {
		t.Fatalf("target after durable G4 = %q, err=%v", body, err)
	}
	if _, err = os.Stat(fixture.f.intentPath()); err != nil {
		t.Fatalf("G5 failure did not preserve retry intent: %v", err)
	}
	if _, err = fixture.f.reserveHistory(context.Background(), nil, 0); err == nil {
		t.Fatal("admitted new history work while durable cleanup remained pending")
	} else {
		requireHistoryError(t, err, HistoryUnavailable)
	}

	fixture.f.SetPersistenceProbe(PersistenceProbe{})
	fixture.f.scanMu.Lock()
	fixture.f.saveMu.Lock()
	err = fixture.f.resolvePendingIntentLocked()
	fixture.f.saveMu.Unlock()
	fixture.f.scanMu.Unlock()
	if err != nil {
		t.Fatalf("G5 recovery: %v", err)
	}
	if _, err = os.Stat(fixture.f.intentPath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("pending intent after recovery = %v, want absent", err)
	}
	manifests := historyManifests(t, fixture.f)
	if len(manifests) != 1 {
		t.Fatalf("recovered history versions = %d, want exactly one", len(manifests))
	}
	carrier, err := os.ReadFile(filepath.Join(fixture.root, historyDir, manifests[0].ID.carrierLeaf()))
	if err != nil || string(carrier) != "old" {
		t.Fatalf("recovered original carrier = %q, err=%v", carrier, err)
	}
	status := fixture.f.HistoryStatus()
	if status.Blocked || status.Versions != 1 {
		t.Fatalf("history status after settlement = %#v", status)
	}
}
func TestHistoryPhysicalOnlyReservationSerializesWithGenerationChange(t *testing.T) {
	fixture := newHistoryApplyFixture(t, false)
	policy := fixture.f.historyPolicy
	entered, release := make(chan struct{}), make(chan struct{})
	policy.volume = func(*os.File) (historyPolicyVolume, error) {
		close(entered)
		<-release
		return historyPolicyVolume{available: 1 << 40, total: 2 << 40, floor: 1 << 39}, nil
	}

	fixture.f.saveMu.Lock()
	oldKey, err := fixture.f.historyPolicyKeyLocked()
	fixture.f.saveMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	oldBudget, _ := policy.forKey(oldKey)
	type reservationResult struct {
		receipt *historyReservationReceipt
		err     error
	}
	reserved := make(chan reservationResult, 1)
	go func() {
		receipt, err := fixture.f.reserveHistory(context.Background(), nil, 10)
		reserved <- reservationResult{receipt: receipt, err: err}
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("physical-only admission did not reach volume preflight")
	}
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()

	type updateResult struct {
		budget *historyBudget
		err    error
	}
	updated := make(chan updateResult, 1)
	started := make(chan struct{})
	go func() {
		close(started)
		fixture.f.scanMu.Lock()
		fixture.f.saveMu.Lock()
		fixture.f.mu.Lock()
		fixture.f.confirmedGeneration++
		fixture.f.mu.Unlock()
		newKey, keyErr := fixture.f.historyPolicyKeyLocked()
		var budget *historyBudget
		if keyErr == nil {
			budget, _ = policy.forKey(newKey)
		}
		fixture.f.saveMu.Unlock()
		fixture.f.scanMu.Unlock()
		updated <- updateResult{budget: budget, err: keyErr}
	}()
	<-started
	select {
	case got := <-updated:
		t.Fatalf("generation changed during physical-only reservation: %v", got.err)
	case <-time.After(100 * time.Millisecond):
	}

	close(release)
	gotReservation := <-reserved
	if gotReservation.err != nil {
		t.Fatal(gotReservation.err)
	}
	defer fixture.f.releaseHistoryReservation(gotReservation.receipt)
	gotUpdate := <-updated
	if gotUpdate.err != nil {
		t.Fatal(gotUpdate.err)
	}
	fixture.f.saveMu.Lock()
	currentKey, err := fixture.f.historyPolicyKeyLocked()
	fixture.f.saveMu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	currentBudget, _ := policy.forKey(currentKey)
	if gotUpdate.budget != currentBudget {
		t.Fatal("physical-only admission restored a stale budget lifetime after generation change")
	}
	if gotReservation.receipt.reservation.budget != oldBudget ||
		gotReservation.receipt.reservation.budget == currentBudget {
		t.Fatal("reservation was not isolated to its original budget lifetime")
	}
}

func TestHistoryPhysicalOnlyStreamsAllowConcurrentFetchAndStoreUpdate(t *testing.T) {
	fixture := newHistoryApplyFixture(t, false)
	setHistoryPolicyVolume(fixture.f, 1<<40, 2<<40)
	entered := make(chan string, 2)
	release := make(chan struct{})
	type applyResult struct {
		name            string
		applied, failed int
	}
	results := make(chan applyResult, 2)
	for _, name := range []string{"new-a", "new-b"} {
		name := name
		remote := incoming("new", Vector{"peer": 1}, time.Unix(200, 0).UnixNano())
		remote.Name = name
		go func() {
			applied, failed := fixture.f.ApplyRemoteResults(context.Background(), "peer", []FileInfo{remote},
				func(_ context.Context, _ FileInfo, w io.Writer) error {
					entered <- name
					<-release
					_, err := w.Write([]byte("new"))
					return err
				}, nil, nil)
			results <- applyResult{name: name, applied: applied, failed: failed}
		}()
	}
	for range 2 {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			close(release)
			t.Fatal("eligible physical-only streams did not overlap in fetch")
		}
	}

	storeUpdated := make(chan error, 1)
	go func() { storeUpdated <- fixture.f.SetPeers([]string{"peer"}) }()
	select {
	case err := <-storeUpdated:
		if err != nil {
			close(release)
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("store update waited behind an active network fetch")
	}
	close(release)
	for range 2 {
		select {
		case got := <-results:
			if got.applied != 1 || got.failed != 0 {
				t.Fatalf("%s apply = %d/%d", got.name, got.applied, got.failed)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("physical-only apply did not finish")
		}
	}
}

func TestHistoryStageRejectsReservationAfterPreG1GenerationChange(t *testing.T) {
	fixture := newHistoryApplyFixture(t, false)
	setHistoryPolicyVolume(fixture.f, 1<<40, 2<<40)
	entered, release := make(chan struct{}), make(chan struct{})
	var clockOnce atomic.Bool
	fixture.f.SetPersistenceProbe(PersistenceProbe{ClockNow: func() time.Time {
		if clockOnce.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
		return time.Unix(400, 0)
	}})

	type applyResult struct {
		applied, failed int
		err             error
	}
	result := make(chan applyResult, 1)
	go func() {
		var outcomeErr error
		applied, failed := fixture.f.ApplyRemoteResults(context.Background(), "peer", []FileInfo{fixture.remote},
			bodyFetch("new"), nil, func(_ FileInfo, err error) { outcomeErr = err })
		result <- applyResult{applied: applied, failed: failed, err: outcomeErr}
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("history staging did not reach the pre-G1 clock barrier")
	}
	fixture.f.scanMu.Lock()
	fixture.f.saveMu.Lock()
	fixture.f.mu.Lock()
	fixture.f.confirmedGeneration++
	fixture.f.mu.Unlock()
	fixture.f.saveMu.Unlock()
	fixture.f.scanMu.Unlock()
	close(release)

	select {
	case got := <-result:
		if got.applied != 0 || got.failed != 1 {
			t.Fatalf("apply after generation change = %d/%d, want 0/1", got.applied, got.failed)
		}
		var historyErr *HistoryOperationError
		if !errors.As(got.err, &historyErr) || historyErr.Code != HistoryStale {
			t.Fatalf("pre-G1 generation outcome = %v, want typed %s", got.err, HistoryStale)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stale staged apply did not finish")
	}
	body, err := os.ReadFile(filepath.Join(fixture.root, "x"))
	if err != nil || string(body) != "old" {
		t.Fatalf("target after stale staging = %q, err=%v", body, err)
	}
	current, _, ok := fixture.f.Lookup("x")
	if !ok || !reflect.DeepEqual(current.Version, fixture.before.Version) || current.Hash != fixture.before.Hash {
		t.Fatalf("index after stale staging = %#v, want original %#v", current, fixture.before)
	}
}
func TestApplyMaterializationAdmissionAndAtomicFallbackGrowth(t *testing.T) {
	const payloadSize int64 = 100
	st := step{r: FileInfo{Size: payloadSize}, act: take}
	footprint, err := applyMaterializationEstimate(context.Background(), st)
	if err != nil || footprint != payloadSize {
		t.Fatalf("one-stage estimate=%d err=%v, want %d", footprint, err, payloadSize)
	}
	exact := &historyBudget{}
	exactReceipt, err := exact.reserve(historyUsage{}, nil, footprint, 200, 1000)
	if err != nil {
		t.Fatalf("exact one-stage capacity rejected: %v", err)
	}
	exactReceipt.release()

	deltaSize := int64(DeltaMinSize)
	deltaBase := deltaSize + 1
	deltaStep := step{
		l:   &FileInfo{Name: "base", Hash: "base-hash", Size: deltaBase},
		r:   FileInfo{Name: "base", Hash: "target-hash", Size: deltaSize},
		act: take,
	}
	deltaContext := WithDeltaFetcher(context.Background(), func(context.Context, DeltaRequest, func(DeltaBlock) error) error { return nil })
	footprint, err = applyMaterializationEstimate(deltaContext, deltaStep)
	if err != nil || footprint != deltaBase {
		t.Fatalf("delta base peak estimate=%d err=%v, want %d", footprint, err, deltaBase)
	}

	// One-stage input plus a concurrent 50-byte reservation fits in 249 bytes.
	// The fallback needs 100 more bytes, so whichever reservation wins, the
	// other is denied by exactly one byte without a release/re-reserve hole.
	budget := &historyBudget{}
	input, err := budget.reserve(historyUsage{}, nil, payloadSize, 349, 1000)
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	var growErr, concurrentErr error
	var concurrent *historyReservation
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-start
		growErr = budget.growDownload(input, payloadSize*2, 349, 1000)
	}()
	go func() {
		defer wg.Done()
		<-start
		concurrent, concurrentErr = budget.reserve(historyUsage{}, nil, 50, 349, 1000)
	}()
	close(start)
	wg.Wait()
	if growErr == nil {
		if !errors.Is(concurrentErr, errHistoryFreeFloor) || input.downloadBytes != uint64(payloadSize*2) {
			t.Fatalf("growth=%v concurrent=%v download=%d", growErr, concurrentErr, input.downloadBytes)
		}
	} else if errors.Is(growErr, errHistoryFreeFloor) {
		if concurrentErr != nil || concurrent == nil || input.downloadBytes != uint64(payloadSize) {
			t.Fatalf("one-byte-short growth=%v concurrent=%v download=%d", growErr, concurrentErr, input.downloadBytes)
		}
	} else {
		t.Fatalf("fallback growth error=%v", growErr)
	}
	input.release()
	if concurrent != nil {
		concurrent.release()
	}
}
func TestApplyFallbackGrowthOneByteShortWithConcurrentReservation(t *testing.T) {
	fixture := newHistoryApplyFixture(t, false)
	var fetched atomic.Bool
	fixture.f.historyPolicy.volume = func(*os.File) (historyPolicyVolume, error) {
		available := uint64(107) // floor 100 + capacity 7 for initial reservations
		if fetched.Load() {
			available = 104 // stage is materialized; fallback is short by one byte
		}
		return historyPolicyVolume{available: available, total: 1000, floor: 100}, nil
	}
	concurrent, err := fixture.f.reserveHistory(context.Background(), nil, 2)
	if err != nil {
		t.Fatalf("concurrent reservation: %v", err)
	}
	defer fixture.f.releaseHistoryReservation(concurrent)
	fixture.f.root.transferOpsOverride = func(*os.File, string, *os.File, string) error { return unix.EXDEV }

	before := fixture.f.WriteStats()
	var outcome error
	applied, failed := fixture.f.ApplyRemoteResults(context.Background(), "peer", []FileInfo{fixture.remote},
		func(_ context.Context, _ FileInfo, w io.Writer) error {
			_, err := io.WriteString(w, "new")
			if err == nil {
				fetched.Store(true)
			}
			return err
		}, nil, func(_ FileInfo, err error) { outcome = err })
	if applied != 0 || failed != 1 {
		t.Fatalf("fallback apply=%d failed=%d", applied, failed)
	}
	var historyErr *HistoryOperationError
	if !errors.As(outcome, &historyErr) || historyErr.Code != HistoryCapacity {
		t.Fatalf("fallback outcome=%v, want typed capacity denial", outcome)
	}
	after := fixture.f.WriteStats()
	if got := after.CloneFallbackBytes - before.CloneFallbackBytes; got != 0 {
		t.Fatalf("fallback copy allocated before admission: bytes=%d", got)
	}
	if got := after.FullBodyStagingBytes - before.FullBodyStagingBytes; got != 3 {
		t.Fatalf("incoming stage bytes=%d, want the one reserved payload", got)
	}
	if got, err := os.ReadFile(filepath.Join(fixture.root, "x")); err != nil || string(got) != "old" {
		t.Fatalf("old user body=%q err=%v", got, err)
	}
	if _, err := os.Stat(fixture.f.intentPath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("fallback denial wrote intent: %v", err)
	}
	assertNoTransferTemps(t, fixture.root)
}
