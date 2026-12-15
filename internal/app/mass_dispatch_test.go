package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sharedir/internal/config"
	"sharedir/internal/folder"
	"sharedir/internal/identity"
)

func newEnabledMassDispatcherFixture(t *testing.T) (*Daemon, *folder.Folder, string) {
	t.Helper()
	home := t.TempDir()
	root := filepath.Join(home, "root")
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := (&config.Config{Folder: root, Port: 0}).Save(home); err != nil {
		t.Fatal(err)
	}
	d, err := New(home, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	d.ctx = ctx
	f, err := folder.Open(root, filepath.Join(home, "index.json"), d.ID.Short(), d.Log)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if err := f.EnableMassProtection(); err != nil {
		cancel()
		_ = f.Close()
		t.Fatal(err)
	}
	d.folder = f
	t.Cleanup(func() {
		cancel()
		d.stopMassDispatcher(f)
		if err := f.Close(); err != nil {
			t.Errorf("close folder: %v", err)
		}
	})
	return d, f, root
}

func writeMassDispatcherFiles(t *testing.T, root string, count int) {
	t.Helper()
	for i := range count {
		name := filepath.Join(root, fmt.Sprintf("item-%d", i))
		if err := os.WriteFile(name, []byte(fmt.Sprintf("body-%d", i)), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func waitMassDispatcher(t *testing.T, timeout time.Duration, ready func() bool) {
	t.Helper()
	deadline := time.NewTimer(timeout)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer deadline.Stop()
	defer ticker.Stop()
	for {
		if ready() {
			return
		}
		select {
		case <-deadline.C:
			t.Fatal("mass dispatcher condition did not become true")
		case <-ticker.C:
		}
	}
}

func TestMassDispatcherRevalidatesDueOutboundCandidateWithoutWatchEvents(t *testing.T) {
	d, f, root := newEnabledMassDispatcherFixture(t)
	writeMassDispatcherFiles(t, root, 10)
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"item-0", "item-1", "item-2"} {
		if err := os.Remove(filepath.Join(root, name)); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Scan(); !errors.Is(err, folder.ErrScanHeld) {
		t.Fatalf("threshold scan = %v, want held proposal", err)
	}
	proposal := f.MassChangeStatus()
	if proposal == nil || proposal.Token == "" {
		t.Fatalf("missing outbound proposal: %+v", proposal)
	}
	request, err := f.RequestMassChangeDecision(
		folder.MassChangeOutbound, "", proposal.Token, folder.MassChangeApprove,
	)
	if err != nil {
		t.Fatal(err)
	}

	var changes atomic.Int32
	d.SetOnChange(func() { changes.Add(1) })
	d.startMassDispatcher(d.ctx, f)
	waitMassDispatcher(t, 2*time.Second, func() bool {
		result, err := f.MassChangeDecisionResult(request.RequestID)
		return err == nil && result.State == "approved"
	})
	if f.Stats().Files != 7 || f.MassChangeStatus() != nil {
		t.Fatalf("approved exact candidate was not published: files=%d status=%+v", f.Stats().Files, f.MassChangeStatus())
	}

	_, beforeCursor := f.DurableCursor()
	if err := os.WriteFile(filepath.Join(root, "safe-addition"), []byte("added"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, "item-3")); err != nil {
		t.Fatal(err)
	}
	if err := f.Scan(); !errors.Is(err, folder.ErrScanHeld) {
		t.Fatalf("below-threshold scan = %v, want quiet-period hold", err)
	}
	firstDeadline := f.NextOutboundDeadline()
	if f.Stats().Files != 7 || firstDeadline.IsZero() {
		t.Fatal("held quiet-period candidate changed published stats or has no deadline")
	}
	// The disk changes after the scan and without a watcher event. The timer
	// must observe this new complete candidate and begin a fresh quiet period.
	if err := os.WriteFile(filepath.Join(root, "late-addition"), []byte("late"), 0o600); err != nil {
		t.Fatal(err)
	}
	waitMassDispatcher(t, 8*time.Second, func() bool {
		return f.NextOutboundDeadline().After(firstDeadline)
	})
	waitMassDispatcher(t, 8*time.Second, func() bool {
		_, cursor := f.DurableCursor()
		return cursor > beforeCursor && f.Stats().Files == 8
	})
	files, _ := f.Snapshot()
	sawDeletion, sawSafeAddition, sawLateAddition := false, false, false
	for _, fi := range files {
		sawDeletion = sawDeletion || fi.Name == "item-3" && fi.Deleted
		sawSafeAddition = sawSafeAddition || fi.Name == "safe-addition" && !fi.Deleted
		sawLateAddition = sawLateAddition || fi.Name == "late-addition" && !fi.Deleted
	}
	if !sawDeletion || !sawSafeAddition || !sawLateAddition {
		t.Fatalf("revalidated publication omitted expected changes: %+v", files)
	}
	if status := f.MassChangeStatus(); status != nil {
		t.Fatalf("below-threshold candidate created a proposal: %+v", status)
	}
	if changes.Load() == 0 {
		t.Fatal("dispatcher did not publish a status change after revalidation")
	}

	if err := os.Remove(filepath.Join(root, "item-4")); err != nil {
		t.Fatal(err)
	}
	if err := f.Scan(); !errors.Is(err, folder.ErrScanHeld) || f.NextOutboundDeadline().IsZero() {
		t.Fatalf("last scan = %v, want held candidate with pending deadline", err)
	}
	cancelled := make(chan struct{})
	go func() {
		d.stopMassDispatcher(f)
		close(cancelled)
	}()
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("dispatcher did not join promptly after cancellation")
	}
}

func TestMassDispatcherRoutesExactInboundPeerAndReassessesAfterClear(t *testing.T) {
	d, f, root := newEnabledMassDispatcherFixture(t)
	peerID := massControlPeerID()
	if err := f.SetPeers([]string{peerID}); err != nil {
		t.Fatal(err)
	}
	writeMassDispatcherFiles(t, root, 5)
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(root, "item-4")); err != nil {
		t.Fatal(err)
	}
	if err := f.Scan(); !errors.Is(err, folder.ErrScanHeld) {
		t.Fatalf("outbound scan = %v, want held candidate", err)
	}

	decisionPeer := identity.ShortID(peerID)
	const remoteEpoch = "0123456789abcdef0123456789abcdef"
	const remoteCursor = 41
	candidate, _ := f.Snapshot()
	for i := range candidate {
		candidate[i].Version = candidate[i].Version.Copy()
		if candidate[i].Name == "item-0" || candidate[i].Name == "item-1" {
			candidate[i].Deleted = true
			candidate[i].Hash = ""
			candidate[i].Size = 0
			candidate[i].Version[decisionPeer]++
		}
	}
	admission, _, err := f.AssessInboundSnapshot(
		peerID, "remote", decisionPeer, remoteEpoch, remoteCursor, true, true, false, candidate,
	)
	if err != nil || admission.State != folder.MassChangeDecisionRequired {
		t.Fatalf("inbound assessment = %+v, %v; want a durable proposal", admission, err)
	}
	proposal := f.MassChangeStatus()
	if proposal == nil || proposal.Token == "" {
		t.Fatalf("missing inbound proposal: %+v", proposal)
	}
	request, err := f.RequestMassChangeDecision(
		folder.MassChangeInbound, peerID, proposal.Token, folder.MassChangeApprove,
	)
	if err != nil {
		t.Fatal(err)
	}

	wrongRunner := &peerRunner{lan: make(chan struct{}, 1), massWake: make(chan struct{}, 1), st: PeerStatus{ID: peerID + "suffix"}}
	d.mu.Lock()
	d.peers[wrongRunner.st.ID] = wrongRunner
	d.cfg.Peers = []config.Peer{{ID: peerID, Name: "remote"}}
	d.cfg.Paused = true
	d.mu.Unlock()
	d.startMassDispatcher(d.ctx, f)

	d.lifecycle.Lock()
	d.syncPeersLocked()
	d.lifecycle.Unlock()
	d.mu.Lock()
	runner := d.peers[peerID]
	d.mu.Unlock()
	if runner == nil {
		t.Fatal("membership reconciliation did not create the exact peer runner")
	}
	select {
	case <-runner.massWakeChannel():
	case <-time.After(time.Second):
		t.Fatal("pending inbound decision was not routed to the exact full peer ID")
	}
	select {
	case <-wrongRunner.massWakeChannel():
		t.Fatal("pending inbound decision was routed by peer prefix")
	default:
	}
	if !d.wakeInboundMassChangeRequest(peerID, request.RequestID) {
		t.Fatal("request-specific wake did not find the full-ID runner")
	}
	select {
	case <-runner.massWakeChannel():
		t.Fatal("same request was woken twice in one runner lifetime")
	default:
	}

	callbackEntered := make(chan struct{}, 2)
	releaseCallback := make(chan struct{}, 2)
	d.SetOnChange(func() {
		select {
		case callbackEntered <- struct{}{}:
		default:
		}
		select {
		case <-releaseCallback:
		case <-d.ctx.Done():
		}
	})
	if err := f.Scan(); err != nil && !errors.Is(err, folder.ErrScanHeld) {
		t.Fatalf("unrelated status scan = %v", err)
	}
	select {
	case <-callbackEntered:
	case <-time.After(time.Second):
		t.Fatal("dispatcher did not process the scheduler wake")
	}
	if err := f.Scan(); err != nil && !errors.Is(err, folder.ErrScanHeld) {
		t.Fatalf("second unrelated status scan = %v", err)
	}
	releaseCallback <- struct{}{}
	select {
	case <-callbackEntered:
	case <-time.After(time.Second):
		t.Fatal("dispatcher did not consume the coalesced scheduler wake")
	}
	select {
	case <-runner.massWakeChannel():
		t.Fatal("unrelated scheduler wakes repeatedly interrupted the same peer poll")
	default:
	}
	releaseCallback <- struct{}{}

	d.mu.Lock()
	d.cfg.Peers = nil
	d.mu.Unlock()
	d.lifecycle.Lock()
	d.syncPeersLocked()
	d.lifecycle.Unlock()
	d.mu.Lock()
	d.cfg.Peers = []config.Peer{{ID: peerID, Name: "remote"}}
	d.mu.Unlock()
	d.lifecycle.Lock()
	d.syncPeersLocked()
	d.lifecycle.Unlock()
	d.mu.Lock()
	replacement := d.peers[peerID]
	d.mu.Unlock()
	if replacement == nil || replacement == runner {
		t.Fatal("peer membership replacement did not create a new runner lifetime")
	}
	select {
	case <-replacement.massWakeChannel():
	case <-time.After(time.Second):
		t.Fatal("pending inbound decision was not reconciled to the replacement runner")
	}
	runner = replacement

	d.SetOnChange(nil)
	d.mu.Lock()
	previousGeneration := runner.runnerGeneration
	d.cfg.Paused = false
	d.mu.Unlock()
	d.lifecycle.Lock()
	d.syncPeersLocked()
	d.lifecycle.Unlock()
	d.mu.Lock()
	currentGeneration := runner.runnerGeneration
	d.mu.Unlock()
	if currentGeneration <= previousGeneration {
		t.Fatalf("resume did not create a new runner lifetime: %d -> %d", previousGeneration, currentGeneration)
	}
	select {
	case <-runner.massWakeChannel():
	case <-time.After(time.Second):
		t.Fatal("pending inbound decision was not reconciled after runner resume")
	}
	d.lifecycle.Lock()
	d.stopFolder()
	d.lifecycle.Unlock()

	admission, evidence, err := f.AssessInboundSnapshot(
		peerID, "remote", decisionPeer, remoteEpoch, remoteCursor, true, true, false, candidate,
	)
	if err != nil || admission.State != folder.MassChangePermitGranted || evidence == nil {
		t.Fatalf("approved inbound revalidation = %+v, %v; want exact permit", admission, err)
	}
	applyCtx := folder.WithInboundSnapshot(context.Background(), evidence)
	applied, failed := f.ApplyRemoteResults(applyCtx, decisionPeer, candidate, nil, nil, nil)
	if failed != 0 || applied == 0 {
		t.Fatalf("inbound apply = %d applied, %d failed", applied, failed)
	}
	if completed, err := f.CompleteInboundSnapshot(evidence, true, true, false, candidate); err != nil || !completed {
		t.Fatalf("inbound completion = %v, %v", completed, err)
	}

	waitMassDispatcher(t, 2*time.Second, func() bool {
		status := f.MassChangeStatus()
		return status != nil && status.Direction == string(folder.MassChangeOutbound) &&
			status.State == "awaiting_decision"
	})
	if result, err := f.MassChangeDecisionResult(request.RequestID); err != nil || result.State != "approved" {
		t.Fatalf("inbound request result = %+v, %v", result, err)
	}
}

func TestMassDeadlineRetryBackoffAndSupersede(t *testing.T) {
	due := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	now := due.Add(time.Second)
	retry := massDeadlineRetry{}
	wantDelays := []time.Duration{
		250 * time.Millisecond,
		500 * time.Millisecond,
		time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		30 * time.Second,
		30 * time.Second,
	}
	for i, want := range wantDelays {
		retry.failed(due, now)
		if got := retry.retryAt.Sub(now); got != want {
			t.Fatalf("failure %d retry delay = %s, want %s", i+1, got, want)
		}
		if retry.ready(due, retry.retryAt.Add(-time.Nanosecond)) {
			t.Fatalf("failure %d retry became ready before its deadline", i+1)
		}
		if !retry.ready(due, retry.retryAt) {
			t.Fatalf("failure %d retry did not become ready at its deadline", i+1)
		}
		now = retry.retryAt
	}

	nextDue := due.Add(time.Minute)
	if !retry.ready(nextDue, now) {
		t.Fatal("superseding overdue work did not become immediately eligible")
	}
	retry.failed(nextDue, now)
	if got := retry.retryAt.Sub(now); got != massDispatchRetryMin {
		t.Fatalf("superseding work retry delay = %s, want reset %s", got, massDispatchRetryMin)
	}
}

func TestMassDispatcherRetriesFailedDueScanWithExponentialBackoff(t *testing.T) {
	d, f, root := newEnabledMassDispatcherFixture(t)
	writeMassDispatcherFiles(t, root, 5)
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}

	now := time.Now().Add(-30 * time.Second)
	f.SetPersistenceProbe(folder.PersistenceProbe{
		ClockNow: func() time.Time { return now },
	})
	if err := os.Remove(filepath.Join(root, "item-4")); err != nil {
		t.Fatal(err)
	}
	if err := f.Scan(); !errors.Is(err, folder.ErrScanHeld) {
		t.Fatalf("scan = %v, want held outbound candidate", err)
	}
	if deadline := f.NextOutboundDeadline(); deadline.IsZero() || deadline.After(time.Now()) {
		t.Fatalf("deadline = %s, want overdue work", deadline)
	}
	if err := os.Mkdir(filepath.Join(root, ".sharedirignore"), 0o700); err != nil {
		t.Fatal(err)
	}
	now = now.Add(10 * time.Second)

	var observationMu sync.Mutex
	var lastScanError time.Time
	attempts := make(chan time.Time, 4)
	d.SetOnChange(func() {
		scanErr := f.LastScanError()
		if scanErr == nil {
			return
		}
		observationMu.Lock()
		isNew := scanErr.Time.After(lastScanError)
		if isNew {
			lastScanError = scanErr.Time
		}
		observationMu.Unlock()
		if isNew {
			select {
			case attempts <- time.Now():
			default:
			}
		}
	})
	d.startMassDispatcher(d.ctx, f)
	readAttempt := func() time.Time {
		t.Helper()
		select {
		case at := <-attempts:
			return at
		case <-time.After(4 * time.Second):
			t.Fatal("dispatcher did not retry the due full scan")
			return time.Time{}
		}
	}
	first, second, third := readAttempt(), readAttempt(), readAttempt()
	if delay := second.Sub(first); delay < 200*time.Millisecond {
		t.Fatalf("first retry delay = %s, want at least the 250ms base backoff", delay)
	}
	if delay := third.Sub(second); delay < 400*time.Millisecond {
		t.Fatalf("second retry delay = %s, want exponential backoff near 500ms", delay)
	}
	d.stopMassDispatcher(f)
	if f.Stats().Files != 5 || f.Blocked() != nil {
		t.Fatalf("failed scans changed accepted state: files=%d blocked=%+v", f.Stats().Files, f.Blocked())
	}
}

func TestMassDispatcherCancelJoinsBlockedRevalidation(t *testing.T) {
	d, f, root := newEnabledMassDispatcherFixture(t)
	writeMassDispatcherFiles(t, root, 5)
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	var blockClock atomic.Bool
	now := time.Now().Add(-30 * time.Second)
	f.SetPersistenceProbe(folder.PersistenceProbe{
		ClockNow: func() time.Time {
			if blockClock.Load() {
				once.Do(func() {
					close(entered)
					select {
					case <-release:
					case <-d.ctx.Done():
					}
				})
			}
			return now
		},
	})
	if err := os.Remove(filepath.Join(root, "item-4")); err != nil {
		t.Fatal(err)
	}
	if err := f.Scan(); !errors.Is(err, folder.ErrScanHeld) {
		t.Fatalf("scan = %v, want held outbound candidate", err)
	}
	now = now.Add(10 * time.Second)
	blockClock.Store(true)
	d.startMassDispatcher(d.ctx, f)
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("dispatcher did not enter the blocked full revalidation")
	}

	d.massMu.Lock()
	cancel, done := d.massCancel, d.massDone
	d.massMu.Unlock()
	if cancel == nil || done == nil {
		t.Fatal("dispatcher lifecycle was not installed")
	}
	cancel()
	select {
	case <-done:
		t.Fatal("dispatcher exited before blocked revalidation was released")
	default:
	}
	close(release)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("dispatcher did not join after blocked revalidation returned")
	}
	d.stopMassDispatcher(f)
	if f.Stats().Files != 5 {
		t.Fatalf("canceled revalidation published held candidate: files=%d", f.Stats().Files)
	}
}

func TestDaemonRunStartsWatchAndControlForHeldInitialScan(t *testing.T) {
	home := t.TempDir()
	root := filepath.Join(home, "root")
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	writeMassDispatcherFiles(t, root, 5)
	cfg := &config.Config{Name: "test", Folder: root, Port: 0}
	if err := cfg.Save(home); err != nil {
		t.Fatal(err)
	}
	d, err := New(home, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(home, "index.json")
	baseline, err := folder.Open(root, state, d.ID.Short(), d.Log)
	if err != nil {
		t.Fatal(err)
	}
	if err := baseline.Scan(); err != nil {
		t.Fatal(err)
	}
	if err := baseline.Close(); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"item-0", "item-1"} {
		if err := os.Remove(filepath.Join(root, name)); err != nil {
			t.Fatal(err)
		}
	}
	d.folderFactory = func(root, state, device string, logger *log.Logger) (*folder.Folder, error) {
		f, err := folder.Open(root, state, device, logger)
		if err != nil {
			return nil, err
		}
		if err := f.EnableMassProtection(); err != nil {
			_ = f.Close()
			return nil, err
		}
		return f, nil
	}
	watchStarted := make(chan struct{}, 1)
	d.watchPathsHook = func(ctx context.Context, _ func(folder.WatchBatch)) (func(), <-chan struct{}, error) {
		done := make(chan struct{})
		var once sync.Once
		stop := func() { once.Do(func() { close(done) }) }
		select {
		case watchStarted <- struct{}{}:
		default:
		}
		return stop, done, nil
	}
	runHistoryTestDaemon(t, d)
	status := awaitControlStatus(t, d, func(status Status) bool {
		return status.MassChange != nil && status.MassChange.Direction == string(folder.MassChangeOutbound) &&
			status.MassChange.State == "awaiting_decision"
	})
	if status.ScanError != nil {
		t.Fatalf("held startup scan was reported as a scan failure: %+v", status.ScanError)
	}
	select {
	case <-watchStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("watch lifecycle did not start after the held startup scan")
	}
}
