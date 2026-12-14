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

	peerID := massControlPeerID()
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
