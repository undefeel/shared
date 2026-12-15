package app

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"time"

	"sharedir/internal/config"
	"sharedir/internal/folder"
	"sharedir/internal/identity"
	"sharedir/internal/transport"
)

type massRunDaemon struct {
	d      *Daemon
	ctl    *Ctl
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

func massActivationPorts(t *testing.T, count int) []int {
	t.Helper()
	listeners := make([]net.Listener, 0, count)
	ports := make([]int, 0, count)
	for range count {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			for _, opened := range listeners {
				_ = opened.Close()
			}
			t.Fatal(err)
		}
		listeners = append(listeners, listener)
		ports = append(ports, listener.Addr().(*net.TCPAddr).Port)
	}
	for _, listener := range listeners {
		if err := listener.Close(); err != nil {
			t.Fatal(err)
		}
	}
	return ports
}

func holdMassActivationWatch(d *Daemon) {
	d.watchPathsHook = func(ctx context.Context, _ func(folder.WatchBatch)) (func(), <-chan struct{}, error) {
		done := make(chan struct{})
		var once sync.Once
		stop := func() { once.Do(func() { close(done) }) }
		go func() {
			select {
			case <-ctx.Done():
				stop()
			case <-done:
			}
		}()
		return stop, done, nil
	}
}

func startMassRunDaemon(t *testing.T, d *Daemon) *massRunDaemon {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	running := &massRunDaemon{d: d, ctl: NewCtl(d.Home), cancel: cancel, done: make(chan struct{})}
	go func() {
		running.err = d.Run(ctx)
		close(running.done)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-running.done:
			if running.err != nil {
				t.Errorf("daemon Run: %v", running.err)
			}
		case <-time.After(5 * time.Second):
			t.Error("daemon Run did not stop")
		}
	})
	return running
}

func awaitMassRunStatus(t *testing.T, running *massRunDaemon, ready func(Status) bool) Status {
	t.Helper()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.Now().Add(10 * time.Second)
	for {
		status, err := running.ctl.Status()
		if err == nil && status != nil && ready(*status) {
			return *status
		}
		select {
		case <-running.done:
			t.Fatalf("daemon exited before status condition: run error=%v status error=%v", running.err, err)
		case <-ticker.C:
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for daemon status: status=%+v error=%v", status, err)
		}
	}
}

func massPeerState(status Status, peerID string) string {
	for _, peer := range status.Peers {
		if peer.ID == peerID {
			return peer.State
		}
	}
	return ""
}

func requestMassDecisionAndWait(t *testing.T, ctl *Ctl, request MassChangeDecisionRequest, expected string) {
	t.Helper()
	accepted, err := ctl.RequestMassChange(context.Background(), request)
	if err != nil {
		t.Fatalf("request mass-change decision: %v", err)
	}
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.Now().Add(10 * time.Second)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("mass-change decision remained pending: request %s", accepted.RequestID)
		}
		result, err := ctl.MassChangeDecision(context.Background(), accepted.RequestID, remaining)
		if err != nil {
			t.Fatalf("poll mass-change decision: %v", err)
		}
		if result.State != "pending" {
			if result.State != expected {
				t.Fatalf("mass-change %s decision state = %q, want %q (error %q)",
					request.Direction, result.State, expected, result.ErrorCode)
			}
			return
		}
		select {
		case <-ticker.C:
		}
	}
}

func writeMassActivationFile(t *testing.T, root, name string, body []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(root, name), body, 0o600); err != nil {
		t.Fatal(err)
	}
}

func awaitMassHistoryEntries(t *testing.T, running *massRunDaemon, expected map[string]string) map[string]HistoryEntry {
	t.Helper()
	entries := make(map[string]HistoryEntry, len(expected))
	awaitMassRunStatus(t, running, func(status Status) bool {
		if status.History == nil || status.History.Versions < len(expected) {
			return false
		}
		page, err := running.ctl.HistoryList(HistoryListRequest{Generation: status.History.Generation, Limit: 50})
		if err != nil {
			return false
		}
		for _, entry := range page.Entries {
			if event, ok := expected[entry.Name]; ok && entry.Event == event {
				entries[entry.Name] = entry
			}
		}
		return len(entries) == len(expected)
	})
	return entries
}

func TestDaemonMassProtectionRequiresIndependentDecisions(t *testing.T) {
	homes := []string{t.TempDir(), t.TempDir()}
	roots := []string{filepath.Join(homes[0], "root"), filepath.Join(homes[1], "root")}
	ids := make([]*identity.Identity, 2)
	ports := massActivationPorts(t, 2)
	for i := range homes {
		if err := os.MkdirAll(roots[i], 0o700); err != nil {
			t.Fatal(err)
		}
		id, err := identity.LoadOrCreate(homes[i])
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
		if i == 0 {
			for n := range 8 {
				name := fmt.Sprintf("item-%d", n)
				writeMassActivationFile(t, roots[i], name, []byte("original:"+name))
			}
		}
	}
	addresses := []string{
		net.JoinHostPort("127.0.0.1", strconv.Itoa(ports[0])),
		net.JoinHostPort("127.0.0.1", strconv.Itoa(ports[1])),
	}
	configs := []*config.Config{
		{Name: "sender", Folder: roots[0], Port: ports[0], Peers: []config.Peer{{ID: ids[1].ID, Name: "receiver", Addrs: []string{addresses[1]}}}},
		{Name: "receiver", Folder: roots[1], Port: ports[1], Peers: []config.Peer{{ID: ids[0].ID, Name: "sender", Addrs: []string{addresses[0]}}}},
	}
	daemons := make([]*Daemon, 2)
	for i, cfg := range configs {
		if err := cfg.Save(homes[i]); err != nil {
			t.Fatal(err)
		}
		d, err := New(homes[i], log.New(io.Discard, "", 0))
		if err != nil {
			t.Fatal(err)
		}
		daemons[i] = d
	}
	holdMassActivationWatch(daemons[0])
	holdMassActivationWatch(daemons[1])
	sender := startMassRunDaemon(t, daemons[0])
	receiver := startMassRunDaemon(t, daemons[1])
	awaitMassRunStatus(t, sender, func(status Status) bool { return status.Files == 8 })
	if !sender.d.folder.MassProtectionEnabled() {
		t.Fatal("Daemon.Run did not enable mass protection on sender folder")
	}
	awaitMassRunStatus(t, receiver, func(status Status) bool { return massPeerState(status, ids[0].ID) == StateSynced })
	if !receiver.d.folder.MassProtectionEnabled() {
		t.Fatal("Daemon.Run did not enable mass protection on receiver folder")
	}

	// A non-destructive addition continues through the normal protected path.
	addedName := "small-addition"
	addedBody := []byte("small addition")
	writeMassActivationFile(t, roots[0], addedName, addedBody)
	if err := sender.d.folder.Scan(); err != nil {
		t.Fatalf("scan non-destructive addition: %v", err)
	}
	awaitMassRunStatus(t, receiver, func(status Status) bool {
		body, err := os.ReadFile(filepath.Join(roots[1], addedName))
		return err == nil && bytes.Equal(body, addedBody) && massPeerState(status, ids[0].ID) == StateSynced
	})

	deleted := []string{"item-0", "item-1"}
	for _, name := range deleted {
		if err := os.Remove(filepath.Join(roots[0], name)); err != nil {
			t.Fatal(err)
		}
	}
	scanErr := sender.d.folder.Scan()
	if scanErr != nil && !errors.Is(scanErr, folder.ErrScanHeld) {
		t.Fatalf("scan destructive sender candidate: %v", scanErr)
	}
	outbound := awaitMassRunStatus(t, sender, func(status Status) bool {
		return status.MassChange != nil && status.MassChange.Direction == string(folder.MassChangeOutbound) &&
			status.MassChange.State == "awaiting_decision"
	})
	proposal := outbound.MassChange
	if proposal.DeleteCount != len(deleted) || proposal.ReplaceCount != 0 || proposal.BaselineFiles != 9 {
		t.Fatalf("outbound counts = %+v, want 2 deletes of 9 live files", proposal)
	}
	for _, name := range deleted {
		fi, _, ok := sender.d.folder.Lookup(name)
		if !ok || fi.Deleted {
			t.Fatalf("unapproved sender candidate changed accepted index for %q: %+v, %v", name, fi, ok)
		}
		body, err := os.ReadFile(filepath.Join(roots[1], name))
		if err != nil || !bytes.Equal(body, []byte("original:"+name)) {
			t.Fatalf("receiver changed before sender approval for %q: %q, %v", name, body, err)
		}
	}

	requestMassDecisionAndWait(t, sender.ctl, MassChangeDecisionRequest{
		Direction: "outbound", Decision: "approve", Token: proposal.Token,
	}, "approved")
	inbound := awaitMassRunStatus(t, receiver, func(status Status) bool {
		return status.MassChange != nil && status.MassChange.Direction == string(folder.MassChangeInbound) &&
			status.MassChange.State == "awaiting_decision"
	})
	if inbound.MassChange.PeerID != ids[0].ID || inbound.MassChange.DeleteCount != len(deleted) ||
		inbound.MassChange.Token == proposal.Token {
		t.Fatalf("receiver proposal is not independent and exact: %+v", inbound.MassChange)
	}
	if massPeerState(inbound, ids[0].ID) == StateSynced {
		t.Fatal("receiver reported success before its independent decision")
	}
	for _, name := range deleted {
		body, err := os.ReadFile(filepath.Join(roots[1], name))
		if err != nil || !bytes.Equal(body, []byte("original:"+name)) {
			t.Fatalf("sender approval authorized receiver mutation for %q: %q, %v", name, body, err)
		}
	}
	for _, name := range deleted {
		fi, _, ok := sender.d.folder.Lookup(name)
		if !ok || !fi.Deleted {
			t.Fatalf("candidate tombstone %q was collected before receiver authorization: %+v, %v", name, fi, ok)
		}
	}
	if inbound.History == nil {
		t.Fatal("receiver status omitted history while inbound change was held")
	}
	beforeApproval, err := receiver.ctl.HistoryList(HistoryListRequest{Generation: inbound.History.Generation, Limit: 50})
	if err != nil || len(beforeApproval.Entries) != 0 {
		t.Fatalf("history changed before receiver authorization: entries=%+v error=%v", beforeApproval, err)
	}
	if collected, err := sender.d.folder.CollectTombstones(time.Now().Add(31 * 24 * time.Hour)); err != nil || collected != 0 {
		t.Fatalf("unapproved inbound deletions had durable ACKs or were collected: %d, %v", collected, err)
	}

	probe := transport.NewClient(receiver.d.ID, sender.d.ID.ID, receiver.d.Config().Port, nil)
	defer probe.Close()
	probe.LocalHello = func() transport.Hello { return folderPeerState{receiver.d.folder}.Hello() }
	beforeCursorEpoch, beforeCursor := sender.d.folder.DurableCursor()
	firstReset, err := probe.IndexSince(context.Background(), addresses[0], "", 0, "")
	if err != nil {
		t.Fatalf("first repeated baseline read: %v", err)
	}
	secondReset, err := probe.IndexSince(context.Background(), addresses[0], "", 0, "")
	if err != nil {
		t.Fatalf("second repeated baseline read: %v", err)
	}
	_, currentEpoch, currentCursor := sender.d.folder.DurableState()
	if !firstReset.Reset || !secondReset.Reset || firstReset.BaselineChallenge == "" ||
		firstReset.BaselineChallenge != secondReset.BaselineChallenge ||
		firstReset.Cursor != secondReset.Cursor || firstReset.Cursor != beforeCursor ||
		currentCursor != beforeCursor || firstReset.StoreEpoch != beforeCursorEpoch || currentEpoch != beforeCursorEpoch ||
		!reflect.DeepEqual(firstReset.Files, secondReset.Files) {
		t.Fatalf("identical full reset was not stable: first=%+v second=%+v durable=(%q,%d)", firstReset, secondReset, currentEpoch, currentCursor)
	}

	oldInboundToken := inbound.MassChange.Token
	for _, name := range []string{"item-2", "item-3"} {
		writeMassActivationFile(t, roots[0], name, []byte("replacement:"+name))
	}
	scanErr = sender.d.folder.Scan()
	if scanErr != nil && !errors.Is(scanErr, folder.ErrScanHeld) {
		t.Fatalf("scan sender drift after receiver proposal: %v", scanErr)
	}
	outboundDrift := awaitMassRunStatus(t, sender, func(status Status) bool {
		return status.MassChange != nil && status.MassChange.Direction == string(folder.MassChangeOutbound) &&
			status.MassChange.State == "awaiting_decision"
	})
	if outboundDrift.MassChange.DeleteCount != 0 || outboundDrift.MassChange.ReplaceCount != 2 ||
		outboundDrift.MassChange.BaselineFiles != 7 {
		t.Fatalf("drifted sender candidate counts = %+v, want 2 replacements of 7 live files", outboundDrift.MassChange)
	}
	for _, name := range []string{"item-2", "item-3"} {
		fi, _, ok := sender.d.folder.Lookup(name)
		if !ok || fi.Deleted || fi.Size != int64(len("original:"+name)) {
			t.Fatalf("unapproved sender replacement changed accepted index for %q: %+v, %v", name, fi, ok)
		}
	}
	requestMassDecisionAndWait(t, sender.ctl, MassChangeDecisionRequest{
		Direction: "outbound", Decision: "approve", Token: outboundDrift.MassChange.Token,
	}, "approved")
	inbound = awaitMassRunStatus(t, receiver, func(status Status) bool {
		return status.MassChange != nil && status.MassChange.Direction == string(folder.MassChangeInbound) &&
			status.MassChange.State == "awaiting_decision" && status.MassChange.Token != "" &&
			status.MassChange.Token != oldInboundToken && status.MassChange.DeleteCount == len(deleted) &&
			status.MassChange.ReplaceCount == 2 && status.MassChange.BaselineFiles == 9
	})
	for _, name := range deleted {
		body, err := os.ReadFile(filepath.Join(roots[1], name))
		if err != nil || !bytes.Equal(body, []byte("original:"+name)) {
			t.Fatalf("stale inbound candidate changed receiver file %q: %q, %v", name, body, err)
		}
	}
	for _, name := range []string{"item-2", "item-3"} {
		body, err := os.ReadFile(filepath.Join(roots[1], name))
		if err != nil || !bytes.Equal(body, []byte("original:"+name)) {
			t.Fatalf("receiver replacement applied before fresh approval for %q: %q, %v", name, body, err)
		}
	}
	staleRequest := MassChangeDecisionRequest{
		Direction: "inbound", PeerID: ids[0].ID, Decision: "approve", Token: oldInboundToken,
	}
	_, err = receiver.ctl.RequestMassChange(context.Background(), staleRequest)
	var controlErr *ControlError
	if !errors.As(err, &controlErr) || controlErr.Code != folder.MassChangeCodeStale {
		t.Fatalf("drifted inbound token error = %v, want stale", err)
	}
	if inbound.History == nil {
		t.Fatal("receiver status omitted history while inbound change was held")
	}
	page, err := receiver.ctl.HistoryList(HistoryListRequest{Generation: inbound.History.Generation, Limit: 50})
	if err != nil || len(page.Entries) != 0 {
		t.Fatalf("history changed before receiver authorization: entries=%+v error=%v", page, err)
	}
	requestMassDecisionAndWait(t, receiver.ctl, MassChangeDecisionRequest{
		Direction: "inbound", PeerID: ids[0].ID, Decision: "approve", Token: inbound.MassChange.Token,
	}, "approved")
	awaitMassRunStatus(t, receiver, func(status Status) bool {
		if status.MassChange != nil || massPeerState(status, ids[0].ID) != StateSynced {
			return false
		}
		for _, name := range deleted {
			if _, err := os.Stat(filepath.Join(roots[1], name)); !os.IsNotExist(err) {
				return false
			}
		}
		for _, name := range []string{"item-2", "item-3"} {
			body, err := os.ReadFile(filepath.Join(roots[1], name))
			if err != nil || !bytes.Equal(body, []byte("replacement:"+name)) {
				return false
			}
		}
		return status.History != nil && status.History.Versions >= len(deleted)+2
	})
	expectedHistory := map[string]string{
		deleted[0]: "deleted", deleted[1]: "deleted", "item-2": "replaced", "item-3": "replaced",
	}
	entries := awaitMassHistoryEntries(t, receiver, expectedHistory)
	for name, event := range expectedHistory {
		entry := entries[name]
		if entry.ID == "" || entry.Event != event {
			t.Fatalf("retained %s original was not recorded: %+v", event, entry)
		}
	}
	waitForAck(t, func() bool {
		collected, err := sender.d.folder.CollectTombstones(time.Now().Add(31 * 24 * time.Hour))
		if err != nil {
			t.Fatalf("collect authorized tombstones: %v", err)
		}
		return collected == len(deleted)
	})
	for _, name := range []string{deleted[0], "item-2"} {
		restored, err := receiver.ctl.HistoryRestore(HistoryRestoreRequest{
			Generation: receiver.d.folder.HistoryStatus().Generation,
			ID:         entries[name].ID,
			Variant:    "original",
		})
		if err != nil {
			t.Fatalf("restore retained original %q: %v", name, err)
		}
		body, err := os.ReadFile(filepath.Join(roots[1], restored.Name))
		if err != nil || !bytes.Equal(body, []byte("original:"+name)) {
			t.Fatalf("retained original bytes for %q = %q, %v", name, body, err)
		}
	}
}

func TestDaemonRunRejectsCorruptMassEvidence(t *testing.T) {
	home := t.TempDir()
	root := filepath.Join(home, "root")
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	writeMassActivationFile(t, root, "unindexed", []byte("must not scan"))
	cfg := &config.Config{Name: "corrupt evidence", Folder: root, Port: massActivationPorts(t, 1)[0]}
	if err := cfg.Save(home); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home, "mass-change.json"), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	d, err := New(home, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Run(context.Background()); err == nil {
		t.Fatal("Daemon.Run accepted corrupt mass-change evidence")
	} else {
		var massErr *folder.MassChangeError
		if !errors.As(err, &massErr) || massErr.Code != folder.MassChangeCodePersistence {
			t.Fatalf("corrupt mass evidence error = %v", err)
		}
	}
	if d.folder == nil || d.folder.Stats().Files != 0 {
		t.Fatalf("daemon scanned without valid mass evidence: folder=%v", d.folder)
	}
	if _, err := NewCtl(home).Status(); err == nil {
		t.Fatal("control server remained available after fail-closed startup")
	}
}
