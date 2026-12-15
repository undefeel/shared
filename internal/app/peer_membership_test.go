package app

import (
	"context"
	"encoding/base32"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"sharedir/internal/config"
	"sharedir/internal/folder"
	"sharedir/internal/identity"
)

func membershipTestID(seed byte) string {
	var raw [32]byte
	raw[0] = seed
	return base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(raw[:])
}

func installMembershipConfig(t *testing.T, d *Daemon, peers []config.Peer) {
	t.Helper()
	cfg := d.Config()
	cfg.Peers = peers
	requireNoError(t, cfg.Save(d.Home))
	d.mu.Lock()
	d.cfg = &cfg
	d.mu.Unlock()
	requireNoError(t, d.folder.SetPeers(peerIDs(peers)))
	if !d.folder.MassProtectionEnabled() {
		requireNoError(t, d.folder.EnableMassProtection())
	}
}
func createInterruptedPeerDecision(t *testing.T, d *Daemon, id string) {
	t.Helper()
	for i := range 5 {
		name := filepath.Join(d.folder.Root, "docs", fmt.Sprintf("item-%d", i))
		if err := os.MkdirAll(filepath.Dir(name), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, []byte(fmt.Sprintf("body-%d", i)), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.folder.Scan(); err != nil {
		t.Fatal(err)
	}
	baseline, _ := d.folder.Snapshot()
	peerName := "interrupted peer"
	peerShortID := identity.ShortID(id)
	epoch := "0123456789abcdef0123456789abcdef"
	if admission, _, err := d.folder.AssessInboundSnapshot(
		id, peerName, peerShortID, epoch, 41, true, true, false, baseline,
	); err != nil || admission.State != folder.MassChangeAllowed {
		t.Fatalf("complete baseline reset = %+v, %v", admission, err)
	}
	candidate := make([]folder.FileInfo, len(baseline))
	for i := range baseline {
		candidate[i] = baseline[i]
		candidate[i].Version = baseline[i].Version.Copy()
	}
	for i := range 2 {
		candidate[i].Deleted = true
		candidate[i].Version["remote"]++
	}
	admission, _, err := d.folder.AssessInboundSnapshot(
		id, peerName, peerShortID, epoch, 42, true, true, false, candidate,
	)
	if err != nil || admission.State != folder.MassChangeDecisionRequired {
		t.Fatalf("create inbound decision = %+v, %v", admission, err)
	}
	status := d.folder.MassChangeStatus()
	if status == nil || status.Token == "" {
		t.Fatalf("missing inbound decision token: %+v", status)
	}
	if _, err := d.folder.RequestMassChangeDecision(folder.MassChangeInbound, id, status.Token, folder.MassChangeApprove); err != nil {
		t.Fatal(err)
	}
	admission, _, err = d.folder.AssessInboundSnapshot(
		id, peerName, peerShortID, epoch, 42, true, true, false, candidate,
	)
	if err != nil || admission.State != folder.MassChangePermitGranted {
		t.Fatalf("approved inbound decision = %+v, %v", admission, err)
	}
}

func assertPeerConfig(t *testing.T, d *Daemon, want []config.Peer) {
	t.Helper()
	live := d.Config()
	if !reflect.DeepEqual(live.Peers, want) {
		t.Fatalf("live peers = %#v, want %#v", live.Peers, want)
	}
	disk, err := config.Load(d.Home)
	requireNoError(t, err)
	if !reflect.DeepEqual(disk.Peers, want) {
		t.Fatalf("disk peers = %#v, want %#v", disk.Peers, want)
	}
}

func TestPeerMembershipSaveFailuresKeepLiveAndDurableDecision(t *testing.T) {
	d := folderDaemon(t)
	oldID := membershipTestID(1)
	newID := membershipTestID(2)
	oldPeers := []config.Peer{{ID: oldID, Name: "original", Addrs: []string{"old.example:22100"}}}
	installMembershipConfig(t, d, oldPeers)

	snapshot := d.Config()
	snapshot.Peers[0].Addrs[0] = "mutated.example:22100"
	assertPeerConfig(t, d, oldPeers)

	tmp := config.Path(d.Home) + ".tmp"
	blockSave := func() {
		t.Helper()
		requireNoError(t, os.Mkdir(tmp, 0o700))
	}
	unblockSave := func() {
		t.Helper()
		requireNoError(t, os.RemoveAll(tmp))
	}

	blockSave()
	if err := d.Pair(newID, "new", "new.example:22100"); err == nil {
		t.Fatal("Pair(new) succeeded with blocked config tmp path")
	}
	if d.isPeer(newID) || !d.isPeer(oldID) {
		t.Fatalf("authorization changed after failed new Pair: old=%v new=%v", d.isPeer(oldID), d.isPeer(newID))
	}
	assertPeerConfig(t, d, oldPeers)
	_, _, members := d.folder.PeerACKState()
	if !reflect.DeepEqual(members, []string{oldID}) {
		t.Fatalf("durable GC membership after failed Pair = %v", members)
	}

	unblockSave()
	blockSave()
	if err := d.Pair(oldID, "changed", "new.example:22100"); err == nil {
		t.Fatal("Pair(update) succeeded with blocked config tmp path")
	}
	if !d.isPeer(oldID) {
		t.Fatal("existing peer lost authorization after failed update")
	}
	assertPeerConfig(t, d, oldPeers)

	unblockSave()
	blockSave()
	if err := d.Unpair(oldID); err == nil {
		t.Fatal("Unpair succeeded with blocked config tmp path")
	}
	if !d.isPeer(oldID) {
		t.Fatal("Unpair revoked authorization after config save failure")
	}
	assertPeerConfig(t, d, oldPeers)
	_, _, members = d.folder.PeerACKState()
	if !reflect.DeepEqual(members, []string{oldID}) {
		t.Fatalf("durable GC membership after failed Unpair = %v", members)
	}
}

func TestUnpairMembershipFailureDrainsAndRetryConverges(t *testing.T) {
	d := folderDaemon(t)
	id := membershipTestID(3)
	keepID := membershipTestID(6)
	peers := []config.Peer{{ID: id, Name: "remove-me"}, {ID: keepID, Name: "keep-me"}}
	installMembershipConfig(t, d, peers)

	ctx, cancel := context.WithCancel(context.Background())
	runnerDone := make(chan struct{})
	drainStarted := make(chan struct{})
	releaseDrain := make(chan struct{})
	go func() {
		<-ctx.Done()
		close(drainStarted)
		<-releaseDrain
		close(runnerDone)
	}()
	d.mu.Lock()
	d.peers[id] = &peerRunner{cancel: cancel, done: runnerDone, st: PeerStatus{ID: id}}
	d.mu.Unlock()
	defer cancel()
	defer func() {
		select {
		case <-releaseDrain:
		default:
			close(releaseDrain)
		}
	}()

	injected := errors.New("injected durable membership failure")
	calls := 0
	d.peerMembershipHook = func(ids []string) error {
		calls++
		if calls == 2 {
			return injected
		}
		return d.folder.SetPeers(ids)
	}
	result := make(chan error, 1)
	go func() { result <- d.Unpair(id) }()
	select {
	case <-drainStarted:
	case <-time.After(time.Second):
		t.Fatal("removed runner was not cancelled")
	}
	if d.isPeer(id) {
		t.Fatal("removed peer remained authorized while runner drained")
	}
	if got, err := config.Load(d.Home); err != nil || len(got.Peers) != 1 || got.Peers[0].ID != keepID {
		t.Fatalf("saved config during drain = %#v, err=%v", got, err)
	}
	d.mu.Lock()
	_, runnerStillPresent := d.peers[id]
	d.mu.Unlock()
	if runnerStillPresent {
		t.Fatal("removed runner remained in peer map while draining")
	}
	select {
	case err := <-result:
		t.Fatalf("Unpair returned before runner drained: %v", err)
	case <-time.After(time.Second):
	}
	close(releaseDrain)
	if err := <-result; !errors.Is(err, injected) {
		t.Fatalf("Unpair error = %v, want injected membership failure", err)
	}
	if d.isPeer(id) {
		t.Fatal("peer was reauthorized after persisted removal")
	}

	// An unrelated missing ID must not repair this removal or sync kept peers.
	d.mu.Lock()
	delete(d.peers, keepID)
	d.mu.Unlock()
	unrelatedID := membershipTestID(5)
	if err := d.Unpair(unrelatedID); err == nil {
		t.Fatal("Unpair of an unrelated absent ID succeeded")
	}
	d.mu.Lock()
	_, keepRunnerStarted := d.peers[keepID]
	d.mu.Unlock()
	if keepRunnerStarted {
		t.Fatal("no-op Unpair started a runner for a kept peer")
	}
	_, _, members := d.folder.PeerACKState()
	if !contains(members, id) {
		t.Fatalf("unrelated Unpair changed stale membership: %v", members)
	}

	// An unrelated on-disk addition must not become live during the absent-ID retry.
	extraID := membershipTestID(12)
	onDisk, err := config.Load(d.Home)
	requireNoError(t, err)
	onDisk.Peers = append(onDisk.Peers, config.Peer{ID: extraID, Name: "external addition"})
	requireNoError(t, onDisk.Save(d.Home))

	// Repeated Unpair repairs the stale durable superset without restoring access.
	d.peerMembershipHook = nil
	if err := d.Unpair(id); err != nil {
		t.Fatalf("retry Unpair: %v", err)
	}
	if d.isPeer(id) || d.isPeer(extraID) || !d.isPeer(keepID) {
		t.Fatalf("authorization after retry: removed=%v added=%v kept=%v",
			d.isPeer(id), d.isPeer(extraID), d.isPeer(keepID))
	}
	_, _, members = d.folder.PeerACKState()
	if !reflect.DeepEqual(members, peerIDSet([]string{keepID, extraID})) {
		t.Fatalf("durable membership after retry = %v", members)
	}
}

func TestReloadSerializesPeerMembershipChanges(t *testing.T) {
	d := folderDaemon(t)
	reloaded := make(chan struct{})
	releaseReload := make(chan struct{})
	released := false
	defer func() {
		if !released {
			close(releaseReload)
		}
	}()
	d.reloadLoadedHook = func() {
		close(reloaded)
		<-releaseReload
	}
	attempted := make(chan struct{})
	d.peerMembershipAttemptHook = func() { close(attempted) }

	reloadResult := make(chan error, 1)
	go func() { reloadResult <- d.Reload() }()
	select {
	case <-reloaded:
	case <-time.After(time.Second):
		t.Fatal("Reload did not reach its deterministic barrier")
	}
	id := membershipTestID(4)
	pairResult := make(chan error, 1)
	go func() { pairResult <- d.Pair(id, "concurrent", "peer.example:22100") }()
	select {
	case <-attempted:
	case <-time.After(time.Second):
		t.Fatal("Pair did not reach its lifecycle boundary")
	}
	select {
	case err := <-pairResult:
		t.Fatalf("Pair crossed Reload's lifecycle transaction: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(releaseReload)
	released = true
	if err := <-reloadResult; err != nil {
		t.Fatalf("Reload: %v", err)
	}
	if err := <-pairResult; err != nil {
		t.Fatalf("Pair: %v", err)
	}
	d.reloadLoadedHook = nil
	d.peerMembershipAttemptHook = nil

	want := []config.Peer{{ID: id, Name: "concurrent", Addrs: []string{"peer.example:22100"}}}
	assertPeerConfig(t, d, want)
	if !d.isPeer(id) {
		t.Fatal("saved peer is not authorized after serialized Pair and Reload")
	}
	_, _, members := d.folder.PeerACKState()
	if !reflect.DeepEqual(members, []string{id}) {
		t.Fatalf("durable membership = %v, want %v", members, []string{id})
	}
}

func TestPairAndUnpairPreserveLiveRootUntilReload(t *testing.T) {
	d := folderDaemon(t)
	oldRoot := d.Config().Folder
	newRoot := t.TempDir()
	external := d.Config()
	external.Folder = newRoot
	external.Paused = true
	external.Relay = "relay://external.example:443"
	requireNoError(t, external.Save(d.Home))

	id := membershipTestID(7)
	if err := d.Pair(id, "paired", "peer.example:22100"); err != nil {
		t.Fatalf("Pair: %v", err)
	}
	live := d.Config()
	if live.Folder != oldRoot || live.Paused || live.Relay != "" || d.folder.Root != oldRoot {
		t.Fatalf("Pair adopted unrelated external settings: live=%+v root=%q", live, d.folder.Root)
	}
	if err := d.Unpair(id); err != nil {
		t.Fatalf("Unpair: %v", err)
	}
	live = d.Config()
	if live.Folder != oldRoot || live.Paused || live.Relay != "" || d.folder.Root != oldRoot {
		t.Fatalf("Unpair adopted unrelated external settings: live=%+v root=%q", live, d.folder.Root)
	}
	onDisk, err := config.Load(d.Home)
	if err != nil {
		t.Fatal(err)
	}
	if onDisk.Folder != newRoot || !onDisk.Paused || onDisk.Relay != external.Relay || len(onDisk.Peers) != 0 {
		t.Fatalf("Pair/Unpair did not preserve external disk edits: %+v", onDisk)
	}
	if err := d.Reload(); err != nil {
		t.Fatalf("Reload: %v", err)
	}
	if live = d.Config(); live.Folder != newRoot || d.folder.Root != newRoot || d.folder.Blocked() == nil {
		t.Fatalf("Reload bypassed root-change guard: live=%+v root=%q blocked=%v", live, d.folder.Root, d.folder.Blocked())
	}
}

func TestReloadMixedMembershipFailureRevokesAndRetriesSafely(t *testing.T) {
	d := folderDaemon(t)
	removedID := membershipTestID(8)
	keptID := membershipTestID(9)
	addedID := membershipTestID(10)
	installMembershipConfig(t, d, []config.Peer{{ID: removedID, Name: "remove"}, {ID: keptID, Name: "keep"}})
	onDisk := d.Config()
	onDisk.Peers = []config.Peer{{ID: addedID, Name: "add"}, {ID: keptID, Name: "keep"}}
	requireNoError(t, onDisk.Save(d.Home))

	ctx, cancel := context.WithCancel(context.Background())
	runnerDone := make(chan struct{})
	drainStarted := make(chan struct{})
	releaseDrain := make(chan struct{})
	go func() {
		<-ctx.Done()
		close(drainStarted)
		<-releaseDrain
		close(runnerDone)
	}()
	d.mu.Lock()
	d.peers[removedID] = &peerRunner{cancel: cancel, done: runnerDone, st: PeerStatus{ID: removedID}}
	d.mu.Unlock()
	defer cancel()
	defer func() {
		select {
		case <-releaseDrain:
		default:
			close(releaseDrain)
		}
	}()

	injected := errors.New("injected membership append failure")
	calls := 0
	d.peerMembershipHook = func([]string) error {
		calls++
		if calls <= 2 {
			return injected
		}
		return nil
	}
	result := make(chan error, 1)
	go func() { result <- d.Reload() }()
	select {
	case <-drainStarted:
	case <-time.After(time.Second):
		t.Fatal("Reload did not drain the removed runner before exact reconciliation")
	}
	if d.isPeer(removedID) || d.isPeer(addedID) || !d.isPeer(keptID) {
		t.Fatalf("authorization during failed mixed Reload: removed=%v added=%v kept=%v",
			d.isPeer(removedID), d.isPeer(addedID), d.isPeer(keptID))
	}
	_, _, members := d.folder.PeerACKState()
	if !reflect.DeepEqual(members, []string{removedID, keptID}) {
		t.Fatalf("membership after failed superset = %v", members)
	}
	select {
	case err := <-result:
		t.Fatalf("Reload returned before draining the removed runner: %v", err)
	case <-time.After(time.Second):
	}
	close(releaseDrain)
	if err := <-result; !errors.Is(err, injected) {
		t.Fatalf("Reload error = %v, want injected membership failure", err)
	}
	d.peerMembershipHook = nil
	if err := d.Reload(); err != nil {
		t.Fatalf("Retry Reload: %v", err)
	}
	if d.isPeer(removedID) || !d.isPeer(addedID) || !d.isPeer(keptID) {
		t.Fatalf("authorization after durable retry: removed=%v added=%v kept=%v",
			d.isPeer(removedID), d.isPeer(addedID), d.isPeer(keptID))
	}
	_, _, members = d.folder.PeerACKState()
	if !reflect.DeepEqual(members, peerIDSet([]string{addedID, keptID})) {
		t.Fatalf("durable membership after retry = %v", members)
	}
}

func TestProtectedUnpairRollbackAndSameSetPendingRemovalRestart(t *testing.T) {
	d, _ := newMassControlFixture(t)
	id := membershipTestID(11)
	installMembershipConfig(t, d, []config.Peer{{ID: id, Name: "protected peer"}})
	live := d.Config()
	live.Paused = true
	requireNoError(t, live.Save(d.Home))
	d.mu.Lock()
	d.cfg.Paused = true
	d.mu.Unlock()
	d.ctx = context.Background()
	createInterruptedPeerDecision(t, d, id)

	if err := d.folder.BeginPeerRemoval(id); err != nil {
		t.Fatalf("publish interrupted removal barrier: %v", err)
	}
	_, epochBefore, membersBefore := d.folder.PeerACKState()
	if !reflect.DeepEqual(membersBefore, []string{id}) {
		t.Fatalf("pre-restart durable membership = %v", membersBefore)
	}
	oldFolder := d.folder
	requireNoError(t, oldFolder.Close())
	reopened, err := folder.Open(live.Folder, filepath.Join(d.Home, "index.json"), d.ID.Short(), d.Log)
	requireNoError(t, err)
	d.folder = reopened
	t.Cleanup(func() { _ = reopened.Close() })
	requireNoError(t, reopened.EnableMassProtection())
	requireNoError(t, reopened.ReconcilePeerMembership([]string{id}))
	_, epochAfter, membersAfter := reopened.PeerACKState()
	if epochAfter != epochBefore || !reflect.DeepEqual(membersAfter, []string{id}) ||
		reopened.PeerRemovalPending(id) {
		t.Fatalf("same-set restart changed removal authority: epoch %d→%d members=%v pending=%v",
			epochBefore, epochAfter, membersAfter, reopened.PeerRemovalPending(id))
	}
	status := reopened.MassChangeStatus()
	if status == nil || status.State != "interrupted_apply" || status.Token != "" {
		t.Fatalf("pending-removal restart lost interrupted evidence: %+v", status)
	}

	tmp := config.Path(d.Home) + ".tmp"
	requireNoError(t, os.Mkdir(tmp, 0o700))
	if err := d.Unpair(id); err == nil {
		t.Fatal("Unpair succeeded with blocked config save")
	}
	requireNoError(t, os.RemoveAll(tmp))
	if !d.isPeer(id) {
		t.Fatal("failed protected Unpair revoked the pre-change authorized peer")
	}
	disk, err := config.Load(d.Home)
	requireNoError(t, err)
	if len(disk.Peers) != 1 || disk.Peers[0].ID != id {
		t.Fatalf("failed protected Unpair changed config: %#v", disk.Peers)
	}
	_, _, membersAfter = reopened.PeerACKState()
	if !reflect.DeepEqual(membersAfter, []string{id}) || reopened.PeerRemovalPending(id) ||
		!reopened.MassProtectionHealthy() {
		t.Fatalf("failed protected Unpair did not restore exact protected state: members=%v pending=%v healthy=%v",
			membersAfter, reopened.PeerRemovalPending(id), reopened.MassProtectionHealthy())
	}
	status = reopened.MassChangeStatus()
	if status == nil || status.State != "interrupted_apply" || status.Token != "" {
		t.Fatalf("failed protected Unpair changed interrupted evidence: %+v", status)
	}
}

func TestUnpairPersistsRevocationWhenMassDocumentExceedsByteLimit(t *testing.T) {
	d, _ := newMassControlFixture(t)
	id := membershipTestID(9)
	installMembershipConfig(t, d, []config.Peer{{ID: id, Name: "oversized evidence"}})
	root := d.Config().Folder
	for i := range 5 {
		name := filepath.Join(root, fmt.Sprintf("item-%d", i))
		if err := os.WriteFile(name, []byte(fmt.Sprintf("body-%d", i)), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.folder.Scan(); err != nil {
		t.Fatal(err)
	}
	baseline, _ := d.folder.Snapshot()
	candidate := make([]folder.FileInfo, len(baseline))
	for i := range baseline {
		candidate[i] = baseline[i]
		candidate[i].Version = baseline[i].Version.Copy()
	}
	for i := range 2 {
		candidate[i].Deleted = true
		candidate[i].Version["remote"]++
	}
	admission, _, err := d.folder.AssessInboundSnapshot(
		id, "oversized evidence", identity.ShortID(id), "00000000000000000000000000000000",
		1, true, true, false, candidate,
	)
	if err != nil || admission.State != folder.MassChangeDecisionRequired {
		t.Fatalf("create protected decision: %+v, %v", admission, err)
	}

	path := filepath.Join(d.Home, "mass-change.json")
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(before) >= 1<<20 {
		t.Fatalf("fixture document unexpectedly large: %d bytes", len(before))
	}
	oversized := append(append([]byte(nil), before...), make([]byte, (1<<20)+1-len(before))...)
	if err := os.WriteFile(path, oversized, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := d.Unpair(id); !errors.Is(err, folder.ErrMassDocumentCapacity) {
		t.Fatalf("Unpair with oversized sidecar = %v, want capacity failure after revocation", err)
	}
	if d.isPeer(id) {
		t.Fatal("oversized sidecar kept the removed peer authorized")
	}
	cfg, err := config.Load(d.Home)
	if err != nil {
		t.Fatalf("load config after capacity failure: %v", err)
	}
	if len(cfg.Peers) != 0 {
		t.Fatalf("persisted peers after capacity failure = %#v", cfg.Peers)
	}
	if _, _, members := d.folder.PeerACKState(); len(members) != 0 {
		t.Fatalf("durable membership after capacity failure = %v", members)
	}
	if d.folder.MassProtectionHealthy() {
		t.Fatal("oversized sidecar did not keep synchronization fail-closed")
	}
	after, err := os.ReadFile(path)
	if err != nil || string(after) != string(oversized) {
		t.Fatalf("capacity failure rewrote durable evidence: %v", err)
	}
}
