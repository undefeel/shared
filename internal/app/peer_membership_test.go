package app

import (
	"context"
	"encoding/base32"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	"sharedir/internal/config"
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

	// Repeated Unpair repairs the stale durable superset without restoring access.
	d.peerMembershipHook = nil
	if err := d.Unpair(id); err != nil {
		t.Fatalf("retry Unpair: %v", err)
	}
	if d.isPeer(id) {
		t.Fatal("retry reauthorized removed peer")
	}
	_, _, members = d.folder.PeerACKState()
	if len(members) != 1 || members[0] != keepID {
		t.Fatalf("durable membership after retry = %v", members)
	}
	if d.isPeer(id) || !d.isPeer(keepID) {
		t.Fatalf("authorization after retry: removed=%v kept=%v", d.isPeer(id), d.isPeer(keepID))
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
