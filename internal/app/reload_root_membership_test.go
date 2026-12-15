package app

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"

	"sharedir/internal/config"
	"sharedir/internal/folder"
)

// newReloadTestDaemon opens a live folder without a latch and stops its
// watcher before the folder is closed.
func newReloadTestDaemon(t *testing.T, home, root string, peers []config.Peer) *Daemon {
	t.Helper()
	d := newRootRecoveryDaemon(t, home, root, peers)
	d.ctx = context.Background()
	t.Cleanup(func() {
		d.lifecycle.Lock()
		d.stopFolder()
		d.lifecycle.Unlock()
	})
	return d
}

// A latch raised while the folder is being stopped, and a refusal that merely
// happens to leave a latch behind, are not proof that the configured path was
// adopted: only nil or SetConfiguredRoot's own live root_changed block is.
func TestReloadRootSwitchAcceptanceRequiresProof(t *testing.T) {
	oldLatch := &folder.RootError{Code: "root_unavailable", Message: "root vanished", Token: "t1"}
	acceptedSwap := &folder.RootError{Code: "root_changed", Message: "configured path changed", Token: "t3"}
	pendingIntent := fmt.Errorf("%w: recover the pending intent on %q before changing the configured root", folder.ErrPendingRootRecovery, "/old-root")
	cases := []struct {
		name   string
		err    error
		before *folder.RootError
		after  *folder.RootError
		want   bool
	}{
		{"unchanged path", nil, nil, nil, true},
		{"accepted switch latches the new root", acceptedSwap, nil, acceptedSwap, true},
		{"accepted switch replaces a latch closed during the drain", acceptedSwap, oldLatch, acceptedSwap, true},
		{"fresh runner latch with a wrapped refusal", pendingIntent, nil, acceptedSwap, false},
		{"fresh runner latch joined with the refusal", errors.Join(folder.ErrPendingRootRecovery, acceptedSwap), nil, acceptedSwap, false},
		{"preexisting block returned by a refusal", oldLatch, oldLatch, oldLatch, false},
		{"latch already closed before the call", acceptedSwap, acceptedSwap, acceptedSwap, false},
		{"unrelated typed error with a fresh latch", &folder.RootError{Code: "commit_failed", Message: "fsync", Token: "t2"}, nil, &folder.RootError{Code: "commit_failed", Message: "fsync", Token: "t2"}, false},
		{"typed latch that is no longer current", acceptedSwap, nil, oldLatch, false},
		{"persistence failure with a fresh latch", errors.New("injected latch save failure"), nil, acceptedSwap, false},
	}
	for _, tc := range cases {
		if got := rootSwitchAccepted(tc.err, tc.before, tc.after); got != tc.want {
			t.Fatalf("%s: accepted=%v, want %v (err=%v)", tc.name, got, tc.want, tc.err)
		}
	}
}

// pendingRootSwitchDaemon leaves a real committed G5 intent behind: the group
// is applied, its cleanup failed, so SetConfiguredRoot must refuse a new root.
func pendingRootSwitchDaemon(t *testing.T, home, root string, peers []config.Peer) *Daemon {
	t.Helper()
	d := newReloadTestDaemon(t, home, root, peers)
	writeTestFile(t, filepath.Join(root, "item"), []byte("old"), 0o600)
	mustScan(t, d.folder)
	// Durable membership and the mass gate are installed before the fault: both
	// control writes resolve a pending intent, which must survive into the test.
	if err := d.folder.SetPeers(peerIDs(peers)); err != nil {
		t.Fatalf("install durable membership: %v", err)
	}
	var failG5 atomic.Bool
	failG5.Store(true)
	d.folder.SetPersistenceProbe(folder.PersistenceProbe{Fault: func(kind, phase string, _, _ uint64) error {
		if kind == "fsync" && phase == "G5" && failG5.CompareAndSwap(true, false) {
			return errors.New("injected G5 cleanup failure")
		}
		return nil
	}})
	applyControlHistoryReplacement(t, d.folder, "item", "old", "new")
	d.folder.SetPersistenceProbe(folder.PersistenceProbe{})
	if failG5.Load() {
		t.Fatal("G5 cleanup fault was not reached")
	}
	if _, err := os.Lstat(filepath.Join(home, "intent.json")); err != nil {
		t.Fatalf("pending G5 intent missing: %v", err)
	}
	if blocked := d.folder.Blocked(); blocked != nil {
		t.Fatalf("unexpected root latch before reload: %+v", blocked)
	}
	if err := d.folder.EnableMassProtection(); err != nil {
		t.Fatalf("enable mass protection: %v", err)
	}
	return d
}

func saveReloadTarget(t *testing.T, d *Daemon, root string, peers []config.Peer, relay string) {
	t.Helper()
	cfg := d.Config()
	cfg.Folder = root
	cfg.Peers = peers
	cfg.Relay = relay
	requireNoError(t, cfg.Save(d.Home))
}

func requireReloadTargetOnDisk(t *testing.T, d *Daemon, root string, peers []config.Peer, relay string) {
	t.Helper()
	disk, err := config.Load(d.Home)
	requireNoError(t, err)
	if disk.Folder != root || disk.Relay != relay || !reflect.DeepEqual(disk.Peers, peers) {
		t.Fatalf("saved config = folder %q relay %q peers %#v, want %q %q %#v",
			disk.Folder, disk.Relay, disk.Peers, root, relay, peers)
	}
}

// A rejected path switch must stay inside the previous sharing context: the
// added peer never starts against the old root, the excluded peer loses its
// access, and the relay is untouched while the saved config waits for a retry.
func TestReloadRejectedSwitchKeepsPreviousSharingContext(t *testing.T) {
	home := t.TempDir()
	root := filepath.Join(home, "root")
	nextRoot := filepath.Join(home, "next-root")
	mustMkdirAll(t, nextRoot, 0o700)
	removedID, keptID, addedID := membershipTestID(31), membershipTestID(32), membershipTestID(33)
	previous := []config.Peer{
		{ID: removedID, Name: "remove"},
		{ID: keptID, Name: "keep", Addrs: []string{"old.example:22100"}},
	}
	d := pendingRootSwitchDaemon(t, home, root, previous)

	runnerCtx, runnerCancel := context.WithCancel(context.Background())
	runnerDone := make(chan struct{})
	go func() { <-runnerCtx.Done(); close(runnerDone) }()
	d.mu.Lock()
	d.peers[removedID] = &peerRunner{cancel: runnerCancel, done: runnerDone, st: PeerStatus{ID: removedID}}
	d.mu.Unlock()

	target := []config.Peer{
		{ID: addedID, Name: "add", Addrs: []string{"new.example:22100"}},
		{ID: keptID, Name: "keep", Addrs: []string{"new.example:22101"}},
	}
	saveReloadTarget(t, d, nextRoot, target, "relay://external.example:443")

	if err := d.Reload(); !errors.Is(err, folder.ErrPendingRootRecovery) {
		t.Fatalf("Reload error = %v, want the pending intent refusal", err)
	}
	live := d.Config()
	if live.Folder != root || live.Relay != "" {
		t.Fatalf("rejected switch adopted folder=%q relay=%q", live.Folder, live.Relay)
	}
	wantLive := []config.Peer{{ID: keptID, Name: "keep", Addrs: []string{"old.example:22100"}}}
	if !reflect.DeepEqual(live.Peers, wantLive) {
		t.Fatalf("live peers after the rejected switch = %#v, want %#v", live.Peers, wantLive)
	}
	if d.folder.Root != root {
		t.Fatalf("folder root after the rejected switch = %q, want %q", d.folder.Root, root)
	}
	if d.isPeer(addedID) || d.isPeer(removedID) || !d.isPeer(keptID) {
		t.Fatalf("authorization after the rejected switch: added=%v removed=%v kept=%v",
			d.isPeer(addedID), d.isPeer(removedID), d.isPeer(keptID))
	}
	d.mu.Lock()
	_, addedStarted := d.peers[addedID]
	_, removedRunning := d.peers[removedID]
	d.mu.Unlock()
	if addedStarted {
		t.Fatal("added peer started against the previous root")
	}
	if removedRunning {
		t.Fatal("excluded runner survived the rejected switch")
	}
	select {
	case <-runnerDone:
	default:
		t.Fatal("excluded runner was not drained")
	}
	if _, _, members := d.folder.PeerACKState(); !reflect.DeepEqual(members, []string{keptID}) {
		t.Fatalf("durable membership after the rejected switch = %v, want [%s]", members, keptID)
	}
	requireReloadTargetOnDisk(t, d, nextRoot, target, "relay://external.example:443")
}

// A preexisting latch plus an unrelated failure is not an accepted switch: the
// live folder stays on its root and the failure is reported, not swallowed.
func TestReloadRejectedSwitchUnderExistingLatchReportsFailure(t *testing.T) {
	home := t.TempDir()
	root := filepath.Join(home, "root")
	nextRoot := filepath.Join(home, "next-root")
	mustMkdirAll(t, nextRoot, 0o700)
	removedID, keptID, addedID := membershipTestID(34), membershipTestID(35), membershipTestID(36)
	previous := []config.Peer{
		{ID: removedID, Name: "remove"},
		{ID: keptID, Name: "keep", Addrs: []string{"old.example:22100"}},
	}
	d := newReloadTestDaemon(t, home, root, previous)
	writeTestFile(t, filepath.Join(root, "item"), []byte("old"), 0o600)
	mustScan(t, d.folder)
	installMembershipConfig(t, d, previous)

	requireNoError(t, os.Remove(filepath.Join(root, "item")))
	if err := d.folder.Scan(); err == nil {
		t.Fatal("expected the missing indexed file to latch the root")
	}
	latch := d.folder.Blocked()
	if latch == nil {
		t.Fatal("root was not latched")
	}
	// An unrelated failure: the mass sidecar is unreadable, so the switch
	// cannot be prepared even though the latch is not the reason.
	writeTestFile(t, filepath.Join(home, "mass-change.json"), []byte("{"), 0o600)

	target := []config.Peer{
		{ID: addedID, Name: "add", Addrs: []string{"new.example:22100"}},
		{ID: keptID, Name: "keep", Addrs: []string{"new.example:22101"}},
	}
	saveReloadTarget(t, d, nextRoot, target, "relay://external.example:443")

	err := d.Reload()
	if err == nil {
		t.Fatal("rejected switch was reported as success")
	}
	if errors.Is(err, folder.ErrPendingRootRecovery) {
		t.Fatalf("unexpected pending-intent refusal: %v", err)
	}
	live := d.Config()
	if live.Folder != root || live.Relay != "" {
		t.Fatalf("rejected switch adopted folder=%q relay=%q", live.Folder, live.Relay)
	}
	wantLive := []config.Peer{{ID: keptID, Name: "keep", Addrs: []string{"old.example:22100"}}}
	if !reflect.DeepEqual(live.Peers, wantLive) {
		t.Fatalf("live peers after the rejected switch = %#v, want %#v", live.Peers, wantLive)
	}
	if d.folder.Root != root {
		t.Fatalf("folder root after the rejected switch = %q, want %q", d.folder.Root, root)
	}
	if blocked := d.folder.Blocked(); blocked == nil || blocked.Token != latch.Token {
		t.Fatalf("rejected switch changed the latch: %+v, want token %s", blocked, latch.Token)
	}
	if d.isPeer(addedID) || d.isPeer(removedID) {
		t.Fatalf("rejected switch authorized peers: added=%v removed=%v", d.isPeer(addedID), d.isPeer(removedID))
	}
	requireReloadTargetOnDisk(t, d, nextRoot, target, "relay://external.example:443")
}

// After the folder resolves its own committed G5 intent, the same saved config
// adopts the new root through the normal confirmation and admits the additions.
func TestReloadRejectedSwitchRetryAdoptsNewRoot(t *testing.T) {
	home := t.TempDir()
	root := filepath.Join(home, "root")
	nextRoot := filepath.Join(home, "next-root")
	mustMkdirAll(t, nextRoot, 0o700)
	removedID, keptID, addedID := membershipTestID(37), membershipTestID(38), membershipTestID(39)
	previous := []config.Peer{
		{ID: removedID, Name: "remove"},
		{ID: keptID, Name: "keep", Addrs: []string{"old.example:22100"}},
	}
	d := pendingRootSwitchDaemon(t, home, root, previous)
	target := []config.Peer{
		{ID: addedID, Name: "add", Addrs: []string{"new.example:22100"}},
		{ID: keptID, Name: "keep", Addrs: []string{"new.example:22101"}},
	}
	saveReloadTarget(t, d, nextRoot, target, "relay://external.example:443")

	if err := d.Reload(); !errors.Is(err, folder.ErrPendingRootRecovery) {
		t.Fatalf("Reload error = %v, want the pending intent refusal", err)
	}
	if _, err := os.Lstat(filepath.Join(home, "intent.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("committed G5 intent after the rejected switch: %v", err)
	}

	requireNoError(t, d.Reload())
	live := d.Config()
	if live.Folder != nextRoot || d.folder.Root != nextRoot {
		t.Fatalf("retry adopted folder=%q root=%q, want %q", live.Folder, d.folder.Root, nextRoot)
	}
	if live.Relay != "relay://external.example:443" {
		t.Fatalf("retry left relay=%q", live.Relay)
	}
	if d.isPeer(removedID) || !d.isPeer(keptID) || !d.isPeer(addedID) {
		t.Fatalf("retry authorization: removed=%v kept=%v added=%v",
			d.isPeer(removedID), d.isPeer(keptID), d.isPeer(addedID))
	}
	latch := d.folder.Blocked()
	if latch == nil {
		t.Fatal("accepted switch did not latch the new root")
	}
	requireNoError(t, d.ConfirmFolder(latch.Token, "reset"))
	if blocked := d.folder.Blocked(); blocked != nil {
		t.Fatalf("confirmation left the root latched: %+v", blocked)
	}
	if d.isPeer(removedID) || !d.isPeer(keptID) || !d.isPeer(addedID) {
		t.Fatalf("authorization after confirmation: removed=%v kept=%v added=%v",
			d.isPeer(removedID), d.isPeer(keptID), d.isPeer(addedID))
	}
	if _, _, members := d.folder.PeerACKState(); !reflect.DeepEqual(members, peerIDSet([]string{addedID, keptID})) {
		t.Fatalf("durable membership after confirmation = %v", members)
	}
}

// A textually different but Abs-equal folder is not a path switch: the saved
// peer changes apply to the unchanged sharing context.
func TestReloadRedundantSamePathAppliesPeerChanges(t *testing.T) {
	home := t.TempDir()
	root := filepath.Join(home, "root")
	removedID, keptID, addedID := membershipTestID(40), membershipTestID(41), membershipTestID(42)
	previous := []config.Peer{
		{ID: removedID, Name: "remove"},
		{ID: keptID, Name: "keep", Addrs: []string{"old.example:22100"}},
	}
	d := newReloadTestDaemon(t, home, root, previous)
	writeTestFile(t, filepath.Join(root, "item"), []byte("old"), 0o600)
	mustScan(t, d.folder)
	installMembershipConfig(t, d, previous)

	target := []config.Peer{
		{ID: addedID, Name: "add", Addrs: []string{"new.example:22100"}},
		{ID: keptID, Name: "keep", Addrs: []string{"new.example:22101"}},
	}
	unclean := root + string(os.PathSeparator) + "."
	if abs, err := filepath.Abs(unclean); err != nil || abs != root {
		t.Fatalf("same-path fixture is not Abs-equal: %q", abs)
	}
	saveReloadTarget(t, d, unclean, target, "relay://external.example:443")
	requireNoError(t, d.Reload())

	live := d.Config()
	if live.Folder != unclean || d.folder.Root != root {
		t.Fatalf("same-path reload folder=%q root=%q", live.Folder, d.folder.Root)
	}
	if blocked := d.folder.Blocked(); blocked != nil {
		t.Fatalf("same-path reload raised a latch: %+v", blocked)
	}
	if live.Relay != "relay://external.example:443" || !reflect.DeepEqual(live.Peers, target) {
		t.Fatalf("same-path reload live relay=%q peers=%#v", live.Relay, live.Peers)
	}
	if d.isPeer(removedID) || !d.isPeer(addedID) || !d.isPeer(keptID) {
		t.Fatalf("same-path reload authorization: removed=%v added=%v kept=%v",
			d.isPeer(removedID), d.isPeer(addedID), d.isPeer(keptID))
	}
	if _, _, members := d.folder.PeerACKState(); !reflect.DeepEqual(members, peerIDSet([]string{addedID, keptID})) {
		t.Fatalf("same-path durable membership = %v", members)
	}
}
