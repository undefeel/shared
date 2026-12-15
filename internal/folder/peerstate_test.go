package folder

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestPeerStateExactDurableAndIncarnation(t *testing.T) {
	dir := t.TempDir()
	root, state := filepath.Join(dir, "root"), filepath.Join(dir, "index")
	f, err := Open(root, state, "me", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	fi := FileInfo{Name: "gone", Deleted: true, Version: Vector{"me": 2, "other": 4}}
	f.mu.Lock()
	f.files[fi.Name] = &fi
	f.mu.Unlock()
	if err := f.save(); err != nil {
		t.Fatal(err)
	}
	if err := f.SetPeers([]string{"peer"}); err != nil {
		t.Fatal(err)
	}
	epoch, membership, _ := f.PeerACKState()
	if err := f.Acknowledge("peer", epoch, "remote", membership, []FileInfo{fi}, ""); err == nil {
		t.Fatal("unobserved baseline accepted")
	}
	token, _, err := f.BeginPeerBaseline("peer", "remote", epoch, membership, f.store.state.Generation)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Acknowledge("peer", epoch, "remote", membership, []FileInfo{fi}, "bad"); err == nil {
		t.Fatal("bad challenge accepted")
	}
	if err := f.Acknowledge("stranger", epoch, "remote", membership, nil, token); err == nil {
		t.Fatal("unknown peer accepted")
	}
	if err := f.Acknowledge("peer", epoch, "other-epoch", membership, nil, token); err == nil {
		t.Fatal("wrong remote epoch accepted")
	}
	wrongName := fi
	wrongName.Name = "neighbor"
	if err := f.Acknowledge("peer", epoch, "remote", membership, []FileInfo{wrongName}, token); err == nil {
		t.Fatal("neighbor name accepted")
	}
	near := fi
	near.Version = Vector{"me": 2, "other": 3}
	if err := f.Acknowledge("peer", epoch, "remote", membership, []FileInfo{near}, token); err == nil {
		t.Fatal("neighbor vector accepted")
	}
	if err := f.Acknowledge("peer", epoch, "remote", membership, []FileInfo{fi}, token); err != nil {
		t.Fatal(err)
	}
	generation := f.store.state.Generation
	if err := f.Acknowledge("peer", epoch, "remote", membership, []FileInfo{fi}, token); err != nil || f.store.state.Generation != generation {
		t.Fatalf("duplicate: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	f, err = Open(root, state, "me", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(f.store.state.Control.ACK) != 1 || !f.store.state.Control.Members[0].Baseline {
		t.Fatal("ack not replayed")
	}
	if err := f.SetPeers(nil); err != nil {
		t.Fatal(err)
	}
	if err := f.SetPeers([]string{"peer"}); err != nil {
		t.Fatal(err)
	}
	_, next, _ := f.PeerACKState()
	if next == membership || len(f.store.state.Control.ACK) != 0 {
		t.Fatal("incarnation reused")
	}
	if err := f.Acknowledge("peer", epoch, "remote", membership, nil, token); err == nil {
		t.Fatal("stale epoch accepted")
	}
}

func TestPeerStateAppendFailure(t *testing.T) {
	f := rootScanFixture(t)
	original := f.store.write
	f.store.write = func([]byte) (int, error) { return 0, io.ErrClosedPipe }
	before := f.store.state.Control.PeerSetEpoch
	if err := f.SetPeers([]string{"peer"}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("got %v", err)
	}
	if f.store.state.Control.PeerSetEpoch != before || len(f.store.state.Control.Members) != 0 {
		t.Fatal("failed append published")
	}
	f.store.write = original
}
func baselineChallengeFixture(t *testing.T) (*Folder, FileInfo) {
	t.Helper()
	dir := t.TempDir()
	f, err := Open(filepath.Join(dir, "root"), filepath.Join(dir, "index"), "me", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	fi := FileInfo{Name: "gone", Deleted: true, Version: Vector{"me": 2, "other": 4}}
	f.mu.Lock()
	f.files[fi.Name] = &fi
	f.mu.Unlock()
	if err := f.save(); err != nil {
		t.Fatal(err)
	}
	return f, fi
}

func TestEnsurePeerBaselineReusesOnlyExactPendingCheckpoint(t *testing.T) {
	f, _ := baselineChallengeFixture(t)
	if err := f.SetPeers([]string{"peer"}); err != nil {
		t.Fatal(err)
	}
	storeEpoch, membershipEpoch := f.PeerACKEpoch()
	_, checkpoint := f.DurableCursor()
	type result struct {
		token  string
		cursor uint64
		err    error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for range 2 {
		go func() {
			<-start
			token, cursor, err := f.EnsurePeerBaseline("peer", "remote", storeEpoch, membershipEpoch, checkpoint)
			results <- result{token: token, cursor: cursor, err: err}
		}()
	}
	close(start)
	first, second := <-results, <-results
	if (first.err == nil) == (second.err == nil) {
		t.Fatalf("concurrent baseline results = %+v, %+v; want one success and one stale request", first, second)
	}
	winner, stale := first, second
	if winner.err != nil {
		winner, stale = second, first
	}
	if !errors.Is(stale.err, ErrPeerState) {
		t.Fatalf("stale concurrent request error = %v, want ErrPeerState", stale.err)
	}
	if winner.token == "" || winner.cursor != checkpoint+1 {
		t.Fatalf("first challenge = %+v, want a token and post-append cursor %d", winner, checkpoint+1)
	}
	_, current := f.DurableCursor()
	if current != winner.cursor {
		t.Fatalf("durable cursor = %d, challenge cursor = %d", current, winner.cursor)
	}
	token, cursor, err := f.EnsurePeerBaseline("peer", "remote", storeEpoch, membershipEpoch, current)
	if err != nil || token != winner.token || cursor != winner.cursor {
		t.Fatalf("identical retry = (%q, %d, %v), want (%q, %d, nil)", token, cursor, err, winner.token, winner.cursor)
	}
	_, after := f.DurableCursor()
	if after != current {
		t.Fatalf("identical retry changed durable cursor: %d -> %d", current, after)
	}
}

func TestPeerBaselineFreshDataAndMembershipChangesInvalidateChallenge(t *testing.T) {
	f, tombstone := baselineChallengeFixture(t)
	if err := f.SetPeers([]string{"peer"}); err != nil {
		t.Fatal(err)
	}
	storeEpoch, membershipEpoch := f.PeerACKEpoch()
	_, checkpoint := f.DurableCursor()
	first, firstCursor, err := f.EnsurePeerBaseline("peer", "remote", storeEpoch, membershipEpoch, checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	reused, reusedCursor, err := f.EnsurePeerBaseline("peer", "remote", storeEpoch, membershipEpoch, firstCursor)
	if err != nil || reused != first || reusedCursor != firstCursor {
		t.Fatalf("identical challenge retry = (%q, %d, %v), want (%q, %d, nil)", reused, reusedCursor, err, first, firstCursor)
	}
	fresh, freshCursor, err := f.BeginPeerBaseline("peer", "remote", storeEpoch, membershipEpoch, reusedCursor)
	if err != nil || fresh == first || freshCursor != reusedCursor+1 {
		t.Fatalf("explicit fresh challenge = (%q, %d, %v), want a new token at the next cursor", fresh, freshCursor, err)
	}
	if err := f.Acknowledge("peer", storeEpoch, "remote", membershipEpoch, nil, first); err == nil {
		t.Fatal("explicit fresh challenge accepted the prior token")
	}

	if err := os.WriteFile(filepath.Join(f.Root, "new"), []byte("new data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	_, changedCursor := f.DurableCursor()
	changed, changedPostCursor, err := f.EnsurePeerBaseline("peer", "remote", storeEpoch, membershipEpoch, changedCursor)
	if err != nil || changed == fresh || changedPostCursor != changedCursor+1 {
		t.Fatalf("changed checkpoint challenge = (%q, %d, %v), want a new challenge", changed, changedPostCursor, err)
	}
	if err := f.Acknowledge("peer", storeEpoch, "remote", membershipEpoch, nil, fresh); err == nil {
		t.Fatal("changed checkpoint accepted the old token")
	}

	if err := f.SetPeers(nil); err != nil {
		t.Fatal(err)
	}
	if err := f.SetPeers([]string{"peer"}); err != nil {
		t.Fatal(err)
	}
	newStoreEpoch, newMembershipEpoch := f.PeerACKEpoch()
	_, repairedCheckpoint := f.DurableCursor()
	repaired, repairedCursor, err := f.EnsurePeerBaseline("peer", "remote", newStoreEpoch, newMembershipEpoch, repairedCheckpoint)
	if err != nil || repaired == changed || repairedCursor != repairedCheckpoint+1 {
		t.Fatalf("re-paired challenge = (%q, %d, %v), want a new challenge", repaired, repairedCursor, err)
	}
	if err := f.Acknowledge("peer", storeEpoch, "remote", membershipEpoch, nil, changed); err == nil {
		t.Fatal("re-paired membership accepted an earlier token")
	}
	if err := f.Acknowledge("peer", newStoreEpoch, "remote", newMembershipEpoch, []FileInfo{tombstone}, repaired); err != nil {
		t.Fatalf("new incarnation baseline ACK: %v", err)
	}
}
