package app

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"sharedir/internal/config"
	"sharedir/internal/folder"
	"sharedir/internal/identity"
	"sharedir/internal/transport"
)

func serveFixtureIndex(w http.ResponseWriter, r *http.Request, source *folder.Folder) {
	files, epoch, cursor := source.DurableState()
	_, membership := source.PeerACKEpoch()
	query := r.URL.Query()
	since, _ := strconv.ParseUint(query.Get("since"), 10, 64)
	reset := query.Get("epoch") != epoch || since != cursor
	out := transport.IndexResponse{
		Protocol: transport.ProtocolVersion, StoreEpoch: epoch, Cursor: cursor,
		MembershipEpoch: membership, Reset: reset,
		Files: make([]folder.FileInfo, 0),
	}
	if name := query.Get("name"); name != "" {
		for _, fi := range files {
			if fi.Name == name {
				fi.Disk = ""
				fi.StoreDeletedAt = 0
				out.Files = append(out.Files, fi)
			}
		}
	} else if reset {
		for _, fi := range files {
			fi.Disk = ""
			fi.StoreDeletedAt = 0
			out.Files = append(out.Files, fi)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

type protectedPeerFixture struct {
	base        string
	clientID    *identity.Identity
	peerID      *identity.Identity
	destination *folder.Folder
	source      *folder.Folder
}

func newProtectedPeerFixture(t *testing.T) protectedPeerFixture {
	t.Helper()
	base := t.TempDir()
	clientID := testIdentity(t, filepath.Join(base, "client-id"))
	peerID := testIdentity(t, filepath.Join(base, "peer-id"))
	destination := testOpenFolder(t, filepath.Join(base, "destination", "root"), filepath.Join(base, "destination", "state", "index.json"), clientID.Short())
	source := testOpenFolder(t, filepath.Join(base, "source", "root"), filepath.Join(base, "source", "state", "index.json"), peerID.Short())
	for i := range 4 {
		writeTestFile(t, filepath.Join(destination.Root, fmt.Sprintf("base-%02d", i)), []byte(fmt.Sprintf("baseline-%d", i)), 0600)
	}
	mustScan(t, destination)
	requireNoError(t, destination.SetPeers([]string{peerID.ID}))
	requireNoError(t, source.SetPeers([]string{clientID.ID}))
	initial, _ := destination.Snapshot()
	copied, failed := source.ApplyRemoteResults(context.Background(), clientID.Short(), initial, func(_ context.Context, fi folder.FileInfo, w io.Writer) error {
		body, err := os.ReadFile(filepath.Join(destination.Root, fi.Name))
		if err != nil {
			return err
		}
		_, err = w.Write(body)
		return err
	}, nil, nil)
	if copied != len(initial) || failed != 0 {
		t.Fatalf("seeded source: applied=%d failed=%d records=%d", copied, failed, len(initial))
	}
	writeTestFile(t, filepath.Join(source.Root, "new-a"), []byte(strings.Repeat("a", 2048)), 0600)
	writeTestFile(t, filepath.Join(source.Root, "new-b"), []byte(strings.Repeat("b", 3072)), 0600)
	writeTestFile(t, filepath.Join(source.Root, "large"), []byte(strings.Repeat("L", 300<<10)), 0600)
	requireNoError(t, os.Remove(filepath.Join(source.Root, "base-00")))
	mustScan(t, source)
	requireNoError(t, destination.EnableMassProtection())
	return protectedPeerFixture{base: base, clientID: clientID, peerID: peerID, destination: destination, source: source}
}

func (fx protectedPeerFixture) daemon(addr string) *Daemon {
	pr := &peerRunner{lan: make(chan struct{}, 1), massWake: make(chan struct{}, 1), st: PeerStatus{ID: fx.peerID.ID, Name: "remote", State: StateSearching}}
	return &Daemon{
		Home:   fx.base,
		ID:     fx.clientID,
		cfg:    &config.Config{Folder: fx.destination.Root, Port: 0, Peers: []config.Peer{{ID: fx.peerID.ID, Name: "remote", Addrs: []string{addr}}}},
		folder: fx.destination,
		Log:    log.New(io.Discard, "", 0),
		act:    loadActivity(filepath.Join(fx.base, "activity.json")),
		peers:  map[string]*peerRunner{fx.peerID.ID: pr},
	}
}

func startProtectedRunner(d *Daemon, peerID string) (context.CancelFunc, <-chan struct{}) {
	d.mu.Lock()
	pr := d.peers[peerID]
	d.mu.Unlock()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); d.runPeer(ctx, pr) }()
	return cancel, done
}

func protectedRunnerState(d *Daemon, peerID string) string {
	d.mu.Lock()
	pr := d.peers[peerID]
	d.mu.Unlock()
	if pr == nil {
		return ""
	}
	pr.mu.Lock()
	state := pr.st.State
	pr.mu.Unlock()
	return state
}

func stopProtectedRunner(t *testing.T, cancel context.CancelFunc, done <-chan struct{}) {
	t.Helper()
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("runPeer did not stop")
	}
}

func TestRunPeerReassessesBusyPeerAfterOtherGateClearsAndWakesApproval(t *testing.T) {
	fx := newProtectedPeerFixture(t)
	otherID := testIdentity(t, filepath.Join(fx.base, "other-id"))
	requireNoError(t, fx.destination.SetPeers([]string{fx.peerID.ID, otherID.ID}))
	remoteFiles, remoteEpoch, remoteCursor := fx.source.DurableState()
	other, _, err := fx.destination.AssessInboundSnapshot(otherID.ID, "other", identity.ShortID(otherID.ID), remoteEpoch, remoteCursor, true, true, false, remoteFiles)
	if err != nil || other.State != folder.MassChangeDecisionRequired {
		t.Fatalf("peer A assessment = %+v, %v; want decision_required", other, err)
	}
	owner := fx.destination.MassChangeStatus()

	var fullIndexes, bodyRequests, ackRequests atomic.Int32
	pollSeen := make(chan struct{}, 8)
	pollRaceReady := make(chan struct{})
	releaseRacePoll := make(chan struct{}, 1)
	var holdNextPoll atomic.Bool
	api := (&transport.Server{Folder: fx.source, State: folderPeerState{fx.source}, Allowed: func(id string) bool { return id == fx.clientID.ID }}).Handler()
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/index" {
			if r.URL.Query().Get("epoch") == "" {
				fullIndexes.Add(1)
			} else {
				hold := holdNextPoll.Swap(false)
				select {
				case pollSeen <- struct{}{}:
				default:
				}
				serveFixtureIndex(w, r, fx.source)
				if hold {
					w.(http.Flusher).Flush()
					close(pollRaceReady)
					select {
					case <-releaseRacePoll:
					case <-r.Context().Done():
					}
				}
				return
			}
			serveFixtureIndex(w, r, fx.source)
			return
		}
		if r.URL.Path == "/files" || r.URL.Path == "/file" || r.URL.Path == "/delta" {
			bodyRequests.Add(1)
		}
		if r.URL.Path == "/ack" {
			ackRequests.Add(1)
		}
		api.ServeHTTP(w, r)
	})
	server := testTLSServer(t, handler, fx.peerID)
	defer server.Close()
	addr := strings.TrimPrefix(server.URL, "https://")
	d := fx.daemon(addr)
	cancel, done := startProtectedRunner(d, fx.peerID.ID)
	defer stopProtectedRunner(t, cancel, done)

	waitPeerCondition(t, func() bool {
		status := fx.destination.MassChangeStatus()
		return status != nil && status.State == "awaiting_decision" && status.PeerID == otherID.ID
	})
	select {
	case <-pollSeen:
	case <-time.After(5 * time.Second):
		t.Fatal("busy peer did not wait on the unchanged remote cursor")
	}
	if bodyRequests.Load() != 0 || ackRequests.Load() != 0 {
		t.Fatalf("busy peer fetched or ACKed before owner cleared gate: body=%d ack=%d", bodyRequests.Load(), ackRequests.Load())
	}
	holdNextPoll.Store(true)
	if _, err := fx.destination.RequestMassChangeDecision(folder.MassChangeInbound, otherID.ID, owner.Token, folder.MassChangeApprove); err != nil {
		t.Fatal(err)
	}
	unchanged, _ := fx.destination.Snapshot()
	cleared, _, err := fx.destination.AssessInboundSnapshot(otherID.ID, "other", identity.ShortID(otherID.ID), remoteEpoch, remoteCursor+1, true, true, false, unchanged)
	if err != nil || cleared.State != folder.MassChangeAllowed {
		t.Fatalf("owner gate clear assessment = %+v, %v; want allowed", cleared, err)
	}

	var pendingB *folder.MassChangeStatus
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		pendingB = fx.destination.MassChangeStatus()
		if pendingB != nil && pendingB.State == "awaiting_decision" && pendingB.PeerID == fx.peerID.ID {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if pendingB == nil || pendingB.State != "awaiting_decision" || pendingB.PeerID != fx.peerID.ID {
		t.Fatalf("peer B did not reassess after A cleared: status=%+v full=%d", pendingB, fullIndexes.Load())
	}
	if state := protectedRunnerState(d, fx.peerID.ID); state == StateSynced {
		t.Fatalf("peer reported synced before protected completion: %s", state)
	}
	select {
	case <-pollRaceReady:
	case <-time.After(5 * time.Second):
		t.Fatal("unchanged response did not race the decision wake")
	}
	beforeApprove := fullIndexes.Load()
	if _, err := fx.destination.RequestMassChangeDecision(folder.MassChangeInbound, fx.peerID.ID, pendingB.Token, folder.MassChangeApprove); err != nil {
		t.Fatal(err)
	}
	releaseRacePoll <- struct{}{}
	if !d.wakeInboundMassChange(fx.peerID.ID) {
		t.Fatal("decision wake did not route to the connected peer")
	}
	waitPeerCondition(t, func() bool {
		_, aErr := os.Stat(filepath.Join(fx.destination.Root, "new-a"))
		_, bErr := os.Stat(filepath.Join(fx.destination.Root, "new-b"))
		_, largeErr := os.Stat(filepath.Join(fx.destination.Root, "large"))
		return aErr == nil && bErr == nil && largeErr == nil && ackRequests.Load() > 0
	})
	if fullIndexes.Load() <= beforeApprove {
		t.Fatalf("unchanged peer did not revalidate after its single decision wake: full indexes %d -> %d", beforeApprove, fullIndexes.Load())
	}
}

func TestRunPeerOrdinarySnapshotGroupsConcurrentSinglesAndRejectsPreimageDrift(t *testing.T) {
	base := t.TempDir()
	clientID := testIdentity(t, filepath.Join(base, "client-id"))
	serverID := testIdentity(t, filepath.Join(base, "server-id"))
	destination := testOpenFolder(t, filepath.Join(base, "destination", "root"), filepath.Join(base, "destination", "state", "index.json"), clientID.Short())
	source := testOpenFolder(t, filepath.Join(base, "source", "root"), filepath.Join(base, "source", "state", "index.json"), serverID.Short())
	for i := range 3 {
		writeTestFile(t, filepath.Join(destination.Root, fmt.Sprintf("base-%d", i)), []byte(fmt.Sprintf("baseline-%d", i)), 0600)
	}
	mustScan(t, destination)
	requireNoError(t, destination.SetPeers([]string{serverID.ID}))
	requireNoError(t, source.SetPeers([]string{clientID.ID}))
	initial, _ := destination.Snapshot()
	copied, failed := source.ApplyRemoteResults(context.Background(), clientID.Short(), initial, func(_ context.Context, fi folder.FileInfo, w io.Writer) error {
		body, err := os.ReadFile(filepath.Join(destination.Root, fi.Name))
		if err != nil {
			return err
		}
		_, err = w.Write(body)
		return err
	}, nil, nil)
	if copied != len(initial) || failed != 0 {
		t.Fatalf("seeded source: applied=%d failed=%d records=%d", copied, failed, len(initial))
	}
	smallBodyA := bytes.Repeat([]byte("a"), 2048)
	smallBodyB := bytes.Repeat([]byte("b"), 3072)
	largeBodies := map[string][]byte{
		"large-a": bytes.Repeat([]byte("A"), 257<<10),
		"large-b": bytes.Repeat([]byte("B"), 257<<10),
		"large-c": bytes.Repeat([]byte("C"), 257<<10),
	}
	for name, body := range map[string][]byte{
		"small-a": smallBodyA, "small-b": smallBodyB,
		"large-a": largeBodies["large-a"], "large-b": largeBodies["large-b"], "large-c": largeBodies["large-c"],
	} {
		writeTestFile(t, filepath.Join(source.Root, name), body, 0600)
	}
	mustScan(t, source)
	requireNoError(t, destination.EnableMassProtection())
	destination.SetDownloadConcurrency(2)

	var fullIndexes, batchRequests, singleRequests atomic.Int32
	var largeCounts [3]atomic.Int32
	var active, maximum atomic.Int32
	twoSingles := make(chan struct{})
	var twoOnce sync.Once
	releaseSingles := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseSingles) }) }
	api := (&transport.Server{Folder: source, State: folderPeerState{source}, Allowed: func(id string) bool { return id == clientID.ID }}).Handler()
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/index":
			if r.URL.Query().Get("epoch") == "" {
				fullIndexes.Add(1)
			}
		case "/files":
			batchRequests.Add(1)
		case "/file":
			singleRequests.Add(1)
			switch r.URL.Query().Get("name") {
			case "large-a":
				largeCounts[0].Add(1)
			case "large-b":
				largeCounts[1].Add(1)
			case "large-c":
				largeCounts[2].Add(1)
			}
			n := active.Add(1)
			for old := maximum.Load(); n > old && !maximum.CompareAndSwap(old, n); old = maximum.Load() {
			}
			if n >= 2 {
				twoOnce.Do(func() { close(twoSingles) })
			}
			defer active.Add(-1)
			select {
			case <-releaseSingles:
			case <-r.Context().Done():
				return
			}
		}
		api.ServeHTTP(w, r)
	})
	server := testTLSServer(t, handler, serverID)
	defer server.Close()
	addr := strings.TrimPrefix(server.URL, "https://")
	pr := &peerRunner{lan: make(chan struct{}, 1), massWake: make(chan struct{}, 1), st: PeerStatus{ID: serverID.ID, Name: "remote", State: StateSearching}}
	d := &Daemon{
		Home:   base,
		ID:     clientID,
		cfg:    &config.Config{Folder: destination.Root, Port: 0, Peers: []config.Peer{{ID: serverID.ID, Name: "remote", Addrs: []string{addr}}}},
		folder: destination,
		Log:    log.New(io.Discard, "", 0),
		act:    loadActivity(filepath.Join(base, "activity.json")),
		peers:  map[string]*peerRunner{serverID.ID: pr},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); d.runPeer(ctx, pr) }()
	defer func() {
		cancel()
		release()
		<-done
	}()
	select {
	case <-twoSingles:
		if maximum.Load() != 2 {
			cancel()
			release()
			<-done
			t.Fatalf("maximum concurrent singles=%d, want 2", maximum.Load())
		}
	case <-time.After(5 * time.Second):
		cancel()
		release()
		<-done
		t.Fatalf("singles did not overlap: requests=%d", singleRequests.Load())
	}
	release()
	waitPeerCondition(t, func() bool {
		if protectedRunnerState(d, serverID.ID) != StateSynced {
			return false
		}
		for _, name := range []string{"small-a", "small-b", "large-a", "large-b", "large-c"} {
			if _, err := os.Stat(filepath.Join(destination.Root, name)); err != nil {
				return false
			}
		}
		return true
	})
	if fullIndexes.Load() != 1 || batchRequests.Load() != 1 || maximum.Load() != 2 {
		t.Fatalf("ordinary sync requests: resets=%d batches=%d singles=%d max-concurrent=%d", fullIndexes.Load(), batchRequests.Load(), singleRequests.Load(), maximum.Load())
	}
	for i, count := range [3]int32{largeCounts[0].Load(), largeCounts[1].Load(), largeCounts[2].Load()} {
		if count == 0 {
			t.Fatalf("large single %d was never fetched; counts=%v", i, [3]int32{largeCounts[0].Load(), largeCounts[1].Load(), largeCounts[2].Load()})
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("runPeer did not stop after ordinary completion")
	}

	var drift folder.FileInfo
	writeTestFile(t, filepath.Join(source.Root, "drift"), []byte("remote addition"), 0600)
	mustScan(t, source)
	remoteFiles, remoteEpoch, remoteCursor := source.DurableState()
	admission, evidence, err := destination.AssessInboundSnapshot(
		serverID.ID, "remote", identity.ShortID(serverID.ID), remoteEpoch, remoteCursor, true, true, false, remoteFiles,
	)
	if err != nil || admission.State != folder.MassChangeAllowed {
		t.Fatalf("drift candidate assessment = %+v, %v", admission, err)
	}
	for _, fi := range remoteFiles {
		if fi.Name == "drift" {
			drift = fi
			break
		}
	}
	if drift.Name == "" {
		t.Fatal("drift candidate missing")
	}
	writeTestFile(t, filepath.Join(destination.Root, "drift"), []byte("external local edit"), 0600)
	mustScan(t, destination)
	client := transport.NewClient(clientID, serverID.ID, 0, nil)
	defer client.Close()
	client.LocalHello = func() transport.Hello { return folderPeerState{destination}.Hello() }
	beforeBatches, beforeSingles, beforeIndexes := batchRequests.Load(), singleRequests.Load(), fullIndexes.Load()
	applied, failed, invalidated, _ := d.applyPeerDueWithEvidence(
		context.Background(), client, addr, serverID.ID, clientID.Short(), remoteEpoch, remoteCursor,
		[]folder.FileInfo{drift}, newPeerQueue(), nil, evidence,
	)
	if applied != 0 || failed != 0 || !invalidated {
		t.Fatalf("drifted preimage result = %d/%d invalidated=%v", applied, failed, invalidated)
	}
	if batchRequests.Load() != beforeBatches || singleRequests.Load() != beforeSingles || fullIndexes.Load() != beforeIndexes {
		t.Fatalf("drifted preimage caused network work: batches=%d singles=%d resets=%d", batchRequests.Load()-beforeBatches, singleRequests.Load()-beforeSingles, fullIndexes.Load()-beforeIndexes)
	}
	requireFileContents(t, filepath.Join(destination.Root, "drift"), []byte("external local edit"), "external preimage was overwritten")
}

func TestRunPeerPreIntentDriftAbandonsSnapshotWithoutACK(t *testing.T) {
	fx := newProtectedPeerFixture(t)
	var bodyRequests, ackRequests atomic.Int32
	api := (&transport.Server{
		Folder:  fx.source,
		State:   folderPeerState{fx.source},
		Allowed: func(id string) bool { return id == fx.clientID.ID },
	}).Handler()
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/index":
			serveFixtureIndex(w, r, fx.source)
			return
		case "/files", "/file", "/delta":
			bodyRequests.Add(1)
		case "/ack":
			ackRequests.Add(1)
		}
		api.ServeHTTP(w, r)
	})
	server := testTLSServer(t, handler, fx.peerID)
	defer server.Close()
	addr := strings.TrimPrefix(server.URL, "https://")
	d := fx.daemon(addr)
	cancel, done := startProtectedRunner(d, fx.peerID.ID)
	defer func() {
		stopProtectedRunner(t, cancel, done)
		fx.destination.SetPersistenceProbe(folder.PersistenceProbe{})
	}()

	waitPeerCondition(t, func() bool {
		status := fx.destination.MassChangeStatus()
		return status != nil && status.State == "awaiting_decision" &&
			status.Direction == string(folder.MassChangeInbound) && status.PeerID == fx.peerID.ID
	})
	pending := fx.destination.MassChangeStatus()
	var mutated atomic.Bool
	fx.destination.SetPersistenceProbe(folder.PersistenceProbe{Phase: func(_, phase string) {
		if phase == "G1" && mutated.CompareAndSwap(false, true) {
			if err := os.WriteFile(filepath.Join(fx.destination.Root, "new-a"), []byte("external local edit"), 0o600); err != nil {
				panic(err)
			}
		}
	}})
	if _, err := fx.destination.RequestMassChangeDecision(folder.MassChangeInbound, fx.peerID.ID, pending.Token, folder.MassChangeApprove); err != nil {
		t.Fatal(err)
	}
	if !d.wakeInboundMassChange(fx.peerID.ID) {
		t.Fatal("approval wake did not route to the peer runner")
	}
	status := waitMassStatusToken(t, fx.destination, pending.Token)
	if !mutated.Load() {
		t.Fatal("pre-intent mutation barrier was not reached")
	}
	if ackRequests.Load() != 0 {
		t.Fatalf("stale snapshot sent %d ACK requests", ackRequests.Load())
	}
	if bodyRequests.Load() == 0 {
		t.Fatal("stale snapshot was rejected before exercising staged apply")
	}
	body, err := os.ReadFile(filepath.Join(fx.destination.Root, "new-a"))
	if err != nil || string(body) != "external local edit" {
		t.Fatalf("local edit after stale apply = %q, %v", body, err)
	}
	if status.Token == pending.Token || status.State != "awaiting_decision" {
		t.Fatalf("interrupted candidate did not require a fresh decision: %+v", status)
	}
}

func TestRunPeerStaleBatchDiscardsBodiesAndSkipsSinglesAndACK(t *testing.T) {
	fx := newProtectedPeerFixture(t)
	var fullIndexes, batchRequests, singleRequests, ackRequests atomic.Int32
	batchCanceled := make(chan struct{}, 1)
	api := (&transport.Server{Folder: fx.source, State: folderPeerState{fx.source}, Allowed: func(id string) bool { return id == fx.clientID.ID }}).Handler()
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/index":
			if r.URL.Query().Get("epoch") == "" {
				fullIndexes.Add(1)
			}
			serveFixtureIndex(w, r, fx.source)
			return
		case "/files":
			batchRequests.Add(1)
			var request struct {
				Items []transport.BatchItem `json:"items"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Errorf("decode batch request: %v", err)
				return
			}
			w.Header().Set("Content-Type", "application/x-sharedir-files;version=2")
			if err := transport.WriteBatchMagic(w); err != nil {
				t.Errorf("write batch magic: %v", err)
				return
			}
			for _, item := range request.Items {
				switch item.Name {
				case "new-a":
					body, readErr := os.ReadFile(filepath.Join(fx.source.Root, item.Name))
					if readErr != nil {
						t.Errorf("read valid batch body: %v", readErr)
						return
					}
					_ = transport.WriteBatchFrame(w, transport.BatchHeader{ID: item.ID, Status: "ok", Name: item.Name, Hash: item.Hash, Size: item.Size, Encoding: "identity", WireSize: int64(len(body))}, body)
				case "new-b":
					_ = transport.WriteBatchFrame(w, transport.BatchHeader{ID: item.ID, Status: "version_changed"}, nil)
					w.(http.Flusher).Flush()
					<-r.Context().Done()
					select {
					case batchCanceled <- struct{}{}:
					default:
					}
					return
				default:
					t.Errorf("unexpected batch item %q", item.Name)
					return
				}
			}
			_ = transport.WriteBatchFrame(w, transport.BatchHeader{End: true, Count: len(request.Items)}, nil)
			return
		case "/file", "/delta":
			singleRequests.Add(1)
		case "/ack":
			ackRequests.Add(1)
		}
		api.ServeHTTP(w, r)
	})
	server := testTLSServer(t, handler, fx.peerID)
	defer server.Close()
	addr := strings.TrimPrefix(server.URL, "https://")
	d := fx.daemon(addr)
	cancel, done := startProtectedRunner(d, fx.peerID.ID)
	defer stopProtectedRunner(t, cancel, done)
	waitPeerCondition(t, func() bool {
		status := fx.destination.MassChangeStatus()
		return status != nil && status.State == "awaiting_decision" && status.PeerID == fx.peerID.ID
	})
	pending := fx.destination.MassChangeStatus()
	beforeWrites := fx.destination.WriteStats()
	if _, err := fx.destination.RequestMassChangeDecision(folder.MassChangeInbound, fx.peerID.ID, pending.Token, folder.MassChangeApprove); err != nil {
		t.Fatal(err)
	}
	if !d.wakeInboundMassChange(fx.peerID.ID) {
		t.Fatal("approval wake did not route to the peer")
	}
	select {
	case <-batchCanceled:
	case <-time.After(5 * time.Second):
		t.Fatalf("stale batch did not cancel its in-flight stream: batches=%d singles=%d acks=%d status=%+v full=%d", batchRequests.Load(), singleRequests.Load(), ackRequests.Load(), fx.destination.MassChangeStatus(), fullIndexes.Load())
	}
	retryStatus := waitMassStatusToken(t, fx.destination, pending.Token)
	if state := protectedRunnerState(d, fx.peerID.ID); state == StateSynced {
		t.Fatalf("peer reported synced after stale protected evidence: %s (%+v)", state, retryStatus)
	}
	if batchRequests.Load() != 1 || singleRequests.Load() != 0 || ackRequests.Load() != 0 {
		t.Fatalf("stale batch escaped its pinned set: batches=%d singles=%d ACKs=%d", batchRequests.Load(), singleRequests.Load(), ackRequests.Load())
	}
	afterWrites := fx.destination.WriteStats()
	if got := afterWrites.BatchPayloadBytes - beforeWrites.BatchPayloadBytes; got != 2048 {
		t.Fatalf("discarded batch payload bytes=%d, want 2048 decoded bytes counted once", got)
	}
	if afterWrites.FullBodyStagingBytes != beforeWrites.FullBodyStagingBytes {
		t.Fatalf("stale batch staged a discarded body: before=%d after=%d", beforeWrites.FullBodyStagingBytes, afterWrites.FullBodyStagingBytes)
	}
	for _, name := range []string{"new-a", "new-b", "large"} {
		if _, err := os.Stat(filepath.Join(fx.destination.Root, name)); !os.IsNotExist(err) {
			t.Fatalf("stale candidate committed %q: stat error %v", name, err)
		}
	}
	before := fullIndexes.Load()
	time.Sleep(300 * time.Millisecond)
	if batchRequests.Load() != 1 || fullIndexes.Load() > before+1 {
		t.Fatalf("stale evidence caused a fast retry loop: batches=%d resets=%d->%d", batchRequests.Load(), before, fullIndexes.Load())
	}
}
