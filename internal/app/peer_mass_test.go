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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"sharedir/internal/config"
	"sharedir/internal/folder"
	"sharedir/internal/identity"
	"sharedir/internal/transport"
)

func waitPeerCondition(t *testing.T, ready func() bool) {
	t.Helper()
	timer := time.NewTimer(8 * time.Second)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer timer.Stop()
	defer ticker.Stop()
	for {
		if ready() {
			return
		}
		select {
		case <-timer.C:
			t.Fatal("timed out waiting for peer state")
		case <-ticker.C:
		}
	}
}

func TestRunPeerMassProtectionRevalidatesBeforeBatchSingleAndACK(t *testing.T) {
	base := t.TempDir()
	clientID := testIdentity(t, filepath.Join(base, "client-id"))
	serverID := testIdentity(t, filepath.Join(base, "server-id"))
	otherID := testIdentity(t, filepath.Join(base, "other-id"))
	destination := testOpenFolder(t, filepath.Join(base, "destination", "root"), filepath.Join(base, "destination", "state", "index.json"), clientID.Short())
	source := testOpenFolder(t, filepath.Join(base, "source", "root"), filepath.Join(base, "source", "state", "index.json"), serverID.Short())

	baselineNames := []string{"delete-me", "keep-a", "keep-b", "keep-c", "equal-delete"}
	for _, name := range baselineNames {
		writeTestFile(t, filepath.Join(destination.Root, name), []byte("baseline:"+name), 0600)
	}
	mustScan(t, destination)
	requireNoError(t, os.Remove(filepath.Join(destination.Root, "equal-delete")))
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

	requireNoError(t, destination.EnableMassProtection())

	var bodyRequests, ackRequests, fullIndexes, namedIndexes atomic.Int32
	var ackedDelete atomic.Bool
	var ackedEqualDelete atomic.Bool
	var failLargeOnce atomic.Bool
	failLargeOnce.Store(true)
	var returnDelta atomic.Bool
	deltaReady := make(chan struct{})
	var deltaResponse transport.IndexResponse
	longPollSeen := make(chan struct{}, 8)
	api := (&transport.Server{
		Folder:  source,
		State:   folderPeerState{source},
		Allowed: func(peerID string) bool { return peerID == clientID.ID },
	}).Handler()
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/index" {
			q := r.URL.Query()
			switch {
			case q.Get("name") != "":
				namedIndexes.Add(1)
			case q.Get("epoch") == "":
				fullIndexes.Add(1)
			case returnDelta.Load():
				select {
				case <-deltaReady:
				case <-r.Context().Done():
					return
				}
				if returnDelta.CompareAndSwap(true, false) {
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(deltaResponse)
					return
				}
			default:
				select {
				case longPollSeen <- struct{}{}:
				default:
				}
			}
		}
		if r.URL.Path == "/files" || r.URL.Path == "/file" || r.URL.Path == "/delta" {
			bodyRequests.Add(1)
		}
		if r.URL.Path == "/file" && r.URL.Query().Get("name") == "large-add" && failLargeOnce.CompareAndSwap(true, false) {
			http.Error(w, "temporary", http.StatusInternalServerError)
			return
		}
		if r.URL.Path == "/ack" {
			ackRequests.Add(1)
			body, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			var msg transport.AckMessage
			if json.Unmarshal(body, &msg) == nil {
				for _, deletion := range msg.Deletions {
					if deletion.Name == "delete-me" {
						ackedDelete.Store(true)
					}
					if deletion.Name == "equal-delete" {
						ackedEqualDelete.Store(true)
					}
				}
			}
		}
		api.ServeHTTP(w, r)
	})
	server := testTLSServer(t, handler, serverID)
	addr := strings.TrimPrefix(server.URL, "https://")
	seedClient := transport.NewClient(clientID, serverID.ID, 0, nil)
	defer seedClient.Close()
	seedClient.LocalHello = func() transport.Hello { return folderPeerState{destination}.Hello() }
	baselineIndex, err := seedClient.IndexSince(context.Background(), addr, "", 0, "")
	if err != nil || baselineIndex == nil || !baselineIndex.Reset || baselineIndex.BaselineChallenge == "" {
		t.Fatalf("baseline snapshot = %+v, %v", baselineIndex, err)
	}
	baselineDeletions := make([]transport.AckDeletion, 0, 1)
	for _, fi := range baselineIndex.Files {
		if fi.Deleted && destination.CanAcknowledgeDeletion(fi) {
			baselineDeletions = append(baselineDeletions, transport.AckDeletion{Name: fi.Name, Version: fi.Version})
		}
	}
	if len(baselineDeletions) != 1 || baselineDeletions[0].Name != "equal-delete" {
		t.Fatalf("baseline deletion coverage = %+v", baselineDeletions)
	}
	if err := seedClient.Ack(context.Background(), addr, serverID.ID, transport.AckMessage{
		StoreEpoch: baselineIndex.StoreEpoch, MembershipEpoch: baselineIndex.MembershipEpoch,
		BaselineChallenge: baselineIndex.BaselineChallenge, Deletions: baselineDeletions,
	}); err != nil {
		t.Fatal(err)
	}
	bodyRequests.Store(0)
	ackRequests.Store(0)
	fullIndexes.Store(0)
	namedIndexes.Store(0)
	ackedDelete.Store(false)
	ackedEqualDelete.Store(false)

	largeBody := []byte(strings.Repeat("l", 300<<10))
	writeTestFile(t, filepath.Join(source.Root, "small-add"), []byte(strings.Repeat("s", 1024)), 0600)
	writeTestFile(t, filepath.Join(source.Root, "large-add"), largeBody, 0600)
	requireNoError(t, os.Remove(filepath.Join(source.Root, "delete-me")))
	mustScan(t, source)
	pr := &peerRunner{
		lan:      make(chan struct{}, 1),
		massWake: make(chan struct{}, 1),
		st:       PeerStatus{ID: serverID.ID, Name: "remote", State: StateSearching},
	}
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
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("runPeer did not stop")
		}
	}()

	waitPeerCondition(t, func() bool {
		status := destination.MassChangeStatus()
		return status != nil && status.State == "awaiting_decision" && status.PeerID == serverID.ID
	})
	select {
	case <-longPollSeen:
	case <-time.After(5 * time.Second):
		t.Fatal("runPeer did not enter the held remote-change poll")
	}
	pending := destination.MassChangeStatus()
	if bodyRequests.Load() != 0 || ackRequests.Load() != 0 {
		t.Fatalf("pending candidate caused body/ACK requests: body=%d ack=%d", bodyRequests.Load(), ackRequests.Load())
	}
	if _, err := os.Stat(filepath.Join(destination.Root, "delete-me")); err != nil {
		t.Fatalf("pending candidate changed the destination: %v", err)
	}
	if _, err := destination.RequestMassChangeDecision(folder.MassChangeInbound, otherID.ID, pending.Token, folder.MassChangeApprove); err == nil {
		t.Fatal("another peer used this candidate's approval token")
	}

	returnDelta.Store(true)
	if _, err := destination.RequestMassChangeDecision(folder.MassChangeInbound, serverID.ID, pending.Token, folder.MassChangeDecline); err != nil {
		t.Fatal(err)
	}
	if !d.wakeInboundMassChange(serverID.ID) {
		t.Fatal("decision wake did not route to the paired runner")
	}
	waitPeerCondition(t, func() bool {
		status := destination.MassChangeStatus()
		return status != nil && status.State == "declined"
	})
	if bodyRequests.Load() != 0 || ackRequests.Load() != 0 {
		t.Fatalf("declined candidate caused body/ACK requests: body=%d ack=%d", bodyRequests.Load(), ackRequests.Load())
	}

	writeTestFile(t, filepath.Join(source.Root, "trigger-add"), []byte("changed cursor"), 0600)
	mustScan(t, source)
	remoteFiles, remoteEpoch, remoteCursor := source.DurableState()
	if len(remoteFiles) == 0 {
		t.Fatal("source snapshot unexpectedly empty")
	}
	deltaResponse = transport.IndexResponse{
		Protocol:   transport.ProtocolVersion,
		StoreEpoch: remoteEpoch,
		Cursor:     remoteCursor,
		Files:      []folder.FileInfo{remoteFiles[0]},
	}
	close(deltaReady)
	changed := waitMassStatusToken(t, destination, pending.Token)
	if changed.State != "awaiting_decision" || fullIndexes.Load() < 3 || namedIndexes.Load() != 0 {
		t.Fatalf("changed non-reset response was not fully re-read: status=%+v full=%d named=%d", changed, fullIndexes.Load(), namedIndexes.Load())
	}
	if bodyRequests.Load() != 0 || ackRequests.Load() != 0 {
		t.Fatalf("changed pending candidate caused body/ACK requests: body=%d ack=%d", bodyRequests.Load(), ackRequests.Load())
	}

	if _, err := destination.RequestMassChangeDecision(folder.MassChangeInbound, serverID.ID, changed.Token, folder.MassChangeApprove); err != nil {
		t.Fatal(err)
	}
	if !d.wakeInboundMassChange(serverID.ID) {
		t.Fatal("approval wake did not route to the paired runner")
	}
	waitPeerCondition(t, func() bool {
		_, smallErr := os.Stat(filepath.Join(destination.Root, "small-add"))
		_, largeErr := os.Stat(filepath.Join(destination.Root, "large-add"))
		_, triggerErr := os.Stat(filepath.Join(destination.Root, "trigger-add"))
		return smallErr == nil && largeErr == nil && triggerErr == nil && ackedDelete.Load() && ackedEqualDelete.Load()
	})
	if bodyRequests.Load() < 2 || ackRequests.Load() == 0 {
		t.Fatalf("approved snapshot did not traverse batch/single and ACK paths: body=%d ack=%d", bodyRequests.Load(), ackRequests.Load())
	}
	requireMissingFile(t, filepath.Join(destination.Root, "delete-me"), "approved tombstone remains")
	requireFileContents(t, filepath.Join(destination.Root, "large-add"), largeBody, "single-file body mismatch")
}

func waitMassStatusToken(t *testing.T, f *folder.Folder, previous string) *folder.MassChangeStatus {
	t.Helper()
	var status *folder.MassChangeStatus
	waitPeerCondition(t, func() bool {
		status = f.MassChangeStatus()
		return status != nil && status.State == "awaiting_decision" && status.Token != previous
	})
	return status
}

func TestRunPeerMassProtectionCancellationRequiresFreshDecision(t *testing.T) {
	base := t.TempDir()
	clientID := testIdentity(t, filepath.Join(base, "client-id"))
	serverID := testIdentity(t, filepath.Join(base, "server-id"))
	destination := testOpenFolder(t, filepath.Join(base, "destination", "root"), filepath.Join(base, "destination", "state", "index.json"), clientID.Short())
	source := testOpenFolder(t, filepath.Join(base, "source", "root"), filepath.Join(base, "source", "state", "index.json"), serverID.Short())
	writeTestFile(t, filepath.Join(destination.Root, "delete-me"), []byte("baseline"), 0600)
	writeTestFile(t, filepath.Join(destination.Root, "equal-delete"), []byte("equal tombstone"), 0600)
	mustScan(t, destination)
	requireNoError(t, os.Remove(filepath.Join(destination.Root, "equal-delete")))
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
	var bodyRequests, ackRequests atomic.Int32
	blockedFile := make(chan struct{}, 1)
	api := (&transport.Server{
		Folder:  source,
		State:   folderPeerState{source},
		Allowed: func(peerID string) bool { return peerID == clientID.ID },
	}).Handler()
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/files", "/file", "/delta":
			bodyRequests.Add(1)
			if r.URL.Path == "/file" && r.URL.Query().Get("name") == "z-large" {
				select {
				case blockedFile <- struct{}{}:
				default:
				}
				<-r.Context().Done()
				return
			}
		case "/ack":
			ackRequests.Add(1)
		}
		api.ServeHTTP(w, r)
	})
	server := testTLSServer(t, handler, serverID)
	addr := strings.TrimPrefix(server.URL, "https://")
	seedClient := transport.NewClient(clientID, serverID.ID, 0, nil)
	defer seedClient.Close()
	seedClient.LocalHello = func() transport.Hello { return folderPeerState{destination}.Hello() }
	baselineIndex, err := seedClient.IndexSince(context.Background(), addr, "", 0, "")
	if err != nil || baselineIndex == nil || !baselineIndex.Reset || baselineIndex.BaselineChallenge == "" {
		t.Fatalf("baseline snapshot = %+v, %v", baselineIndex, err)
	}
	baselineDeletions := make([]transport.AckDeletion, 0, 1)
	for _, fi := range baselineIndex.Files {
		if fi.Deleted && destination.CanAcknowledgeDeletion(fi) {
			baselineDeletions = append(baselineDeletions, transport.AckDeletion{Name: fi.Name, Version: fi.Version})
		}
	}
	if len(baselineDeletions) != 1 || baselineDeletions[0].Name != "equal-delete" {
		t.Fatalf("baseline deletion coverage = %+v", baselineDeletions)
	}
	if err := seedClient.Ack(context.Background(), addr, serverID.ID, transport.AckMessage{
		StoreEpoch: baselineIndex.StoreEpoch, MembershipEpoch: baselineIndex.MembershipEpoch,
		BaselineChallenge: baselineIndex.BaselineChallenge, Deletions: baselineDeletions,
	}); err != nil {
		t.Fatal(err)
	}
	ackRequests.Store(0)
	writeTestFile(t, filepath.Join(source.Root, "a-add"), []byte("approved first batch"), 0600)
	writeTestFile(t, filepath.Join(source.Root, "z-large"), []byte(strings.Repeat("z", 300<<10)), 0600)
	requireNoError(t, os.Remove(filepath.Join(source.Root, "delete-me")))
	mustScan(t, source)
	requireNoError(t, destination.EnableMassProtection())
	destination.SetDownloadConcurrency(1)
	d := &Daemon{
		Home:   base,
		ID:     clientID,
		cfg:    &config.Config{Folder: destination.Root, Port: 0, Peers: []config.Peer{{ID: serverID.ID, Name: "remote", Addrs: []string{addr}}}},
		folder: destination,
		Log:    log.New(io.Discard, "", 0),
		act:    loadActivity(filepath.Join(base, "activity.json")),
		peers:  make(map[string]*peerRunner),
	}
	startRunner := func() (context.CancelFunc, <-chan struct{}, *peerRunner) {
		pr := &peerRunner{lan: make(chan struct{}, 1), massWake: make(chan struct{}, 1), st: PeerStatus{ID: serverID.ID, Name: "remote", State: StateSearching}}
		d.mu.Lock()
		d.peers[serverID.ID] = pr
		d.mu.Unlock()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() { defer close(done); d.runPeer(ctx, pr) }()
		return cancel, done, pr
	}
	cancel, done, _ := startRunner()
	stopRunner := func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("runPeer did not stop")
		}
	}
	defer stopRunner()
	waitPeerCondition(t, func() bool {
		status := destination.MassChangeStatus()
		return status != nil && status.State == "awaiting_decision"
	})
	pending := destination.MassChangeStatus()
	if _, err := destination.RequestMassChangeDecision(folder.MassChangeInbound, serverID.ID, pending.Token, folder.MassChangeApprove); err != nil {
		t.Fatal(err)
	}
	if !d.wakeInboundMassChange(serverID.ID) {
		t.Fatal("approval wake did not route to the paired runner")
	}
	select {
	case <-blockedFile:
	case <-time.After(5 * time.Second):
		stopRunner()
		t.Fatal("approved large-file request did not start")
	}
	waitPeerCondition(t, func() bool {
		_, err := os.Stat(filepath.Join(destination.Root, "a-add"))
		return err == nil
	})
	stopRunner()
	status := destination.MassChangeStatus()
	if status == nil || status.State != "interrupted_apply" {
		t.Fatalf("partial approved apply state = %+v, want interrupted_apply", status)
	}
	if ackRequests.Load() != 0 {
		t.Fatalf("partial approved work sent %d ACK requests", ackRequests.Load())
	}
	bodyCount := bodyRequests.Load()

	cancelRestart, restarted, _ := startRunner()
	stopRestarted := func() {
		cancelRestart()
		select {
		case <-restarted:
		case <-time.After(5 * time.Second):
			t.Error("restarted runPeer did not stop")
		}
	}
	defer stopRestarted()
	waitPeerCondition(t, func() bool {
		status := destination.MassChangeStatus()
		return status != nil && status.State == "awaiting_decision" && status.Token != ""
	})
	if bodyRequests.Load() != bodyCount || ackRequests.Load() != 0 {
		t.Fatalf("interrupted remainder resumed without fresh consent: body=%d/%d ack=%d", bodyRequests.Load(), bodyCount, ackRequests.Load())
	}
	stopRestarted()
}

func TestPeerQueuePinnedFailureEvictionInvalidatesSnapshot(t *testing.T) {
	queue := newPeerQueue()
	fi := folder.FileInfo{Name: "stuck", Hash: strings.Repeat("a", 64)}
	const peer, epoch = "full-peer", "remote-epoch"
	queue.acceptPinned(peer, epoch, 1, []folder.FileInfo{fi}, func(folder.FileInfo) bool { return true })
	due := queue.due(peer, time.Now(), peerPendingLimit)
	if len(due) != 1 {
		t.Fatalf("queued pinned records = %d, want 1", len(due))
	}
	for range peerEvictAttempts {
		queue.failed(peer, epoch, due[0], time.Now())
	}
	if !queue.pinnedInvalidated(peer, epoch, 1) {
		t.Fatal("tenth failed attempt did not invalidate pinned evidence")
	}
	if queue.pinnedComplete(peer, epoch, 1) || queue.publishPinned(peer, epoch, 1) {
		t.Fatal("evicted record completed or published the pinned cursor")
	}
	if _, _, ok := queue.cursor(peer); ok {
		t.Fatal("evicted record advanced the accepted cursor")
	}
}

func TestPeerQueuePinnedSnapshotWindows(t *testing.T) {
	base := t.TempDir()
	local := testOpenFolder(t, filepath.Join(base, "root"), filepath.Join(base, "state", "index.json"), "local")
	requireNoError(t, local.EnableMassProtection())
	if !local.MassProtectionEnabled() {
		t.Fatal("folder did not report enabled mass protection")
	}
	peer := testIdentity(t, filepath.Join(base, "peer-id"))
	requireNoError(t, local.SetPeers([]string{peer.ID}))
	remoteEpoch := strings.Repeat("b", 32)
	const count = peerPendingLimit + 1
	files := make([]folder.FileInfo, count)
	for i := range files {
		files[i] = folder.FileInfo{
			Name:    fmt.Sprintf("record-%05d", i),
			Size:    1,
			Hash:    strings.Repeat("a", 64),
			Version: folder.Vector{identity.ShortID(peer.ID): 1},
		}
	}
	admission, evidence, err := local.AssessInboundSnapshot(peer.ID, "peer", identity.ShortID(peer.ID), remoteEpoch, 7, true, true, false, files)
	if err != nil || admission.State != folder.MassChangeAllowed {
		t.Fatalf("in-memory snapshot assessment = %+v, %v", admission, err)
	}

	queue := newPeerQueue()
	allow := func(fi folder.FileInfo) bool {
		return evidence.Allows(peer.ID, identity.ShortID(peer.ID), remoteEpoch, 7, fi)
	}
	queue.acceptPinned(peer.ID, remoteEpoch, 7, files, allow)
	if _, _, ok := queue.cursor(peer.ID); ok {
		t.Fatal("pinned cursor became visible before completion")
	}
	completed := 0
	for {
		for _, fi := range queue.due(peer.ID, time.Now(), peerPendingLimit) {
			if !allow(fi) {
				t.Fatalf("queue admitted unselected record %q", fi.Name)
			}
			queue.applied(peer.ID, remoteEpoch, fi)
			completed++
		}
		if queue.pinnedComplete(peer.ID, remoteEpoch, 7) {
			break
		}
		if !queue.pinnedNeedsWindow(peer.ID, remoteEpoch, 7) {
			t.Fatal("pinned queue stalled before scanning the full snapshot")
		}
		queue.acceptPinned(peer.ID, remoteEpoch, 7, files, allow)
	}
	if completed != count {
		t.Fatalf("completed %d selected records, want %d", completed, count)
	}
	if _, _, ok := queue.cursor(peer.ID); ok {
		t.Fatal("pinned cursor became visible before folder completion")
	}
	if evidence.Allows("another-full-peer", identity.ShortID(peer.ID), remoteEpoch, 7, files[0]) {
		t.Fatal("evidence accepted a different authenticated peer")
	}
	if !queue.publishPinned(peer.ID, remoteEpoch, 7) {
		t.Fatal("complete pinned cursor did not publish")
	}
	gotEpoch, gotCursor, ok := queue.cursor(peer.ID)
	if !ok || gotEpoch != remoteEpoch || gotCursor != 7 {
		t.Fatalf("published cursor = %q/%d/%v", gotEpoch, gotCursor, ok)
	}
}
