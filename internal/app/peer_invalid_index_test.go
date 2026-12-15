package app

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"sharedir/internal/config"
	"sharedir/internal/folder"
	"sharedir/internal/identity"
	"sharedir/internal/transport"
)

func TestRunPeerInvalidPeerIndexReportsAndRecovers(t *testing.T) {
	base := t.TempDir()
	clientID := testIdentity(t, filepath.Join(base, "client-id"))
	serverID := testIdentity(t, filepath.Join(base, "server-id"))
	destination := testOpenFolder(t, filepath.Join(base, "destination", "root"), filepath.Join(base, "destination", "state", "index.json"), clientID.Short())
	source := testOpenFolder(t, filepath.Join(base, "source", "root"), filepath.Join(base, "source", "state", "index.json"), serverID.Short())
	writeTestFile(t, filepath.Join(source.Root, "keep"), []byte("keep"), 0600)
	mustScan(t, source)
	requireNoError(t, destination.SetPeers([]string{serverID.ID}))
	requireNoError(t, destination.EnableMassProtection())

	type indexPoll struct {
		epoch, since string
		phase        int32
	}
	const (
		phaseHeld int32 = iota
		phaseReject
		phaseCorrected
	)
	var phase atomic.Int32
	var pollsMu sync.Mutex
	var polls []indexPoll
	recordPoll := func(epoch, since string, seen int32) {
		pollsMu.Lock()
		polls = append(polls, indexPoll{epoch: epoch, since: since, phase: seen})
		pollsMu.Unlock()
	}
	requestLog := func() []indexPoll {
		pollsMu.Lock()
		defer pollsMu.Unlock()
		return append([]indexPoll(nil), polls...)
	}
	var bodyRequests, ackRequests, invalidResponses atomic.Int32
	api := (&transport.Server{
		Folder: source, State: folderPeerState{source},
		Allowed: func(peerID string) bool { return peerID == clientID.ID },
	}).Handler()
	invalidEpoch := strings.Repeat("a", 32)
	reject := func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/json")
		if invalidResponses.Add(1) == 1 {
			_ = json.NewEncoder(w).Encode(transport.IndexResponse{
				Protocol: transport.ProtocolVersion, StoreEpoch: invalidEpoch, Cursor: 0, Reset: true,
				Files: []folder.FileInfo{
					{Name: "keep", Size: 4, Hash: strings.Repeat("b", 64), Version: folder.Vector{identity.ShortID(serverID.ID): 1}},
					{Name: "../escape", Size: 4, Hash: strings.Repeat("b", 64), Version: folder.Vector{identity.ShortID(serverID.ID): 1}},
				},
			})
			return
		}
		_, _ = io.WriteString(w, `{"protocol":2,"storeEpoch":"`+invalidEpoch+`","cursor":3,"reset":true,"files":[`)
	}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/index" {
			epoch, since := r.URL.Query().Get("epoch"), r.URL.Query().Get("since")
			seen := phase.Load()
			switch {
			case seen == phaseHeld && epoch == "":
				recordPoll(epoch, since, phaseHeld)
				w.Header().Set("Content-Type", "application/json")
				// An incomplete response holds the observed cursor: the peer
				// never justified this position as a baseline.
				_ = json.NewEncoder(w).Encode(transport.IndexResponse{
					Protocol: transport.ProtocolVersion, StoreEpoch: invalidEpoch, Cursor: 3,
				})
				return
			case seen == phaseHeld:
				phase.CompareAndSwap(phaseHeld, phaseReject)
				seen = phaseReject
			}
			if seen == phaseReject {
				recordPoll(epoch, since, phaseReject)
				reject(w)
				return
			}
			recordPoll(epoch, since, phaseCorrected)
		}
		if r.URL.Path == "/files" || r.URL.Path == "/file" || r.URL.Path == "/delta" {
			bodyRequests.Add(1)
		}
		if r.URL.Path == "/ack" {
			ackRequests.Add(1)
		}
		api.ServeHTTP(w, r)
	})
	server := testTLSServer(t, handler, serverID)
	addr := strings.TrimPrefix(server.URL, "https://")
	// A stale file-failure count must not survive the rejected snapshot.
	pr := &peerRunner{st: PeerStatus{ID: serverID.ID, Name: "peer", Failed: 3}, lan: make(chan struct{}, 1)}
	d := &Daemon{
		Home: base, ID: clientID, folder: destination, Log: log.New(io.Discard, "", 0),
		cfg:   &config.Config{Port: 0, Peers: []config.Peer{{ID: serverID.ID, Name: "peer", Addrs: []string{addr}}}},
		act:   loadActivity(filepath.Join(base, "activity.json")),
		peers: map[string]*peerRunner{serverID.ID: pr},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { d.runPeer(ctx, pr); close(done) }()
	defer func() { cancel(); <-done }()

	// The reason must survive recurring rejected responses, not just the first,
	// and both rejection kinds (invalid record, malformed body) must be seen.
	waitPeerCondition(t, func() bool {
		pr.mu.Lock()
		defer pr.mu.Unlock()
		return invalidResponses.Load() >= 3 && pr.st.State == StateRetry && pr.st.ErrorCode == invalidPeerIndexCode
	})
	pr.mu.Lock()
	status := pr.st
	pr.mu.Unlock()
	if status.ErrorMessage != invalidPeerIndexMessage || status.Failed != 0 || status.Syncing || status.Progress != nil {
		t.Fatalf("rejected snapshot status = %+v", status)
	}
	if bodyRequests.Load() != 0 || ackRequests.Load() != 0 {
		t.Fatalf("rejected snapshot fetched %d bodies and sent %d ACKs", bodyRequests.Load(), ackRequests.Load())
	}
	if records, _ := destination.Snapshot(); len(records) != 0 {
		t.Fatalf("rejected snapshot applied records: %+v", records)
	}
	if _, err := os.Stat(filepath.Join(destination.Root, "keep")); !os.IsNotExist(err) {
		t.Fatalf("rejected snapshot wrote a file: %v", err)
	}

	// The rejected snapshot was polled from a held cursor, not a full request.
	polled := requestLog()
	rejected := 0
	for i, poll := range polled {
		if poll.phase != phaseReject {
			continue
		}
		if rejected == 0 && poll.epoch == "" {
			t.Fatalf("first rejected response answered a full poll, held cursor was not exercised: %+v", polled)
		}
		rejected++
		if i+1 >= len(polled) {
			continue
		}
		if next := polled[i+1]; next.epoch != "" || next.since != "0" {
			t.Fatalf("poll after rejected response used epoch=%q since=%q, want a full poll", next.epoch, next.since)
		}
	}
	if rejected < 2 {
		t.Fatalf("only %d rejected responses recorded: %+v", rejected, polled)
	}

	phase.Store(phaseCorrected)
	waitPeerCondition(t, func() bool {
		pr.mu.Lock()
		defer pr.mu.Unlock()
		return pr.st.ErrorCode == "" && pr.st.State == StateSynced
	})
	requireFileContents(t, filepath.Join(destination.Root, "keep"), []byte("keep"), "corrected snapshot")
	if records, _ := destination.Snapshot(); len(records) != 1 || records[0].Name != "keep" {
		t.Fatalf("corrected snapshot was not applied: %+v", records)
	}
}
