package app

import (
	"context"
	"encoding/base32"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"sharedir/internal/config"
	"sharedir/internal/folder"
)

func newMassControlFixture(t *testing.T) (*Daemon, *Ctl) {
	t.Helper()
	home := t.TempDir()
	root := filepath.Join(home, "root")
	cfg := &config.Config{Name: "test device", Folder: root}
	if err := cfg.Save(home); err != nil {
		t.Fatal(err)
	}
	d, err := New(home, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	f, err := folder.Open(root, filepath.Join(home, "index.json"), d.ID.Short(), d.Log)
	if err != nil {
		t.Fatal(err)
	}
	d.folder = f
	t.Cleanup(func() { _ = f.Close() })

	listener, err := listenControl(home)
	if err != nil {
		t.Fatal(err)
	}
	server := &http.Server{Handler: d.controlHandler()}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = server.Shutdown(ctx)
		_ = listener.Close()
	})
	return d, NewCtl(home)
}

func massControlPeerID() string {
	return base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(make([]byte, 32))
}

func massControlAssessment(t *testing.T, f *folder.Folder) (folder.MassChangeAssessment, string) {
	t.Helper()
	for i := range 5 {
		name := filepath.Join(f.Root, "docs", fmt.Sprintf("item-%d", i))
		if err := os.MkdirAll(filepath.Dir(name), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, []byte(fmt.Sprintf("body-%d", i)), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	baseline, _ := f.Snapshot()
	if len(baseline) != 5 {
		t.Fatalf("baseline files = %d, want 5", len(baseline))
	}
	candidate := make([]folder.FileInfo, len(baseline))
	for i := range baseline {
		candidate[i] = baseline[i]
		candidate[i].Version = baseline[i].Version.Copy()
	}
	selected := make([]folder.FileInfo, 0, 2)
	for i := range 2 {
		candidate[i].Deleted = true
		candidate[i].Version = candidate[i].Version.Copy()
		candidate[i].Version["remote"]++
		selected = append(selected, candidate[i])
	}
	peerID := massControlPeerID()
	if err := f.SetPeers([]string{peerID}); err != nil {
		t.Fatal(err)
	}
	_, generation := f.DurableCursor()
	return folder.MassChangeAssessment{
		Direction:          folder.MassChangeInbound,
		Source:             folder.MassChangeSourcePeer,
		BaselineGeneration: generation,
		Baseline:           baseline,
		Candidate:          candidate,
		Selected:           selected,
		PeerID:             peerID,
		PeerName:           "authenticated test peer",
		RemoteEpoch:        "0123456789abcdef0123456789abcdef",
		RemoteCursor:       41,
	}, peerID
}

func rawMassControlRequest(t *testing.T, ctl *Ctl, method, requestPath, body string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, "http://sharedir"+requestPath, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := ctl.http.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, data
}

func assertMassControlError(t *testing.T, status int, body []byte, wantStatus int, wantCode, secret string) {
	t.Helper()
	var envelope struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if status != wantStatus || json.Unmarshal(body, &envelope) != nil || envelope.Error.Code != wantCode {
		t.Fatalf("error response status=%d body=%s, want status=%d code=%s", status, body, wantStatus, wantCode)
	}
	if secret != "" && strings.Contains(string(body), secret) {
		t.Fatal("control error exposed the decision token")
	}
}

func TestMassChangeControlUnixLifecycleAndStrictRequests(t *testing.T) {
	d, ctl := newMassControlFixture(t)
	status, err := ctl.Status()
	if err != nil || status.MassChange != nil {
		t.Fatalf("status before enabling protection = %+v, %v", status, err)
	}
	peerID := massControlPeerID()
	inactiveToken := base64.RawURLEncoding.EncodeToString(make([]byte, 32))
	inactiveBody := fmt.Sprintf(`{"direction":"inbound","peer_id":%q,"decision":"decline","token":%q}`, peerID, inactiveToken)
	code, body := rawMassControlRequest(t, ctl, http.MethodPost, "/mass-change/decision", inactiveBody)
	assertMassControlError(t, code, body, http.StatusBadRequest, "mass_change_invalid", inactiveToken)
	status, err = ctl.Status()
	if err != nil || status.MassChange != nil {
		t.Fatalf("disabled protection created status = %+v, %v", status, err)
	}

	if err := d.folder.EnableMassProtection(); err != nil {
		t.Fatal(err)
	}
	if status, err = ctl.Status(); err != nil || status.MassChange != nil {
		t.Fatalf("enabling protection created a fake proposal = %+v, %v", status, err)
	}
	assessment, peerID := massControlAssessment(t, d.folder)
	admission, err := d.folder.AssessRemoteSnapshot(assessment)
	if err != nil || admission.State != folder.MassChangeDecisionRequired {
		t.Fatalf("real folder assessment = %+v, %v", admission, err)
	}
	proposal := d.folder.MassChangeStatus()
	if proposal == nil || proposal.State != "awaiting_decision" || proposal.Token == "" ||
		proposal.Direction != string(folder.MassChangeInbound) || proposal.PeerID != peerID ||
		proposal.DeleteCount != 2 || proposal.BaselineFiles != 5 {
		t.Fatalf("folder proposal = %+v", proposal)
	}
	token := proposal.Token
	d.mu.Lock()
	d.peers[peerID] = &peerRunner{st: PeerStatus{ID: peerID, State: StateSynced}}
	otherPeer := "B" + peerID[1:]
	d.peers[otherPeer] = &peerRunner{st: PeerStatus{ID: otherPeer, State: StateSynced}}
	d.mu.Unlock()

	status, err = ctl.Status()
	if err != nil || status.MassChange == nil || status.MassChange.Token != token ||
		status.MassChange.PeerID != peerID || status.MassChange.DeleteCount != 2 ||
		status.MassChange.DeleteExamples == nil {
		t.Fatalf("validated control status = %+v, %v", status, err)
	}
	for _, peer := range status.Peers {
		if peer.ID == peerID && peer.State != StateRetry {
			t.Fatalf("blocked peer still reports synced: %+v", peer)
		}
		if peer.ID == otherPeer && peer.State != StateSynced {
			t.Fatalf("unrelated peer status changed: %+v", peer)
		}
	}

	altered := func(value string) string {
		decoded, err := base64.RawURLEncoding.DecodeString(value)
		if err != nil {
			t.Fatal(err)
		}
		decoded[0] ^= 0x80
		return base64.RawURLEncoding.EncodeToString(decoded)
	}
	validBody := func(requestPeer, requestToken, decision string) string {
		return fmt.Sprintf(`{"direction":"inbound","peer_id":%q,"decision":%q,"token":%q}`, requestPeer, decision, requestToken)
	}
	badBodies := []struct {
		name string
		body string
	}{
		{name: "duplicate", body: `{"direction":"inbound","direction":"inbound","peer_id":"` + peerID + `","decision":"decline","token":"` + token + `"}`},
		{name: "unknown", body: strings.TrimSuffix(validBody(peerID, token, "decline"), "}") + `,"extra":true}`},
		{name: "null", body: `{"direction":"inbound","peer_id":null,"decision":"decline","token":"` + token + `"}`},
		{name: "invalid direction", body: strings.Replace(validBody(peerID, token, "decline"), `"direction":"inbound"`, `"direction":"sideways"`, 1)},
		{name: "invalid decision", body: validBody(peerID, token, "accept")},
		{name: "invalid token", body: validBody(peerID, "short", "decline")},
		{name: "trailing", body: validBody(peerID, token, "decline") + ` {}`},
		{name: "oversized", body: strings.Repeat("x", maxMassDecisionBody+1)},
	}
	for _, tc := range badBodies {
		t.Run("reject "+tc.name, func(t *testing.T) {
			code, body := rawMassControlRequest(t, ctl, http.MethodPost, "/mass-change/decision", tc.body)
			assertMassControlError(t, code, body, http.StatusBadRequest, "mass_change_invalid", token)
		})
	}
	for _, tc := range []struct {
		name string
		peer string
		tok  string
	}{
		{name: "wrong identity", peer: otherPeer, tok: token},
		{name: "stale token", peer: peerID, tok: altered(token)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code, body := rawMassControlRequest(t, ctl, http.MethodPost, "/mass-change/decision", validBody(tc.peer, tc.tok, "decline"))
			assertMassControlError(t, code, body, http.StatusConflict, "mass_change_stale", tc.tok)
		})
	}
	code, body = rawMassControlRequest(t, ctl, http.MethodPost, "/mass-change/decision?unused=1", validBody(peerID, token, "decline"))
	assertMassControlError(t, code, body, http.StatusBadRequest, "mass_change_invalid", token)
	code, body = rawMassControlRequest(t, ctl, http.MethodGet, "/mass-change/decision", "")
	assertMassControlError(t, code, body, http.StatusMethodNotAllowed, "mass_change_invalid", token)
	code, body = rawMassControlRequest(t, ctl, http.MethodGet, "/mass-change/decision/unknown-request/extra", "")
	assertMassControlError(t, code, body, http.StatusNotFound, "control_not_found", token)
	code, body = rawMassControlRequest(t, ctl, http.MethodGet, "/mass-change/decision/unknown-request", "")
	assertMassControlError(t, code, body, http.StatusNotFound, "mass_change_stale", token)
	code, body = rawMassControlRequest(t, ctl, http.MethodGet, "/mass-change/decision/unknown-request?unused=1", "")
	assertMassControlError(t, code, body, http.StatusBadRequest, "mass_change_invalid", token)
	if current := d.folder.MassChangeStatus(); current == nil || current.State != "awaiting_decision" || current.Token != token {
		t.Fatalf("invalid requests changed the current proposal: %+v", current)
	}

	request := MassChangeDecisionRequest{Direction: "inbound", PeerID: peerID, Decision: "decline", Token: token}
	accepted, err := ctl.RequestMassChange(context.Background(), request)
	if err != nil || accepted.RequestID == "" || accepted.State != "revalidating" {
		t.Fatalf("decision POST = %+v, %v", accepted, err)
	}
	duplicate, err := ctl.RequestMassChange(context.Background(), request)
	if err != nil || duplicate.RequestID != accepted.RequestID || duplicate.State != "revalidating" {
		t.Fatalf("idempotent POST = %+v, %v", duplicate, err)
	}
	if _, err := ctl.RequestMassChange(context.Background(), MassChangeDecisionRequest{
		Direction: "inbound", PeerID: peerID, Decision: "approve", Token: token,
	}); err == nil {
		t.Fatal("opposite decision for the same token was accepted")
	} else {
		var controlErr *ControlError
		if !errors.As(err, &controlErr) || controlErr.Code != folder.MassChangeCodeConflict || controlErr.StatusCode != http.StatusConflict {
			t.Fatalf("opposite decision error = %v", err)
		}
	}
	pending, err := ctl.MassChangeDecision(context.Background(), accepted.RequestID, time.Second)
	if err != nil || pending.State != "pending" || pending.RequestID != accepted.RequestID {
		t.Fatalf("decision before producer revalidation = %+v, %v", pending, err)
	}
	if owner, ok := d.folder.PendingMassChangeRequest(); !ok || owner.RequestID != accepted.RequestID {
		t.Fatalf("GET changed or lost pending request owner: %+v, %v", owner, ok)
	}
	if current := d.folder.MassChangeStatus(); current == nil || current.State != "approval_requested" || current.Token != "" {
		t.Fatalf("GET changed the pending status: %+v", current)
	}
	admission, err = d.folder.AssessRemoteSnapshot(assessment)
	if err == nil || admission.State != folder.MassChangeDeclinedState {
		t.Fatalf("actual gate revalidation = %+v, %v; want durable decline", admission, err)
	}
	var massErr *folder.MassChangeError
	if !errors.As(err, &massErr) || massErr.Code != folder.MassChangeCodeDeclined {
		t.Fatalf("revalidation error = %v", err)
	}
	terminal, err := ctl.MassChangeDecision(context.Background(), accepted.RequestID, time.Second)
	if err != nil || terminal.RequestID != accepted.RequestID || terminal.State != "declined" {
		t.Fatalf("terminal decision result = %+v, %v", terminal, err)
	}
}

func TestMassChangeControlMapsPersistenceUncertaintyToStale(t *testing.T) {
	d, ctl := newMassControlFixture(t)
	if err := d.folder.EnableMassProtection(); err != nil {
		t.Fatal(err)
	}
	assessment, peerID := massControlAssessment(t, d.folder)
	if _, err := d.folder.AssessRemoteSnapshot(assessment); err != nil {
		t.Fatal(err)
	}
	proposal := d.folder.MassChangeStatus()
	if proposal == nil || proposal.Token == "" {
		t.Fatalf("proposal = %+v", proposal)
	}
	token := proposal.Token
	if err := os.WriteFile(filepath.Join(d.Home, "mass-change.json"), []byte(`{}`), 0o600); err != nil {
		t.Fatal(err)
	}
	request := MassChangeDecisionRequest{Direction: "inbound", PeerID: peerID, Decision: "decline", Token: token}
	_, err := ctl.RequestMassChange(context.Background(), request)
	var controlErr *ControlError
	if !errors.As(err, &controlErr) || controlErr.Code != folder.MassChangeCodePersistence || controlErr.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("uncertain persistence error = %v", err)
	}
	status, err := ctl.Status()
	if err != nil || status.MassChange == nil || status.MassChange.State != "stale" ||
		status.MassChange.Token != "" || status.MassChange.ReasonCode != folder.MassChangeCodePersistence {
		t.Fatalf("fault-projected status = %+v, %v", status, err)
	}
	code, body := rawMassControlRequest(t, ctl, http.MethodGet, "/status", "")
	if code != http.StatusOK || strings.Contains(string(body), token) {
		t.Fatalf("fault status leaked or failed: code=%d body=%s", code, body)
	}
}
