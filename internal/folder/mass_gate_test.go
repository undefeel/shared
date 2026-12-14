package folder

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

const massGateTestEpoch = "0123456789abcdef0123456789abcdef"

func newMassGateTestFolder(t *testing.T, home string) *Folder {
	t.Helper()
	root := filepath.Join(home, "root")
	state := filepath.Join(home, "index.json")
	f, err := Open(root, state, "local", nil)
	if err != nil {
		t.Fatal(err)
	}
	fastFolder(f)
	if err := f.EnableMassProtection(); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	return f
}

func massGateBaseline(count int) []FileInfo {
	baseline := make([]FileInfo, count)
	for i := range count {
		baseline[i] = *massTestFile(fmt.Sprintf("docs/item-%04d", i), fmt.Sprintf("old-%04d", i))
	}
	return baseline
}

func massGateDeleteCandidate(baseline []FileInfo, deleteCount int) ([]FileInfo, []FileInfo) {
	candidate := make([]FileInfo, len(baseline))
	for i, fi := range baseline {
		fi.Version = fi.Version.Copy()
		candidate[i] = fi
	}
	selected := make([]FileInfo, 0, deleteCount)
	for i := 0; i < deleteCount; i++ {
		candidate[i].Deleted = true
		candidate[i].Version = candidate[i].Version.Copy()
		candidate[i].Version["remote"]++
		selected = append(selected, candidate[i])
	}
	return candidate, selected
}

func massGateInboundAssessment(f *Folder, peerID string, generation uint64, baseline, candidate, selected []FileInfo) MassChangeAssessment {
	return MassChangeAssessment{
		Direction:          MassChangeInbound,
		Source:             MassChangeSourcePeer,
		BaselineGeneration: generation,
		Baseline:           baseline,
		Candidate:          candidate,
		Selected:           selected,
		PeerID:             peerID,
		PeerName:           "test peer",
		RemoteEpoch:        massGateTestEpoch,
		RemoteCursor:       41,
	}
}

func addMassGateTestFile(t *testing.T, f *Folder, name string) FileInfo {
	t.Helper()
	path := filepath.Join(f.Root, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	body := []byte("body:" + name)
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	f.mu.Lock()
	f.clock++
	fi := FileInfo{
		Name: name, Hash: fmt.Sprintf("%x", sha256.Sum256(body)), Size: int64(len(body)),
		ModTime: info.ModTime().UnixNano(), Exec: info.Mode()&0o111 != 0,
		Version: Vector{f.me: f.clock},
	}
	f.files[name] = &fi
	f.mu.Unlock()
	if err := f.saveLocked(); err != nil {
		t.Fatal(err)
	}
	fi.Version = fi.Version.Copy()
	return fi
}

// These helpers model accepted index drift during inbound recovery without
// calling the public scanner, which now correctly holds behind the exclusive gate.
func persistMassGateTestTombstone(t *testing.T, f *Folder, name string) {
	t.Helper()
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	f.mu.Lock()
	current := f.files[name]
	if current == nil {
		f.mu.Unlock()
		t.Fatalf("cannot persist test tombstone for missing file %q", name)
	}
	tombstone := *current
	tombstone.Version = current.Version.Copy()
	tombstone.Deleted = true
	tombstone.ModTime = 0
	f.clock++
	tombstone.Version[f.me] = f.clock
	f.files[name] = &tombstone
	f.mu.Unlock()
	if err := f.saveLocked(); err != nil {
		t.Fatal(err)
	}
}

func appendMassGateCandidate(records []FileInfo, additions ...FileInfo) []FileInfo {
	result := make([]FileInfo, 0, len(records)+len(additions))
	for _, fi := range records {
		fi.Version = fi.Version.Copy()
		result = append(result, fi)
	}
	for _, fi := range additions {
		fi.Version = fi.Version.Copy()
		result = append(result, fi)
	}
	return result
}

func massGateOutboundAssessment(generation uint64, baseline, candidate, selected []FileInfo) MassChangeAssessment {
	return MassChangeAssessment{
		Direction:          MassChangeOutbound,
		Source:             MassChangeSourceScan,
		BaselineGeneration: generation,
		Baseline:           baseline,
		Candidate:          candidate,
		Selected:           selected,
	}
}

func requireMassChangeCode(t *testing.T, err error, code string) {
	t.Helper()
	var massErr *MassChangeError
	if !errors.As(err, &massErr) || massErr.Code != code {
		t.Fatalf("error = %v, want MassChangeError(%s)", err, code)
	}
}

func TestMassGateDecisionLifecycle(t *testing.T) {
	home := t.TempDir()
	f := newMassGateTestFolder(t, home)
	defer func() {
		if f != nil {
			_ = f.Close()
		}
	}()

	peer := testMassPeerID()
	otherPeer := "B" + peer[1:]
	baseline := massGateBaseline(5)
	candidate, selected := massGateDeleteCandidate(baseline, 2)
	_, generation := f.DurableCursor()
	assessment := massGateInboundAssessment(f, peer, generation, baseline, candidate, selected)
	admission, err := f.AssessRemoteSnapshot(assessment)
	if err != nil || admission.State != MassChangeDecisionRequired {
		t.Fatalf("initial assessment = %+v, %v; want decision_required", admission, err)
	}
	status := f.MassChangeStatus()
	if status == nil || status.State != "awaiting_decision" || status.Token == "" {
		t.Fatalf("pending status = %+v", status)
	}
	token := status.Token

	// Concurrent retries of one exact POST must share one request ID.
	var wg sync.WaitGroup
	requests := make([]MassChangeRequest, 2)
	errs := make([]error, 2)
	for i := range requests {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			requests[i], errs[i] = f.RequestMassChangeDecision(MassChangeInbound, peer, token, MassChangeApprove)
		}(i)
	}
	wg.Wait()
	for i := range requests {
		if errs[i] != nil || requests[i].State != "revalidating" || requests[i].RequestID == "" {
			t.Fatalf("duplicate request %d = %+v, %v", i, requests[i], errs[i])
		}
	}
	if requests[0].RequestID != requests[1].RequestID {
		t.Fatalf("duplicate POST IDs differ: %q, %q", requests[0].RequestID, requests[1].RequestID)
	}
	requestID := requests[0].RequestID
	if got, err := f.MassChangeDecisionResult(requestID); err != nil || got.State != "pending" {
		t.Fatalf("initial GET = %+v, %v", got, err)
	}
	if got, ok := f.PendingMassChangeRequest(); !ok || got.PeerID != peer || got.RequestID != requestID || got.Decision != MassChangeApprove {
		t.Fatalf("pending owner = %+v, %v", got, ok)
	}
	if _, err := f.RequestMassChangeDecision(MassChangeInbound, peer, token, MassChangeDecline); err == nil {
		t.Fatal("opposite decision for one token was accepted")
	} else {
		requireMassChangeCode(t, err, MassChangeCodeConflict)
	}
	if _, err := f.AssessRemoteSnapshot(massGateInboundAssessment(f, otherPeer, generation, baseline, candidate, selected)); err == nil {
		t.Fatal("unrelated peer replaced the outstanding proposal")
	} else {
		requireMassChangeCode(t, err, MassChangeCodeBusy)
	}
	if _, err := f.RequestMassChangeDecision(MassChangeInbound, otherPeer, token, MassChangeApprove); err == nil {
		t.Fatal("another peer consumed the pending token")
	} else {
		requireMassChangeCode(t, err, MassChangeCodeStale)
	}

	// A changed full candidate invalidates the accepted request and rotates the
	// token; the old request never turns into a permit.
	changed := append([]FileInfo(nil), candidate...)
	changed[4].Hash = "corrected-candidate"
	changedAssessment := massGateInboundAssessment(f, peer, generation, baseline, changed, selected)
	admission, err = f.AssessRemoteSnapshot(changedAssessment)
	if err != nil || admission.State != MassChangeDecisionRequired {
		t.Fatalf("changed assessment = %+v, %v", admission, err)
	}
	if result, err := f.MassChangeDecisionResult(requestID); err != nil || result.State != "stale" || result.ErrorCode != MassChangeCodeStale {
		t.Fatalf("stale GET = %+v, %v", result, err)
	}
	status = f.MassChangeStatus()
	if status == nil || status.State != "awaiting_decision" || status.Token == "" || status.Token == token {
		t.Fatalf("rotated status = %+v", status)
	}
	declineToken := status.Token
	decline, err := f.RequestMassChangeDecision(MassChangeInbound, peer, declineToken, MassChangeDecline)
	if err != nil || decline.State != "revalidating" {
		t.Fatalf("decline POST = %+v, %v", decline, err)
	}
	if _, err := f.AssessRemoteSnapshot(changedAssessment); err == nil {
		t.Fatal("fresh assessment did not durably enforce decline")
	} else {
		requireMassChangeCode(t, err, MassChangeCodeDeclined)
	}
	if result, err := f.MassChangeDecisionResult(decline.RequestID); err != nil || result.State != "declined" {
		t.Fatalf("decline GET = %+v, %v", result, err)
	}
	status = f.MassChangeStatus()
	if status == nil || status.State != "declined" || status.Token != "" {
		t.Fatalf("declined status = %+v", status)
	}

	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	f = newMassGateTestFolder(t, home)
	status = f.MassChangeStatus()
	if status == nil || status.State != "declined" || status.Token != "" {
		t.Fatalf("reopened decline status = %+v", status)
	}
	if _, err := f.AssessRemoteSnapshot(changedAssessment); err == nil {
		t.Fatal("declined exact candidate was not blocked after reopen")
	} else {
		requireMassChangeCode(t, err, MassChangeCodeDeclined)
	}
}

func TestMassGateInterruptedApplyReopen(t *testing.T) {
	home := t.TempDir()
	root := filepath.Join(home, "root")
	f := newMassGateTestFolder(t, home)
	defer func() {
		if f != nil {
			_ = f.Close()
		}
	}()
	for i := range 6 {
		name := filepath.Join(root, fmt.Sprintf("item-%02d", i))
		if err := os.WriteFile(name, []byte(fmt.Sprintf("body-%d", i)), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	baseline, _ := f.Snapshot()
	baseline = liveMassRecords(baseline)
	_, generation := f.DurableCursor()
	candidate, selected := massGateDeleteCandidate(baseline, 2)
	peer := testMassPeerID()
	assessment := massGateInboundAssessment(f, peer, generation, baseline, candidate, selected)
	if got, err := f.AssessRemoteSnapshot(assessment); err != nil || got.State != MassChangeDecisionRequired {
		t.Fatalf("proposal = %+v, %v", got, err)
	}
	firstToken := f.MassChangeStatus().Token
	request, err := f.RequestMassChangeDecision(MassChangeInbound, peer, firstToken, MassChangeApprove)
	if err != nil {
		t.Fatal(err)
	}
	admission, err := f.AssessRemoteSnapshot(assessment)
	if err != nil || admission.State != MassChangePermitGranted || admission.Permit == nil {
		t.Fatalf("initial approved assessment = %+v, %v", admission, err)
	}

	// One operation reaches disk/index, then the process exits with applying
	// durable. Startup must turn it into interrupted_apply, not resume it.
	firstPath := filepath.Join(root, filepath.FromSlash(candidate[0].Name))
	if err := os.Remove(firstPath); err != nil {
		t.Fatal(err)
	}
	persistMassGateTestTombstone(t, f, candidate[0].Name)
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	f = newMassGateTestFolder(t, home)
	status := f.MassChangeStatus()
	if status == nil || status.State != "interrupted_apply" || status.Token != "" {
		t.Fatalf("reopened applying status = %+v", status)
	}

	extra1 := addMassGateTestFile(t, f, "docs/benign-1")
	remaining, _ := f.Snapshot()
	remaining = liveMassRecords(remaining)
	_, generation = f.DurableCursor()
	candidate1 := appendMassGateCandidate(candidate, extra1)
	remainingAssessment := massGateInboundAssessment(f, peer, generation, remaining, candidate1, []FileInfo{candidate[1]})
	remainingAssessment.RemoteCursor++
	admission, err = f.AssessRemoteSnapshot(remainingAssessment)
	if err != nil || admission.State != MassChangeDecisionRequired {
		t.Fatalf("changed-cursor interrupted remainder = %+v, %v", admission, err)
	}
	status = f.MassChangeStatus()
	if status == nil || status.Token == "" || status.Token == firstToken || status.DeleteCount != 1 {
		t.Fatalf("fresh remainder proposal = %+v", status)
	}
	record, err := f.readMassRecord()
	if err != nil || record == nil || record.Source != "interrupted_apply" {
		t.Fatalf("interrupted provenance after re-proposal = %+v, %v", record, err)
	}
	firstFreshToken := status.Token

	// Another benign addition changes the full candidate while the proposal is
	// still awaiting a decision; it must replace the token, not clear the gate.
	extra2 := addMassGateTestFile(t, f, "docs/benign-2")
	remaining, _ = f.Snapshot()
	remaining = liveMassRecords(remaining)
	_, generation = f.DurableCursor()
	candidate2 := appendMassGateCandidate(candidate1, extra2)
	assessment2 := massGateInboundAssessment(f, peer, generation, remaining, candidate2, []FileInfo{candidate[1]})
	assessment2.RemoteCursor++
	assessment2.RemoteCursor++
	admission, err = f.AssessRemoteSnapshot(assessment2)
	if err != nil || admission.State != MassChangeDecisionRequired {
		t.Fatalf("second awaiting-decision change = %+v, %v", admission, err)
	}
	status = f.MassChangeStatus()
	if status == nil || status.Token == "" || status.Token == firstFreshToken {
		t.Fatalf("second change did not rotate token: %+v", status)
	}
	if record, err = f.readMassRecord(); err != nil || record == nil || record.Source != "interrupted_apply" {
		t.Fatalf("provenance after second proposal = %+v, %v", record, err)
	}

	// A further index change makes the awaiting record stale at restart, but
	// interrupted provenance must survive and force another decision.
	extra3 := addMassGateTestFile(t, f, "docs/benign-3")
	remaining, _ = f.Snapshot()
	remaining = liveMassRecords(remaining)
	_, generation = f.DurableCursor()
	candidate3 := appendMassGateCandidate(candidate2, extra3)
	assessment3 := massGateInboundAssessment(f, peer, generation, remaining, candidate3, []FileInfo{candidate[1]})
	assessment3.RemoteCursor += 3
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	f = newMassGateTestFolder(t, home)
	status = f.MassChangeStatus()
	if status == nil || status.State != "stale" || status.Token != "" {
		t.Fatalf("reopened changed interrupted proposal = %+v", status)
	}
	if record, err = f.readMassRecord(); err != nil || record == nil || record.Source != "interrupted_apply" {
		t.Fatalf("stale restart lost interrupted provenance = %+v, %v", record, err)
	}
	admission, err = f.AssessRemoteSnapshot(assessment3)
	if err != nil || admission.State != MassChangeDecisionRequired {
		t.Fatalf("stale interrupted revalidation = %+v, %v", admission, err)
	}
	status = f.MassChangeStatus()
	if status == nil || status.Token == "" || status.Token == firstFreshToken {
		t.Fatalf("stale interrupted re-proposal = %+v", status)
	}

	if _, err := f.RequestMassChangeDecision(MassChangeInbound, peer, firstFreshToken, MassChangeApprove); err == nil {
		t.Fatal("superseded proposal token was accepted")
	} else {
		requireMassChangeCode(t, err, MassChangeCodeStale)
	}

	// A request for this exact proposal becomes stale when another full snapshot
	// changes; the still-destructive remainder must get a third fresh token.
	request, err = f.RequestMassChangeDecision(MassChangeInbound, peer, status.Token, MassChangeApprove)
	if err != nil {
		t.Fatal(err)
	}
	extra4 := addMassGateTestFile(t, f, "docs/benign-4")
	remaining, _ = f.Snapshot()
	remaining = liveMassRecords(remaining)
	_, generation = f.DurableCursor()
	candidate4 := appendMassGateCandidate(candidate3, extra4)
	assessment4 := massGateInboundAssessment(f, peer, generation, remaining, candidate4, []FileInfo{candidate[1]})
	assessment4.RemoteCursor += 4
	admission, err = f.AssessRemoteSnapshot(assessment4)
	if err != nil || admission.State != MassChangeDecisionRequired {
		t.Fatalf("changed requested interrupted candidate = %+v, %v", admission, err)
	}
	if result, err := f.MassChangeDecisionResult(request.RequestID); err != nil || result.State != "stale" {
		t.Fatalf("changed request result = %+v, %v", result, err)
	}
	if _, err := f.RequestMassChangeDecision(MassChangeInbound, peer, status.Token, MassChangeApprove); err == nil {
		t.Fatal("stale request token was accepted again")
	} else {
		requireMassChangeCode(t, err, MassChangeCodeStale)
	}
	status = f.MassChangeStatus()
	declinedToken := status.Token
	declinedRequest, err := f.RequestMassChangeDecision(MassChangeInbound, peer, declinedToken, MassChangeDecline)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.AssessRemoteSnapshot(assessment4); err == nil {
		t.Fatal("fresh decline was not enforced")
	} else {
		requireMassChangeCode(t, err, MassChangeCodeDeclined)
	}
	if record, err = f.readMassRecord(); err != nil || record == nil || record.Source != "interrupted_apply" || record.Status.State != "declined" {
		t.Fatalf("declined interrupted provenance = %+v, %v", record, err)
	}
	if result, err := f.MassChangeDecisionResult(declinedRequest.RequestID); err != nil || result.State != "declined" {
		t.Fatalf("declined interrupted request = %+v, %v", result, err)
	}

	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	f = newMassGateTestFolder(t, home)
	status = f.MassChangeStatus()
	if status == nil || status.State != "declined" || status.Token != "" {
		t.Fatalf("reopened interrupted decline = %+v", status)
	}
	if record, err = f.readMassRecord(); err != nil || record == nil || record.Source != "interrupted_apply" {
		t.Fatalf("declined restart lost interrupted provenance = %+v, %v", record, err)
	}
	if _, err := f.AssessRemoteSnapshot(assessment4); err == nil {
		t.Fatal("reopened interrupted decline was not enforced")
	} else {
		requireMassChangeCode(t, err, MassChangeCodeDeclined)
	}

	// Drift after a durable decline still requires a decision below threshold.
	extra5 := addMassGateTestFile(t, f, "docs/benign-5")
	remaining, _ = f.Snapshot()
	remaining = liveMassRecords(remaining)
	_, generation = f.DurableCursor()
	candidate5 := appendMassGateCandidate(candidate4, extra5)
	assessment5 := massGateInboundAssessment(f, peer, generation, remaining, candidate5, []FileInfo{candidate[1]})
	assessment5.RemoteCursor += 5
	admission, err = f.AssessRemoteSnapshot(assessment5)
	if err != nil || admission.State != MassChangeDecisionRequired {
		t.Fatalf("post-decline interrupted remainder = %+v, %v", admission, err)
	}
	status = f.MassChangeStatus()
	if status == nil || status.Token == "" || status.Token == declinedToken {
		t.Fatalf("post-decline proposal = %+v", status)
	}
	if record, err = f.readMassRecord(); err != nil || record == nil || record.Source != "interrupted_apply" {
		t.Fatalf("post-decline provenance = %+v, %v", record, err)
	}
	historyDecisionToken := status.Token
	request, err = f.RequestMassChangeDecision(MassChangeInbound, peer, historyDecisionToken, MassChangeApprove)
	if err != nil {
		t.Fatal(err)
	}
	admission, err = f.AssessRemoteSnapshot(assessment5)
	if err != nil || admission.State != MassChangePermitGranted || admission.Permit == nil {
		t.Fatalf("fresh interrupted approval = %+v, %v", admission, err)
	}
	if err := f.MarkMassChangeWaitingForHistory(admission.Permit); err != nil {
		t.Fatal(err)
	}
	if record, err = f.readMassRecord(); err != nil || record == nil || record.Source != "interrupted_apply" || record.Status.State != "waiting_for_history" {
		t.Fatalf("history wait lost interrupted provenance = %+v, %v", record, err)
	}

	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	f = newMassGateTestFolder(t, home)
	status = f.MassChangeStatus()
	if status == nil || status.State != "awaiting_decision" || status.Token == "" || status.Token == historyDecisionToken {
		t.Fatalf("reopened history wait = %+v", status)
	}
	if record, err = f.readMassRecord(); err != nil || record == nil || record.Source != "interrupted_apply" {
		t.Fatalf("reopened history provenance = %+v, %v", record, err)
	}
	admission, err = f.AssessRemoteSnapshot(assessment5)
	if err != nil || admission.State != MassChangeDecisionRequired {
		t.Fatalf("reopened interrupted assessment = %+v, %v", admission, err)
	}
	status = f.MassChangeStatus()
	freshToken := status.Token
	if freshToken == "" {
		t.Fatal("reopened assessment lost fresh token")
	}
	freshRequest, err := f.RequestMassChangeDecision(MassChangeInbound, peer, freshToken, MassChangeApprove)
	if err != nil {
		t.Fatal(err)
	}
	admission, err = f.AssessRemoteSnapshot(assessment5)
	if err != nil || admission.State != MassChangePermitGranted || admission.Permit == nil {
		t.Fatalf("revalidated history-wait approval = %+v, %v", admission, err)
	}

	secondPath := filepath.Join(root, filepath.FromSlash(candidate[1].Name))
	if err := os.Remove(secondPath); err != nil {
		t.Fatal(err)
	}
	persistMassGateTestTombstone(t, f, candidate[1].Name)
	completedBaseline, _ := f.Snapshot()
	completedBaseline = liveMassRecords(completedBaseline)
	_, completedGeneration := f.DurableCursor()
	completed := massGateInboundAssessment(f, peer, completedGeneration, completedBaseline, candidate5, nil)
	completed.RemoteCursor = assessment5.RemoteCursor
	if err := f.CompleteMassChange(admission.Permit, completed); err != nil {
		t.Fatal(err)
	}
	if result, err := f.MassChangeDecisionResult(freshRequest.RequestID); err != nil || result.State != "approved" {
		t.Fatalf("completed interrupted request GET = %+v, %v", result, err)
	}
	if f.MassChangeStatus() != nil {
		t.Fatal("completed exact candidate left sidecar status")
	}

	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	f = newMassGateTestFolder(t, home)
	completedBaseline, _ = f.Snapshot()
	completedBaseline = liveMassRecords(completedBaseline)
	_, completedGeneration = f.DurableCursor()
	completed = massGateInboundAssessment(f, peer, completedGeneration, completedBaseline, candidate5, nil)
	completed.RemoteCursor = assessment5.RemoteCursor
	admission, err = f.AssessRemoteSnapshot(completed)
	if err != nil || admission.State != MassChangeAllowed {
		t.Fatalf("completed candidate repeated decision: %+v, %v", admission, err)
	}
}

func TestMassGateInterruptedNoWorkReopen(t *testing.T) {
	home := t.TempDir()
	root := filepath.Join(home, "root")
	f := newMassGateTestFolder(t, home)
	defer func() {
		if f != nil {
			_ = f.Close()
		}
	}()
	for i := range 6 {
		name := filepath.Join(root, fmt.Sprintf("item-%02d", i))
		if err := os.WriteFile(name, []byte(fmt.Sprintf("body-%d", i)), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	baseline, _ := f.Snapshot()
	baseline = liveMassRecords(baseline)
	_, generation := f.DurableCursor()
	candidate, selected := massGateDeleteCandidate(baseline, 2)
	peer := testMassPeerID()
	assessment := massGateInboundAssessment(f, peer, generation, baseline, candidate, selected)
	admission, err := f.AssessRemoteSnapshot(assessment)
	if err != nil || admission.State != MassChangeDecisionRequired {
		t.Fatalf("initial no-work proposal = %+v, %v", admission, err)
	}
	status := f.MassChangeStatus()
	request, err := f.RequestMassChangeDecision(MassChangeInbound, peer, status.Token, MassChangeApprove)
	if err != nil {
		t.Fatal(err)
	}
	admission, err = f.AssessRemoteSnapshot(assessment)
	if err != nil || admission.State != MassChangePermitGranted || admission.Permit == nil {
		t.Fatalf("initial no-work approval = %+v, %v", admission, err)
	}
	for _, selectedFile := range selected {
		if err := os.Remove(filepath.Join(root, filepath.FromSlash(selectedFile.Name))); err != nil {
			t.Fatal(err)
		}
		persistMassGateTestTombstone(t, f, selectedFile.Name)
	}
	extra := addMassGateTestFile(t, f, "docs/benign-after-apply")
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	f = newMassGateTestFolder(t, home)
	status = f.MassChangeStatus()
	if status == nil || status.State != "interrupted_apply" || status.Token != "" {
		t.Fatalf("reopened fully-applied status = %+v", status)
	}
	current, _ := f.Snapshot()
	current = liveMassRecords(current)
	_, generation = f.DurableCursor()
	fullCandidate := appendMassGateCandidate(candidate, extra)
	reconciled := massGateInboundAssessment(f, peer, generation, current, fullCandidate, nil)
	reconciled.RemoteCursor++
	admission, err = f.AssessRemoteSnapshot(reconciled)
	if err != nil || admission.State != MassChangeAllowed {
		t.Fatalf("full no-work reconciliation = %+v, %v", admission, err)
	}
	if f.MassChangeStatus() != nil {
		t.Fatal("no-work reconciliation did not clear interrupted evidence")
	}
	if result, err := f.MassChangeDecisionResult(request.RequestID); err == nil && result.State == "approved" {
		t.Fatal("interrupted request was reported approved without completion")
	}
}

func TestMassGateDurabilityFailures(t *testing.T) {
	home := t.TempDir()
	f := newMassGateTestFolder(t, home)
	defer func() {
		if f != nil {
			_ = f.Close()
		}
	}()
	for i := range 5 {
		name := filepath.Join(f.Root, "docs", fmt.Sprintf("item-%04d", i))
		if err := os.MkdirAll(filepath.Dir(name), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, []byte(fmt.Sprintf("body-%d", i)), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	snapshot, _ := f.Snapshot()
	candidate := liveMassRecords(snapshot)
	if len(candidate) != 5 {
		t.Fatalf("initial candidate files = %d, want 5", len(candidate))
	}
	baseline := make([]FileInfo, len(candidate))
	for i, fi := range candidate {
		fi.Version = fi.Version.Copy()
		baseline[i] = fi
		if i < 2 {
			baseline[i].Hash = fmt.Sprintf("prior-%04d", i)
		}
	}
	selected := []FileInfo{candidate[0], candidate[1]}
	_, generation := f.DurableCursor()
	assessment := massGateOutboundAssessment(generation, baseline, candidate, selected)

	f.persistHooks.syncFile = func(*os.File) error { return errors.New("before replacement") }
	if _, err := f.AssessOutboundCandidate(assessment); err == nil {
		t.Fatal("pre-replacement persistence failure was ignored")
	} else {
		requireMassChangeCode(t, err, MassChangeCodePersistence)
	}
	if f.MassChangeStatus() != nil {
		t.Fatal("proposal token became visible after failed pre-replacement write")
	}
	if _, err := os.Stat(f.massRecordPath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed pre-replacement write left sidecar: %v", err)
	}
	f.persistHooks.syncFile = nil
	if _, err := f.AssessOutboundCandidate(assessment); err == nil {
		t.Fatal("ambiguous write reconciliation did not deny this assessment")
	} else {
		requireMassChangeCode(t, err, MassChangeCodePersistence)
	}
	admission, err := f.AssessOutboundCandidate(assessment)
	if err != nil || admission.State != MassChangeDecisionRequired {
		t.Fatalf("proposal after reconciliation = %+v, %v", admission, err)
	}
	originalToken := f.MassChangeStatus().Token
	oldRecord, err := f.readMassRecord()
	if err != nil || oldRecord == nil {
		t.Fatalf("read initial proposal = %#v, %v", oldRecord, err)
	}

	changed := append([]FileInfo(nil), candidate...)
	changed[4].Hash = "changed-after-proposal"
	changedAssessment := massGateOutboundAssessment(generation, baseline, changed, selected)
	failSync := true
	f.persistHooks.syncDir = func(*os.File) error {
		if failSync {
			failSync = false
			return errors.New("after replacement")
		}
		return nil
	}
	if _, err := f.AssessOutboundCandidate(changedAssessment); err == nil {
		t.Fatal("post-rename sync failure was ignored")
	} else {
		requireMassChangeCode(t, err, MassChangeCodePersistence)
	}
	if status := f.MassChangeStatus(); status == nil || status.Token != "" {
		t.Fatalf("token exposed during ambiguous replacement: %+v", status)
	}
	restored, err := f.readMassRecord()
	if err != nil || restored == nil || restored.CandidateDigest != oldRecord.CandidateDigest {
		t.Fatalf("old proposal evidence was not restored: %#v, %v", restored, err)
	}
	f.persistHooks.syncDir = nil
	if _, err := f.AssessOutboundCandidate(assessment); err == nil {
		t.Fatal("post-rename reconciliation did not deny the first retry")
	} else {
		requireMassChangeCode(t, err, MassChangeCodePersistence)
	}
	admission, err = f.AssessOutboundCandidate(assessment)
	if err != nil || admission.State != MassChangeDecisionRequired || f.MassChangeStatus().Token != originalToken {
		t.Fatalf("restored unchanged proposal = %+v, %v", admission, err)
	}

	request, err := f.RequestMassChangeDecision(MassChangeOutbound, "", originalToken, MassChangeApprove)
	if err != nil {
		t.Fatal(err)
	}
	admission, err = f.AssessOutboundCandidate(assessment)
	if err != nil || admission.Permit == nil {
		t.Fatalf("outbound approval assessment = %+v, %v", admission, err)
	}
	if err := f.save(); err != nil {
		t.Fatal(err)
	}
	failSync = true
	f.persistHooks.syncDir = func(*os.File) error {
		if failSync {
			failSync = false
			return errors.New("after clear")
		}
		return nil
	}
	if err := f.CompleteMassChange(admission.Permit, assessment); err == nil {
		t.Fatal("ambiguous sidecar clear was reported successful")
	} else {
		requireMassChangeCode(t, err, MassChangeCodePersistence)
	}
	if result, err := f.MassChangeDecisionResult(request.RequestID); err != nil || result.State != "pending" {
		t.Fatalf("failed completion GET = %+v, %v", result, err)
	}
	if record, err := f.readMassRecord(); err != nil || record == nil {
		t.Fatalf("failed clear lost sidecar evidence: %#v, %v", record, err)
	}
	f.persistHooks.syncDir = nil
	if _, err := f.AssessOutboundCandidate(assessment); err == nil {
		t.Fatal("ambiguous clear reconciliation permitted progress")
	} else {
		requireMassChangeCode(t, err, MassChangeCodePersistence)
	}

	corruptHome := t.TempDir()
	corrupt := newMassGateTestFolderWithoutEnable(t, corruptHome)
	corruptPath := corrupt.massRecordPath()
	bad := []byte("{not-json")
	if err := os.WriteFile(corruptPath, bad, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := corrupt.EnableMassProtection(); err == nil {
		t.Fatal("corrupt sidecar enabled mass protection")
	} else {
		requireMassChangeCode(t, err, MassChangeCodePersistence)
	}
	got, err := os.ReadFile(corruptPath)
	if err != nil || string(got) != string(bad) {
		t.Fatalf("corrupt evidence was modified: %q, %v", got, err)
	}
	if err := corrupt.Close(); err != nil {
		t.Fatal(err)
	}
}

func newMassGateTestFolderWithoutEnable(t *testing.T, home string) *Folder {
	t.Helper()
	f, err := Open(filepath.Join(home, "root"), filepath.Join(home, "index.json"), "local", nil)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func liveMassRecords(records []FileInfo) []FileInfo {
	live := make([]FileInfo, 0, len(records))
	for _, fi := range records {
		if !fi.Deleted {
			live = append(live, fi)
		}
	}
	return live
}
