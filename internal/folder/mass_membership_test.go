package folder

import (
	"context"
	"encoding/base32"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"sharedir/internal/identity"
)

func interruptedMassRemovalFixture(t *testing.T) (*Folder, string, string, string, []FileInfo, string, *InboundSnapshotEvidence, []FileInfo) {
	t.Helper()
	home := t.TempDir()
	f := newMassGateTestFolder(t, home)
	t.Cleanup(func() { _ = f.Close() })
	peerID := testMassPeerID()
	otherPeer := "B" + peerID[1:]
	if err := f.SetPeers([]string{peerID, otherPeer}); err != nil {
		t.Fatal(err)
	}
	for i := range 5 {
		name := filepath.ToSlash(filepath.Join("docs", fmt.Sprintf("item-%02d.txt", i)))
		writeScanMassFile(t, f.Root, name, []byte(fmt.Sprintf("baseline-%02d", i)))
	}
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	baseline, _ := f.Snapshot()
	baseline = liveMassRecords(baseline)
	decisionPeer := identity.ShortID(peerID)
	unchanged, safeEvidence, err := f.AssessInboundSnapshot(
		peerID, "test peer", decisionPeer, massGateTestEpoch, 41, true, true, false, baseline,
	)
	if err != nil || unchanged.State != MassChangeAllowed || safeEvidence == nil {
		t.Fatalf("initial complete reset = %+v, evidence=%v, err=%v", unchanged, safeEvidence != nil, err)
	}
	if err := f.ValidateInboundSnapshotMembership(safeEvidence); err != nil {
		t.Fatalf("fresh evidence failed membership validation: %v", err)
	}

	candidate, selected := massGateDeleteCandidate(baseline, 2)
	admission, _, err := f.AssessInboundSnapshot(
		peerID, "test peer", decisionPeer, massGateTestEpoch, 42, true, true, false, candidate,
	)
	if err != nil || admission.State != MassChangeDecisionRequired {
		t.Fatalf("create interrupted-work decision: %+v, %v", admission, err)
	}
	status := f.MassChangeStatus()
	if status == nil || status.Token == "" {
		t.Fatalf("missing decision token: %+v", status)
	}
	oldToken := status.Token
	if _, err := f.RequestMassChangeDecision(MassChangeInbound, peerID, oldToken, MassChangeApprove); err != nil {
		t.Fatal(err)
	}
	admission, evidence, err := f.AssessInboundSnapshot(
		peerID, "test peer", decisionPeer, massGateTestEpoch, 42, true, true, false, candidate,
	)
	if err != nil || admission.State != MassChangePermitGranted || evidence == nil || len(selected) == 0 {
		t.Fatalf("approved inbound assessment: %+v, evidence=%v, err=%v", admission, evidence != nil, err)
	}
	if err := f.BeginPeerRemoval(peerID); err != nil {
		t.Fatalf("publish removal barrier: %v", err)
	}
	if !f.PeerRemovalPending(peerID) {
		t.Fatal("removal barrier was not visible")
	}
	if err := f.ReconcilePeerMembership(nil); err != nil {
		t.Fatalf("commit exact removal: %v", err)
	}
	if _, _, members := f.PeerACKState(); len(members) != 0 {
		t.Fatalf("exact removal left members: %v", members)
	}
	if err := f.ValidateInboundSnapshotEvidence(evidence, peerID, decisionPeer, "remote-epoch", 42, selected[0]); err == nil {
		t.Fatal("old authorized evidence survived removal")
	}
	if err := f.ValidateInboundSnapshotMembership(safeEvidence); err == nil {
		t.Fatal("old ordinary evidence survived removal")
	}
	if _, err := f.RequestMassChangeDecision(MassChangeInbound, peerID, oldToken, MassChangeDecline); !isMassChangeCode(err, MassChangeCodeStale) {
		t.Fatalf("old token after removal = %v, want stale", err)
	}
	return f, home, peerID, otherPeer, baseline, oldToken, safeEvidence, selected
}

func TestMassMembershipRemovalFencesInterruptedWorkAndRebindsFreshDecision(t *testing.T) {
	f, _, peerID, otherPeer, baseline, oldToken, oldEvidence, _ := interruptedMassRemovalFixture(t)
	if err := f.RevalidateOutbound(context.Background()); err != nil {
		t.Fatalf("dormant fence blocked outbound revalidation: %v", err)
	}
	if err := f.ReconcilePeerMembership([]string{otherPeer}); err != nil {
		t.Fatal(err)
	}
	ordinary, _, err := f.AssessInboundSnapshot(
		otherPeer, "other peer", identity.ShortID(otherPeer), massGateTestEpoch, 1, true, true, false, baseline,
	)
	if err != nil || ordinary.State != MassChangeAllowed {
		t.Fatalf("dormant fence blocked unrelated peer: %+v, %v", ordinary, err)
	}
	if err := f.ReconcilePeerMembership([]string{peerID, otherPeer}); err != nil {
		t.Fatal(err)
	}
	if err := f.ValidateInboundSnapshotMembership(oldEvidence); err == nil {
		t.Fatal("same-ID re-pair revived pre-removal evidence")
	}
	candidate, selected := massGateDeleteCandidate(baseline, 1)
	admission, _, err := f.AssessInboundSnapshot(
		peerID, "test peer", identity.ShortID(peerID), massGateTestEpoch, 7, true, true, false, candidate,
	)
	if err != nil || admission.State != MassChangeDecisionRequired {
		t.Fatalf("below-threshold re-pair did not require fresh decision: %+v, %v", admission, err)
	}
	status := f.MassChangeStatus()
	if status == nil || status.State != "awaiting_decision" ||
		status.Token == "" || status.Token == oldToken || status.DeleteCount != len(selected) || status.DeleteCount != 1 {
		t.Fatalf("fresh interrupted-work proposal = %+v", status)
	}
	doc, legacy, err := f.readMassDocument()
	if err != nil || legacy || doc == nil || doc.Active == nil ||
		doc.Active.Source != "interrupted_apply" || containsMassFence(doc.Fences, peerID) {
		t.Fatalf("fence was not atomically replaced by the active proposal: doc=%+v legacy=%v err=%v", doc, legacy, err)
	}
}

func TestMassMembershipNoWorkResetConsumesDormantFence(t *testing.T) {
	f, _, peerID, _, baseline, _, _, _ := interruptedMassRemovalFixture(t)
	if err := f.ReconcilePeerMembership([]string{peerID}); err != nil {
		t.Fatal(err)
	}
	admission, _, err := f.AssessInboundSnapshot(
		peerID, "test peer", identity.ShortID(peerID), massGateTestEpoch, 9, true, true, false, baseline,
	)
	if err != nil || admission.State != MassChangeAllowed {
		t.Fatalf("complete no-work re-pair snapshot = %+v, %v", admission, err)
	}
	doc, legacy, err := f.readMassDocument()
	if err != nil || legacy || doc != nil &&
		(containsMassFence(doc.Fences, peerID) || doc.Active != nil) {
		t.Fatalf("verified no-work snapshot did not consume fence: doc=%+v legacy=%v err=%v", doc, legacy, err)
	}
}

func numberedMassPeerID(n uint32) string {
	raw := make([]byte, 32)
	binary.BigEndian.PutUint32(raw[:4], n)
	return base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(raw)
}

func numberedMassFences(except string, count int) []string {
	fences := make([]string, 0, count)
	for n := uint32(1); len(fences) < count; n++ {
		id := numberedMassPeerID(n)
		if id != except {
			fences = append(fences, id)
		}
	}
	sort.Strings(fences)
	return fences
}

func setMassFencesForTest(t *testing.T, f *Folder, fences []string) {
	t.Helper()
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	prior := cloneMassDocument(f.massDoc)
	next := cloneMassDocument(prior)
	next.Fences = append([]string{}, fences...)
	if err := f.persistMassDocumentLocked(prior, next, false); err != nil {
		t.Fatal(err)
	}
}

func TestMassMembershipFenceCapacityFailsClosedAcrossRestart(t *testing.T) {
	f, home, peerID, _, baseline, _, _, _ := interruptedMassRemovalFixture(t)
	fences := numberedMassFences(peerID, massDocumentMaxFences-1)
	fences = append(fences, peerID)
	sort.Strings(fences)
	setMassFencesForTest(t, f, fences)
	if err := f.ReconcilePeerMembership([]string{peerID}); err != nil {
		t.Fatal(err)
	}

	candidate, selected := massGateDeleteCandidate(baseline, 1)
	decisionPeer := identity.ShortID(peerID)
	admission, _, err := f.AssessInboundSnapshot(
		peerID, "test peer", decisionPeer, massGateTestEpoch, 11, true, true, false, candidate,
	)
	if err != nil || admission.State != MassChangeDecisionRequired || len(selected) != 1 {
		t.Fatalf("fenced candidate did not require a decision: %+v, %v", admission, err)
	}
	status := f.MassChangeStatus()
	if status == nil {
		t.Fatal("missing interrupted-work proposal")
	}
	if _, err := f.RequestMassChangeDecision(MassChangeInbound, peerID, status.Token, MassChangeApprove); err != nil {
		t.Fatal(err)
	}
	admission, _, err = f.AssessInboundSnapshot(
		peerID, "test peer", decisionPeer, massGateTestEpoch, 11, true, true, false, candidate,
	)
	if err != nil || admission.State != MassChangePermitGranted {
		t.Fatalf("approved interrupted candidate: %+v, %v", admission, err)
	}
	doc, legacy, err := f.readMassDocument()
	if err != nil || legacy || doc == nil || len(doc.Fences) != massDocumentMaxFences-1 {
		t.Fatalf("fence consumption before capacity test: fences=%d legacy=%v err=%v", len(doc.Fences), legacy, err)
	}
	doc.Fences = append(doc.Fences, numberedMassPeerID(100000))
	sort.Strings(doc.Fences)
	setMassFencesForTest(t, f, doc.Fences)
	if err := f.BeginPeerRemoval(peerID); err != nil {
		t.Fatal(err)
	}
	if err := f.ReconcilePeerMembership(nil); !errors.Is(err, ErrMassDocumentCapacity) {
		t.Fatalf("capacity-exhausted removal error = %v, want ErrMassDocumentCapacity", err)
	}
	if f.MassProtectionHealthy() {
		t.Fatal("capacity exhaustion left peer protection healthy")
	}
	if _, _, members := f.PeerACKState(); len(members) != 0 {
		t.Fatalf("capacity exhaustion retained revoked members: %v", members)
	}
	doc, legacy, err = f.readMassDocument()
	if err != nil || legacy || doc == nil || len(doc.Fences) != massDocumentMaxFences ||
		doc.Active == nil || doc.RemovalIntent != peerID {
		t.Fatalf("capacity failure discarded evidence or barrier: doc=%+v legacy=%v err=%v", doc, legacy, err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := newMassGateTestFolder(t, home)
	if err := reopened.ReconcilePeerMembership(nil); !errors.Is(err, ErrMassDocumentCapacity) {
		t.Fatalf("restart retry error = %v, want ErrMassDocumentCapacity", err)
	}
	if reopened.MassProtectionHealthy() {
		t.Fatal("restart retry enabled synchronization at the fence bound")
	}
	defer reopened.Close()
	recovered, legacy, err := reopened.readMassDocument()
	if err != nil || legacy || recovered == nil || len(recovered.Fences) != massDocumentMaxFences ||
		recovered.Active == nil || recovered.Active.Status.State != "interrupted_apply" ||
		recovered.RemovalIntent != peerID {
		t.Fatalf("restart did not retain fail-closed evidence: doc=%+v legacy=%v err=%v", recovered, legacy, err)
	}
	if err := reopened.ReconcilePeerMembership([]string{peerID}); err != nil {
		t.Fatalf("same-ID re-pair at fence capacity: %v", err)
	}
	status = reopened.MassChangeStatus()
	if status == nil || status.State != "interrupted_apply" || status.Token != "" {
		t.Fatalf("same-ID re-pair cleared capacity-blocked interruption: %+v", status)
	}
}

func TestMassMembershipSameSetReconciliationDoesNotRewriteDecision(t *testing.T) {
	f := newMassGateTestFolder(t, t.TempDir())
	defer f.Close()
	peerID := testMassPeerID()
	if err := f.SetPeers([]string{peerID}); err != nil {
		t.Fatal(err)
	}
	for i := range 5 {
		name := filepath.ToSlash(filepath.Join("docs", fmt.Sprintf("stable-%02d.txt", i)))
		writeScanMassFile(t, f.Root, name, []byte(fmt.Sprintf("stable-%02d", i)))
	}
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	baseline, _ := f.Snapshot()
	baseline = liveMassRecords(baseline)
	candidate, _ := massGateDeleteCandidate(baseline, 2)
	admission, _, err := f.AssessInboundSnapshot(
		peerID, "test peer", identity.ShortID(peerID), massGateTestEpoch, 21, true, true, false, candidate,
	)
	if err != nil || admission.State != MassChangeDecisionRequired {
		t.Fatalf("create pending proposal: %+v, %v", admission, err)
	}
	beforeStatus := f.MassChangeStatus()
	path := f.massRecordPath()
	beforeInfo, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	beforeBytes, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.ReconcilePeerMembership([]string{peerID}); err != nil {
		t.Fatal(err)
	}
	afterInfo, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	afterBytes, err := os.ReadFile(path)
	if err != nil || !os.SameFile(beforeInfo, afterInfo) || string(afterBytes) != string(beforeBytes) ||
		f.MassChangeStatus().Token != beforeStatus.Token {
		t.Fatalf("same-set reconciliation rewrote or invalidated the proposal: stat=%v err=%v", os.SameFile(beforeInfo, afterInfo), err)
	}
}

func TestOutboundMassPermitBindsCurrentMembershipEpoch(t *testing.T) {
	f := newMassGateTestFolder(t, t.TempDir())
	defer f.Close()
	if err := f.SetPeers([]string{testMassPeerID()}); err != nil {
		t.Fatal(err)
	}
	seedScanMassFiles(t, f, []string{"a/one.txt", "b/two.txt", "c/three.txt", "d/four.txt", "e/five.txt"})
	if err := os.Remove(filepath.Join(f.Root, "a/one.txt")); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(f.Root, "b/two.txt")); err != nil {
		t.Fatal(err)
	}
	requireScanHeld(t, f.Scan())
	status := f.MassChangeStatus()
	if status == nil || status.State != "awaiting_decision" || status.Token == "" {
		t.Fatalf("expected outbound decision at nonzero membership epoch: %+v", status)
	}
	request, err := f.RequestMassChangeDecision(MassChangeOutbound, "", status.Token, MassChangeApprove)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.RevalidateOutbound(context.Background()); err != nil {
		t.Fatalf("approved outbound candidate at nonzero membership epoch: %v", err)
	}
	result, err := f.MassChangeDecisionResult(request.RequestID)
	if err != nil || result.State != "approved" {
		t.Fatalf("decision result = %+v, %v", result, err)
	}
	if status := f.MassChangeStatus(); status != nil {
		t.Fatalf("completed outbound decision remained active: %+v", status)
	}
}
