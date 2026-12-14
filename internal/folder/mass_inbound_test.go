package folder

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"sharedir/internal/identity"
)

func TestMassInboundSnapshotSelectionMatchesApplyDecisions(t *testing.T) {
	home := t.TempDir()
	f := newMassGateTestFolder(t, home)
	defer f.Close()
	peerID := testMassPeerID()
	decisionPeer := identity.ShortID(peerID)

	if err := os.WriteFile(filepath.Join(f.Root, ignoreFile), []byte("ignored/*\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}

	retired := addMassGateTestFile(t, f, "retired")
	if err := os.Remove(filepath.Join(f.Root, retired.Name)); err != nil {
		t.Fatal(err)
	}
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	var retiredTombstone FileInfo
	retiredFiles, _ := f.Snapshot()
	for _, fi := range retiredFiles {
		if fi.Name == retired.Name && fi.Deleted {
			retiredTombstone = fi
			break
		}
	}
	if retiredTombstone.Name == "" {
		t.Fatal("retired fixture did not produce a tombstone")
	}
	if err := f.SetPeers([]string{peerID}); err != nil {
		t.Fatal(err)
	}
	storeEpoch, membershipEpoch := f.PeerACKEpoch()
	baselineEpoch, checkpoint := f.DurableCursor()
	if baselineEpoch != storeEpoch {
		t.Fatalf("store epoch changed during fixture setup: %q != %q", baselineEpoch, storeEpoch)
	}
	challenge, err := f.BeginPeerBaseline(peerID, massGateTestEpoch, storeEpoch, checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Acknowledge(peerID, storeEpoch, massGateTestEpoch, membershipEpoch, []FileInfo{retiredTombstone}, challenge); err != nil {
		t.Fatal(err)
	}
	collected, err := f.CollectTombstones(time.Now().Add(tombstoneRetention + time.Hour))
	if err != nil || collected != 1 {
		t.Fatalf("retired tombstone collection = %d, %v; want one", collected, err)
	}

	for _, name := range []string{"delete", "replace", "merge", "metadata", "lose-delete", "lose-replace"} {
		addMassGateTestFile(t, f, name)
	}
	ignoredPath := filepath.Join(f.Root, "ignored", "item")
	if err := os.MkdirAll(filepath.Dir(ignoredPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ignoredPath, []byte("ignored local content"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}

	files, _ := f.Snapshot()
	candidate := append([]FileInfo(nil), files...)
	for i := range candidate {
		fi := &candidate[i]
		switch fi.Name {
		case "delete":
			fi.Deleted, fi.Hash, fi.Size = true, "", 0
			fi.Version = greaterInboundVersion(*fi)
		case "replace":
			replaceBody := []byte("remote replacement body")
			sum := sha256.Sum256(replaceBody)
			fi.Hash = hex.EncodeToString(sum[:])
			fi.Size = int64(len(replaceBody))
			fi.Version = concurrentInboundVersion(t, *fi)
			fi.ModTime++ // remote wins the concurrent conflict; this remains selected work
		case "merge":
			fi.Version = concurrentInboundVersion(t, *fi)
		case "metadata":
			fi.Version = greaterInboundVersion(*fi)
			fi.ModTime++ // selected metadata/vector work, not a content replacement
		case "lose-delete":
			fi.Deleted, fi.Hash, fi.Size = true, "", 0
			fi.Version = concurrentInboundVersion(t, *fi) // apply merges vectors; it must not count as a deletion
		case "lose-replace":
			fi.Hash = strings.Repeat("c", 64)
			fi.Version = concurrentInboundVersion(t, *fi)
			fi.ModTime-- // local wins; skipped replacement is not selected
		}
		fi.Disk = "untrusted/local-only/path"
		fi.StoreDeletedAt = 123
	}
	candidate = append(candidate,
		FileInfo{Name: "ignored/item", Size: 1, Hash: strings.Repeat("d", 64), Version: Vector{"remote": 1}},
		retiredTombstone,
	)
	admission, evidence, err := f.AssessInboundSnapshot(peerID, "laptop", decisionPeer, massGateTestEpoch, 0, true, true, false, candidate)
	if err != nil || admission.State != MassChangeAllowed {
		t.Fatalf("assessment = %+v, %v; want ordinary admission", admission, err)
	}
	if admission.Counts.BaselineFiles != 7 || admission.Counts.DeleteCount != 1 || admission.Counts.ReplaceCount != 1 {
		t.Fatalf("destructive counts = %+v; want N=7, D=1, R=1", admission.Counts)
	}
	if evidence == nil || evidence.Permit() != nil || evidence.AdmissionState() != MassChangeAllowed {
		t.Fatalf("ordinary evidence = %+v", evidence)
	}
	selected := map[string]bool{
		"delete": true, "replace": true, "merge": true, "metadata": true, "lose-delete": true,
	}
	for _, fi := range candidate {
		if got := evidence.Allows(peerID, decisionPeer, massGateTestEpoch, 0, fi); got != selected[fi.Name] {
			t.Errorf("membership for %q = %v, want %v", fi.Name, got, selected[fi.Name])
		}
	}
	selectedReplace := inboundRecord(t, candidate, "replace")
	if evidence.Allows(peerID, peerID, massGateTestEpoch, 0, selectedReplace) ||
		evidence.Allows(peerID, decisionPeer, massGateTestEpoch, 1, selectedReplace) {
		t.Fatal("swapped decision key or cursor matched selected evidence")
	}
	changed := selectedReplace
	changed.Hash = strings.Repeat("e", 64)
	if evidence.Allows(peerID, decisionPeer, massGateTestEpoch, 0, changed) {
		t.Fatal("changed same-name content matched selected evidence")
	}
	omitted := make([]FileInfo, 0, len(candidate)-1)
	for _, fi := range candidate {
		if fi.Name != "merge" {
			omitted = append(omitted, fi)
		}
	}
	if completed, err := f.CompleteInboundSnapshot(evidence, true, true, false, omitted); completed || !isMassChangeCode(err, MassChangeCodeStale) {
		t.Fatalf("omitted-record completion = %v, %v; want stale and incomplete", completed, err)
	}
	var replaceBody = []byte("remote replacement body")
	applied, failed := f.ApplyRemoteResults(context.Background(), decisionPeer, candidate, func(_ context.Context, _ FileInfo, w io.Writer) error {
		_, err := w.Write(replaceBody)
		return err
	}, nil, nil)
	if failed != 0 || applied == 0 {
		t.Fatalf("actual apply = applied %d, failed %d", applied, failed)
	}
	after, _ := f.Snapshot()
	afterByName := make(map[string]FileInfo, len(after))
	for _, fi := range after {
		afterByName[fi.Name] = fi
	}
	if !afterByName["delete"].Deleted || afterByName["replace"].Hash != selectedReplace.Hash ||
		afterByName["merge"].Version["remote"] != 1 || afterByName["metadata"].Version["remote"] != 1 ||
		afterByName["lose-delete"].Deleted || afterByName["lose-delete"].Version["remote"] != 1 ||
		afterByName["lose-replace"].Hash != inboundRecord(t, files, "lose-replace").Hash {
		t.Fatalf("actual effects diverged from selected evidence: %+v", afterByName)
	}
	if _, ok := afterByName["ignored/item"]; ok {
		t.Fatal("ignored remote record was applied")
	}
	if _, ok := afterByName["retired"]; ok {
		t.Fatal("retired remote record was restored")
	}
	if completed, err := f.CompleteInboundSnapshot(evidence, true, true, false, candidate); err != nil || !completed {
		t.Fatalf("durable completion after all actual effects = %v, %v", completed, err)
	}
	if f.MassChangeStatus() != nil {
		t.Fatal("ordinary admission created durable mass-change state")
	}
}

func TestMassInboundSnapshotUsesFullResetBeyondQueueWindow(t *testing.T) {
	f := newMassGateTestFolder(t, t.TempDir())
	defer f.Close()
	installVirtualInboundBaseline(t, f, 10001)
	peerID := testMassPeerID()
	decisionPeer := identity.ShortID(peerID)
	candidate := make([]FileInfo, 10001)
	localVersion := Vector{"local": 1}
	for i := range candidate {
		name := fmt.Sprintf("docs/item-%05d", i)
		candidate[i] = FileInfo{Name: name, Size: 1, Hash: strings.Repeat("a", 64), Version: localVersion}
		if i < 1000 {
			candidate[i].Deleted = true
			candidate[i].Hash = ""
			candidate[i].Size = 0
			candidate[i].Version = Vector{"local": 1, "remote": 1}
		}
	}
	first, _, err := f.AssessInboundSnapshot(peerID, "large peer", decisionPeer, massGateTestEpoch, 0, true, true, false, candidate)
	if err != nil || first.State != MassChangeAllowed || first.Counts.DeleteCount != 1000 || first.Counts.BaselineFiles != 10001 {
		t.Fatalf("first complete snapshot = %+v, %v; want 1,000/10,001 ordinary", first, err)
	}
	candidate[len(candidate)-1].Deleted = true
	candidate[len(candidate)-1].Hash = ""
	candidate[len(candidate)-1].Size = 0
	candidate[len(candidate)-1].Version = Vector{"local": 1, "remote": 1}
	full, _, err := f.AssessInboundSnapshot(peerID, "large peer", decisionPeer, massGateTestEpoch, 1, true, true, false, candidate)
	if err != nil || full.State != MassChangeDecisionRequired || full.Counts.DeleteCount != 1001 || full.Counts.BaselineFiles != 10001 {
		t.Fatalf("full snapshot = %+v, %v; want 1,001/10,001 decision", full, err)
	}
	pending := f.MassChangeStatus()
	if pending == nil || pending.State != "awaiting_decision" || pending.Token == "" {
		t.Fatalf("pending status = %+v", pending)
	}
	assertPending := func() {
		t.Helper()
		got := f.MassChangeStatus()
		if got == nil || got.State != pending.State || got.Token != pending.Token {
			t.Fatalf("invalid input changed pending gate: %+v; want token %q", got, pending.Token)
		}
	}
	if _, _, err := f.AssessInboundSnapshot(peerID, "large peer", decisionPeer, massGateTestEpoch, 1, false, false, false, nil); !isMassChangeCode(err, MassChangeCodeInvalid) {
		t.Fatalf("empty non-reset response error = %v; want invalid", err)
	}
	if _, _, err := f.AssessInboundSnapshot(peerID, "large peer", decisionPeer, massGateTestEpoch, 1, true, false, false, candidate); !isMassChangeCode(err, MassChangeCodeInvalid) {
		t.Fatalf("partial response error = %v; want invalid", err)
	}
	assertPending()
	if _, _, err := f.AssessInboundSnapshot(peerID, "large peer", decisionPeer, massGateTestEpoch, 1, true, true, true, candidate); !isMassChangeCode(err, MassChangeCodeInvalid) {
		t.Fatalf("named response error = %v; want invalid", err)
	}
	assertPending()
	duplicate := append(append([]FileInfo(nil), candidate...), candidate[0])
	if _, _, err := f.AssessInboundSnapshot(peerID, "large peer", decisionPeer, massGateTestEpoch, 1, true, true, false, duplicate); !isMassChangeCode(err, MassChangeCodeInvalid) {
		t.Fatalf("duplicate response error = %v; want invalid", err)
	}
	assertPending()
	malformed := append([]FileInfo(nil), candidate...)
	malformed[5000].Hash = "not-a-sha256"
	if _, _, err := f.AssessInboundSnapshot(peerID, "large peer", decisionPeer, massGateTestEpoch, 1, true, true, false, malformed); !isMassChangeCode(err, MassChangeCodeInvalid) {
		t.Fatalf("malformed response error = %v; want invalid", err)
	}
	assertPending()
}

func TestMassInboundSnapshotCompletionRevalidatesAfterRestart(t *testing.T) {
	home := t.TempDir()
	f := newMassGateTestFolder(t, home)
	peerID := testMassPeerID()
	decisionPeer := identity.ShortID(peerID)
	for i := range 10 {
		addMassGateTestFile(t, f, fmt.Sprintf("files/item-%02d", i))
	}
	candidate := inboundSnapshotWithDeletes(t, f, "files/item-00", "files/item-01", "files/item-09")
	admission, _, err := f.AssessInboundSnapshot(peerID, "test peer", decisionPeer, massGateTestEpoch, 41, true, true, false, candidate)
	if err != nil || admission.State != MassChangeDecisionRequired || admission.Counts.DeleteCount != 3 {
		t.Fatalf("initial assessment = %+v, %v; want 3 destructive operations", admission, err)
	}
	status := f.MassChangeStatus()
	request, err := f.RequestMassChangeDecision(MassChangeInbound, peerID, status.Token, MassChangeApprove)
	if err != nil {
		t.Fatal(err)
	}
	admission, firstEvidence, err := f.AssessInboundSnapshot(peerID, "test peer", decisionPeer, massGateTestEpoch, 41, true, true, false, candidate)
	if err != nil || admission.State != MassChangePermitGranted || firstEvidence.Permit() == nil {
		t.Fatalf("approved assessment = %+v, %v", admission, err)
	}
	if result, err := f.MassChangeDecisionResult(request.RequestID); err != nil || result.State != "pending" {
		t.Fatalf("approval request result = %+v, %v", result, err)
	}
	applyInboundDeletes(t, f, decisionPeer, candidate, "files/item-00", "files/item-01")
	if completed, err := f.CompleteInboundSnapshot(firstEvidence, true, true, false, candidate); err != nil || completed {
		t.Fatalf("partial completion = %v, %v; want still pending", completed, err)
	}

	root, statePath := f.Root, f.statePath
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	f = nil
	reopened, err := Open(root, statePath, "local", nil)
	if err != nil {
		t.Fatal(err)
	}
	f = fastFolder(reopened)
	defer f.Close()
	if err := f.EnableMassProtection(); err != nil {
		t.Fatal(err)
	}
	if got := f.MassChangeStatus(); got == nil || got.State != "interrupted_apply" {
		t.Fatalf("restart status = %+v; want interrupted_apply", got)
	}
	if completed, err := f.CompleteInboundSnapshot(firstEvidence, true, true, false, candidate); completed || !isMassChangeCode(err, MassChangeCodeStale) {
		t.Fatalf("pre-restart evidence completion = %v, %v; want stale", completed, err)
	}
	if _, _, err := f.AssessInboundSnapshot(peerID, "test peer", decisionPeer, massGateTestEpoch, 42, false, false, false, nil); !isMassChangeCode(err, MassChangeCodeInvalid) {
		t.Fatalf("interrupted empty non-reset error = %v; want invalid", err)
	}
	if got := f.MassChangeStatus(); got == nil || got.State != "interrupted_apply" {
		t.Fatalf("invalid input cleared interrupted state: %+v", got)
	}

	admission, _, err = f.AssessInboundSnapshot(peerID, "test peer", decisionPeer, massGateTestEpoch, 42, true, true, false, candidate)
	if err != nil || admission.State != MassChangeDecisionRequired || admission.Counts.BaselineFiles != 8 || admission.Counts.DeleteCount != 1 {
		t.Fatalf("changed-cursor interrupted assessment = %+v, %v; want fresh review for one remaining operation", admission, err)
	}
	status = f.MassChangeStatus()
	request, err = f.RequestMassChangeDecision(MassChangeInbound, peerID, status.Token, MassChangeApprove)
	if err != nil {
		t.Fatal(err)
	}
	admission, secondEvidence, err := f.AssessInboundSnapshot(peerID, "test peer", decisionPeer, massGateTestEpoch, 42, true, true, false, candidate)
	if err != nil || admission.State != MassChangePermitGranted || secondEvidence.Permit() == nil {
		t.Fatalf("changed-cursor approval = %+v, %v", admission, err)
	}
	truncated := candidate[:len(candidate)-1] // omits the remaining deletion at item-09
	if completed, err := f.CompleteInboundSnapshot(secondEvidence, true, true, false, truncated); completed || !isMassChangeCode(err, MassChangeCodeStale) {
		t.Fatalf("truncated completion = %v, %v; want stale", completed, err)
	}
	if got := f.MassChangeStatus(); got == nil || got.State != "interrupted_apply" {
		t.Fatalf("truncated input cleared or retained a broad grant: %+v", got)
	}

	admission, _, err = f.AssessInboundSnapshot(peerID, "test peer", decisionPeer, massGateTestEpoch, 42, true, true, false, candidate)
	if err != nil || admission.State != MassChangeDecisionRequired {
		t.Fatalf("post-truncation assessment = %+v, %v; want fresh review", admission, err)
	}
	status = f.MassChangeStatus()
	request, err = f.RequestMassChangeDecision(MassChangeInbound, peerID, status.Token, MassChangeApprove)
	if err != nil {
		t.Fatal(err)
	}
	admission, finalEvidence, err := f.AssessInboundSnapshot(peerID, "test peer", decisionPeer, massGateTestEpoch, 42, true, true, false, candidate)
	if err != nil || admission.State != MassChangePermitGranted {
		t.Fatalf("final approval = %+v, %v", admission, err)
	}
	if completed, err := f.CompleteInboundSnapshot(finalEvidence, true, true, false, candidate); err != nil || completed {
		t.Fatalf("before-final-operation completion = %v, %v; want incomplete", completed, err)
	}
	applyInboundDeletes(t, f, decisionPeer, candidate, "files/item-09")
	if completed, err := f.CompleteInboundSnapshot(finalEvidence, true, true, false, candidate); err != nil || !completed {
		t.Fatalf("final completion = %v, %v; want complete", completed, err)
	}
	if got := f.MassChangeStatus(); got != nil {
		t.Fatalf("completed durable candidate left mass status: %+v", got)
	}
	if result, err := f.MassChangeDecisionResult(request.RequestID); err != nil || result.State != "approved" {
		t.Fatalf("final request result = %+v, %v", result, err)
	}
}

func installVirtualInboundBaseline(t *testing.T, f *Folder, count int) {
	t.Helper()
	const hash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	f.scanMu.Lock()
	f.saveMu.Lock()
	f.mu.Lock()
	files := make(map[string]*FileInfo, count)
	stored := make([]storeFile, count)
	for i := range count {
		name := fmt.Sprintf("docs/item-%05d", i)
		files[name] = &FileInfo{Name: name, Size: 1, Hash: hash, Version: Vector{"local": 1}}
		stored[i] = storeFile{Name: name, Size: 1, Hash: hash, Version: []storePair{{Peer: "local", Counter: 1}}}
	}
	f.files = files
	f.store.state.Files = stored
	f.store.state.Generation = 1
	f.store.state.Clock = 1
	f.generation, f.durableGeneration, f.clock = 1, 1, 1
	f.mu.Unlock()
	f.saveMu.Unlock()
	f.scanMu.Unlock()
}

func inboundSnapshotWithDeletes(t *testing.T, f *Folder, deleted ...string) []FileInfo {
	t.Helper()
	selected := make(map[string]bool, len(deleted))
	for _, name := range deleted {
		selected[name] = true
	}
	records, _ := f.Snapshot()
	for i := range records {
		if selected[records[i].Name] {
			records[i].Deleted = true
			records[i].Hash = ""
			records[i].Size = 0
			records[i].Version = greaterInboundVersion(records[i])
		}
	}
	sort.Slice(records, func(i, j int) bool { return records[i].Name < records[j].Name })
	return records
}

func applyInboundDeletes(t *testing.T, f *Folder, decisionPeer string, records []FileInfo, names ...string) {
	t.Helper()
	wanted := make(map[string]bool, len(names))
	for _, name := range names {
		wanted[name] = true
	}
	var due []FileInfo
	for _, fi := range records {
		if wanted[fi.Name] {
			due = append(due, fi)
			delete(wanted, fi.Name)
		}
	}
	if len(wanted) != 0 {
		t.Fatalf("snapshot missing requested operations: %v", wanted)
	}
	applied, failed := f.ApplyRemoteResults(context.Background(), decisionPeer, due, nil, nil, nil)
	if applied != len(due) || failed != 0 {
		t.Fatalf("applied=%d failed=%d, want %d applied", applied, failed, len(due))
	}
}

func inboundRecord(t *testing.T, records []FileInfo, name string) FileInfo {
	t.Helper()
	for _, fi := range records {
		if fi.Name == name {
			return fi
		}
	}
	t.Fatalf("inbound record %q missing", name)
	return FileInfo{}
}

func greaterInboundVersion(fi FileInfo) Vector {
	version := fi.Version.Copy()
	version["remote"]++
	return version
}

func concurrentInboundVersion(t *testing.T, fi FileInfo) Vector {
	t.Helper()
	local := fi.Version["local"]
	if local < 2 {
		t.Fatalf("fixture %q has no lower positive local vector for concurrency", fi.Name)
	}
	return Vector{"local": local - 1, "remote": 1}
}

func isMassChangeCode(err error, code string) bool {
	if err == nil {
		return false
	}
	massErr, ok := err.(*MassChangeError)
	return ok && massErr.Code == code
}
