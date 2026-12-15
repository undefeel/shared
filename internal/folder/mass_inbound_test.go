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
	approveRetiredFixtureDeletion(t, f)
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
	challenge, _, err := f.BeginPeerBaseline(peerID, massGateTestEpoch, storeEpoch, membershipEpoch, checkpoint)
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
	fetches := 0
	fetch := func(_ context.Context, fi FileInfo, w io.Writer) error {
		fetches++
		_, err := w.Write(replaceBody)
		return err
	}
	if applied, failed := f.ApplyRemoteResults(context.Background(), decisionPeer, candidate, fetch, nil, nil); applied != 0 || failed == 0 || fetches != 0 {
		t.Fatalf("unadmitted mutation = applied %d, failed %d, fetches %d; want rejected before fetch", applied, failed, fetches)
	}
	withEvidence := WithInboundSnapshot(context.Background(), evidence)
	if applied, failed := f.ApplyRemoteResults(withEvidence, decisionPeer+"-wrong", candidate, fetch, nil, nil); applied != 0 || failed == 0 || fetches != 0 {
		t.Fatalf("wrong decision peer = applied %d, failed %d, fetches %d; want rejected before fetch", applied, failed, fetches)
	}
	mismatched := append([]FileInfo(nil), candidate...)
	for i := range mismatched {
		if mismatched[i].Name == "replace" {
			mismatched[i].Hash = strings.Repeat("e", 64)
		}
	}
	if applied, failed := f.ApplyRemoteResults(withEvidence, decisionPeer, mismatched, fetch, nil, nil); applied != 0 || failed == 0 || fetches != 0 {
		t.Fatalf("wrong remote record = applied %d, failed %d, fetches %d; want rejected before fetch", applied, failed, fetches)
	}
	batchFetches := 0
	batchFetch := func(context.Context) (map[string][]byte, error) {
		batchFetches++
		return map[string][]byte{"replace": replaceBody}, nil
	}
	if applied, failed, err := f.ApplyRemoteBatch(context.Background(), decisionPeer, candidate, batchFetch, nil, nil); applied != 0 || failed == 0 || batchFetches != 0 || !isMassChangeCode(err, MassChangeCodeStale) {
		t.Fatalf("unadmitted batch = applied %d, failed %d, fetches %d, err %v; want rejected before fetch", applied, failed, batchFetches, err)
	}
	if applied, failed, err := f.ApplyRemoteBatch(withEvidence, decisionPeer+"-wrong", candidate, batchFetch, nil, nil); applied != 0 || failed == 0 || batchFetches != 0 || !isMassChangeCode(err, MassChangeCodeStale) {
		t.Fatalf("wrong-peer batch = applied %d, failed %d, fetches %d, err %v; want rejected before fetch", applied, failed, batchFetches, err)
	}
	applied, failed := f.ApplyRemoteResults(withEvidence, decisionPeer, candidate, fetch, nil, nil)
	if failed != 0 || applied == 0 || fetches != 1 {
		t.Fatalf("evidence-bound apply = applied %d, failed %d, fetches %d; want successful selected work", applied, failed, fetches)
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
	if candidate[0].Disk != "untrusted/local-only/path" || candidate[0].StoreDeletedAt != 123 {
		t.Fatal("assessment mutated caller-owned disk-only fields")
	}
	if f.MassChangeStatus() != nil {
		t.Fatal("ordinary admission created durable mass-change state")
	}
}

func TestMassInboundGroupRevalidatesEveryPreimageBeforeIntent(t *testing.T) {
	f := newMassGateTestFolder(t, t.TempDir())
	defer f.Close()
	peerID := testMassPeerID()
	decisionPeer := identity.ShortID(peerID)
	for _, name := range []string{"edit", "untouched", "support-00", "support-01", "support-02", "support-03", "support-04", "support-05", "support-06", "support-07"} {
		if err := os.WriteFile(filepath.Join(f.Root, name), []byte("original:"+name), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	if err := f.SetPeers([]string{peerID}); err != nil {
		t.Fatal(err)
	}
	records, _ := f.Snapshot()
	baseline := append([]FileInfo(nil), records...)
	remoteBody := []byte("remote replacement body")
	remoteHash := sha256.Sum256(remoteBody)
	for i := range records {
		switch records[i].Name {
		case "edit":
			records[i].Hash = hex.EncodeToString(remoteHash[:])
			records[i].Size = int64(len(remoteBody))
			records[i].ModTime++
			records[i].Version = greaterInboundVersion(records[i])
		case "untouched":
			records[i].Version = Vector{decisionPeer: 1}
		}
	}
	admission, evidence, err := f.AssessInboundSnapshot(peerID, "test peer", decisionPeer, massGateTestEpoch, 0, true, true, false, records)
	if err != nil || admission.State != MassChangeAllowed || evidence == nil {
		t.Fatalf("assessment = %+v, %v; want ordinary admission", admission, err)
	}
	plan := f.planRemoteRecords(decisionPeer, records)
	if len(plan.steps) != 2 || plan.failed != 0 {
		t.Fatalf("planned steps = %d, failed %d; want both selected", len(plan.steps), plan.failed)
	}
	ctx := WithInboundSnapshot(context.Background(), evidence)
	generation := f.ConfirmedGeneration()
	requests := make([]*groupRequest, 0, len(plan.steps))
	var stages []*stagedApply
	var receipts []*historyReservationReceipt
	defer func() {
		for _, stage := range stages {
			stage.close(f)
		}
	}()
	fetch := func(_ context.Context, fi FileInfo, w io.Writer) error {
		if fi.Name != "edit" {
			return fmt.Errorf("unexpected fetch for %q", fi.Name)
		}
		_, err := w.Write(remoteBody)
		return err
	}
	for _, st := range plan.steps {
		if st.r.Name == "edit" && st.act != take {
			t.Fatalf("replacement action = %v; want take", st.act)
		}
		if st.r.Name == "untouched" && st.act != mergeOnly {
			t.Fatalf("same-content action = %v; want mergeOnly", st.act)
		}
		var receipt *historyReservationReceipt
		if demand, ok := historyDemandForStep(st); ok {
			receipt, err = f.reserveHistory(ctx, []historyDemand{demand}, st.r.Size)
			if err != nil {
				t.Fatal(err)
			}
			receipts = append(receipts, receipt)
		}
		st.history = receipt
		stage, err := f.stageApply(ctx, st, fetch)
		if err != nil {
			f.releaseHistoryReservation(receipt)
			t.Fatal(err)
		}
		stage.reservation = receipt
		stages = append(stages, stage)
		original := st.r
		original.Version = st.r.Version.Copy()
		req := &groupRequest{
			apply:      &applyOperation{peer: decisionPeer, step: st, staged: stage, original: original},
			Context:    ctx,
			Names:      []string{st.r.Name},
			Generation: generation,
			Bytes:      st.r.Size,
			History:    receipt,
			done:       make(chan error, 1),
			ready:      time.Now().Add(-groupDelay),
		}
		requests = append(requests, req)
	}
	f.mu.Lock()
	generationBefore := f.durableGeneration
	f.mu.Unlock()
	var edited bool
	f.SetPersistenceProbe(PersistenceProbe{Phase: func(_, phase string) {
		if phase == "G1" && !edited {
			edited = true
			if err := os.WriteFile(filepath.Join(f.Root, "edit"), []byte("external local edit"), 0o600); err != nil {
				panic(err)
			}
		}
	}})
	coordinator := newGroupCoordinator(f.applyGroup)
	closed := false
	defer func() {
		if !closed {
			coordinator.close(true)
		}
	}()
	coordinator.mu.Lock()
	coordinator.pending = append([]*groupRequest(nil), requests...)
	coordinator.count = len(requests)
	coordinator.signal()
	coordinator.mu.Unlock()
	for _, req := range requests {
		select {
		case err := <-req.done:
			if !isMassChangeCode(err, MassChangeCodeStale) {
				t.Fatalf("group result for %q = %v; want stale rejection", req.apply.original.Name, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("group did not finish")
		}
	}
	coordinator.close(false)
	closed = true
	f.SetPersistenceProbe(PersistenceProbe{})
	if !edited {
		t.Fatal("G1 mutation barrier was not reached")
	}
	for _, stage := range stages {
		stage.close(f)
	}
	stages = nil
	for _, receipt := range receipts {
		if receipt == nil || receipt.reservation == nil {
			t.Fatal("replacement history reservation was not created")
		}
		budget := receipt.reservation.budget
		budget.mu.Lock()
		released := receipt.reservation.released
		reservedBytes := budget.reservedLogicalBytes + budget.reservedUnmaterializedDownloadBytes
		reservedPaths := len(budget.reservedVersionsByPath)
		budget.mu.Unlock()
		if !released || reservedBytes != 0 || reservedPaths != 0 {
			t.Fatalf("pre-intent failure leaked history reservation: released=%v bytes=%d paths=%d", released, reservedBytes, reservedPaths)
		}
	}

	edit, err := os.ReadFile(filepath.Join(f.Root, "edit"))
	if err != nil || string(edit) != "external local edit" {
		t.Fatalf("stale local bytes = %q, %v; want preserved external edit", edit, err)
	}
	untouched, err := os.ReadFile(filepath.Join(f.Root, "untouched"))
	if err != nil || string(untouched) != "original:untouched" {
		t.Fatalf("other group member = %q, %v; want no publication", untouched, err)
	}
	after, _ := f.Snapshot()
	for _, name := range []string{"edit", "untouched"} {
		if !sameMassRecord(inboundRecord(t, baseline, name), inboundRecord(t, after, name)) {
			t.Fatalf("group published vector/content change for %q", name)
		}
	}
	f.mu.Lock()
	generationAfter := f.durableGeneration
	orphanStages := len(f.historyStages)
	orphanSettlements := len(f.pendingHistorySettlements)
	f.mu.Unlock()
	if generationAfter != generationBefore {
		t.Fatalf("stale mixed group advanced durable generation %d -> %d", generationBefore, generationAfter)
	}
	if orphanStages != 0 || orphanSettlements != 0 {
		t.Fatalf("stale group left history resources: stages=%d settlements=%d", orphanStages, orphanSettlements)
	}
	if err := filepath.WalkDir(f.Root, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if strings.HasPrefix(entry.Name(), tmpPrefix) {
			return fmt.Errorf("orphan temporary stage %q", path)
		}
		return nil
	}); err != nil {
		t.Fatalf("stale group stage cleanup: %v", err)
	}
	if _, err := os.Stat(f.intentPath()); !os.IsNotExist(err) {
		t.Fatalf("stale mixed group left durable intent: %v", err)
	}
}

func TestMassInboundSnapshotRejectsMalformedTombstonesBeforeGateTransitions(t *testing.T) {
	home := t.TempDir()
	f := newMassGateTestFolder(t, home)
	defer func() {
		if f != nil {
			_ = f.Close()
		}
	}()
	peerID := testMassPeerID()
	decisionPeer := identity.ShortID(peerID)
	if err := os.WriteFile(filepath.Join(f.Root, ignoreFile), []byte("ignored/*\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	retired := retireInboundFixture(t, f, peerID)
	for i := range 10 {
		addMassGateTestFile(t, f, fmt.Sprintf("files/item-%02d", i))
	}
	candidate := inboundSnapshotWithDeletes(t, f, "files/item-00", "files/item-01", "files/item-02")
	ignored := FileInfo{Name: "ignored/base", Size: 1, Hash: strings.Repeat("a", 64), Version: Vector{"remote": 1}}
	candidate = append(candidate, ignored, retired)

	admission, _, err := f.AssessInboundSnapshot(peerID, "test peer", decisionPeer, massGateTestEpoch, 41, true, true, false, candidate)
	if err != nil || admission.State != MassChangeDecisionRequired || admission.Counts.DeleteCount != 3 {
		t.Fatalf("initial assessment = %+v, %v; want pending proposal for three deletions", admission, err)
	}
	pending := f.MassChangeStatus()
	if pending == nil || pending.State != "awaiting_decision" || pending.Token == "" {
		t.Fatalf("pending proposal = %+v", pending)
	}

	cloneCandidate := func() []FileInfo {
		return append([]FileInfo(nil), candidate...)
	}
	overlongPeer := Vector{strings.Repeat("x", 257): 1}
	replaceRetired := func(version Vector) []FileInfo {
		records := cloneCandidate()
		for i := range records {
			if records[i].Name == retired.Name {
				records[i].Version = version
				return records
			}
		}
		t.Fatal("retired tombstone missing from full snapshot")
		return nil
	}
	invalid := []struct {
		name    string
		records []FileInfo
	}{
		{name: "ignored empty vector", records: append(cloneCandidate(), FileInfo{Name: "ignored/bad-empty", Deleted: true})},
		{name: "ignored overlong component", records: append(cloneCandidate(), FileInfo{Name: "ignored/bad-peer", Deleted: true, Version: overlongPeer})},
		{name: "retired empty vector", records: replaceRetired(nil)},
		{name: "retired overlong component", records: replaceRetired(overlongPeer)},
	}
	liveEmpty := cloneCandidate()
	for i := range liveEmpty {
		if liveEmpty[i].Name == "files/item-00" {
			liveEmpty[i].Deleted = true
			liveEmpty[i].Hash = ""
			liveEmpty[i].Size = 0
			liveEmpty[i].Version = nil
			break
		}
	}
	invalid = append(invalid, struct {
		name    string
		records []FileInfo
	}{name: "live empty deletion vector", records: liveEmpty})

	assertPending := func(where string) {
		t.Helper()
		got := f.MassChangeStatus()
		if got == nil || got.State != pending.State || got.Token != pending.Token {
			t.Fatalf("%s changed pending proposal: got %+v, want token %q", where, got, pending.Token)
		}
	}
	for _, test := range invalid {
		if _, _, err := f.AssessInboundSnapshot(peerID, "test peer", decisionPeer, massGateTestEpoch, 41, true, true, false, test.records); !isMassChangeCode(err, MassChangeCodeInvalid) {
			t.Fatalf("%s assessment error = %v; want invalid", test.name, err)
		}
		assertPending(test.name)
	}

	if _, err := f.RequestMassChangeDecision(MassChangeInbound, peerID, pending.Token, MassChangeApprove); err != nil {
		t.Fatal(err)
	}
	admission, evidence, err := f.AssessInboundSnapshot(peerID, "test peer", decisionPeer, massGateTestEpoch, 41, true, true, false, candidate)
	if err != nil || admission.State != MassChangePermitGranted || evidence.Permit() == nil {
		t.Fatalf("approved assessment = %+v, %v", admission, err)
	}
	for _, test := range invalid {
		if completed, err := f.CompleteInboundSnapshot(evidence, true, true, false, test.records); completed || !isMassChangeCode(err, MassChangeCodeInvalid) {
			t.Fatalf("%s completion = %v, %v; want invalid", test.name, completed, err)
		}
		if got := f.MassChangeStatus(); got == nil || got.State != "applying" {
			t.Fatalf("%s completion changed applying gate: %+v", test.name, got)
		}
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
	assertInterrupted := func(where string) {
		t.Helper()
		if got := f.MassChangeStatus(); got == nil || got.State != "interrupted_apply" {
			t.Fatalf("%s changed interrupted provenance: %+v", where, got)
		}
	}
	assertInterrupted("restart")
	for _, test := range invalid {
		if _, _, err := f.AssessInboundSnapshot(peerID, "test peer", decisionPeer, massGateTestEpoch, 41, true, true, false, test.records); !isMassChangeCode(err, MassChangeCodeInvalid) {
			t.Fatalf("%s interrupted assessment error = %v; want invalid", test.name, err)
		}
		assertInterrupted(test.name)
	}

	// With no otherwise-selected work, an empty vector loses to the live local
	// version. It must still be rejected before the interrupted gate can clear.
	noWork, _ := f.Snapshot()
	noWork = append(noWork, ignored, retired)
	for i := range noWork {
		if noWork[i].Name == "files/item-00" {
			noWork[i].Deleted = true
			noWork[i].Hash = ""
			noWork[i].Size = 0
			noWork[i].Version = nil
			break
		}
	}
	if _, _, err := f.AssessInboundSnapshot(peerID, "test peer", decisionPeer, massGateTestEpoch, 41, true, true, false, noWork); !isMassChangeCode(err, MassChangeCodeInvalid) {
		t.Fatalf("no-work live deletion assessment error = %v; want invalid", err)
	}
	assertInterrupted("empty-vector no-work candidate")
}

func TestMassInboundSnapshotBindsFullMembershipEpoch(t *testing.T) {
	f := newMassGateTestFolder(t, t.TempDir())
	defer f.Close()
	peerID := testMassPeerID()
	decisionPeer := identity.ShortID(peerID)
	remote := []FileInfo{{Name: "remote", Size: 1, Hash: strings.Repeat("a", 64), Version: Vector{decisionPeer: 1}}}
	if _, _, err := f.AssessInboundSnapshot(peerID, "test peer", decisionPeer, massGateTestEpoch, 0, true, true, false, remote); !isMassChangeCode(err, MassChangeCodeStale) {
		t.Fatalf("empty membership assessment error = %v; want stale rejection", err)
	}
	if err := f.SetPeers([]string{peerID}); err != nil {
		t.Fatal(err)
	}
	admission, evidence, err := f.AssessInboundSnapshot(peerID, "test peer", decisionPeer, massGateTestEpoch, 0, true, true, false, remote)
	if err != nil || admission.State != MassChangeAllowed {
		t.Fatalf("member assessment = %+v, %v", admission, err)
	}
	if err := f.ValidateInboundSnapshotEvidenceBatch(evidence, peerID, decisionPeer, massGateTestEpoch, 0, remote); err != nil {
		t.Fatalf("current membership rejected evidence: %v", err)
	}
	if err := f.ValidateInboundSnapshotMembership(evidence); err != nil {
		t.Fatalf("current membership rejected ACK evidence: %v", err)
	}
	if err := f.SetPeers([]string{}); err != nil {
		t.Fatal(err)
	}
	if err := f.ValidateInboundSnapshotEvidenceBatch(evidence, peerID, decisionPeer, massGateTestEpoch, 0, remote); !isMassChangeCode(err, MassChangeCodeStale) {
		t.Fatalf("removed membership prefetch validation = %v; want stale", err)
	}
	if err := f.ValidateInboundSnapshotMembership(evidence); !isMassChangeCode(err, MassChangeCodeStale) {
		t.Fatalf("removed membership ACK validation = %v; want stale", err)
	}
	if completed, err := f.CompleteInboundSnapshot(evidence, true, true, false, remote); completed || !isMassChangeCode(err, MassChangeCodeStale) {
		t.Fatalf("removed membership completion = %v, %v; want stale", completed, err)
	}
}

func TestMassInboundSnapshotAcceptsAckBoundaryVectors(t *testing.T) {
	f := newMassGateTestFolder(t, t.TempDir())
	defer f.Close()
	peerID := testMassPeerID()
	decisionPeer := identity.ShortID(peerID)
	if err := f.SetPeers([]string{peerID}); err != nil {
		t.Fatal(err)
	}
	boundaryID := strings.Repeat("x", 256)
	deletionVector := make(Vector, 64)
	deletionVector[boundaryID] = 1
	for i := 1; i < 64; i++ {
		deletionVector[fmt.Sprintf("peer-%02d", i)] = uint64(i + 1)
	}
	longLivePeer := strings.Repeat("q", 257)
	candidate := []FileInfo{
		{Name: "deleted/boundary", Deleted: true, Version: deletionVector},
		{Name: "live/empty-version", Size: 1, Hash: strings.Repeat("a", 64), Version: Vector{}},
		{Name: "live/long-peer", Size: 1, Hash: strings.Repeat("b", 64), Version: Vector{longLivePeer: 1}},
	}
	admission, evidence, err := f.AssessInboundSnapshot(peerID, "test peer", decisionPeer, massGateTestEpoch, 0, true, true, false, candidate)
	if err != nil || admission.State != MassChangeAllowed || evidence == nil {
		t.Fatalf("boundary assessment = %+v, %v; want allowed", admission, err)
	}
	for _, fi := range candidate {
		if !evidence.Allows(peerID, decisionPeer, massGateTestEpoch, 0, fi) {
			t.Errorf("valid boundary record %q was not admitted", fi.Name)
		}
	}
}

func approveRetiredFixtureDeletion(t *testing.T, f *Folder) {
	t.Helper()
	// Removing the sole live file crosses the outbound threshold.
	requireScanHeld(t, f.Scan())
	status := f.MassChangeStatus()
	if status == nil || status.DeleteCount != 1 || status.State != "awaiting_decision" {
		t.Fatalf("retired fixture deletion proposal = %+v", status)
	}
	if _, err := f.RequestMassChangeDecision(MassChangeOutbound, "", status.Token, MassChangeApprove); err != nil {
		t.Fatalf("approve retired fixture: %v", err)
	}
	if err := f.RevalidateOutbound(context.Background()); err != nil {
		t.Fatalf("revalidate retired fixture: %v", err)
	}
}

func retireInboundFixture(t *testing.T, f *Folder, peerID string) FileInfo {
	t.Helper()
	retired := addMassGateTestFile(t, f, "retired/item")
	if err := os.Remove(filepath.Join(f.Root, retired.Name)); err != nil {
		t.Fatal(err)
	}
	approveRetiredFixtureDeletion(t, f)
	var tombstone FileInfo
	files, _ := f.Snapshot()
	for _, fi := range files {
		if fi.Name == retired.Name && fi.Deleted {
			tombstone = fi
			break
		}
	}
	if tombstone.Name == "" {
		t.Fatal("retired fixture did not produce a tombstone")
	}
	if err := f.SetPeers([]string{peerID}); err != nil {
		t.Fatal(err)
	}
	storeEpoch, membershipEpoch := f.PeerACKEpoch()
	baselineEpoch, cursor := f.DurableCursor()
	if baselineEpoch != storeEpoch {
		t.Fatalf("store epoch changed during retired fixture setup: %q != %q", baselineEpoch, storeEpoch)
	}
	challenge, _, err := f.BeginPeerBaseline(peerID, massGateTestEpoch, storeEpoch, membershipEpoch, cursor)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Acknowledge(peerID, storeEpoch, massGateTestEpoch, membershipEpoch, []FileInfo{tombstone}, challenge); err != nil {
		t.Fatal(err)
	}
	collected, err := f.CollectTombstones(time.Now().Add(tombstoneRetention + time.Hour))
	if err != nil || collected != 1 {
		t.Fatalf("retired fixture collection = %d, %v; want one", collected, err)
	}
	return tombstone
}

func TestMassInboundSnapshotUsesFullResetBeyondQueueWindow(t *testing.T) {
	f := newMassGateTestFolder(t, t.TempDir())
	defer f.Close()
	installVirtualInboundBaseline(t, f, 10001)
	peerID := testMassPeerID()
	decisionPeer := identity.ShortID(peerID)
	if err := f.SetPeers([]string{peerID}); err != nil {
		t.Fatal(err)
	}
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
	for i, j := 0, len(candidate)-1; i < j; i, j = i+1, j-1 {
		candidate[i], candidate[j] = candidate[j], candidate[i]
	}
	first, _, err := f.AssessInboundSnapshot(peerID, "large peer", decisionPeer, massGateTestEpoch, 0, true, true, false, candidate)
	if err != nil || first.State != MassChangeAllowed || first.Counts.DeleteCount != 1000 || first.Counts.BaselineFiles != 10001 {
		t.Fatalf("first complete snapshot = %+v, %v; want 1,000/10,001 ordinary", first, err)
	}
	if len(first.Counts.DeleteExamples) != 10 {
		t.Fatalf("delete examples = %v; want first ten sorted names", first.Counts.DeleteExamples)
	}
	for i, name := range first.Counts.DeleteExamples {
		if want := fmt.Sprintf("docs/item-%05d", i); name != want {
			t.Fatalf("delete example %d = %q; want %q", i, name, want)
		}
	}
	candidate[0].Deleted = true
	candidate[0].Hash = ""
	candidate[0].Size = 0
	candidate[0].Version = Vector{"local": 1, "remote": 1}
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
	if err := f.SetPeers([]string{peerID}); err != nil {
		t.Fatal(err)
	}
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
	applyInboundDeletes(t, f, decisionPeer, candidate, firstEvidence, "files/item-00", "files/item-01")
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
	applyInboundDeletes(t, f, decisionPeer, candidate, finalEvidence, "files/item-09")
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

func TestMassInboundHistoryWaitRequiresFreshDecisionForRemainingWork(t *testing.T) {
	f := newMassGateTestFolder(t, t.TempDir())
	defer f.Close()
	peerID := testMassPeerID()
	decisionPeer := identity.ShortID(peerID)
	if err := f.SetPeers([]string{peerID}); err != nil {
		t.Fatal(err)
	}
	for i := range 10 {
		addMassGateTestFile(t, f, fmt.Sprintf("files/history-%02d", i))
	}
	candidate := inboundSnapshotWithDeletes(t, f, "files/history-00", "files/history-01", "files/history-02")
	admission, _, err := f.AssessInboundSnapshot(peerID, "test peer", decisionPeer, massGateTestEpoch, 11, true, true, false, candidate)
	if err != nil || admission.State != MassChangeDecisionRequired || admission.Counts.DeleteCount != 3 {
		t.Fatalf("initial candidate = %+v, %v; want approval for three deletes", admission, err)
	}
	status := f.MassChangeStatus()
	_, err = f.RequestMassChangeDecision(MassChangeInbound, peerID, status.Token, MassChangeApprove)
	if err != nil {
		t.Fatal(err)
	}
	admission, evidence, err := f.AssessInboundSnapshot(peerID, "test peer", decisionPeer, massGateTestEpoch, 11, true, true, false, candidate)
	if err != nil || admission.State != MassChangePermitGranted || evidence.Permit() == nil {
		t.Fatalf("approved candidate = %+v, %v", admission, err)
	}
	applyInboundDeletes(t, f, decisionPeer, candidate, evidence, "files/history-00", "files/history-01")
	if err := f.MarkMassChangeWaitingForHistory(evidence.Permit()); err != nil {
		t.Fatal(err)
	}
	blocked := f.MassChangeStatus()
	if blocked == nil || blocked.State != "waiting_for_history" {
		t.Fatalf("history wait status = %+v; want actionable blocked state", blocked)
	}
	admission, _, err = f.AssessInboundSnapshot(peerID, "test peer", decisionPeer, massGateTestEpoch, 11, true, true, false, candidate)
	if err != nil || admission.State != MassChangeDecisionRequired || admission.Counts.DeleteCount != 1 {
		t.Fatalf("remaining work assessment = %+v, %v; want fresh review below threshold", admission, err)
	}
	pending := f.MassChangeStatus()
	if pending == nil || pending.State != "awaiting_decision" || pending.Token == "" ||
		pending.Token == status.Token {
		t.Fatalf("remaining work did not receive a fresh decision: %+v", pending)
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

func applyInboundDeletes(t *testing.T, f *Folder, decisionPeer string, records []FileInfo, evidence *InboundSnapshotEvidence, names ...string) {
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
	ctx := WithInboundSnapshot(context.Background(), evidence)
	applied, failed := f.ApplyRemoteResults(ctx, decisionPeer, due, nil, nil, nil)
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
