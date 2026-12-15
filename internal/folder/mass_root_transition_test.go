package folder

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sharedir/internal/identity"
)

// massRootInboundApply is one approved over-threshold inbound candidate. The
// permit is in-process only, so a restart turns the record into interrupted
// evidence exactly as a crash during the apply would.
type massRootInboundApply struct {
	candidate []FileInfo
	selected  []FileInfo
	token     string
	permit    *MassChangePermit
}

// approveMassRootInbound drives one complete over-threshold snapshot through an
// explicit approval and returns the resulting applying state.
func approveMassRootInbound(t *testing.T, f *Folder, peerID string) massRootInboundApply {
	t.Helper()
	snapshot, _ := f.Snapshot()
	apply := massRootInboundApply{}
	apply.candidate, apply.selected = massGateDeleteCandidate(liveMassRecords(snapshot), 3)
	assess := func() (MassChangeAdmission, error) {
		admission, _, err := f.AssessInboundSnapshot(
			peerID, "test peer", identity.ShortID(peerID), massGateTestEpoch, 31, true, true, false, apply.candidate,
		)
		return admission, err
	}
	admission, err := assess()
	if err != nil || admission.State != MassChangeDecisionRequired {
		t.Fatalf("inbound decision = %+v, %v", admission, err)
	}
	status := f.MassChangeStatus()
	if status == nil || status.Token == "" {
		t.Fatal("missing decision token")
	}
	apply.token = status.Token
	if _, err := f.RequestMassChangeDecision(MassChangeInbound, peerID, apply.token, MassChangeApprove); err != nil {
		t.Fatal(err)
	}
	admission, err = assess()
	if err != nil || admission.State != MassChangePermitGranted || admission.Permit == nil {
		t.Fatalf("approved inbound apply = %+v, %v", admission, err)
	}
	apply.permit = admission.Permit
	return apply
}

// massRootTransitionFixture is a folder reopened after an inbound apply stopped
// with two of three deletions committed, leaving one below-threshold deletion.
type massRootTransitionFixture struct {
	home   string
	f      *Folder
	peerID string
	token  string
}

func newMassRootInterruptedFixture(t *testing.T) *massRootTransitionFixture {
	t.Helper()
	home := t.TempDir()
	f := newMassGateTestFolder(t, home)
	peerID := testMassPeerID()
	if err := f.SetPeers([]string{peerID}); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	seedScanMassFiles(t, f, numberedScanMassFiles(10))
	apply := approveMassRootInbound(t, f, peerID)
	for _, fi := range apply.selected[:2] {
		if err := os.Remove(filepath.Join(f.Root, filepath.FromSlash(fi.Name))); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		persistMassGateTestTombstone(t, f, fi.Name)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	fx := &massRootTransitionFixture{home: home, f: newMassGateTestFolder(t, home), peerID: peerID, token: apply.token}
	t.Cleanup(func() { _ = fx.f.Close() })
	doc, legacy, err := fx.f.readMassDocument()
	if err != nil || legacy || doc == nil || doc.Active == nil ||
		doc.Active.Source != "interrupted_apply" || doc.Active.Status.State != "interrupted_apply" ||
		containsMassFence(doc.Fences, peerID) {
		t.Fatalf("restart did not keep the interrupted owner: doc=%+v legacy=%v err=%v", doc, legacy, err)
	}
	return fx
}

func (fx *massRootTransitionFixture) reopen(t *testing.T) {
	t.Helper()
	if err := fx.f.Close(); err != nil {
		t.Fatal(err)
	}
	fx.f = newMassGateTestFolder(t, fx.home)
}

func (fx *massRootTransitionFixture) document(t *testing.T) *massDocument {
	t.Helper()
	doc, legacy, err := fx.f.readMassDocument()
	if err != nil || legacy || doc == nil {
		t.Fatalf("read mass-change document: doc=%+v legacy=%v err=%v", doc, legacy, err)
	}
	return doc
}

// mirrorMassRoot copies the accepted tree so a rebind has no destructive work.
func mirrorMassRoot(t *testing.T, from, to string) {
	t.Helper()
	err := filepath.WalkDir(from, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(from, path)
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if rel != "." && strings.HasPrefix(entry.Name(), ".sharedir") {
				return fs.SkipDir
			}
			return os.MkdirAll(filepath.Join(to, rel), 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(to, rel), data, 0o600)
	})
	if err != nil {
		t.Fatal(err)
	}
}

// switchMassRoot mirrors the tree into target and moves the binding there
// through the configured-root latch and an ordinary rebind confirmation.
func switchMassRoot(t *testing.T, f *Folder, target string) *RootError {
	t.Helper()
	mirrorMassRoot(t, f.Root, target)
	var rootErr *RootError
	if err := f.SetConfiguredRoot(target); !errors.As(err, &rootErr) || rootErr.Code != "root_changed" {
		t.Fatalf("configured root %q = %v, want root_changed", target, err)
	}
	blocked := f.Blocked()
	if blocked == nil || blocked.Code != "root_changed" || blocked.Token != rootErr.Token {
		t.Fatalf("latched root after %q = %+v", target, blocked)
	}
	if err := f.Confirm(blocked.Token, "rebind", target); err != nil {
		t.Fatalf("rebind %q = %v", target, err)
	}
	return blocked
}

func TestMassRootSwitchKeepsInterruptedInboundReview(t *testing.T) {
	fx := newMassRootInterruptedFixture(t)
	f, peerID := fx.f, fx.peerID
	rootA := f.Root
	rootB := filepath.Join(fx.home, "root-b")

	switchMassRoot(t, f, rootB)
	if doc := fx.document(t); doc.Active != nil || doc.MembershipEpoch != nil || !containsMassFence(doc.Fences, peerID) {
		t.Fatalf("leaving the interrupted root did not publish a dormant fence: %+v", doc)
	}
	switchMassRoot(t, f, rootA)
	if doc := fx.document(t); doc.Active != nil || !containsMassFence(doc.Fences, peerID) {
		t.Fatalf("returning to the original root dropped the fence: %+v", doc)
	}

	fx.reopen(t)
	f = fx.f
	if doc := fx.document(t); doc.Active != nil || !containsMassFence(doc.Fences, peerID) {
		t.Fatalf("reopened root lost the dormant fence: %+v", doc)
	}
	if _, err := f.RequestMassChangeDecision(MassChangeInbound, peerID, fx.token, MassChangeDecline); !isMassChangeCode(err, MassChangeCodeStale) {
		t.Fatalf("pre-switch decision token = %v, want stale", err)
	}

	// One remaining deletion is below the threshold; without the fence it would
	// apply silently.
	snapshot, _ := f.Snapshot()
	candidate, selected := massGateDeleteCandidate(liveMassRecords(snapshot), 1)
	if len(selected) != 1 {
		t.Fatalf("remaining candidate = %d, want 1", len(selected))
	}
	admission, _, err := f.AssessInboundSnapshot(
		peerID, "test peer", identity.ShortID(peerID), massGateTestEpoch, 77, true, true, false, candidate,
	)
	if err != nil || admission.State != MassChangeDecisionRequired {
		t.Fatalf("below-threshold remainder = %+v, %v; want a fresh decision", admission, err)
	}
	status := f.MassChangeStatus()
	if status == nil || status.State != "awaiting_decision" || status.Token == "" ||
		status.Token == fx.token || status.DeleteCount != 1 {
		t.Fatalf("remaining review = %+v", status)
	}
	if doc := fx.document(t); doc.Active == nil || doc.Active.Source != "interrupted_apply" ||
		containsMassFence(doc.Fences, peerID) {
		t.Fatalf("fresh review did not replace the fence atomically: %+v", doc)
	}
	if _, err := f.RequestMassChangeDecision(MassChangeInbound, peerID, fx.token, MassChangeApprove); !isMassChangeCode(err, MassChangeCodeStale) {
		t.Fatalf("old token next to the fresh review = %v, want stale", err)
	}
}

func TestMassRootSwitchNoWorkSnapshotRetiresFence(t *testing.T) {
	fx := newMassRootInterruptedFixture(t)
	switchMassRoot(t, fx.f, filepath.Join(fx.home, "root-b"))
	snapshot, _ := fx.f.Snapshot()
	admission, _, err := fx.f.AssessInboundSnapshot(
		fx.peerID, "test peer", identity.ShortID(fx.peerID), massGateTestEpoch, 78, true, true, false,
		liveMassRecords(snapshot),
	)
	if err != nil || admission.State != MassChangeAllowed {
		t.Fatalf("verified complete no-work snapshot = %+v, %v", admission, err)
	}
	// The fence was the only durable entry, so its retirement removes the sidecar.
	if doc, legacy, err := fx.f.readMassDocument(); err != nil || legacy || doc != nil {
		t.Fatalf("verified no-work snapshot did not retire the fence: doc=%+v legacy=%v err=%v", doc, legacy, err)
	}
}

func TestMassRootSwitchFencesInterruptedInboundProvenance(t *testing.T) {
	cases := []struct {
		name    string
		source  string
		state   string
		prepare func(t *testing.T, f *Folder, peerID string)
	}{
		{
			name: "applying owner", source: "peer", state: "applying",
			prepare: func(t *testing.T, f *Folder, peerID string) {
				approveMassRootInbound(t, f, peerID)
			},
		},
		{
			name: "interrupted apply", source: "interrupted_apply", state: "interrupted_apply",
			prepare: func(t *testing.T, f *Folder, peerID string) {
				apply := approveMassRootInbound(t, f, peerID)
				if err := f.AbortMassChange(apply.permit, "apply_interrupted"); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "waiting for history", source: "peer", state: "waiting_for_history",
			prepare: func(t *testing.T, f *Folder, peerID string) {
				apply := approveMassRootInbound(t, f, peerID)
				if err := f.MarkMassChangeWaitingForHistory(apply.permit); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "declined interrupted evidence", source: "interrupted_apply", state: "declined",
			prepare: func(t *testing.T, f *Folder, peerID string) {
				apply := approveMassRootInbound(t, f, peerID)
				if err := f.AbortMassChange(apply.permit, "apply_interrupted"); err != nil {
					t.Fatal(err)
				}
				assess := func() (MassChangeAdmission, error) {
					admission, _, err := f.AssessInboundSnapshot(
						peerID, "test peer", identity.ShortID(peerID), massGateTestEpoch, 31, true, true, false, apply.candidate,
					)
					return admission, err
				}
				if admission, err := assess(); err != nil || admission.State != MassChangeDecisionRequired {
					t.Fatalf("interrupted remainder review = %+v, %v", admission, err)
				}
				status := f.MassChangeStatus()
				if status == nil || status.Token == "" {
					t.Fatal("missing interrupted remainder token")
				}
				if _, err := f.RequestMassChangeDecision(MassChangeInbound, peerID, status.Token, MassChangeDecline); err != nil {
					t.Fatal(err)
				}
				if _, err := assess(); !isMassChangeCode(err, MassChangeCodeDeclined) {
					t.Fatalf("declined interrupted evidence = %v", err)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			f := newMassGateTestFolder(t, home)
			defer func() { _ = f.Close() }()
			peerID := testMassPeerID()
			otherPeer := "B" + peerID[1:]
			if err := f.SetPeers([]string{peerID}); err != nil {
				t.Fatal(err)
			}
			seedScanMassFiles(t, f, numberedScanMassFiles(10))
			setMassFencesForTest(t, f, []string{otherPeer})
			tc.prepare(t, f, peerID)
			doc, legacy, err := f.readMassDocument()
			if err != nil || legacy || doc == nil || doc.Active == nil ||
				doc.Active.Source != tc.source || doc.Active.Status.State != tc.state {
				t.Fatalf("prepared provenance = %+v legacy=%v err=%v, want %s/%s", doc, legacy, err, tc.source, tc.state)
			}
			target := filepath.Join(home, "next-root")
			if err := os.MkdirAll(target, 0o755); err != nil {
				t.Fatal(err)
			}
			var rootErr *RootError
			if err := f.SetConfiguredRoot(target); !errors.As(err, &rootErr) || rootErr.Code != "root_changed" {
				t.Fatalf("configured root switch = %v, want root_changed", err)
			}
			doc, legacy, err = f.readMassDocument()
			if err != nil || legacy || doc == nil || doc.Active != nil || doc.MembershipEpoch != nil ||
				!containsMassFence(doc.Fences, peerID) || !containsMassFence(doc.Fences, otherPeer) {
				t.Fatalf("retired provenance (%s/%s) lost its fence: doc=%+v legacy=%v err=%v", tc.source, tc.state, doc, legacy, err)
			}
			if _, _, members := f.PeerACKState(); len(members) != 1 || members[0] != peerID {
				t.Fatalf("root switch changed membership: %v", members)
			}
		})
	}
}

// A pending proposal that never applied work must not fence the peer after a
// path change, and it must not keep the new root from being confirmed.
func TestMassRootSwitchRetiresPendingInboundWithoutFence(t *testing.T) {
	home := t.TempDir()
	f := newMassGateTestFolder(t, home)
	defer func() { _ = f.Close() }()
	peerID := testMassPeerID()
	if err := f.SetPeers([]string{peerID}); err != nil {
		t.Fatal(err)
	}
	seedScanMassFiles(t, f, numberedScanMassFiles(10))
	snapshot, _ := f.Snapshot()
	candidate, _ := massGateDeleteCandidate(liveMassRecords(snapshot), 3)
	admission, _, err := f.AssessInboundSnapshot(
		peerID, "test peer", identity.ShortID(peerID), massGateTestEpoch, 31, true, true, false, candidate,
	)
	if err != nil || admission.State != MassChangeDecisionRequired {
		t.Fatalf("pending inbound proposal = %+v, %v", admission, err)
	}
	if status := f.MassChangeStatus(); status == nil || status.State != "awaiting_decision" {
		t.Fatalf("pending status = %+v", status)
	}
	rootB := filepath.Join(home, "root-b")
	mirrorMassRoot(t, f.Root, rootB)
	var rootErr *RootError
	if err := f.SetConfiguredRoot(rootB); !errors.As(err, &rootErr) || rootErr.Code != "root_changed" {
		t.Fatalf("configured root switch = %v, want root_changed", err)
	}
	doc, legacy, err := f.readMassDocument()
	if err != nil || legacy || doc != nil &&
		(doc.Active != nil || containsMassFence(doc.Fences, peerID)) {
		t.Fatalf("pending proposal survived the switch: doc=%+v legacy=%v err=%v", doc, legacy, err)
	}
	blocked := f.Blocked()
	if blocked == nil || blocked.Code != "root_changed" {
		t.Fatalf("latched root = %+v", blocked)
	}
	if err := f.Confirm(blocked.Token, "rebind", rootB); err != nil {
		t.Fatalf("rebind with a retired pending owner = %v", err)
	}
	snapshot, _ = f.Snapshot()
	candidate, selected := massGateDeleteCandidate(liveMassRecords(snapshot), 1)
	if len(selected) != 1 {
		t.Fatalf("below-threshold candidate = %d, want 1", len(selected))
	}
	admission, _, err = f.AssessInboundSnapshot(
		peerID, "test peer", identity.ShortID(peerID), massGateTestEpoch, 79, true, true, false, candidate,
	)
	if err != nil || admission.State != MassChangeAllowed {
		t.Fatalf("unfenced below-threshold candidate = %+v, %v", admission, err)
	}
}

func TestMassRootSwitchKeepsProtectionWhenFenceWriteFails(t *testing.T) {
	fx := newMassRootInterruptedFixture(t)
	f := fx.f
	oldRoot := f.Root
	target := filepath.Join(fx.home, "next-root")
	if err := os.MkdirAll(target, 0o755); err != nil {
		t.Fatal(err)
	}
	injected := errors.New("injected mass-change rename failure")
	f.persistHooks.rename = func(oldPath, newPath string) error {
		if strings.Contains(filepath.Base(newPath), "mass-change") {
			return injected
		}
		return os.Rename(oldPath, newPath)
	}
	if err := f.SetConfiguredRoot(target); !errors.Is(err, injected) {
		t.Fatalf("failed fence write = %v, want the injected failure", err)
	}
	f.persistHooks.rename = nil
	if f.Root != oldRoot || f.Blocked() != nil {
		t.Fatalf("failed switch moved the root: root=%q blocked=%+v", f.Root, f.Blocked())
	}
	doc := fx.document(t)
	if doc.Active == nil || doc.Active.Status.State != "interrupted_apply" || containsMassFence(doc.Fences, fx.peerID) {
		t.Fatalf("failed switch erased the interrupted evidence: %+v", doc)
	}

	// The first retry only re-syncs the sidecar directory and reports the fault.
	if err := f.SetConfiguredRoot(target); !isMassChangeCode(err, MassChangeCodePersistence) {
		t.Fatalf("fault refresh = %v, want mass_change_persistence", err)
	}
	var rootErr *RootError
	if err := f.SetConfiguredRoot(target); !errors.As(err, &rootErr) || rootErr.Code != "root_changed" {
		t.Fatalf("retry after a refused switch = %v, want root_changed", err)
	}
	doc = fx.document(t)
	if doc.Active != nil || !containsMassFence(doc.Fences, fx.peerID) {
		t.Fatalf("retry did not retire the owner into a fence: %+v", doc)
	}
}

func TestMassRootSwitchFenceCapacityKeepsActiveOwner(t *testing.T) {
	fx := newMassRootInterruptedFixture(t)
	f := fx.f
	oldRoot := f.Root
	target := filepath.Join(fx.home, "next-root")
	if err := os.MkdirAll(target, 0o755); err != nil {
		t.Fatal(err)
	}
	setMassFencesForTest(t, f, numberedMassFences(fx.peerID, massDocumentMaxFences))
	if err := f.SetConfiguredRoot(target); !errors.Is(err, ErrMassDocumentCapacity) {
		t.Fatalf("switch at fence capacity = %v, want ErrMassDocumentCapacity", err)
	}
	if f.Root != oldRoot || f.Blocked() != nil {
		t.Fatalf("capacity refusal moved the root: root=%q blocked=%+v", f.Root, f.Blocked())
	}
	if f.MassProtectionHealthy() {
		t.Fatal("capacity refusal left protection healthy")
	}
	doc := fx.document(t)
	if doc.Active == nil || doc.Active.Status.State != "interrupted_apply" ||
		len(doc.Fences) != massDocumentMaxFences || containsMassFence(doc.Fences, fx.peerID) {
		t.Fatalf("capacity refusal discarded the interrupted owner: %+v", doc)
	}

	// The refused switch stays recoverable once capacity exists again.
	setMassFencesForTest(t, f, numberedMassFences(fx.peerID, massDocumentMaxFences-1))
	var rootErr *RootError
	if err := f.SetConfiguredRoot(target); !errors.As(err, &rootErr) || rootErr.Code != "root_changed" {
		t.Fatalf("switch after capacity was restored = %v, want root_changed", err)
	}
	doc = fx.document(t)
	if doc.Active != nil || !containsMassFence(doc.Fences, fx.peerID) || len(doc.Fences) != massDocumentMaxFences {
		t.Fatalf("restored capacity did not replace the owner with its fence: %+v", doc)
	}
}
