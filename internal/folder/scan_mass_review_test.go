package folder

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func prepareInboundScanGate(t *testing.T, home string) (*Folder, MassChangeStatus, MassChangeAssessment) {
	t.Helper()
	f := newMassGateTestFolder(t, home)
	for i, name := range numberedScanMassFiles(5) {
		writeScanMassFile(t, f.Root, name, []byte(fmt.Sprintf("baseline-%02d", i)))
	}
	if err := f.Scan(); err != nil {
		t.Fatalf("seed scan: %v", err)
	}
	baseline, _ := f.Snapshot()
	baseline = liveMassRecords(baseline)
	candidate, selected := massGateDeleteCandidate(baseline, 2)
	_, generation := f.DurableCursor()
	assessment := massGateInboundAssessment(f, testMassPeerID(), generation, baseline, candidate, selected)
	admission, err := f.AssessRemoteSnapshot(assessment)
	if err != nil || admission.State != MassChangeDecisionRequired {
		t.Fatalf("create inbound proposal: %+v, %v", admission, err)
	}
	status := f.MassChangeStatus()
	if status == nil || status.Direction != string(MassChangeInbound) {
		t.Fatalf("inbound proposal status = %+v", status)
	}
	return f, *status, assessment
}

func TestOutboundScanCannotBypassInboundMassGate(t *testing.T) {
	for _, state := range []string{"pending", "declined", "interrupted_apply"} {
		t.Run(state, func(t *testing.T) {
			home := t.TempDir()
			f, beforeStatus, assessment := prepareInboundScanGate(t, home)
			closed := false
			defer func() {
				if !closed {
					_ = f.Close()
				}
			}()

			if state != "pending" {
				decision := MassChangeDecline
				if state == "interrupted_apply" {
					decision = MassChangeApprove
				}
				if _, err := f.RequestMassChangeDecision(MassChangeInbound, beforeStatus.PeerID, beforeStatus.Token, decision); err != nil {
					t.Fatalf("request inbound decision: %v", err)
				}
				admission, err := f.AssessRemoteSnapshot(assessment)
				if state == "declined" {
					if !isMassChangeCode(err, MassChangeCodeDeclined) || admission.State != MassChangeDeclinedState {
						t.Fatalf("inbound decline transition: %+v, %v", admission, err)
					}
				} else if err != nil || admission.State != MassChangePermitGranted {
					t.Fatalf("begin inbound apply: %+v, %v", admission, err)
				}
				beforeStatus = *f.MassChangeStatus()
				if state == "interrupted_apply" {
					if err := f.Close(); err != nil {
						t.Fatal(err)
					}
					closed = true
					f = newMassGateTestFolder(t, home)
					status := f.MassChangeStatus()
					if status == nil || status.State != "interrupted_apply" || status.Direction != string(MassChangeInbound) {
						t.Fatalf("reopened inbound apply status = %+v", status)
					}
					beforeStatus = *status
					closed = false
				}
			}

			before := captureScanMassAccepted(t, f)
			for _, name := range []string{"docs/item-00.txt", "docs/item-01.txt"} {
				if err := os.Remove(filepath.Join(f.Root, filepath.FromSlash(name))); err != nil {
					t.Fatal(err)
				}
			}
			requireScanHeld(t, f.Scan())
			if got := f.MassChangeStatus(); !reflect.DeepEqual(got, &beforeStatus) {
				t.Fatalf("outbound scan changed the inbound evidence: before=%+v after=%+v", beforeStatus, got)
			}
			assertScanMassUnpublished(t, f, before)
			if !f.NextOutboundDeadline().IsZero() {
				t.Fatalf("exclusive inbound gate scheduled an outbound retry deadline: %s", f.NextOutboundDeadline())
			}
			if state == "pending" {
				f.scanMu.Lock()
				f.saveMu.Lock()
				err := f.persistMassRecordLocked(nil)
				f.saveMu.Unlock()
				f.scanMu.Unlock()
				if err != nil {
					t.Fatalf("clear inbound gate: %v", err)
				}
				if f.NextOutboundDeadline().IsZero() {
					t.Fatal("clearing inbound gate did not request outbound revalidation")
				}
				requireScanHeld(t, f.RevalidateOutbound(context.Background()))
				status := f.MassChangeStatus()
				if status == nil || status.Direction != string(MassChangeOutbound) || status.DeleteCount != 2 {
					t.Fatalf("full revalidation did not assess the held outbound candidate: %+v", status)
				}
				assertScanMassUnpublished(t, f, before)
			}
		})
	}
}

func TestInboundMassGateAllowsSafeLocalScans(t *testing.T) {
	for _, state := range []string{"pending", "declined"} {
		t.Run(state, func(t *testing.T) {
			home := t.TempDir()
			f, initialStatus, assessment := prepareInboundScanGate(t, home)
			defer f.Close()
			if state == "declined" {
				if _, err := f.RequestMassChangeDecision(MassChangeInbound, initialStatus.PeerID, initialStatus.Token, MassChangeDecline); err != nil {
					t.Fatal(err)
				}
				if _, err := f.AssessRemoteSnapshot(assessment); !isMassChangeCode(err, MassChangeCodeDeclined) {
					t.Fatalf("decline was not enforced: %v", err)
				}
			}
			status := f.MassChangeStatus()
			if status == nil {
				t.Fatal("inbound gate disappeared before the scan checks")
			}
			beforeStatus := *status
			_, beforeNoopCursor := f.DurableCursor()
			if err := f.Scan(); err != nil {
				t.Fatalf("no-op scan was blocked: %v", err)
			}
			_, afterNoopCursor := f.DurableCursor()
			if afterNoopCursor != beforeNoopCursor {
				t.Fatalf("no-op scan advanced durable cursor: %d -> %d", beforeNoopCursor, afterNoopCursor)
			}
			if !reflect.DeepEqual(f.MassChangeStatus(), &beforeStatus) {
				t.Fatal("no-op scan changed the inbound proposal")
			}
			f.scanMu.Lock()
			window := f.scanWindow
			f.scanMu.Unlock()
			if window != nil || !f.NextOutboundDeadline().IsZero() {
				t.Fatalf("no-op scan retained an outbound window or deadline: window=%v deadline=%s", window != nil, f.NextOutboundDeadline())
			}

			added := addMassGateTestFile(t, f, "docs/local-safe-add.txt")
			if added.Deleted {
				t.Fatal("safe local addition was not published")
			}
			if fi, _, ok := f.Lookup(added.Name); !ok || fi.Deleted {
				t.Fatalf("safe addition missing from accepted index: %+v, found=%v", fi, ok)
			}
			if !reflect.DeepEqual(f.MassChangeStatus(), &beforeStatus) {
				t.Fatal("safe addition changed the inbound proposal")
			}
			if !f.NextOutboundDeadline().IsZero() {
				t.Fatalf("safe addition retained outbound deadline %s", f.NextOutboundDeadline())
			}

			beforeHeld := captureScanMassAccepted(t, f)
			deletedPath := filepath.Join(f.Root, "docs/item-00.txt")
			if err := os.Remove(deletedPath); err != nil {
				t.Fatal(err)
			}
			writeScanMassFile(t, f.Root, "docs/held-add.txt", []byte("held addition"))
			requireScanHeld(t, f.Scan())
			assertScanMassUnpublished(t, f, beforeHeld)
			if !reflect.DeepEqual(f.MassChangeStatus(), &beforeStatus) {
				t.Fatal("held delete-plus-add changed the inbound proposal")
			}
			if fi, _, ok := f.Lookup("docs/held-add.txt"); ok && !fi.Deleted {
				t.Fatalf("addition accompanying a delete was published: %+v", fi)
			}

			writeScanMassFile(t, f.Root, "docs/item-00.txt", []byte("baseline-00"))
			if err := f.Scan(); err != nil {
				t.Fatalf("scan after destructive reversion: %v", err)
			}
			if fi, _, ok := f.Lookup("docs/item-00.txt"); !ok || fi.Deleted {
				t.Fatalf("reverted path not live: %+v, found=%v", fi, ok)
			}
			if fi, _, ok := f.Lookup("docs/held-add.txt"); !ok || fi.Deleted {
				t.Fatalf("safe addition did not publish after reversion: %+v, found=%v", fi, ok)
			}
			if !reflect.DeepEqual(f.MassChangeStatus(), &beforeStatus) {
				t.Fatal("reversion scan changed the inbound proposal")
			}
			f.scanMu.Lock()
			window = f.scanWindow
			f.scanMu.Unlock()
			if window != nil || !f.NextOutboundDeadline().IsZero() {
				t.Fatalf("reversion retained destructive evidence: window=%v deadline=%s", window != nil, f.NextOutboundDeadline())
			}
		})
	}
}

func TestScopedScanAtCapRevalidatesPreviouslyHeldPaths(t *testing.T) {
	home := t.TempDir()
	f := newMassGateTestFolder(t, home)
	defer f.Close()
	names := numberedScanMassFiles(5)
	seedScanMassFiles(t, f, names)
	now := time.Date(2026, 6, 7, 8, 9, 10, 0, time.UTC)
	setScanMassClock(f, &now)
	before := captureScanMassAccepted(t, f)

	if err := os.Remove(filepath.Join(f.Root, filepath.FromSlash(names[0]))); err != nil {
		t.Fatal(err)
	}
	requireScanHeld(t, f.ScanPaths(context.Background(), []string{names[0]}))
	writeScanMassFile(t, f.Root, names[0], []byte("baseline-00"))
	if err := os.Remove(filepath.Join(f.Root, filepath.FromSlash(names[1]))); err != nil {
		t.Fatal(err)
	}
	now = now.Add(massScanHardCap)
	if err := f.ScanPaths(context.Background(), []string{names[1]}); err != nil {
		t.Fatalf("full physical revalidation at hard cap failed: %v", err)
	}
	if status := f.MassChangeStatus(); status != nil {
		t.Fatalf("changed-back path contributed stale destructive evidence: %+v", status)
	}
	items, _ := f.Snapshot()
	byName := make(map[string]FileInfo, len(items))
	for _, item := range items {
		byName[item.Name] = item
	}
	if byName[names[0]].Deleted || !byName[names[1]].Deleted {
		t.Fatalf("hard-cap scan published stale held paths: item0=%+v item1=%+v", byName[names[0]], byName[names[1]])
	}
	_, cursor := f.DurableCursor()
	if cursor != before.cursor+1 {
		t.Fatalf("hard-cap revalidation advanced cursor %d times", cursor-before.cursor)
	}
}

func TestOutboundApprovalRevalidatesUnseenEdit(t *testing.T) {
	home := t.TempDir()
	f := newMassGateTestFolder(t, home)
	defer f.Close()
	names := numberedScanMassFiles(5)
	seedScanMassFiles(t, f, names)
	before := captureScanMassAccepted(t, f)
	for _, name := range names[:2] {
		if err := os.Remove(filepath.Join(f.Root, filepath.FromSlash(name))); err != nil {
			t.Fatal(err)
		}
	}
	requireScanHeld(t, f.Scan())
	status := f.MassChangeStatus()
	if status == nil || status.State != "awaiting_decision" || status.DeleteCount != 2 {
		t.Fatalf("missing outbound proposal: %+v", status)
	}
	oldToken := status.Token
	request, err := f.RequestMassChangeDecision(MassChangeOutbound, "", status.Token, MassChangeApprove)
	if err != nil {
		t.Fatalf("request approval: %v", err)
	}
	writeScanMassFile(t, f.Root, names[0], []byte("baseline-00"))
	if err := os.Remove(filepath.Join(f.Root, filepath.FromSlash(names[2]))); err != nil {
		t.Fatal(err)
	}
	requireScanHeld(t, f.RevalidateOutbound(context.Background()))
	result, err := f.MassChangeDecisionResult(request.RequestID)
	if err != nil || result.State != "stale" {
		t.Fatalf("approval was not invalidated by the full physical revalidation: %+v, %v", result, err)
	}
	status = f.MassChangeStatus()
	if status == nil || status.State != "awaiting_decision" || status.DeleteCount != 2 || status.Token == oldToken {
		t.Fatalf("changed same-count evidence did not require a fresh proposal: %+v", status)
	}
	assertScanMassUnpublished(t, f, before)
}
