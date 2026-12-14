package tray

import (
	"strings"
	"testing"
	"time"
	"unicode"

	"sharedir/internal/app"
	"sharedir/internal/folder"
	"sharedir/internal/i18n"
)

func TestSafetySnapshotsInvalidateStaleActions(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	view := historyView{}
	view.reset(7)
	first := view.beginFirstPage()
	page := &app.HistoryListResponse{Generation: 7, Entries: []app.HistoryEntry{
		{ID: "0123456789abcdef0123456789abcdef", Name: "docs/one.txt", Event: "replaced"},
		{ID: "1123456789abcdef0123456789abcdef", Name: "docs/two.txt", Event: "deleted"},
	}}
	if !view.applyPage(first, page) {
		t.Fatal("first displayed page was rejected")
	}
	if !view.selectEntry(page.Entries[0].ID) {
		t.Fatal("could not select first entry")
	}
	targetA, ok := view.currentSelection()
	if !ok || !view.beginDelete(targetA, now) {
		t.Fatal("could not prepare deletion for selected entry")
	}
	deleteA := view.deletion
	if !view.beginRestore(targetA, "original", now) || view.deletion != nil {
		t.Fatal("restore did not replace pending deletion")
	}
	restoreA := view.restore
	if _, ok := view.confirmDelete(deleteA, now); ok || view.restore != restoreA {
		t.Fatal("stale delete confirmation acted on or consumed a restore confirmation")
	}
	if !view.cancelRestore(restoreA) {
		t.Fatal("could not cancel restore confirmation")
	}
	if _, _, ok := view.confirmRestore(restoreA, now); ok {
		t.Fatal("cancelled restore remained actionable")
	}

	if !view.beginDelete(targetA, now) {
		t.Fatal("could not prepare second deletion")
	}
	staleDelete := view.deletion
	if !view.selectEntry(page.Entries[1].ID) {
		t.Fatal("could not change selection")
	}
	targetB, ok := view.currentSelection()
	if !ok || !view.beginRestore(targetB, "original", now) {
		t.Fatal("could not prepare restore for new selection")
	}
	currentRestore := view.restore
	if _, _, ok := view.confirmRestore(restoreA, now); ok || view.restore != currentRestore {
		t.Fatal("stale restore event acted on or consumed the current confirmation")
	}
	if !view.beginDelete(targetB, now) || view.restore != nil {
		t.Fatal("delete did not replace pending restore")
	}
	currentDelete := view.deletion
	if staleDelete.Serial == currentDelete.Serial {
		t.Fatal("replacement deletion reused a confirmation serial")
	}
	if _, ok := view.confirmDelete(staleDelete, now); ok || view.deletion != currentDelete {
		t.Fatal("stale deletion event acted on or consumed the current confirmation")
	}
	if view.cancelDelete(staleDelete) || view.deletion != currentDelete {
		t.Fatal("stale cancel event cancelled the current confirmation")
	}
	if !view.cancelDelete(currentDelete) || len(view.entries) != 2 {
		t.Fatal("cancellation discarded displayed data or failed")
	}
	if _, ok := view.confirmDelete(currentDelete, now); ok {
		t.Fatal("cancelled deletion remained actionable")
	}
	if !view.beginDelete(targetB, now) {
		t.Fatal("could not prepare expiring deletion")
	}
	expiringDelete := view.deletion
	if _, ok := view.confirmDelete(expiringDelete, now.Add(confirmationLifetime)); ok {
		t.Fatal("expired deletion confirmation remained actionable")
	}

	stalePageRequest := view.beginFirstPage()
	view.reset(8)
	if view.applyPage(stalePageRequest, &app.HistoryListResponse{Generation: 7, Entries: page.Entries}) {
		t.Fatal("late page response restored stale action handles")
	}

	proposal := &massProposal{Direction: "outbound", State: "awaiting_decision", Token: "old-token", DeleteCount: 2, BaselineFiles: 10}
	var mass massView
	mass.replace(proposal)
	displayedProposal := mass.proposal
	if !mass.beginConfirmation(displayedProposal, "approve", now) {
		t.Fatal("could not prepare mass decision")
	}
	staleConfirmation := mass.confirmation
	changed := cloneMassProposal(displayedProposal)
	changed.Token = "new-token"
	mass.replace(changed)
	if mass.beginConfirmation(displayedProposal, "approve", now) {
		t.Fatal("stale mass review event confirmed a replacement proposal")
	}
	if !mass.beginConfirmation(mass.proposal, "decline", now) {
		t.Fatal("could not prepare replacement proposal confirmation")
	}
	currentConfirmation := mass.confirmation
	if _, ok := mass.confirm(currentConfirmation, "approve", now); ok || mass.confirmation != currentConfirmation {
		t.Fatal("wrong confirmation button consumed the displayed decision")
	}
	if _, ok := mass.confirm(staleConfirmation, "approve", now); ok || mass.confirmation != currentConfirmation {
		t.Fatal("stale mass confirmation acted on or consumed the current confirmation")
	}
	if mass.cancel(staleConfirmation) || mass.confirmation != currentConfirmation {
		t.Fatal("stale cancel event cancelled the current mass confirmation")
	}
	if _, ok := mass.confirm(currentConfirmation, "decline", now); !ok {
		t.Fatal("current mass confirmation was not actionable")
	}
	if massWatchCancelledByProposal(mass.proposal, nil, false) || massWatchCancelledByProposal(mass.proposal, nil, true) {
		t.Fatal("proposal disappearance cancelled a correlated terminal poll")
	}
	replacement := cloneMassProposal(mass.proposal)
	replacement.PeerID = "replacement-peer"
	if !massWatchCancelledByProposal(mass.proposal, replacement, false) ||
		!massWatchCancelledByProposal(mass.proposal, replacement, true) {
		t.Fatal("proposal replacement did not invalidate an active watch")
	}
	if !mass.beginConfirmation(mass.proposal, "decline", now) || !mass.expire(now.Add(confirmationLifetime)) {
		t.Fatal("mass confirmation did not expire")
	}
	expiringConfirmation := mass.confirmation
	if _, ok := mass.confirm(expiringConfirmation, "decline", now.Add(confirmationLifetime)); ok {
		t.Fatal("expired mass confirmation remained actionable")
	}
}

func TestCandidateBindingsRejectStaleSlotReuse(t *testing.T) {
	var candidates candidateView
	if !candidates.replace([]string{"peer-a", "peer-b"}) {
		t.Fatal("initial candidates were not installed")
	}
	clicked := candidates.binding(0)
	if clicked == nil || clicked.ID != "peer-a" || !candidates.matches(clicked) {
		t.Fatal("displayed candidate binding was not current")
	}
	if candidates.replace([]string{"peer-a", "peer-b"}) || !candidates.matches(clicked) {
		t.Fatal("unchanged candidate refresh invalidated the displayed ID")
	}
	if !candidates.replace([]string{"peer-c", "peer-b"}) || candidates.matches(clicked) {
		t.Fatal("reused slot retained the previously displayed device")
	}
	current := candidates.binding(0)
	if current == nil || current.ID != "peer-c" || !candidates.matches(current) {
		t.Fatal("replacement candidate binding was not current")
	}
}

func TestActionStatusInvalidationAndExampleHeaders(t *testing.T) {
	identity := historyActionIdentity{DaemonID: "daemon-a", Generation: 9}
	status := app.Status{Running: true, ID: "daemon-a", History: &app.HistoryStatus{Generation: 9}}
	if !statusMatchesDaemon(&status, identity.DaemonID) || !historyActionMatchesStatus(identity, &status) ||
		historyActionResultStale(identity, "daemon-a", true, true, 9) ||
		massWatchInvalidated(identity, &status, true, 9) {
		t.Fatal("matching running daemon status was rejected")
	}
	if statusMatchesDaemon(&status, "") {
		t.Fatal("empty expected daemon identity was accepted")
	}
	changed := status
	changed.ID = ""
	if statusMatchesDaemon(&changed, identity.DaemonID) {
		t.Fatal("empty daemon status identity was accepted")
	}
	changed = status
	changed.ID = "daemon-b"
	if historyActionMatchesStatus(identity, &changed) ||
		!historyActionResultStale(identity, changed.ID, true, true, 9) ||
		!massWatchInvalidated(identity, &changed, true, 9) {
		t.Fatal("daemon replacement did not invalidate active safety operations")
	}
	changed = status
	changed.History = &app.HistoryStatus{Generation: 10}
	if historyActionMatchesStatus(identity, &changed) ||
		!historyActionResultStale(identity, changed.ID, true, true, 10) ||
		!massWatchInvalidated(identity, &changed, true, 9) {
		t.Fatal("generation change did not invalidate active safety operations")
	}
	changed = status
	changed.Running = false
	if statusMatchesDaemon(&changed, identity.DaemonID) ||
		!massWatchInvalidated(identity, &changed, true, 9) {
		t.Fatal("offline daemon did not invalidate an active watch")
	}
	changed = status
	changed.History = nil
	if !massWatchInvalidated(identity, &changed, true, 9) {
		t.Fatal("missing generation invalidated neither watch nor action")
	}
	if got := examplesHeaderKey("Delete examples:", 0); got != "Examples unavailable" {
		t.Fatalf("empty examples header = %q", got)
	}
	if got := examplesHeaderKey("Delete examples:", 1); got != "Delete examples:" {
		t.Fatalf("populated examples did not restore category: %q", got)
	}
	if got := examplesHeaderKey("Replacement examples:", 2); got != "Replacement examples:" {
		t.Fatalf("replacement category was not restored: %q", got)
	}
}

func TestHistoryMutationUncertainty(t *testing.T) {
	if historyMutationUncertain(nil) || historyMutationUncertain(app.ErrNotRunning) {
		t.Fatal("known no-send errors were treated as uncertain")
	}
	if !historyMutationUncertain(app.ErrUnresponsive) ||
		!historyMutationUncertain(&app.ControlError{Code: "control_invalid_response", StatusCode: 200}) ||
		!historyMutationUncertain(&app.ControlError{Code: "control_unexpected_status", StatusCode: 202}) ||
		!historyMutationUncertain(&app.ControlError{Code: "internal_error", StatusCode: 500}) ||
		historyMutationUncertain(&app.ControlError{Code: "history_stale", StatusCode: 409}) {
		t.Fatal("mutation outcomes were not classified conservatively")
	}
}

func TestMassDecisionCorrelationAndSingleFlight(t *testing.T) {
	pending := &app.MassChangeDecisionStatus{RequestID: "req-1", State: "pending"}
	cancelled := &app.MassChangeDecisionStatus{RequestID: "req-1", State: "cancelled"}
	timedOut := &app.MassChangeDecisionStatus{RequestID: "req-1", State: "pending", ErrorCode: "mass_change_pending"}
	approved := &app.MassChangeDecisionStatus{RequestID: "req-1", State: "approved"}
	if massDecisionSucceeded("req-1", "approve", pending) ||
		massDecisionSucceeded("req-1", "approve", cancelled) ||
		massDecisionSucceeded("req-1", "approve", timedOut) ||
		massDecisionSucceeded("req-1", "decline", approved) {
		t.Fatal("pending, cancelled, timed-out, or opposite result was reported as success")
	}
	if massDecisionSucceeded("req-2", "approve", approved) {
		t.Fatal("uncorrelated request ID was reported as success")
	}
	approved.ErrorCode = "mass_change_blocked"
	if massDecisionSucceeded("req-1", "approve", approved) {
		t.Fatal("terminal error was reported as success")
	}
	approved.ErrorCode = ""
	if !massDecisionSucceeded("req-1", "approve", approved) {
		t.Fatal("matching approval terminal result was rejected")
	}

	var gate operationGate
	if !gate.begin(1) || gate.begin(2) {
		t.Fatal("single-flight gate admitted duplicate operations")
	}
	if !gate.finish(1) || gate.finish(1) || !gate.begin(2) {
		t.Fatal("single-flight gate did not release exactly the completed operation")
	}
	if !gate.finish(2) || !gate.begin(3) || !gate.finish(3) || !gate.begin(4) {
		t.Fatal("invalidated operation did not release the gate")
	}
	if gate.finish(3) || !gate.finish(4) {
		t.Fatal("late invalidated result changed the replacement operation gate")
	}
}

func TestTrayTextIsLocalizedSafeAndReadOnlyWithoutStatus(t *testing.T) {
	long := strings.Repeat("файл🙂", 20) + "\n\u202e" + "tail"
	clean := sanitizeMenuText(long, 24)
	if len([]rune(clean)) > 24 || strings.ContainsAny(clean, "\n\r") {
		t.Fatalf("unsafe or unbounded menu text: %q", clean)
	}
	for _, r := range clean {
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			t.Fatalf("control/format rune survived sanitization: %U", r)
		}
	}

	history := &app.HistoryStatus{Generation: 0}
	if historyActionsAvailable(false, history) || historyActionsAvailable(true, nil) {
		t.Fatal("offline or missing optional history status exposed actions")
	}
	if massActionsAvailable(true, nil) || massActionsAvailable(false, &massProposal{State: "awaiting_decision", Token: "token"}) {
		t.Fatal("offline or missing optional mass status exposed actions")
	}
	var unavailable massView
	if unavailable.beginConfirmation(nil, "approve", time.Now()) {
		t.Fatal("missing optional mass status allowed a decision")
	}

	t.Setenv("LC_ALL", "")
	t.Setenv("LC_MESSAGES", "")
	t.Setenv("LANG", "ru_RU.UTF-8")
	if got := i18n.T("History"); got == "History" {
		t.Fatal("History label has no Russian translation")
	}
	if got := i18n.T("Confirm permanent deletion"); got == "Confirm permanent deletion" {
		t.Fatal("deletion confirmation has no Russian translation")
	}
	if got := i18n.T("Review exact set and approve on this device…"); got == "Review exact set and approve on this device…" {
		t.Fatal("mass review action has no Russian translation")
	}
	t.Setenv("LANG", "en_US.UTF-8")
	if got := i18n.T("History"); got != "History" {
		t.Fatalf("English History label changed: %q", got)
	}

	status := &folder.MassChangeStatus{State: "approval_requested", Direction: "outbound", Reason: "checking", DeleteCount: 1}
	proposal := massProposalFrom(status)
	if proposal == nil || proposal.actionable() {
		t.Fatal("non-awaiting mass state exposed an action")
	}
}
