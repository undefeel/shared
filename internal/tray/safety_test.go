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
	if !view.selectEntry(page.Entries[0].ID) || !view.beginDelete(now) {
		t.Fatal("could not prepare deletion for selected entry")
	}
	if !view.selectEntry(page.Entries[1].ID) {
		t.Fatal("could not change selection")
	}
	if _, ok := view.confirmDelete(now); ok {
		t.Fatal("selection change retained a destructive confirmation")
	}
	if !view.beginDelete(now) {
		t.Fatal("could not prepare second deletion")
	}
	view.cancelConfirmations()
	if _, ok := view.confirmDelete(now); ok || len(view.entries) != 2 {
		t.Fatal("cancellation issued an action or discarded displayed data")
	}
	if !view.beginDelete(now) {
		t.Fatal("could not prepare expiring deletion")
	}
	if _, ok := view.confirmDelete(now.Add(confirmationLifetime)); ok {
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
	if !mass.beginConfirmation("approve", now) {
		t.Fatal("could not prepare mass decision")
	}
	changed := cloneMassProposal(proposal)
	changed.Token = "new-token"
	mass.replace(changed)
	if _, ok := mass.confirm("approve", now); ok {
		t.Fatal("changed token retained an actionable confirmation")
	}
	if !mass.beginConfirmation("decline", now) || !mass.expire(now.Add(confirmationLifetime)) {
		t.Fatal("mass confirmation did not expire")
	}
	if _, ok := mass.confirm("decline", now.Add(confirmationLifetime)); ok {
		t.Fatal("expired mass confirmation remained actionable")
	}
}

func TestMassDecisionCorrelationAndSingleFlight(t *testing.T) {
	pending := &app.MassChangeDecisionStatus{RequestID: "req-1", State: "pending"}
	approved := &app.MassChangeDecisionStatus{RequestID: "req-1", State: "approved"}
	if massDecisionSucceeded("req-1", "approve", pending) || massDecisionSucceeded("req-1", "decline", approved) {
		t.Fatal("pending or opposite terminal result was reported as success")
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
	if unavailable.beginConfirmation("approve", time.Now()) {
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
