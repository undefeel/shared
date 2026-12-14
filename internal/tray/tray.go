//go:build linux

// Package tray — иконка StatusNotifierItem для Linux-окружений с треем
// (Waybar в Omarchy 3, KDE и т.п.). В Omarchy 4 вместо неё — плагин оболочки,
// на macOS — нативное приложение из macos/.
package tray

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"fyne.io/systray"

	"sharedir/internal/app"
	"sharedir/internal/i18n"
	"sharedir/internal/identity"
)

const (
	peerSlots        = 4
	candidateSlots   = 5
	historyRowSlots  = historyPageLimit
	massExampleSlots = 3
	massWaitLimit    = 25 * time.Second
)

// Run показывает трей и блокируется до выхода. На macOS должен вызываться из
// главного потока. onQuit вызывается, когда пользователь выбрал «Выход».
func Run(d *app.Daemon, onQuit func()) {
	var stop context.CancelFunc
	systray.Run(func() { stop = onReady(d) }, func() {
		if stop != nil {
			stop()
		}
		if onQuit != nil {
			onQuit()
		}
	})
}

func Quit() { systray.Quit() }

type menu struct {
	header                  *systray.MenuItem
	peers                   [peerSlots]*systray.MenuItem
	historyBindings         [historyRowSlots]atomic.Pointer[historyRowBinding]
	candidateBindings       [candidateSlots]atomic.Pointer[candidateBinding]
	candidateView           candidateView
	historyTargetBinding    atomic.Pointer[historyTarget]
	historyRestoreBinding   atomic.Pointer[historyConfirmation]
	historyDeleteBinding    atomic.Pointer[historyConfirmation]
	massProposalBinding     atomic.Pointer[massProposal]
	massConfirmationBinding atomic.Pointer[massConfirmation]
	rootError               *systray.MenuItem
	pause                   *systray.MenuItem
	candidates              *systray.MenuItem
	candSlots               [candidateSlots]*systray.MenuItem
	noCands                 *systray.MenuItem
	lastIcon                iconState

	history historyMenu
	mass    massMenu

	online                bool
	daemonID              string
	paused                bool
	busy                  bool
	gate                  operationGate
	activeID              uint64
	activeKind            operationKind
	activeGen             uint64
	activeGenerationKnown bool
	activeMass            *massProposal
	activePost            bool
	activeStop            context.CancelFunc
	activeHistory         *historyActionIdentity
	nextOpID              uint64
}

type historyRow struct {
	item   *systray.MenuItem
	action *systray.MenuItem
}

type historyRowBinding struct {
	target historyTarget
}

type historyMenu struct {
	root           *systray.MenuItem
	usage          *systray.MenuItem
	warning        *systray.MenuItem
	feedback       *systray.MenuItem
	open           *systray.MenuItem
	page           *systray.MenuItem
	rows           [historyRowSlots]historyRow
	empty          *systray.MenuItem
	previous       *systray.MenuItem
	next           *systray.MenuItem
	selected       *systray.MenuItem
	restoreOrig    *systray.MenuItem
	restoreSnap    *systray.MenuItem
	prepareDelete  *systray.MenuItem
	restorePrompt  *systray.MenuItem
	restoreExplain *systray.MenuItem
	confirmRestore *systray.MenuItem
	cancelRestore  *systray.MenuItem
	deletePrompt   *systray.MenuItem
	deleteRisk     *systray.MenuItem
	confirmDelete  *systray.MenuItem
	cancelDelete   *systray.MenuItem

	status          *app.HistoryStatus
	generationKnown bool
	view            historyView
	feedbackText    string
}

type massMenu struct {
	root            *systray.MenuItem
	status          *systray.MenuItem
	peer            *systray.MenuItem
	deletes         *systray.MenuItem
	replacements    *systray.MenuItem
	baseline        *systray.MenuItem
	deleteHeader    *systray.MenuItem
	replaceHeader   *systray.MenuItem
	deleteExamples  [massExampleSlots]*systray.MenuItem
	replaceExamples [massExampleSlots]*systray.MenuItem
	reason          *systray.MenuItem
	scope           *systray.MenuItem
	feedback        *systray.MenuItem
	approve         *systray.MenuItem
	decline         *systray.MenuItem
	prompt          *systray.MenuItem
	confirmApprove  *systray.MenuItem
	confirmDecline  *systray.MenuItem
	cancel          *systray.MenuItem
	cancelWait      *systray.MenuItem

	view         massView
	feedbackText string
}

type menuEventKind uint8

const (
	eventOpenFolder menuEventKind = iota
	eventCopyID
	eventPause
	eventQuit
	eventCandidate
	eventHistoryOpen
	eventHistoryPrevious
	eventHistoryNext
	eventHistorySelect
	eventHistoryPrepareOriginal
	eventHistoryPrepareSnapshot
	eventHistoryConfirmRestore
	eventHistoryCancelRestore
	eventHistoryPrepareDelete
	eventHistoryConfirmDelete
	eventHistoryCancelDelete
	eventMassApprove
	eventMassDecline
	eventMassConfirmApprove
	eventMassConfirmDecline
	eventMassCancel
	eventMassCancelWait
)

type menuEvent struct {
	kind             menuEventKind
	candidate        *candidateBinding
	history          *historyRowBinding
	historyTarget    *historyTarget
	historyConfirm   *historyConfirmation
	massProposal     *massProposal
	massConfirmation *massConfirmation
}

type statusRequest struct{ sequence uint64 }

type statusResult struct {
	sequence uint64
	local    app.Status
	status   *app.Status
	err      error
}

type operationKind uint8

const (
	operationPair operationKind = iota
	operationPause
	operationHistoryList
	operationHistoryRestore
	operationHistoryDelete
	operationMassDecision
)

type trayOperation struct {
	id              uint64
	kind            operationKind
	ctx             context.Context
	paused          bool
	page            historyPageRequest
	target          historyTarget
	variant         string
	proposal        massProposal
	decision        string
	daemonID        string
	generation      uint64
	generationKnown bool
	peerID          string
}

type operationResult struct {
	id              uint64
	kind            operationKind
	pageRequest     historyPageRequest
	page            *app.HistoryListResponse
	name            string
	decisionState   string
	decisionError   bool
	decisionSuccess bool
	pauseFailed     bool
	status          *app.Status
	refreshedPage   *app.HistoryListResponse
	historyIdentity *historyActionIdentity
	daemonID        string
	generation      uint64
	generationKnown bool
	uncertain       bool
	errorKey        string
	pairFailed      bool
}

type operationMessage struct {
	id       uint64
	accepted bool
	result   *operationResult
}

// onReady constructs the bounded menu once. Menu mutations are serialized in
// eventLoop; the long-lived workers own all control-socket calls.
func onReady(d *app.Daemon) context.CancelFunc {
	ctx, cancel := context.WithCancel(context.Background())
	m := &menu{lastIcon: -1}
	m.setIcon(iconOffline)
	systray.SetTooltip("sharedir")

	m.header = systray.AddMenuItem("sharedir", "")
	m.header.Disable()
	m.rootError = systray.AddMenuItem("", "")
	m.rootError.Disable()
	m.rootError.Hide()
	for i := range m.peers {
		m.peers[i] = systray.AddMenuItem("", "")
		m.peers[i].Disable()
		m.peers[i].Hide()
	}
	systray.AddSeparator()
	openItem := systray.AddMenuItem(i18n.T("Open folder"), "")
	copyItem := systray.AddMenuItem(i18n.T("Copy my ID"), identity.Pretty(d.ID.ID))
	m.pause = systray.AddMenuItem(i18n.T("Pause synchronization"), "")
	m.candidates = systray.AddMenuItem(i18n.T("Add device"), "")
	m.noCands = m.candidates.AddSubMenuItem(i18n.T("Nobody found"), "")
	m.noCands.Disable()
	for i := range m.candSlots {
		m.candSlots[i] = m.candidates.AddSubMenuItem("", "")
		m.candSlots[i].Hide()
	}
	m.buildHistoryMenu()
	m.buildMassMenu()
	systray.AddSeparator()
	quitItem := systray.AddMenuItem(i18n.T("Quit"), "")

	updates := make(chan struct{}, 1)
	d.SetOnChange(func() {
		select {
		case updates <- struct{}{}:
		default:
		}
	})
	events := make(chan menuEvent, 64)
	bindMenuEvent(ctx, openItem, events, menuEvent{kind: eventOpenFolder})
	bindMenuEvent(ctx, copyItem, events, menuEvent{kind: eventCopyID})
	bindMenuEvent(ctx, m.pause, events, menuEvent{kind: eventPause})
	bindMenuEvent(ctx, quitItem, events, menuEvent{kind: eventQuit})
	for i, item := range m.candSlots {
		slot := i
		bindSnapshotMenuEvent(ctx, item, events, func() (menuEvent, bool) {
			binding := m.candidateBindings[slot].Load()
			if binding == nil {
				return menuEvent{}, false
			}
			return menuEvent{kind: eventCandidate, candidate: binding}, true
		})
	}
	bindMenuEvent(ctx, m.history.open, events, menuEvent{kind: eventHistoryOpen})
	bindMenuEvent(ctx, m.history.previous, events, menuEvent{kind: eventHistoryPrevious})
	bindMenuEvent(ctx, m.history.next, events, menuEvent{kind: eventHistoryNext})
	for i := range m.history.rows {
		bindHistoryRow(ctx, m.history.rows[i].action, events, &m.historyBindings[i])
	}
	bindSnapshotMenuEvent(ctx, m.history.restoreOrig, events, func() (menuEvent, bool) {
		target := m.historyTargetBinding.Load()
		return menuEvent{kind: eventHistoryPrepareOriginal, historyTarget: target}, target != nil
	})
	bindSnapshotMenuEvent(ctx, m.history.restoreSnap, events, func() (menuEvent, bool) {
		target := m.historyTargetBinding.Load()
		return menuEvent{kind: eventHistoryPrepareSnapshot, historyTarget: target}, target != nil
	})
	bindSnapshotMenuEvent(ctx, m.history.confirmRestore, events, func() (menuEvent, bool) {
		confirmation := m.historyRestoreBinding.Load()
		return menuEvent{kind: eventHistoryConfirmRestore, historyConfirm: confirmation}, confirmation != nil
	})
	bindSnapshotMenuEvent(ctx, m.history.cancelRestore, events, func() (menuEvent, bool) {
		confirmation := m.historyRestoreBinding.Load()
		return menuEvent{kind: eventHistoryCancelRestore, historyConfirm: confirmation}, confirmation != nil
	})
	bindSnapshotMenuEvent(ctx, m.history.prepareDelete, events, func() (menuEvent, bool) {
		target := m.historyTargetBinding.Load()
		return menuEvent{kind: eventHistoryPrepareDelete, historyTarget: target}, target != nil
	})
	bindSnapshotMenuEvent(ctx, m.history.confirmDelete, events, func() (menuEvent, bool) {
		confirmation := m.historyDeleteBinding.Load()
		return menuEvent{kind: eventHistoryConfirmDelete, historyConfirm: confirmation}, confirmation != nil
	})
	bindSnapshotMenuEvent(ctx, m.history.cancelDelete, events, func() (menuEvent, bool) {
		confirmation := m.historyDeleteBinding.Load()
		return menuEvent{kind: eventHistoryCancelDelete, historyConfirm: confirmation}, confirmation != nil
	})
	bindSnapshotMenuEvent(ctx, m.mass.approve, events, func() (menuEvent, bool) {
		proposal := m.massProposalBinding.Load()
		return menuEvent{kind: eventMassApprove, massProposal: proposal}, proposal != nil
	})
	bindSnapshotMenuEvent(ctx, m.mass.decline, events, func() (menuEvent, bool) {
		proposal := m.massProposalBinding.Load()
		return menuEvent{kind: eventMassDecline, massProposal: proposal}, proposal != nil
	})
	bindSnapshotMenuEvent(ctx, m.mass.confirmApprove, events, func() (menuEvent, bool) {
		confirmation := m.massConfirmationBinding.Load()
		return menuEvent{kind: eventMassConfirmApprove, massConfirmation: confirmation}, confirmation != nil
	})
	bindSnapshotMenuEvent(ctx, m.mass.confirmDecline, events, func() (menuEvent, bool) {
		confirmation := m.massConfirmationBinding.Load()
		return menuEvent{kind: eventMassConfirmDecline, massConfirmation: confirmation}, confirmation != nil
	})
	bindSnapshotMenuEvent(ctx, m.mass.cancel, events, func() (menuEvent, bool) {
		confirmation := m.massConfirmationBinding.Load()
		return menuEvent{kind: eventMassCancel, massConfirmation: confirmation}, confirmation != nil
	})
	bindMenuEvent(ctx, m.mass.cancelWait, events, menuEvent{kind: eventMassCancelWait})

	ctl := app.NewCtl(d.Home)
	statusRequests := make(chan statusRequest, 1)
	statusResults := make(chan statusResult, 1)
	operations := make(chan trayOperation, 1)
	operationMessages := make(chan operationMessage, 4)
	go statusWorker(ctx, d, ctl, statusRequests, statusResults)
	go operationWorker(ctx, d, ctl, operations, operationMessages)
	go m.eventLoop(ctx, cancel, d, updates, events, statusRequests, statusResults, operations, operationMessages)
	return cancel
}

func (m *menu) buildHistoryMenu() {
	m.history.root = systray.AddMenuItem(i18n.T("History"), "")
	h := m.history.root
	m.history.usage = h.AddSubMenuItem(i18n.T("History status unavailable"), "")
	m.history.usage.Disable()
	m.history.warning = h.AddSubMenuItem("", "")
	m.history.warning.Hide()
	m.history.feedback = h.AddSubMenuItem("", "")
	m.history.feedback.Hide()
	m.history.open = h.AddSubMenuItem(i18n.T("Show history"), "")
	m.history.page = h.AddSubMenuItem("", "")
	m.history.page.Hide()
	m.history.empty = h.AddSubMenuItem(i18n.T("No history entries."), "")
	m.history.empty.Disable()
	m.history.empty.Hide()
	for i := range m.history.rows {
		row := h.AddSubMenuItem("", "")
		selectItem := row.AddSubMenuItem(i18n.T("Select this entry"), "")
		row.Hide()
		m.history.rows[i] = historyRow{item: row, action: selectItem}
	}
	m.history.previous = h.AddSubMenuItem(i18n.T("Previous history page"), "")
	m.history.next = h.AddSubMenuItem(i18n.T("Next history page"), "")
	m.history.previous.Disable()
	m.history.next.Disable()
	m.history.selected = h.AddSubMenuItem(i18n.T("Select a history entry to see its actions."), "")
	m.history.selected.Disable()
	m.history.selected.Hide()
	m.history.restoreOrig = h.AddSubMenuItem(i18n.T("Prepare restore of original as a new synchronized copy…"), "")
	m.history.restoreSnap = h.AddSubMenuItem(i18n.T("Prepare restore of snapshot as a new synchronized copy…"), "")
	m.history.prepareDelete = h.AddSubMenuItem(i18n.T("Prepare permanent deletion…"), "")
	m.history.restorePrompt = h.AddSubMenuItem("", "")
	m.history.restoreExplain = m.history.restorePrompt.AddSubMenuItem(i18n.T("Creates a new file and never overwrites an existing path."), "")
	m.history.restoreExplain.Disable()
	m.history.confirmRestore = m.history.restorePrompt.AddSubMenuItem(i18n.T("Confirm restore as a new synchronized copy"), "")
	m.history.cancelRestore = m.history.restorePrompt.AddSubMenuItem(i18n.T("Cancel restore"), "")
	m.history.deletePrompt = h.AddSubMenuItem("", "")
	m.history.deleteRisk = m.history.deletePrompt.AddSubMenuItem(i18n.T("Both retained variants are removed. Open files may still write late changes."), "")
	m.history.deleteRisk.Disable()
	m.history.confirmDelete = m.history.deletePrompt.AddSubMenuItem(i18n.T("Confirm permanent deletion"), "")
	m.history.cancelDelete = m.history.deletePrompt.AddSubMenuItem(i18n.T("Cancel deletion"), "")
	m.history.restoreOrig.Hide()
	m.history.restoreSnap.Hide()
	m.history.prepareDelete.Hide()
	m.history.restorePrompt.Hide()
	m.history.deletePrompt.Hide()
}

func (m *menu) buildMassMenu() {
	m.mass.root = systray.AddMenuItem(i18n.T("Mass change"), "")
	v := m.mass.root
	m.mass.status = v.AddSubMenuItem(i18n.T("Mass-change status unavailable"), "")
	m.mass.status.Disable()
	m.mass.peer = v.AddSubMenuItem("", "")
	m.mass.peer.Disable()
	m.mass.peer.Hide()
	m.mass.deletes = v.AddSubMenuItem("", "")
	m.mass.deletes.Disable()
	m.mass.deletes.Hide()
	m.mass.replacements = v.AddSubMenuItem("", "")
	m.mass.replacements.Disable()
	m.mass.replacements.Hide()
	m.mass.baseline = v.AddSubMenuItem("", "")
	m.mass.baseline.Disable()
	m.mass.baseline.Hide()
	m.mass.deleteHeader = v.AddSubMenuItem(i18n.T("Delete examples:"), "")
	m.mass.deleteHeader.Disable()
	m.mass.deleteHeader.Hide()
	for i := range m.mass.deleteExamples {
		m.mass.deleteExamples[i] = v.AddSubMenuItem("", "")
		m.mass.deleteExamples[i].Disable()
		m.mass.deleteExamples[i].Hide()
	}
	m.mass.replaceHeader = v.AddSubMenuItem(i18n.T("Replacement examples:"), "")
	m.mass.replaceHeader.Disable()
	m.mass.replaceHeader.Hide()
	for i := range m.mass.replaceExamples {
		m.mass.replaceExamples[i] = v.AddSubMenuItem("", "")
		m.mass.replaceExamples[i].Disable()
		m.mass.replaceExamples[i].Hide()
	}
	m.mass.reason = v.AddSubMenuItem("", "")
	m.mass.reason.Disable()
	m.mass.reason.Hide()
	m.mass.scope = v.AddSubMenuItem(i18n.T("Decision applies only on this device to the exact set shown."), "")
	m.mass.scope.Disable()
	m.mass.feedback = v.AddSubMenuItem("", "")
	m.mass.feedback.Hide()
	m.mass.approve = v.AddSubMenuItem(i18n.T("Review exact set and approve on this device…"), "")
	m.mass.decline = v.AddSubMenuItem(i18n.T("Review exact set and decline on this device…"), "")
	m.mass.prompt = v.AddSubMenuItem("", "")
	m.mass.confirmApprove = m.mass.prompt.AddSubMenuItem(i18n.T("Confirm approval for this exact set"), "")
	m.mass.confirmDecline = m.mass.prompt.AddSubMenuItem(i18n.T("Confirm decline; this set stays blocked until corrected"), "")
	m.mass.cancel = m.mass.prompt.AddSubMenuItem(i18n.T("Cancel decision"), "")
	m.mass.cancelWait = v.AddSubMenuItem(i18n.T("Stop waiting; decision may still finish (do not retry)"), "")
	m.mass.approve.Hide()
	m.mass.decline.Hide()
	m.mass.prompt.Hide()
	m.mass.cancelWait.Hide()
}

func bindHistoryRow(ctx context.Context, item *systray.MenuItem, events chan<- menuEvent, binding *atomic.Pointer[historyRowBinding]) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case _, ok := <-item.ClickedCh:
				if !ok {
					return
				}
				event := menuEvent{kind: eventHistorySelect, history: binding.Load()}
				if event.history == nil {
					continue
				}
				select {
				case events <- event:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
}

func bindMenuEvent(ctx context.Context, item *systray.MenuItem, events chan<- menuEvent, event menuEvent) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case _, ok := <-item.ClickedCh:
				if !ok {
					return
				}
				select {
				case events <- event:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
}

func bindSnapshotMenuEvent(ctx context.Context, item *systray.MenuItem, events chan<- menuEvent, snapshot func() (menuEvent, bool)) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case _, ok := <-item.ClickedCh:
				if !ok {
					return
				}
				event, valid := snapshot()
				if !valid {
					continue
				}
				select {
				case events <- event:
				case <-ctx.Done():
					return
				}
			}
		}
	}()
}

func statusWorker(ctx context.Context, d *app.Daemon, ctl *app.Ctl, requests <-chan statusRequest, results chan statusResult) {
	for {
		select {
		case <-ctx.Done():
			return
		case request := <-requests:
			if ctx.Err() != nil {
				return
			}
			local := d.Status()
			status, err := ctl.Status()
			result := statusResult{sequence: request.sequence, local: local, status: status, err: err}
			select {
			case results <- result:
			case <-ctx.Done():
				return
			default:
				select {
				case <-results:
				default:
				}
				select {
				case results <- result:
				case <-ctx.Done():
					return
				}
			}
		}
	}
}

func operationWorker(ctx context.Context, d *app.Daemon, ctl *app.Ctl, operations <-chan trayOperation, messages chan<- operationMessage) {
	for {
		select {
		case <-ctx.Done():
			return
		case operation := <-operations:
			if ctx.Err() != nil {
				return
			}
			result := executeOperation(ctx, d, ctl, operation, messages)
			select {
			case messages <- operationMessage{id: operation.id, result: &result}:
			case <-ctx.Done():
				return
			}
		}
	}
}

func executeOperation(root context.Context, d *app.Daemon, ctl *app.Ctl, operation trayOperation, messages chan<- operationMessage) operationResult {
	result := operationResult{
		id: operation.id, kind: operation.kind, pageRequest: operation.page,
		daemonID: operation.daemonID, generation: operation.generation, generationKnown: operation.generationKnown,
	}
	switch operation.kind {
	case operationPair:
		if err := d.Pair(operation.peerID, "", ""); err != nil {
			result.pairFailed = true
		}
		return result
	case operationPause:
		if err := ctl.SetPaused(operation.paused); err != nil {
			result.pauseFailed = true
		}
		return result
	case operationHistoryList:
		if operation.ctx != nil && operation.ctx.Err() != nil {
			result.errorKey = "history_stale"
			return result
		}
		page, err := ctl.HistoryList(app.HistoryListRequest{Generation: operation.page.Generation, Limit: historyPageLimit, Cursor: operation.page.Cursor})
		if err != nil {
			result.errorKey = controlErrorKey(err)
			return result
		}
		if operation.ctx != nil && operation.ctx.Err() != nil {
			result.errorKey = "history_stale"
			return result
		}
		result.page = page
		return result
	case operationHistoryRestore, operationHistoryDelete:
		identity := historyActionIdentity{DaemonID: operation.daemonID, Generation: operation.target.Generation}
		result.historyIdentity = &identity
		status, err := ctl.Status()
		if err != nil {
			result.errorKey = controlErrorKey(err)
			return result
		}
		if operation.ctx != nil && operation.ctx.Err() != nil {
			result.errorKey = "history_stale"
			return result
		}
		if !historyActionMatchesStatus(identity, status) {
			result.errorKey = "history_stale"
			return result
		}
		if operation.kind == operationHistoryRestore {
			restored, err := ctl.HistoryRestore(app.HistoryRestoreRequest{Generation: operation.target.Generation, ID: operation.target.ID, Variant: operation.variant})
			if err != nil {
				result.errorKey = controlErrorKey(err)
				result.uncertain = historyMutationUncertain(err)
				return result
			}
			result.name = restored.Name
		} else {
			if _, err := ctl.HistoryDelete(app.HistoryDeleteRequest{Generation: operation.target.Generation, ID: operation.target.ID, Confirm: true}); err != nil {
				result.errorKey = controlErrorKey(err)
				result.uncertain = historyMutationUncertain(err)
				return result
			}
			result.name = operation.target.Name
		}
		if operation.ctx != nil && operation.ctx.Err() != nil {
			result.uncertain = true
			return result
		}
		updated, err := ctl.Status()
		if err != nil || !statusMatchesDaemon(updated, operation.daemonID) {
			result.uncertain = true
			if err != nil {
				result.errorKey = controlErrorKey(err)
			}
			return result
		}
		result.status = updated
		if updated.History != nil {
			page, pageErr := ctl.HistoryList(app.HistoryListRequest{Generation: updated.History.Generation, Limit: historyPageLimit})
			if pageErr == nil && page != nil && page.Generation == updated.History.Generation {
				result.refreshedPage = page
			}
		}
		return result
	case operationMassDecision:
		fresh, err := ctl.Status()
		if err != nil {
			result.errorKey = controlErrorKey(err)
			return result
		}
		freshProposal := massProposalFrom(fresh.MassChange)
		if operation.ctx == nil || operation.ctx.Err() != nil || !statusMatchesDaemon(fresh, operation.daemonID) ||
			(operation.generationKnown && (fresh.History == nil || fresh.History.Generation != operation.generation)) ||
			freshProposal == nil || !freshProposal.actionable() || !sameMassProposal(&operation.proposal, freshProposal) {
			result.errorKey = "mass_change_stale"
			return result
		}
		accepted, err := ctl.RequestMassChange(operation.ctx, app.MassChangeDecisionRequest{
			Direction: operation.proposal.Direction, PeerID: operation.proposal.PeerID,
			Decision: operation.decision, Token: operation.proposal.Token,
		})
		if err != nil {
			result.errorKey = controlErrorKey(err)
			return result
		}
		select {
		case messages <- operationMessage{id: operation.id, accepted: true}:
		case <-root.Done():
			return result
		}
		deadline := time.Now().Add(massWaitLimit)
		for {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				result.errorKey = "mass_change_pending"
				return result
			}
			decision, err := ctl.MassChangeDecision(operation.ctx, accepted.RequestID, remaining)
			if err != nil {
				result.errorKey = controlErrorKey(err)
				if operation.ctx.Err() != nil {
					result.errorKey = "mass_wait_cancelled"
				}
				return result
			}
			if decision.State != "pending" {
				result.decisionState = decision.State
				result.decisionError = decision.ErrorCode != ""
				result.decisionSuccess = massDecisionSucceeded(accepted.RequestID, operation.decision, decision)
				if !result.decisionSuccess && result.decisionError {
					result.errorKey = decision.ErrorCode
				}
				return result
			}
			select {
			case <-operation.ctx.Done():
				result.errorKey = "mass_wait_cancelled"
				return result
			case <-root.Done():
				return result
			case <-time.After(300 * time.Millisecond):
			}
		}
	}
	return result
}

func (m *menu) eventLoop(ctx context.Context, cancel context.CancelFunc, d *app.Daemon, updates <-chan struct{}, events <-chan menuEvent, statusRequests chan statusRequest, statusResults <-chan statusResult, operations chan<- trayOperation, operationMessages <-chan operationMessage) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	debounce := time.NewTimer(time.Hour)
	if !debounce.Stop() {
		<-debounce.C
	}
	defer debounce.Stop()
	var latestStatusSequence uint64

	requestStatus := func() {
		latestStatusSequence++
		request := statusRequest{sequence: latestStatusSequence}
		select {
		case statusRequests <- request:
		default:
			select {
			case <-statusRequests:
			default:
			}
			select {
			case statusRequests <- request:
			default:
			}
		}
	}
	resetDebounce := func() {
		if !debounce.Stop() {
			select {
			case <-debounce.C:
			default:
			}
		}
		debounce.Reset(200 * time.Millisecond)
	}

	m.refreshBase(d.Status())
	requestStatus()
	for {
		select {
		case <-ctx.Done():
			cancel()
			return
		case <-ticker.C:
			m.refreshBase(d.Status())
			requestStatus()
			if m.history.view.expire(time.Now()) || m.mass.view.expire(time.Now()) {
				m.renderSafety()
			}
		case <-updates:
			m.refreshBase(d.Status())
			resetDebounce()
		case <-debounce.C:
			requestStatus()
		case result := <-statusResults:
			if result.sequence != latestStatusSequence {
				continue
			}
			m.refreshBase(result.local)
			if result.err != nil || result.status == nil || !result.status.Running {
				m.applyUnavailable(result.local, controlErrorKey(result.err))
			} else {
				m.applySafetyStatus(*result.status)
			}
		case event := <-events:
			if event.kind == eventQuit {
				cancel()
				systray.Quit()
				return
			}
			m.handleEvent(ctx, d, event, operations, requestStatus)
		case message := <-operationMessages:
			if message.id != m.activeID {
				continue
			}
			if message.accepted {
				m.activePost = true
				m.mass.feedbackText = i18n.T("Decision submitted; checking terminal result. HTTP 202 is pending, not success.")
				m.renderSafety()
				continue
			}
			if message.result != nil {
				m.finishOperation(*message.result, requestStatus)
			}
		}
	}
}

func (m *menu) handleEvent(ctx context.Context, d *app.Daemon, event menuEvent, operations chan<- trayOperation, requestStatus func()) {
	switch event.kind {
	case eventOpenFolder:
		openPath(d.Config().Folder)
	case eventCopyID:
		copyText(identity.Pretty(d.ID.ID))
	case eventPause:
		m.startOperation(ctx, operations, trayOperation{kind: operationPause, paused: !m.paused})
	case eventCandidate:
		if m.candidateView.matches(event.candidate) {
			m.startOperation(ctx, operations, trayOperation{kind: operationPair, peerID: event.candidate.ID})
		}
	case eventHistoryOpen:
		m.mass.view.clearConfirmation()
		if !m.historyUsable() {
			m.history.feedbackText = i18n.T("History actions are unavailable until status is refreshed.")
			m.renderSafety()
			return
		}
		if m.busy {
			m.setHistoryFeedback(i18n.T("Another operation is in progress."))
			return
		}
		m.clearHistoryBindings()
		request := m.history.view.beginFirstPage()
		m.setHistoryFeedback(i18n.T("Loading history page…"))
		m.startOperation(ctx, operations, trayOperation{kind: operationHistoryList, page: request})
	case eventHistoryPrevious, eventHistoryNext:
		m.mass.view.clearConfirmation()
		if m.busy {
			m.setHistoryFeedback(i18n.T("Another operation is in progress."))
			return
		}
		var request historyPageRequest
		var ok bool
		if event.kind == eventHistoryPrevious {
			request, ok = m.history.view.beginPreviousPage()
		} else {
			request, ok = m.history.view.beginNextPage()
		}
		if ok {
			m.clearHistoryBindings()
			m.activeGen = request.Generation
			m.startOperation(ctx, operations, trayOperation{kind: operationHistoryList, page: request})
			m.renderSafety()
		}
	case eventHistorySelect:
		m.mass.view.clearConfirmation()
		if event.history != nil && m.history.view.selectTarget(event.history.target) {
			m.renderSafety()
		}
	case eventHistoryPrepareOriginal, eventHistoryPrepareSnapshot:
		m.mass.view.clearConfirmation()
		if m.busy {
			m.setHistoryFeedback(i18n.T("Another operation is in progress."))
			return
		}
		variant := "original"
		if event.kind == eventHistoryPrepareSnapshot {
			variant = "snapshot"
		}
		if event.historyTarget == nil || !m.history.view.beginRestore(*event.historyTarget, variant, time.Now()) {
			return
		}
		m.renderSafety()
	case eventHistoryConfirmRestore:
		target, variant, ok := m.history.view.confirmRestore(event.historyConfirm, time.Now())
		if !ok || !m.historyUsable() || m.busy {
			m.setHistoryFeedback(i18n.T("History selection expired; review the entry again."))
			return
		}
		m.startOperation(ctx, operations, trayOperation{kind: operationHistoryRestore, target: target, variant: variant, daemonID: m.daemonID})
	case eventHistoryCancelRestore:
		m.history.view.cancelRestore(event.historyConfirm)
		m.renderSafety()
	case eventHistoryPrepareDelete:
		m.mass.view.clearConfirmation()
		if m.busy {
			m.setHistoryFeedback(i18n.T("Another operation is in progress."))
			return
		}
		if event.historyTarget == nil || !m.history.view.beginDelete(*event.historyTarget, time.Now()) {
			return
		}
		m.renderSafety()
	case eventHistoryConfirmDelete:
		target, ok := m.history.view.confirmDelete(event.historyConfirm, time.Now())
		if !ok || !m.historyUsable() || m.busy {
			m.setHistoryFeedback(i18n.T("History selection expired; review the entry again."))
			return
		}
		m.startOperation(ctx, operations, trayOperation{kind: operationHistoryDelete, target: target, daemonID: m.daemonID})
	case eventHistoryCancelDelete:
		m.history.view.cancelDelete(event.historyConfirm)
		m.renderSafety()
	case eventMassApprove, eventMassDecline:
		m.history.view.cancelConfirmations()
		decision := "approve"
		if event.kind == eventMassDecline {
			decision = "decline"
		}
		if m.busy || !m.online || m.daemonID == "" || !m.mass.view.beginConfirmation(event.massProposal, decision, time.Now()) {
			m.mass.feedbackText = i18n.T("Only an awaiting decision can be reviewed.")
			m.renderSafety()
			return
		}
		m.renderSafety()
	case eventMassConfirmApprove, eventMassConfirmDecline:
		decision := "approve"
		if event.kind == eventMassConfirmDecline {
			decision = "decline"
		}
		proposal, ok := m.mass.view.confirm(event.massConfirmation, decision, time.Now())
		if !ok || !m.online || m.daemonID == "" || m.busy {
			m.mass.feedbackText = i18n.T("Proposal changed or expired; review the current exact set.")
			m.renderSafety()
			return
		}
		op := trayOperation{kind: operationMassDecision, proposal: proposal, decision: decision, daemonID: m.daemonID}
		op.generationKnown = m.history.generationKnown
		if op.generationKnown {
			op.generation = m.history.view.generation
		}
		m.startOperation(ctx, operations, op)
	case eventMassCancel:
		m.mass.view.cancel(event.massConfirmation)
		m.renderSafety()
	case eventMassCancelWait:
		if m.activeKind == operationMassDecision && m.activeStop != nil {
			m.activeStop()
			m.mass.feedbackText = i18n.T("Stopped waiting. The decision may still finish; do not retry automatically.")
			m.renderSafety()
		}
	}
}

func (m *menu) startOperation(ctx context.Context, operations chan<- trayOperation, operation trayOperation) {
	if m.busy {
		if operation.kind == operationMassDecision {
			m.mass.feedbackText = i18n.T("Another operation is in progress.")
		} else {
			m.history.feedbackText = i18n.T("Another operation is in progress.")
		}
		m.renderSafety()
		return
	}
	m.nextOpID++
	operation.id = m.nextOpID
	if !m.gate.begin(operation.id) {
		m.history.feedbackText = i18n.T("Another operation is in progress.")
		m.renderSafety()
		return
	}
	m.busy = true
	m.activeID = operation.id
	m.activeKind = operation.kind
	m.activeMass = nil
	m.activePost = false
	m.activeHistory = nil
	m.activeGenerationKnown = false
	if operation.kind != operationPair {
		operation.ctx, m.activeStop = context.WithCancel(ctx)
	}
	if operation.kind == operationMassDecision {
		m.activeMass = cloneMassProposal(&operation.proposal)
		m.activeGen = operation.generation
		m.activeGenerationKnown = operation.generationKnown
		m.activeStop()
		operation.ctx, m.activeStop = context.WithTimeout(ctx, massWaitLimit+10*time.Second)
	} else if operation.kind == operationHistoryRestore || operation.kind == operationHistoryDelete {
		m.activeGen = operation.target.Generation
		m.activeGenerationKnown = true
		m.activeHistory = &historyActionIdentity{DaemonID: operation.daemonID, Generation: operation.target.Generation}
	} else if operation.kind == operationHistoryList {
		m.activeGen = operation.page.Generation
		m.activeGenerationKnown = true
	}
	select {
	case operations <- operation:
	case <-ctx.Done():
		if m.activeStop != nil {
			m.activeStop()
		}
		m.activeStop = nil
		m.busy = false
		m.activeID = 0
		m.activeKind = operationPair
		m.activeHistory = nil
		m.activeGenerationKnown = false
		m.gate.finish(operation.id)
	}
	m.renderSafety()
}

func (m *menu) finishOperation(result operationResult, requestStatus func()) {
	if !m.gate.finish(result.id) {
		return
	}
	historyIdentity := m.activeHistory
	if m.activeStop != nil {
		m.activeStop()
		m.activeStop = nil
	}
	m.busy = false
	m.activeMass = nil
	m.activePost = false
	m.activeHistory = nil
	m.activeGenerationKnown = false

	switch result.kind {
	case operationPair:
		if result.pairFailed {
			m.candidates.SetTooltip(i18n.T("Could not add this device."))
		}
	case operationPause:
		if result.pauseFailed {
			m.history.feedbackText = i18n.T("Could not change synchronization pause state.")
		} else {
			requestStatus()
		}
	case operationHistoryList:
		if result.errorKey != "" {
			m.history.view.failPage(result.pageRequest)
			m.clearHistoryBindings()
			m.setHistoryFeedback(i18n.T("History request failed: %s", i18n.T(result.errorKey)))
		} else if m.history.view.applyPage(result.pageRequest, result.page) {
			m.publishHistoryBindings()
			m.setHistoryFeedback(i18n.T("History page loaded: %d entries.", len(result.page.Entries)))
		}
	case operationHistoryRestore, operationHistoryDelete:
		if result.uncertain {
			m.invalidateSafety()
			m.history.feedbackText = i18n.T("History result uncertain; may be sent. Verify before retrying.")
			requestStatus()
		} else if result.errorKey != "" {
			m.setHistoryFeedback(i18n.T("History action failed: %s", i18n.T(result.errorKey)))
		} else if historyIdentity == nil || result.historyIdentity == nil || *historyIdentity != *result.historyIdentity ||
			historyActionResultStale(*historyIdentity, m.daemonID, m.online, m.history.generationKnown, m.history.view.generation) ||
			result.status == nil || !statusMatchesDaemon(result.status, historyIdentity.DaemonID) {
			m.invalidateSafety()
			m.history.feedbackText = i18n.T("History result uncertain; may be sent. Verify before retrying.")
			requestStatus()
		} else {
			var successFeedback string
			if result.kind == operationHistoryRestore {
				successFeedback = i18n.T("Restored as %s; it is a new synchronized file.", strconv.Quote(sanitizeMenuText(result.name, 4096)))
			} else {
				successFeedback = i18n.T("Deleted both retained versions for %s; an open descriptor can still write late changes.", strconv.Quote(sanitizeMenuText(result.name, 4096)))
			}
			generation := uint64(0)
			if result.status.History != nil {
				generation = result.status.History.Generation
			}
			m.history.view.reset(generation)
			m.clearHistoryBindings()
			m.applySafetyStatus(*result.status)
			if result.status.History != nil && result.refreshedPage != nil {
				request := m.history.view.beginFirstPage()
				if m.history.view.applyPage(request, result.refreshedPage) {
					m.publishHistoryBindings()
				}
			}
			m.history.feedbackText = successFeedback
			requestStatus()
		}
	case operationMassDecision:
		if !m.online || result.daemonID == "" || m.daemonID != result.daemonID ||
			(result.generationKnown && (!m.history.generationKnown || m.history.view.generation != result.generation)) {
			m.mass.feedbackText = i18n.T("Decision outcome is unknown; no retry was sent.")
			requestStatus()
		} else if result.decisionSuccess {
			if result.decisionState == "approved" {
				m.mass.feedbackText = i18n.T("Exact mass-change set approved on this device.")
			} else {
				m.mass.feedbackText = i18n.T("Exact mass-change set declined; it remains blocked until corrected.")
			}
		} else if result.errorKey != "" {
			m.mass.feedbackText = i18n.T("Mass-change decision not confirmed: %s", i18n.T(result.errorKey))
		} else if result.decisionState != "" {
			m.mass.feedbackText = i18n.T("Decision ended in state %s; requested decision was not confirmed.", i18n.T(result.decisionState))
		} else {
			m.mass.feedbackText = i18n.T("Decision outcome is unknown; no retry was sent.")
		}
		requestStatus()
	}
	m.renderSafety()
}

func (m *menu) applyUnavailable(local app.Status, errorKey string) {
	wasOnline := m.online
	oldID := m.daemonID
	m.online = false
	m.daemonID = local.ID
	historyActionInvalidated := false
	if wasOnline || (oldID != "" && oldID != local.ID) {
		historyActionInvalidated = m.invalidateSafety()
	}
	m.history.status = nil
	m.history.generationKnown = false
	m.history.view.reset(0)
	m.mass.view.replace(nil)
	if errorKey == "" {
		errorKey = "control_unresponsive"
	}
	if historyActionInvalidated {
		m.history.feedbackText = i18n.T("History result uncertain; may be sent. Verify before retrying.")
	} else {
		m.history.feedbackText = i18n.T("Safety controls unavailable: %s", i18n.T(errorKey))
	}
	m.mass.feedbackText = i18n.T("Safety controls unavailable: %s", i18n.T(errorKey))
	m.renderSafety()
}

func (m *menu) applySafetyStatus(status app.Status) {
	if !status.Running {
		m.applyUnavailable(status, "control_not_running")
		return
	}
	oldOnline, oldID := m.online, m.daemonID
	if m.activeKind == operationMassDecision && m.activeStop != nil &&
		massWatchInvalidated(historyActionIdentity{DaemonID: oldID, Generation: m.activeGen}, &status, m.activeGenerationKnown, m.activeGen) {
		m.activeStop()
	}
	historyActionInvalidated := false
	if (oldOnline && oldID != status.ID) || !oldOnline {
		historyActionInvalidated = m.invalidateSafety()
	} else if m.activeHistory != nil && !historyActionMatchesStatus(*m.activeHistory, &status) {
		historyActionInvalidated = m.invalidateActiveHistoryAction()
	}
	m.online = true
	m.daemonID = status.ID
	if m.history.generationKnown && status.History != nil && m.history.view.generation != status.History.Generation {
		m.history.view.reset(status.History.Generation)
		m.clearHistoryBindings()
		m.mass.view.clearConfirmation()
		if historyActionInvalidated {
			m.history.feedbackText = i18n.T("History result uncertain; may be sent. Verify before retrying.")
		} else {
			m.history.feedbackText = i18n.T("History generation changed; review the page again.")
		}
		if (m.activeKind == operationMassDecision || m.activeKind == operationHistoryList) && m.activeStop != nil {
			m.activeStop()
		}
	} else if !m.history.generationKnown && status.History != nil {
		m.history.view.reset(status.History.Generation)
	}
	if status.History == nil {
		if m.history.generationKnown {
			m.history.view.reset(m.history.view.generation)
			m.clearHistoryBindings()
		}
		m.history.status = nil
		m.history.generationKnown = false
	} else {
		copy := *status.History
		m.history.status = &copy
		m.history.generationKnown = true
	}
	if m.activeKind == operationHistoryList && m.activeStop != nil &&
		(!m.history.generationKnown || m.activeGen != m.history.view.generation) {
		m.activeStop()
	}
	newProposal := massProposalFrom(status.MassChange)
	m.mass.view.replace(newProposal)
	if m.activeKind == operationMassDecision && m.activeStop != nil &&
		massWatchCancelledByProposal(m.activeMass, newProposal, m.activePost) {
		m.activeStop()
	}
	m.renderSafety()
}

func (m *menu) invalidateSafety() bool {
	historyActionInvalidated := m.invalidateActiveHistoryAction()
	m.history.view.reset(0)
	m.clearHistoryBindings()
	m.history.status = nil
	m.history.generationKnown = false
	m.mass.view.replace(nil)
	m.history.feedbackText = ""
	m.mass.feedbackText = ""
	if historyActionInvalidated {
		m.history.feedbackText = i18n.T("History result uncertain; may be sent. Verify before retrying.")
	}
	if m.activeKind == operationMassDecision && m.activeStop != nil {
		m.activeStop()
	}
	return historyActionInvalidated
}

func (m *menu) invalidateActiveHistoryAction() bool {
	if m.activeHistory == nil || (m.activeKind != operationHistoryRestore && m.activeKind != operationHistoryDelete) {
		return false
	}
	if m.activeStop != nil {
		m.activeStop()
		m.activeStop = nil
	}
	m.gate.finish(m.activeID)
	m.activeID = 0
	m.activeKind = operationPair
	m.activeMass = nil
	m.activePost = false
	m.activeGenerationKnown = false
	m.activeHistory = nil
	m.busy = false
	return true
}

func (m *menu) clearHistoryBindings() {
	for i := range m.historyBindings {
		m.historyBindings[i].Store(nil)
	}
}
func (m *menu) clearCandidateBindings() {
	for i := range m.candidateBindings {
		m.candidateBindings[i].Store(nil)
	}
}

func (m *menu) publishHistoryBindings() {
	m.clearHistoryBindings()
	for i, entry := range m.history.view.entries {
		target := historyTarget{
			ID: entry.ID, Generation: m.history.view.generation, PageSerial: m.history.view.serial,
			Name: entry.Name, Event: entry.Event, CreatedAt: entry.CreatedAt, Size: entry.Size,
			Protected: entry.Protected, HasSnapshot: entry.HasSnapshot, Changed: entry.Changed,
		}
		m.historyBindings[i].Store(&historyRowBinding{target: target})
	}
}

func (m *menu) historyUsable() bool {
	return m.daemonID != "" && m.history.generationKnown && historyActionsAvailable(m.online, m.history.status)
}

func (m *menu) setHistoryFeedback(text string) {
	m.history.feedbackText = text
	m.renderSafety()
}

func (m *menu) renderSafety() {
	m.renderHistory()
	m.renderMass()
}

func (m *menu) renderHistory() {
	h := &m.history
	m.historyTargetBinding.Store(nil)
	m.historyRestoreBinding.Store(nil)
	m.historyDeleteBinding.Store(nil)
	if !m.online {
		h.usage.SetTitle(i18n.T("History unavailable while the daemon is offline."))
	} else if h.status == nil {
		h.usage.SetTitle(i18n.T("History is not exposed by this daemon."))
	} else if h.status.ReasonCode == "history_unavailable" {
		h.usage.SetTitle(i18n.T("History usage unavailable (generation %d).", h.status.Generation))
	} else {
		h.usage.SetTitle(i18n.T("History: %d versions · %s used / %s; %s free · %s reserve (generation %d).",
			h.status.Versions, formatMenuBytes(h.status.LogicalBytes), formatMenuBytes(h.status.LimitBytes),
			formatMenuBytes(h.status.FreeBytes), formatMenuBytes(h.status.ReserveBytes), h.status.Generation))
	}
	h.usage.SetTooltip(i18n.T("Cached history usage summary; history pages are loaded only on request."))
	if h.status != nil && h.status.Blocked {
		reason := sanitizeMenuText(h.status.Reason, 180)
		code := i18n.T(h.status.ReasonCode)
		h.warning.SetTitle(i18n.T("History is blocked: %s — %s", code, reason))
		h.warning.SetTooltip(sanitizeMenuText(h.status.Reason, 2048))
		h.warning.Show()
	} else {
		h.warning.Hide()
	}
	if h.feedbackText == "" {
		h.feedback.Hide()
	} else {
		h.feedback.SetTitle(sanitizeMenuText(h.feedbackText, 180))
		h.feedback.SetTooltip(sanitizeMenuText(h.feedbackText, 2048))
		h.feedback.Show()
	}
	canLoad := m.historyUsable() && !m.busy
	setMenuEnabled(h.open, canLoad)
	h.open.SetTooltip(i18n.T("History list is loaded only when requested; daemon status uses a cached summary."))
	if h.view.loading {
		h.page.SetTitle(i18n.T("Loading history page…"))
		h.page.Show()
	} else if h.view.loaded {
		h.page.SetTitle(i18n.T("History page %d · generation %d", h.view.pageNumber, h.view.generation))
		h.page.Show()
	} else {
		h.page.Hide()
	}
	if h.view.loaded && len(h.view.entries) == 0 {
		h.empty.Show()
	} else {
		h.empty.Hide()
	}
	for i := range h.rows {
		row := &h.rows[i]
		if !h.view.loaded || i >= len(h.view.entries) {
			row.item.Hide()
			continue
		}
		entry := h.view.entries[i]
		name := sanitizeMenuText(entry.Name, 64)
		detail := fmt.Sprintf("%s · %s · %s · %s", name, i18n.T(entry.Event), formatEntryDate(entry.CreatedAt), formatMenuBytes(entry.Size))
		if entry.Protected {
			detail += " · " + i18n.T("protected")
		}
		if entry.Changed && entry.HasSnapshot {
			detail += " · " + i18n.T("snapshot available")
		} else if entry.Changed {
			detail += " · " + i18n.T("no pre-change snapshot")
		}
		row.item.SetTitle(sanitizeMenuText(detail, 140))
		row.item.SetTooltip(sanitizeMenuText(entry.Name, 4096))
		row.action.SetTooltip(sanitizeMenuText(entry.Name, 4096))
		row.item.Show()
	}
	setMenuEnabled(h.previous, h.view.loaded && len(h.view.previous) > 0 && !m.busy)
	setMenuEnabled(h.next, h.view.loaded && h.view.next != "" && !m.busy)
	selected, selectedOK := h.view.currentSelection()
	if selectedOK {
		h.selected.SetTitle(i18n.T("Selected: %s", sanitizeMenuText(selected.Name, 100)))
		h.selected.SetTooltip(sanitizeMenuText(selected.Name, 4096))
		h.selected.Show()
	} else {
		h.selected.Hide()
	}
	setMenuVisibleEnabled(h.restoreOrig, selectedOK, selectedOK && m.historyUsable() && !m.busy)
	showSnapshot := selectedOK && selected.Changed && selected.HasSnapshot
	setMenuVisibleEnabled(h.restoreSnap, showSnapshot, showSnapshot && m.historyUsable() && !m.busy)
	setMenuVisibleEnabled(h.prepareDelete, selectedOK, selectedOK && m.historyUsable() && !m.busy)
	if h.view.restore == nil {
		h.restorePrompt.Hide()
	} else {
		target := h.view.restore.Target
		label := i18n.T("Create a new synchronized copy from %s (%s)?", sanitizeMenuText(target.Name, 110), i18n.T(h.view.restore.Variant))
		h.restorePrompt.SetTitle(sanitizeMenuText(label, 150))
		h.restorePrompt.SetTooltip(sanitizeMenuText(i18n.T("Creates a new file and never overwrites an existing path. Version %s: %s", target.ID, target.Name), 4096))
		h.restorePrompt.Show()
		setMenuEnabled(h.confirmRestore, !m.busy && m.historyUsable())
		setMenuEnabled(h.cancelRestore, !m.busy)
	}
	if h.view.deletion == nil {
		h.deletePrompt.Hide()
	} else {
		target := h.view.deletion.Target
		h.deletePrompt.SetTitle(sanitizeMenuText(i18n.T("Permanently delete both retained versions of %s (version %s)?", target.Name, target.ID), 180))
		h.deletePrompt.SetTooltip(sanitizeMenuText(i18n.T("Version %s: %s", target.ID, target.Name), 4096))
		h.deleteRisk.SetTitle(i18n.T("Both retained variants are removed. Open files may still write late changes."))
		h.deleteRisk.SetTooltip(i18n.T("This cannot be undone; an open descriptor can still write late changes."))
		h.deletePrompt.Show()
		setMenuEnabled(h.confirmDelete, !m.busy && m.historyUsable())
		setMenuEnabled(h.cancelDelete, !m.busy)
	}
	if selected, ok := h.view.currentSelection(); ok {
		copy := selected
		m.historyTargetBinding.Store(&copy)
	}
	m.historyRestoreBinding.Store(h.view.restore)
	m.historyDeleteBinding.Store(h.view.deletion)
}

func (m *menu) renderMass() {
	v := &m.mass
	m.massProposalBinding.Store(nil)
	m.massConfirmationBinding.Store(nil)
	proposal := v.view.proposal
	if !m.online {
		v.status.SetTitle(i18n.T("Mass-change status unavailable while the daemon is offline."))
	} else if proposal == nil {
		v.status.SetTitle(i18n.T("Mass-change status is not exposed by this daemon."))
	} else {
		v.status.SetTitle(i18n.T("Mass-change review · %s · %s", i18n.T(proposal.Direction), i18n.T(proposal.State)))
	}
	if proposal == nil {
		v.peer.Hide()
		v.deletes.Hide()
		v.replacements.Hide()
		v.baseline.Hide()
		v.deleteHeader.Hide()
		v.replaceHeader.Hide()
		for i := range v.deleteExamples {
			v.deleteExamples[i].Hide()
		}
		for i := range v.replaceExamples {
			v.replaceExamples[i].Hide()
		}
		v.reason.Hide()
		setMenuVisibleEnabled(v.approve, false, false)
		setMenuVisibleEnabled(v.decline, false, false)
		v.prompt.Hide()
	} else {
		peerLabel := i18n.T("This device")
		if proposal.Direction == "inbound" {
			peerLabel = sanitizeProposalText(proposal.PeerName, proposal.Token, 120)
			if peerLabel == "" {
				peerLabel = sanitizeMenuText(proposal.PeerID, 80)
			}
		}
		v.peer.SetTitle(sanitizeMenuText(i18n.T("Peer / direction: %s · %s", peerLabel, i18n.T(proposal.Direction)), 150))
		v.peer.SetTooltip(sanitizeProposalText(proposal.PeerName, proposal.Token, 512))
		v.peer.Show()
		v.deletes.SetTitle(i18n.T("Deletes: %d", proposal.DeleteCount))
		v.deletes.Show()
		v.replacements.SetTitle(i18n.T("Replacements: %d", proposal.ReplaceCount))
		v.replacements.Show()
		v.baseline.SetTitle(i18n.T("Baseline: %d files", proposal.BaselineFiles))
		v.baseline.Show()
		renderExamples(v.deleteHeader, v.deleteExamples[:], proposal.DeleteExamples, proposal.Token, "Delete examples:")
		renderExamples(v.replaceHeader, v.replaceExamples[:], proposal.ReplaceExamples, proposal.Token, "Replacement examples:")
		reason := sanitizeProposalText(proposal.Reason, proposal.Token, 180)
		if proposal.ReasonCode != "" {
			reason = i18n.T("%s: %s", i18n.T(proposal.ReasonCode), reason)
		}
		v.reason.SetTitle(sanitizeMenuText(i18n.T("Reason: %s", reason), 180))
		v.reason.SetTooltip(sanitizeProposalText(proposal.Reason, proposal.Token, 2048))
		v.reason.Show()
		canDecide := m.daemonID != "" && massActionsAvailable(m.online, proposal) && !m.busy
		setMenuVisibleEnabled(v.approve, canDecide, canDecide)
		setMenuVisibleEnabled(v.decline, canDecide, canDecide)
		if v.view.confirmation == nil {
			v.prompt.Hide()
		} else {
			confirmation := v.view.confirmation
			peer := i18n.T("This device")
			if confirmation.Proposal.Direction == "inbound" {
				peer = sanitizeProposalText(confirmation.Proposal.PeerName, confirmation.Proposal.Token, 80)
				if peer == "" {
					peer = sanitizeMenuText(confirmation.Proposal.PeerID, 64)
				}
			}
			label := i18n.T("Exact set: %s · %s · %d deletions, %d replacements of %d files; local to this device.",
				peer, i18n.T(confirmation.Proposal.Direction), confirmation.Proposal.DeleteCount,
				confirmation.Proposal.ReplaceCount, confirmation.Proposal.BaselineFiles)
			v.prompt.SetTitle(sanitizeMenuText(label, 160))
			v.prompt.SetTooltip(i18n.T("Decline keeps this exact set blocked until corrected."))
			v.prompt.Show()
			setMenuEnabled(v.confirmApprove, !m.busy && confirmation.Decision == "approve")
			setMenuEnabled(v.confirmDecline, !m.busy && confirmation.Decision == "decline")
			setMenuEnabled(v.cancel, !m.busy)
		}
	}
	if m.activeKind == operationMassDecision && m.busy {
		v.cancelWait.Show()
		setMenuEnabled(v.cancelWait, true)
	} else {
		v.cancelWait.Hide()
	}
	if v.feedbackText == "" {
		v.feedback.Hide()
	} else {
		v.feedback.SetTitle(sanitizeMenuText(v.feedbackText, 180))
		v.feedback.SetTooltip(sanitizeMenuText(v.feedbackText, 2048))
		v.feedback.Show()
	}
	m.massProposalBinding.Store(v.view.proposal)
	m.massConfirmationBinding.Store(v.view.confirmation)
}

func renderExamples(header *systray.MenuItem, slots []*systray.MenuItem, examples []string, token string, category string) {
	header.SetTitle(i18n.T(examplesHeaderKey(category, len(examples))))
	if len(examples) == 0 {
		header.Show()
		for _, item := range slots {
			item.Hide()
		}
		return
	}
	header.Show()
	shown := len(examples)
	if shown > len(slots) {
		shown = len(slots)
	}
	for i, item := range slots {
		if i >= shown {
			item.Hide()
			continue
		}
		path := sanitizeProposalText(examples[i], token, 100)
		item.SetTitle(path)
		item.SetTooltip(sanitizeProposalText(examples[i], token, 2048))
		item.Show()
	}
	if len(examples) > shown {
		slots[shown-1].SetTooltip(i18n.T("%s; %d additional examples omitted", sanitizeProposalText(examples[shown-1], token, 2048), len(examples)-shown))
	}
}

func (m *menu) refreshBase(st app.Status) {
	m.paused = st.Paused
	if st.FolderError != nil {
		m.rootError.SetTitle(sanitizeMenuText(i18n.T("Folder blocked (%s): %s", i18n.T(st.FolderError.Code), st.FolderError.Message), 180))
		m.rootError.SetTooltip(sanitizeMenuText(st.FolderError.Message, 2048))
		m.rootError.Show()
	} else if st.ScanError != nil {
		m.rootError.SetTitle(sanitizeMenuText(i18n.T("Last scan failed (%s): %s", st.ScanError.Path, st.ScanError.Message), 180))
		m.rootError.SetTooltip(sanitizeMenuText(st.ScanError.Message, 2048))
		m.rootError.Show()
	} else {
		m.rootError.Hide()
	}
	if m.paused {
		m.pause.SetTitle(i18n.T("Resume synchronization"))
	} else {
		m.pause.SetTitle(i18n.T("Pause synchronization"))
	}
	icon, summary := iconOffline, i18n.T("no paired devices")
	if len(st.Peers) > 0 {
		summary = i18n.T("offline")
	}
	for _, peer := range st.Peers {
		if peer.Connected && icon == iconOffline {
			icon, summary = iconOK, i18n.T("synced")
		}
		if peer.Syncing {
			icon, summary = iconSyncing, i18n.T("syncing…")
		}
	}
	if st.Paused {
		summary = i18n.T("paused")
	}
	if st.ScanError != nil {
		summary = i18n.T("Last scan failed")
	}
	if st.FolderError != nil {
		summary = i18n.T("Folder is blocked")
	}
	m.setIcon(icon)
	name := sanitizeMenuText(st.Name, 80)
	m.header.SetTitle(fmt.Sprintf("%s — %s", name, summary))
	systray.SetTooltip("sharedir: " + summary + "\\n" + i18n.T("%d files, %s", st.Files, humanBytes(st.Bytes)))
	for i, item := range m.peers {
		if i >= len(st.Peers) {
			item.Hide()
			continue
		}
		peer := st.Peers[i]
		dot := "○"
		if peer.Connected {
			dot = "●"
		}
		title := fmt.Sprintf("%s %s — %s", dot, sanitizeMenuText(peer.Name, 80), i18n.T(peer.State, peer.Failed))
		if !peer.LastSync.IsZero() && peer.Connected {
			title += ", " + peer.LastSync.Format("15:04")
		}
		item.SetTitle(sanitizeMenuText(title, 140))
		item.Show()
	}
	candidateIDs := make([]string, len(st.Candidates))
	for i, candidate := range st.Candidates {
		candidateIDs[i] = candidate.ID
	}
	m.candidateView.replace(candidateIDs)
	m.clearCandidateBindings()
	if len(st.Candidates) == 0 {
		m.noCands.Show()
	} else {
		m.noCands.Hide()
	}
	for i, item := range m.candSlots {
		if i >= len(st.Candidates) {
			item.Hide()
			continue
		}
		candidate := st.Candidates[i]
		name := sanitizeMenuText(candidate.Name, 80)
		if name == "" {
			name = i18n.T("incoming connection")
		}
		item.SetTitle(fmt.Sprintf("%s (%s)", name, identity.Pretty(candidate.ID)[:9]))
		item.SetTooltip(i18n.T("Compare this ID with the one shown on that device: %s", identity.Pretty(candidate.ID)))
		item.Show()
		m.candidateBindings[i].Store(m.candidateView.binding(i))
	}
}

func (m *menu) setIcon(state iconState) {
	if state == m.lastIcon {
		return
	}
	m.lastIcon = state
	systray.SetTemplateIcon(drawIcon(state, black), drawIcon(state, light))
}

func setMenuEnabled(item *systray.MenuItem, enabled bool) {
	if enabled {
		item.Enable()
	} else {
		item.Disable()
	}
}

func setMenuVisibleEnabled(item *systray.MenuItem, visible, enabled bool) {
	if !visible {
		item.Hide()
		return
	}
	item.Show()
	setMenuEnabled(item, enabled)
}

func sanitizeProposalText(value, token string, limit int) string {
	clean := sanitizeMenuText(value, limit)
	if token != "" {
		clean = strings.ReplaceAll(clean, token, i18n.T("[hidden]"))
	}
	return clean
}

func formatEntryDate(value string) string {
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return sanitizeMenuText(value, 32)
	}
	return parsed.Local().Format("2006-01-02 15:04")
}

func formatMenuBytes(value int64) string {
	if value < 1<<20 {
		return i18n.T("%d bytes", value)
	}
	return i18n.T("%.1f MiB", float64(value)/(1<<20))
}

func controlErrorKey(err error) string {
	if err == nil {
		return "control_error"
	}
	if errors.Is(err, app.ErrNotRunning) {
		return "control_not_running"
	}
	if errors.Is(err, app.ErrUnresponsive) {
		return "control_unresponsive"
	}
	var controlErr *app.ControlError
	if errors.As(err, &controlErr) {
		switch controlErr.Code {
		case "history_invalid", "history_stale", "history_capacity", "history_unavailable", "history_path_limit", "history_free_floor", "history_collision",
			"mass_change_invalid", "mass_change_stale", "mass_change_conflict", "mass_change_declined", "mass_change_busy", "mass_change_root_blocked", "mass_change_peer_unavailable", "mass_change_persistence", "mass_change_pending", "mass_change_blocked",
			"control_unsupported", "control_unexpected_status", "control_invalid_response", "control_http_error":
			return controlErr.Code
		}
	}
	return "control_error"
}

func openPath(path string) {
	cmd := "xdg-open"
	if runtime.GOOS == "darwin" {
		cmd = "open"
	}
	_ = exec.Command(cmd, path).Start()
}

func copyText(value string) {
	cmd := exec.Command("wl-copy")
	if runtime.GOOS == "darwin" {
		cmd = exec.Command("pbcopy")
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return
	}
	if cmd.Start() != nil {
		return
	}
	_, _ = stdin.Write([]byte(value))
	_ = stdin.Close()
	_ = cmd.Wait()
}

func humanBytes(value int64) string {
	const unit = 1024
	if value < unit {
		return fmt.Sprintf("%d Б", value)
	}
	div, exp := int64(unit), 0
	for scaled := value / unit; scaled >= unit; scaled /= unit {
		div *= unit
		exp++
	}
	units := []rune("КМГТ")
	if exp >= len(units) {
		exp = len(units) - 1
	}
	return fmt.Sprintf("%.1f %cБ", float64(value)/float64(div), units[exp])
}
