package tray

import (
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"sharedir/internal/app"
	"sharedir/internal/folder"
)

const (
	historyPageLimit     = 10
	historyMaxPrevious   = 50
	confirmationLifetime = time.Minute
)

type operationGate struct {
	active uint64
}

func (g *operationGate) begin(id uint64) bool {
	if id == 0 || g.active != 0 {
		return false
	}
	g.active = id
	return true
}

func (g *operationGate) finish(id uint64) bool {
	if id == 0 || g.active != id {
		return false
	}
	g.active = 0
	return true
}

func historyActionsAvailable(online bool, status *app.HistoryStatus) bool {
	return online && status != nil
}

func massActionsAvailable(online bool, proposal *massProposal) bool {
	return online && proposal != nil && proposal.actionable()
}

type historyTarget struct {
	ID          string
	Generation  uint64
	PageSerial  uint64
	Name        string
	Event       string
	CreatedAt   string
	Size        int64
	Protected   bool
	HasSnapshot bool
	Changed     bool
}

type historyPageRequest struct {
	Generation uint64
	Cursor     string
	Serial     uint64
	PageNumber uint64
	Previous   []string
}

type historyConfirmation struct {
	Target  historyTarget
	Variant string
	Expires time.Time
}

type historyView struct {
	generation uint64
	serial     uint64
	pageNumber uint64
	cursor     string
	previous   []string
	next       string
	entries    []app.HistoryEntry
	loading    bool
	loaded     bool
	selected   *historyTarget
	restore    *historyConfirmation
	deletion   *historyConfirmation
}

func (h *historyView) reset(generation uint64) {
	h.serial++
	h.generation = generation
	h.pageNumber = 0
	h.cursor = ""
	h.previous = nil
	h.next = ""
	h.entries = nil
	h.loading = false
	h.loaded = false
	h.selected = nil
	h.restore = nil
	h.deletion = nil
}

func (h *historyView) beginFirstPage() historyPageRequest {
	return h.beginPage("", nil, 1)
}

func (h *historyView) beginNextPage() (historyPageRequest, bool) {
	if !h.loaded || h.next == "" {
		return historyPageRequest{}, false
	}
	previous := append(append([]string(nil), h.previous...), h.cursor)
	if len(previous) > historyMaxPrevious {
		previous = append([]string(nil), previous[len(previous)-historyMaxPrevious:]...)
	}
	return h.beginPage(h.next, previous, h.pageNumber+1), true
}

func (h *historyView) beginPreviousPage() (historyPageRequest, bool) {
	if !h.loaded || len(h.previous) == 0 {
		return historyPageRequest{}, false
	}
	previous := append([]string(nil), h.previous[:len(h.previous)-1]...)
	cursor := h.previous[len(h.previous)-1]
	return h.beginPage(cursor, previous, h.pageNumber-1), true
}

func (h *historyView) beginPage(cursor string, previous []string, pageNumber uint64) historyPageRequest {
	h.serial++
	h.cursor = cursor
	h.pageNumber = pageNumber
	h.previous = append([]string(nil), previous...)
	h.next = ""
	h.entries = nil
	h.loading = true
	h.loaded = false
	h.selected = nil
	h.restore = nil
	h.deletion = nil
	return historyPageRequest{Generation: h.generation, Cursor: cursor, Serial: h.serial, PageNumber: pageNumber, Previous: append([]string(nil), previous...)}
}

func (h *historyView) applyPage(request historyPageRequest, page *app.HistoryListResponse) bool {
	if page == nil || request.Serial != h.serial || request.Generation != h.generation || page.Generation != h.generation {
		return false
	}
	h.cursor = request.Cursor
	h.pageNumber = request.PageNumber
	h.previous = append([]string(nil), request.Previous...)
	h.next = page.NextCursor
	h.entries = append([]app.HistoryEntry(nil), page.Entries...)
	h.loading = false
	h.loaded = true
	return true
}

func (h *historyView) failPage(request historyPageRequest) bool {
	if request.Serial != h.serial || request.Generation != h.generation {
		return false
	}
	h.loading = false
	h.loaded = false
	h.entries = nil
	h.next = ""
	h.selected = nil
	h.restore = nil
	h.deletion = nil
	return true
}

func (h *historyView) selectEntry(id string) bool {
	if !h.loaded || h.loading {
		return false
	}
	for _, entry := range h.entries {
		if entry.ID != id {
			continue
		}
		return h.selectTarget(historyTarget{
			ID: entry.ID, Generation: h.generation, PageSerial: h.serial,
			Name: entry.Name, Event: entry.Event, CreatedAt: entry.CreatedAt, Size: entry.Size,
			Protected: entry.Protected, HasSnapshot: entry.HasSnapshot, Changed: entry.Changed,
		})
	}
	return false
}

func (h *historyView) selectTarget(target historyTarget) bool {
	if !h.loaded || h.loading || target.Generation != h.generation || target.PageSerial != h.serial {
		return false
	}
	for _, entry := range h.entries {
		if entry.ID != target.ID || entry.Name != target.Name || entry.Event != target.Event ||
			entry.CreatedAt != target.CreatedAt || entry.Size != target.Size || entry.Protected != target.Protected ||
			entry.HasSnapshot != target.HasSnapshot || entry.Changed != target.Changed {
			continue
		}
		copy := target
		if h.selected == nil || !sameHistoryTarget(*h.selected, copy) {
			h.restore = nil
			h.deletion = nil
		}
		h.selected = &copy
		return true
	}
	return false
}

func (h *historyView) currentSelection() (historyTarget, bool) {
	if h.selected == nil || !h.loaded || h.loading || h.selected.Generation != h.generation || h.selected.PageSerial != h.serial {
		return historyTarget{}, false
	}
	for _, entry := range h.entries {
		if entry.ID == h.selected.ID {
			return *h.selected, true
		}
	}
	return historyTarget{}, false
}

func (h *historyView) beginRestore(variant string, now time.Time) bool {
	target, ok := h.currentSelection()
	if !ok || (variant != "original" && variant != "snapshot") || (variant == "snapshot" && (!target.Changed || !target.HasSnapshot)) {
		return false
	}
	h.restore = &historyConfirmation{Target: target, Variant: variant, Expires: now.Add(confirmationLifetime)}
	return true
}

func (h *historyView) confirmRestore(now time.Time) (historyTarget, string, bool) {
	confirmation := h.restore
	h.restore = nil
	if confirmation == nil || !now.Before(confirmation.Expires) {
		return historyTarget{}, "", false
	}
	selected, ok := h.currentSelection()
	if !ok || !sameHistoryTarget(confirmation.Target, selected) {
		return historyTarget{}, "", false
	}
	return confirmation.Target, confirmation.Variant, true
}

func (h *historyView) beginDelete(now time.Time) bool {
	target, ok := h.currentSelection()
	if !ok {
		return false
	}
	h.restore = nil
	h.deletion = &historyConfirmation{Target: target, Expires: now.Add(confirmationLifetime)}
	return true
}

func (h *historyView) confirmDelete(now time.Time) (historyTarget, bool) {
	confirmation := h.deletion
	h.deletion = nil
	if confirmation == nil || !now.Before(confirmation.Expires) {
		return historyTarget{}, false
	}
	selected, ok := h.currentSelection()
	if !ok || !sameHistoryTarget(confirmation.Target, selected) {
		return historyTarget{}, false
	}
	return confirmation.Target, true
}

func (h *historyView) cancelConfirmations() {
	h.restore = nil
	h.deletion = nil
}

func (h *historyView) expire(now time.Time) bool {
	changed := false
	if h.restore != nil && !now.Before(h.restore.Expires) {
		h.restore = nil
		changed = true
	}
	if h.deletion != nil && !now.Before(h.deletion.Expires) {
		h.deletion = nil
		changed = true
	}
	return changed
}

func sameHistoryTarget(a, b historyTarget) bool {
	return a.ID == b.ID && a.Generation == b.Generation && a.PageSerial == b.PageSerial
}

type massProposal struct {
	Direction       string
	PeerID          string
	PeerName        string
	State           string
	DeleteCount     int
	ReplaceCount    int
	BaselineFiles   int
	DeleteExamples  []string
	ReplaceExamples []string
	Token           string
	ReasonCode      string
	Reason          string
}

type massConfirmation struct {
	Proposal massProposal
	Decision string
	Expires  time.Time
}

type massView struct {
	proposal     *massProposal
	confirmation *massConfirmation
}

func massProposalFrom(status *folder.MassChangeStatus) *massProposal {
	if status == nil {
		return nil
	}
	return &massProposal{
		Direction: status.Direction, PeerID: status.PeerID, PeerName: status.PeerName, State: status.State,
		DeleteCount: status.DeleteCount, ReplaceCount: status.ReplaceCount, BaselineFiles: status.BaselineFiles,
		DeleteExamples:  append([]string(nil), status.DeleteExamples...),
		ReplaceExamples: append([]string(nil), status.ReplaceExamples...), Token: status.Token,
		ReasonCode: status.ReasonCode, Reason: status.Reason,
	}
}

func (p massProposal) actionable() bool {
	return p.State == "awaiting_decision" && p.Token != ""
}

func (m *massView) replace(proposal *massProposal) bool {
	if sameMassProposal(m.proposal, proposal) {
		return false
	}
	m.proposal = cloneMassProposal(proposal)
	m.confirmation = nil
	return true
}

func (m *massView) beginConfirmation(decision string, now time.Time) bool {
	if m.proposal == nil || !m.proposal.actionable() || (decision != "approve" && decision != "decline") {
		return false
	}
	m.confirmation = &massConfirmation{Proposal: *cloneMassProposal(m.proposal), Decision: decision, Expires: now.Add(confirmationLifetime)}
	return true
}

func (m *massView) confirm(decision string, now time.Time) (massProposal, bool) {
	confirmation := m.confirmation
	m.confirmation = nil
	if confirmation == nil || confirmation.Decision != decision || !now.Before(confirmation.Expires) ||
		m.proposal == nil || !m.proposal.actionable() || !sameMassProposal(&confirmation.Proposal, m.proposal) {
		return massProposal{}, false
	}
	return confirmation.Proposal, true
}

func (m *massView) cancel() { m.confirmation = nil }

func (m *massView) expire(now time.Time) bool {
	if m.confirmation != nil && !now.Before(m.confirmation.Expires) {
		m.confirmation = nil
		return true
	}
	return false
}

func cloneMassProposal(proposal *massProposal) *massProposal {
	if proposal == nil {
		return nil
	}
	copy := *proposal
	copy.DeleteExamples = append([]string(nil), proposal.DeleteExamples...)
	copy.ReplaceExamples = append([]string(nil), proposal.ReplaceExamples...)
	return &copy
}

func sameMassProposal(a, b *massProposal) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Direction == b.Direction && a.PeerID == b.PeerID && a.PeerName == b.PeerName && a.State == b.State &&
		a.DeleteCount == b.DeleteCount && a.ReplaceCount == b.ReplaceCount && a.BaselineFiles == b.BaselineFiles &&
		a.Token == b.Token && a.ReasonCode == b.ReasonCode && a.Reason == b.Reason &&
		sameStrings(a.DeleteExamples, b.DeleteExamples) && sameStrings(a.ReplaceExamples, b.ReplaceExamples)
}

func sameMassCandidate(a, b *massProposal) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Direction == b.Direction && a.PeerID == b.PeerID && a.PeerName == b.PeerName &&
		a.DeleteCount == b.DeleteCount && a.ReplaceCount == b.ReplaceCount && a.BaselineFiles == b.BaselineFiles &&
		sameStrings(a.DeleteExamples, b.DeleteExamples) && sameStrings(a.ReplaceExamples, b.ReplaceExamples)
}

func sameStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func massDecisionSucceeded(expectedID, decision string, result *app.MassChangeDecisionStatus) bool {
	if result == nil || expectedID == "" || result.RequestID != expectedID || result.ErrorCode != "" {
		return false
	}
	return decision == "approve" && result.State == "approved" || decision == "decline" && result.State == "declined"
}

func sanitizeMenuText(value string, limit int) string {
	value = strings.ToValidUTF8(value, "�")
	var builder strings.Builder
	builder.Grow(len(value))
	space := false
	for _, r := range value {
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
			if unicode.IsSpace(r) {
				space = true
			}
			continue
		}
		if unicode.IsSpace(r) {
			space = true
			continue
		}
		if space && builder.Len() > 0 {
			builder.WriteByte(' ')
		}
		space = false
		builder.WriteRune(r)
	}
	result := strings.TrimSpace(builder.String())
	if limit <= 0 || utf8.RuneCountInString(result) <= limit {
		return result
	}
	runes := []rune(result)
	if limit == 1 {
		return "…"
	}
	return string(runes[:limit-1]) + "…"
}
