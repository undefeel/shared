package folder

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"reflect"
	"time"
)

const massRequestHistoryLimit = 64

// MassChangeDirection identifies which side of synchronization would be
// changed. An approval is local to this direction and folder.
type MassChangeDirection string

const (
	MassChangeOutbound MassChangeDirection = "outbound"
	MassChangeInbound  MassChangeDirection = "inbound"
)

// MassChangeSource identifies the complete candidate producer. Root rebind is
// deliberately distinct from an ordinary scan and still requires root consent.
type MassChangeSource string

const (
	MassChangeSourceScan MassChangeSource = "scan"
	MassChangeSourcePeer MassChangeSource = "peer"
	MassChangeSourceRoot MassChangeSource = "root_rebind"
)

// MassChangeDecision is the user's choice for one exact pending candidate.
type MassChangeDecision string

const (
	MassChangeApprove MassChangeDecision = "approve"
	MassChangeDecline MassChangeDecision = "decline"
)

// MassChangeError carries a stable control-plane code. Its text never includes
// the token or request body.
type MassChangeError struct{ Code string }

func (e *MassChangeError) Error() string {
	if e == nil {
		return "mass_change_invalid"
	}
	return e.Code
}

const (
	MassChangeCodeInvalid         = "mass_change_invalid"
	MassChangeCodeStale           = "mass_change_stale"
	MassChangeCodeConflict        = "mass_change_conflict"
	MassChangeCodeDeclined        = "mass_change_declined"
	MassChangeCodeBusy            = "mass_change_busy"
	MassChangeCodeRootBlocked     = "mass_change_root_blocked"
	MassChangeCodePeerUnavailable = "mass_change_peer_unavailable"
	MassChangeCodePersistence     = "mass_change_persistence"
	MassChangeCodePending         = "mass_change_pending"
)

func massChangeError(code string) error { return &MassChangeError{Code: code} }

// MassChangeRootBinding identifies a candidate root without exposing the
// folder package's internal root-binding representation.
type MassChangeRootBinding struct {
	Path   string
	Device uint64
	Inode  uint64
}

// MassChangeAssessment contains bounded decision evidence. Baseline is the
// accepted externally-visible state; Candidate is the complete proposed set;
// Selected contains only the operations the caller's normal decision logic
// would actually apply. Callers must exclude ignored and internal entries.
// Inbound callers must provide the full authenticated snapshot, not a named
// refresh or queue window.
type MassChangeAssessment struct {
	Direction          MassChangeDirection
	Source             MassChangeSource
	BaselineGeneration uint64
	Baseline           []FileInfo
	Candidate          []FileInfo
	Selected           []FileInfo
	PeerID             string
	PeerName           string
	RemoteEpoch        string
	RemoteCursor       uint64
	RootBinding        *MassChangeRootBinding
	// CandidateContextDigest binds producer-specific state such as the exact
	// ignore rules without changing the bounded sidecar schema.
	CandidateContextDigest [32]byte
}

// MassChangeCounts is the threshold result plus bounded canonical examples.
type MassChangeCounts struct {
	BaselineFiles   int
	DeleteCount     int
	ReplaceCount    int
	DeleteExamples  []string
	ReplaceExamples []string
}

// MassChangeAdmissionState describes the result of a fresh assessment. Only
// PermitGranted carries a mutation permit; DecisionRequired never authorizes
// scan publication, queue advancement, mutation, or ACK.
type MassChangeAdmissionState string

const (
	MassChangeAllowed                  MassChangeAdmissionState = "allowed"
	MassChangeDecisionRequired         MassChangeAdmissionState = "decision_required"
	MassChangeRevalidating             MassChangeAdmissionState = "revalidating"
	MassChangePermitGranted            MassChangeAdmissionState = "permit_granted"
	MassChangeInProgress               MassChangeAdmissionState = "in_progress"
	MassChangeDeclinedState            MassChangeAdmissionState = "declined"
	MassChangeAwaitingRootConfirmation MassChangeAdmissionState = "awaiting_root_confirmation"
)

// MassChangeAdmission is returned by both assessment entry points. Status is
// available separately through MassChangeStatus; an actionable token is never
// copied into an admission or an error.
type MassChangeAdmission struct {
	State     MassChangeAdmissionState
	Counts    MassChangeCounts
	RequestID string
	Permit    *MassChangePermit
}

// MassChangePermit is an opaque, in-process grant for one exact candidate.
// It is not serializable and is invalid after completion, abort, or restart.
type MassChangePermit struct {
	nonce            [16]byte
	requestID        string
	evidence         massEvidence
	rootConfirmation bool
}

// RequestID identifies the local decision request, not the approval token.
func (p *MassChangePermit) RequestID() string {
	if p == nil {
		return ""
	}
	return p.requestID
}

// Direction returns the candidate direction bound to this permit.
func (p *MassChangePermit) Direction() MassChangeDirection {
	if p == nil {
		return ""
	}
	return p.evidence.direction
}

// PeerID returns the authenticated peer bound to an inbound permit, or empty
// for outbound work.
func (p *MassChangePermit) PeerID() string {
	if p == nil {
		return ""
	}
	return p.evidence.peerID
}

// MassChangeDecisionRequest identifies the single current revalidation owner.
type MassChangeDecisionRequest struct {
	RequestID string
	Direction MassChangeDirection
	PeerID    string
	Decision  MassChangeDecision
}

// MassChangeRequest is the POST result. State is always revalidating; accepting
// a request does not mean that the decision has been consumed.
type MassChangeRequest struct {
	RequestID string
	State     string
}

// MassChangeDecisionResult is the bounded GET result for one request ID.
type MassChangeDecisionResult struct {
	RequestID string `json:"request_id"`
	State     string `json:"state"`
	ErrorCode string `json:"error_code,omitempty"`
}

type massEvidence struct {
	direction           MassChangeDirection
	source              MassChangeSource
	peerID              string
	peerName            string
	remoteEpoch         string
	remoteCursor        uint64
	peerSetEpoch        uint64
	storeID             [16]byte
	binding             rootBinding
	confirmedGeneration uint64
	baselineGeneration  uint64
	baselineDigest      [32]byte
	candidateDigest     [32]byte
	selectedDigest      [32]byte
	counts              massCounts
}

type massRequestMeta struct {
	requestID string
	direction MassChangeDirection
	peerID    string
	decision  MassChangeDecision
}

type preparedMassAssessment struct {
	evidence                massEvidence
	rootBinding             *rootBinding
	selectedCount           int
	completeInboundSnapshot bool
}

// EnableMassProtection loads the private sidecar under scanMu → saveMu. It is
// intentionally explicit so the daemon can enable the gate before scans start.
// Corrupt sidecar bytes are retained and returned as a typed persistence error.
// Pending approval requests are invalidated on every process start; applying is
// converted to interrupted_apply and never resumes as an authorization.
func (f *Folder) EnableMassProtection() error {
	if f == nil {
		return massChangeError(MassChangeCodeInvalid)
	}
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()

	f.mu.Lock()
	if f.massEnabled {
		f.mu.Unlock()
		return nil
	}
	storeID := [16]byte{}
	peerSetEpoch := uint64(0)
	if f.store != nil {
		storeID = f.store.state.StoreID
		peerSetEpoch = f.store.state.Control.PeerSetEpoch
	}
	binding, confirmed, generation := f.binding, f.confirmedGeneration, f.durableGeneration
	f.mu.Unlock()
	if storeID == ([16]byte{}) || !validMassBinding(binding) {
		return massChangeError(MassChangeCodePersistence)
	}

	doc, legacy, err := f.readMassDocument()
	if err != nil {
		return massChangeError(MassChangeCodePersistence)
	}
	if doc == nil {
		doc = emptyMassDocument()
	}
	changed := legacy
	invalidatedRequest := ""
	if legacy {
		doc, err = migrateMassDocumentV1(doc, peerSetEpoch)
		if err != nil {
			return massChangeError(MassChangeCodePersistence)
		}
	}
	if record := doc.Active; record != nil {
		original := cloneMassRecord(record)
		next := cloneMassRecord(record)
		if next.RequestID != "" && next.Status.State != "declined" {
			invalidatedRequest = next.RequestID
		}
		interrupted := next.Source == "interrupted_apply" || next.Status.State == "applying" ||
			next.Status.State == "interrupted_apply" || next.Status.State == "waiting_for_history"
		switch {
		case interrupted:
			next.Source = "interrupted_apply"
			next.Status.Token = ""
			next.Status.ReasonCode = "interrupted_apply"
			next.Status.Reason = "An earlier inbound apply was interrupted; the remaining candidate must be reviewed again."
			if next.Status.State != "declined" {
				next.Status.State = "interrupted_apply"
				next.RequestID = ""
				next.Decision = "approve"
				next.Result = ""
			}
		case next.Status.State == "approval_requested" || next.Status.State == "approved_waiting_root_confirmation":
			invalidatedRequest = next.RequestID
			next.Status.State = "stale"
			next.Status.Token = ""
			next.Status.ReasonCode = MassChangeCodeStale
			next.Status.Reason = "The saved decision request must be revalidated against a fresh complete candidate."
			next.RequestID, next.Decision, next.Result = "", "", ""
		}
		if doc.MembershipEpoch == nil || *doc.MembershipEpoch != peerSetEpoch {
			switch {
			case next.Source == "interrupted_apply":
				next.Status.Token = ""
				next.Status.ReasonCode = "interrupted_apply"
				next.Status.Reason = "An earlier inbound apply was interrupted; the remaining candidate must be reviewed again."
				if next.Status.State != "declined" {
					next.Status.State = "interrupted_apply"
					next.RequestID, next.Decision, next.Result = "", "approve", ""
				}
			case next.Status.State == "declined":
				next.Status.Token = ""
				next.Decision = "decline"
			default:
				if invalidatedRequest == "" {
					invalidatedRequest = next.RequestID
				}
				next.Status.State = "stale"
				next.Status.Token = ""
				next.Status.ReasonCode = MassChangeCodeStale
				next.Status.Reason = "The saved candidate belongs to an earlier membership epoch. Review a fresh assessment."
				next.RequestID, next.Decision, next.Result = "", "", ""
			}
			epoch := peerSetEpoch
			doc.MembershipEpoch = &epoch
		}
		if next.Source != "interrupted_apply" && next.StoreID != storeID {
			next.Status.State = "stale"
			next.Status.Token = ""
			next.Status.ReasonCode = MassChangeCodeStale
			next.Status.Reason = "The saved candidate no longer matches the accepted folder state. Review a fresh assessment."
			if invalidatedRequest == "" {
				invalidatedRequest = next.RequestID
			}
			next.RequestID, next.Decision, next.Result = "", "", ""
		} else if next.Source == "root_rebind" &&
			(next.ConfirmedGeneration != confirmed || next.BaselineGeneration != generation) {
			next.Status.State = "stale"
			next.Status.Token = ""
			next.Status.ReasonCode = MassChangeCodeStale
			next.Status.Reason = "The saved root candidate no longer matches the accepted folder state. Review a fresh assessment."
			if invalidatedRequest == "" {
				invalidatedRequest = next.RequestID
			}
			next.RequestID, next.Decision, next.Result = "", "", ""
		} else if next.Source != "interrupted_apply" && next.Source != "root_rebind" &&
			(next.Binding != binding || next.ConfirmedGeneration != confirmed || next.BaselineGeneration != generation) {
			next.Status.State = "stale"
			next.Status.Token = ""
			next.Status.ReasonCode = MassChangeCodeStale
			next.Status.Reason = "The saved candidate no longer matches the accepted folder state. Review a fresh assessment."
			if invalidatedRequest == "" {
				invalidatedRequest = next.RequestID
			}
			next.RequestID, next.Decision, next.Result = "", "", ""
		}
		if !massRecordsEqual(original, next) {
			doc.Active = next
			changed = true
		}
	}
	if changed {
		if err := f.writeMassDocumentChecked(doc); err != nil {
			return massChangeError(MassChangeCodePersistence)
		}
	}

	f.mu.Lock()
	f.massEnabled = true
	f.massRecord = cloneMassRecord(doc.Active)
	f.massDoc = cloneMassDocument(doc)
	f.massFault = false
	f.massPermit = nil
	f.massWake = make(chan struct{}, 1)
	f.outboundDeadline = time.Time{}
	f.massResults = make(map[string]MassChangeDecisionResult)
	f.massTokens = make(map[[32]byte]massRequestMeta)
	f.massOrder = nil
	if invalidatedRequest != "" {
		f.massResults[invalidatedRequest] = MassChangeDecisionResult{
			RequestID: invalidatedRequest, State: "stale", ErrorCode: MassChangeCodeStale,
		}
		f.massOrder = []string{invalidatedRequest}
	}
	f.mu.Unlock()
	f.notifyMassScheduler()
	return nil
}

// AssessOutboundCandidate revalidates one complete scan candidate against the
// accepted baseline and generation. A root_rebind assessment is separate from
// ordinary scan work and can never clear the root latch by itself.
func (f *Folder) AssessOutboundCandidate(a MassChangeAssessment) (MassChangeAdmission, error) {
	if a.Direction != MassChangeOutbound || (a.Source != MassChangeSourceScan && a.Source != MassChangeSourceRoot) {
		return MassChangeAdmission{}, massChangeError(MassChangeCodeInvalid)
	}
	return f.assessMassChange(a)
}

// AssessRemoteSnapshot revalidates a complete authenticated peer snapshot. The
// peer ID must be the full certificate-derived identity; a named refresh is not
// a complete candidate. The selected records are the exact operations chosen by
// the caller's normal conflict and ignore rules.
func (f *Folder) AssessRemoteSnapshot(a MassChangeAssessment) (MassChangeAdmission, error) {
	if a.Direction != MassChangeInbound || a.Source != MassChangeSourcePeer {
		return MassChangeAdmission{}, massChangeError(MassChangeCodeInvalid)
	}
	return f.assessMassChange(a)
}

func (f *Folder) assessMassChange(a MassChangeAssessment) (MassChangeAdmission, error) {
	prepared, err := prepareMassAssessment(a)
	if err != nil {
		return MassChangeAdmission{}, err
	}
	if f == nil {
		return MassChangeAdmission{}, massChangeError(MassChangeCodeInvalid)
	}
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	return f.assessMassChangeLocked(prepared)
}

// assessMassChangeLocked runs the durable gate transition while scanMu then
// saveMu are held. It takes neither lock itself so commitScan can assess its
// already-planned candidate at the serialized publication boundary; callers
// prepare the bounded evidence before entering this helper and must not hold mu.
func (f *Folder) assessMassChangeLocked(prepared preparedMassAssessment) (MassChangeAdmission, error) {
	current, err := f.ensureMassReadyLocked()
	if err != nil {
		return MassChangeAdmission{}, err
	}

	f.mu.Lock()
	if f.store == nil {
		f.mu.Unlock()
		return MassChangeAdmission{}, massChangeError(MassChangeCodePersistence)
	}
	storeID := f.store.state.StoreID
	peerSetEpoch := f.store.state.Control.PeerSetEpoch
	doc := cloneMassDocument(f.massDoc)
	binding, blocked := f.binding, f.blocked != nil
	confirmed, generation := f.confirmedGeneration, f.durableGeneration
	activePermit := f.massPermit
	f.mu.Unlock()

	prepared.evidence.peerSetEpoch = peerSetEpoch
	if prepared.evidence.direction == MassChangeInbound {
		_, member := f.peerMembershipLocked(prepared.evidence.peerID)
		if !member || doc != nil && doc.RemovalIntent == prepared.evidence.peerID {
			return MassChangeAdmission{}, massChangeError(MassChangeCodeStale)
		}
	}
	if prepared.evidence.baselineGeneration != generation {
		return MassChangeAdmission{}, massChangeError(MassChangeCodeStale)
	}
	if prepared.evidence.source == MassChangeSourceRoot {
		if !blocked {
			return MassChangeAdmission{}, massChangeError(MassChangeCodeRootBlocked)
		}
		if prepared.rootBinding == nil {
			return MassChangeAdmission{}, massChangeError(MassChangeCodeInvalid)
		}
		prepared.evidence.binding = *prepared.rootBinding
	} else {
		if blocked {
			return MassChangeAdmission{}, massChangeError(MassChangeCodeRootBlocked)
		}
		if !validMassBinding(binding) {
			return MassChangeAdmission{}, massChangeError(MassChangeCodeRootBlocked)
		}
		prepared.evidence.binding = binding
	}
	prepared.evidence.storeID = storeID
	prepared.evidence.confirmedGeneration = confirmed

	if current == nil {
		if prepared.evidence.direction == MassChangeInbound && doc != nil &&
			containsMassFence(doc.Fences, prepared.evidence.peerID) {
			if !prepared.completeInboundSnapshot {
				return MassChangeAdmission{}, massChangeError(MassChangeCodeStale)
			}
			if prepared.selectedCount == 0 {
				next := cloneMassDocument(doc)
				next.Fences = removeMassFence(next.Fences, prepared.evidence.peerID)
				if err := f.persistMassDocumentLocked(doc, next, true); err != nil {
					return MassChangeAdmission{}, err
				}
				return admission(MassChangeAllowed, prepared.evidence.counts, "", nil), nil
			}
			return f.createMassProposalLocked(prepared.evidence, "interrupted_apply", nil)
		}
		if !prepared.evidence.counts.exceeded() {
			return admission(MassChangeAllowed, prepared.evidence.counts, "", nil), nil
		}
		return f.createMassProposalLocked(prepared.evidence, string(prepared.evidence.source), nil)
	}
	if !sameMassOwner(current, prepared.evidence) {
		outboundReassessment := current.Status.Direction == string(MassChangeOutbound) &&
			prepared.evidence.direction == MassChangeOutbound &&
			(current.Source == string(MassChangeSourceScan) && prepared.evidence.source == MassChangeSourceRoot ||
				current.Source == string(MassChangeSourceRoot) && prepared.evidence.source == MassChangeSourceScan)
		if !outboundReassessment || activePermit != nil && permitMatchesRecord(activePermit, current) {
			return MassChangeAdmission{}, massChangeError(MassChangeCodeBusy)
		}
		if !prepared.evidence.counts.exceeded() {
			if err := f.persistMassRecordLocked(nil); err != nil {
				return MassChangeAdmission{}, err
			}
			f.invalidatePendingMassRequest(current, MassChangeCodeStale)
			return admission(MassChangeAllowed, prepared.evidence.counts, "", nil), nil
		}
		return f.createMassProposalLocked(prepared.evidence, string(prepared.evidence.source), current)
	}

	// A consumed inbound permit is never replaced by another assessment. The
	// owner must explicitly complete, abort, or defer it for history.
	if activePermit != nil && permitMatchesRecord(activePermit, current) {
		if sameMassEvidence(current, prepared.evidence) {
			return admission(MassChangeInProgress, prepared.evidence.counts, current.RequestID, nil), nil
		}
		return MassChangeAdmission{}, massChangeError(MassChangeCodeBusy)
	}

	if current.Status.State == "applying" {
		// An apply record without its in-process permit can only be an
		// interrupted/ambiguous completion. Convert it before reassessment.
		interrupted := cloneMassRecord(current)
		interrupted.Source = "interrupted_apply"
		interrupted.Status.State = "interrupted_apply"
		interrupted.Status.Token = ""
		interrupted.Status.ReasonCode = "interrupted_apply"
		interrupted.Status.Reason = "An earlier inbound apply was interrupted; the remaining candidate must be reviewed again."
		interrupted.RequestID, interrupted.Decision, interrupted.Result = "", "approve", ""
		if err := f.persistMassRecordLocked(interrupted); err != nil {
			return MassChangeAdmission{}, err
		}
		f.invalidatePendingMassRequest(current, MassChangeCodeStale)
		current = interrupted
	}

	// Only interrupted inbound evidence takes this path. Root rebind remains
	// owned by its separate root token; exact history-wait resumes use the
	// ordinary same-evidence transition below.
	if current.Source == "interrupted_apply" {
		if prepared.selectedCount == 0 {
			if err := f.persistMassRecordLocked(nil); err != nil {
				return MassChangeAdmission{}, err
			}
			f.invalidatePendingMassRequest(current, MassChangeCodeStale)
			return admission(MassChangeAllowed, prepared.evidence.counts, "", nil), nil
		}
		if current.Status.State == "interrupted_apply" || current.Status.State == "stale" ||
			!sameMassEvidence(current, prepared.evidence) {
			return f.createMassProposalLocked(prepared.evidence, "interrupted_apply", current)
		}
	}

	if sameMassEvidence(current, prepared.evidence) {
		switch current.Status.State {
		case "awaiting_decision":
			return admission(MassChangeDecisionRequired, prepared.evidence.counts, "", nil), nil
		case "declined":
			f.mu.Lock()
			f.setMassRequestResultLocked(current.RequestID, "declined", "")
			f.mu.Unlock()
			return admission(MassChangeDeclinedState, prepared.evidence.counts, current.RequestID, nil), massChangeError(MassChangeCodeDeclined)
		case "approval_requested", "waiting_for_history":
			if current.Decision == "decline" {
				declined := cloneMassRecord(current)
				declined.Status.State = "declined"
				declined.Status.Token = ""
				declined.Result = "declined"
				if err := f.persistMassRecordLocked(declined); err != nil {
					return MassChangeAdmission{}, err
				}
				f.mu.Lock()
				f.setMassRequestResultLocked(current.RequestID, "declined", "")
				f.mu.Unlock()
				return admission(MassChangeDeclinedState, prepared.evidence.counts, current.RequestID, nil), massChangeError(MassChangeCodeDeclined)
			}
			if current.Decision != "approve" {
				return MassChangeAdmission{}, massChangeError(MassChangeCodeStale)
			}
			if current.Status.Direction == string(MassChangeInbound) {
				applying := cloneMassRecord(current)
				applying.Status.State = "applying"
				applying.Status.Token = ""
				applying.Status.ReasonCode = "threshold_exceeded"
				applying.Status.Reason = massReason(prepared.evidence.counts)
				applying.Result = ""
				if err := f.persistMassRecordLocked(applying); err != nil {
					return MassChangeAdmission{}, err
				}
				permit, err := f.newMassPermit(prepared.evidence, current.RequestID, false)
				if err != nil {
					interrupted := cloneMassRecord(applying)
					interrupted.Source = "interrupted_apply"
					interrupted.Status.State = "interrupted_apply"
					interrupted.Status.ReasonCode = "interrupted_apply"
					interrupted.Status.Reason = "An earlier inbound apply was interrupted; the remaining candidate must be reviewed again."
					interrupted.RequestID, interrupted.Decision = "", "approve"
					_ = f.persistMassRecordLocked(interrupted)
					return MassChangeAdmission{}, massChangeError(MassChangeCodePersistence)
				}
				f.mu.Lock()
				f.massPermit = permit
				f.setMassRequestResultLocked(current.RequestID, "pending", "")
				f.mu.Unlock()
				return admission(MassChangePermitGranted, prepared.evidence.counts, current.RequestID, permit), nil
			}
			if current.Source == "root_rebind" {
				waiting := cloneMassRecord(current)
				waiting.Status.State = "approved_waiting_root_confirmation"
				waiting.Status.Token = ""
				waiting.Result = ""
				if err := f.persistMassRecordLocked(waiting); err != nil {
					return MassChangeAdmission{}, err
				}
				f.mu.Lock()
				f.setMassRequestResultLocked(current.RequestID, "pending", MassChangeCodeRootBlocked)
				f.mu.Unlock()
				return admission(MassChangeAwaitingRootConfirmation, prepared.evidence.counts, current.RequestID, nil), nil
			}
			permit, err := f.newMassPermit(prepared.evidence, current.RequestID, false)
			if err != nil {
				return MassChangeAdmission{}, massChangeError(MassChangeCodePersistence)
			}
			f.mu.Lock()
			f.massPermit = permit
			f.setMassRequestResultLocked(current.RequestID, "pending", "")
			f.mu.Unlock()
			return admission(MassChangePermitGranted, prepared.evidence.counts, current.RequestID, permit), nil
		case "applying":
			return admission(MassChangeInProgress, prepared.evidence.counts, current.RequestID, nil), nil
		case "approved_waiting_root_confirmation":
			return admission(MassChangeAwaitingRootConfirmation, prepared.evidence.counts, current.RequestID, nil), nil
		case "stale":
			// Fresh full revalidation may clear stale evidence below threshold.
		}
	}

	old := current
	if !prepared.evidence.counts.exceeded() {
		if err := f.persistMassRecordLocked(nil); err != nil {
			return MassChangeAdmission{}, err
		}
		f.invalidatePendingMassRequest(old, MassChangeCodeStale)
		return admission(MassChangeAllowed, prepared.evidence.counts, "", nil), nil
	}
	return f.createMassProposalLocked(prepared.evidence, string(prepared.evidence.source), old)
}

func (f *Folder) createMassProposalLocked(e massEvidence, source string, old *massRecord) (MassChangeAdmission, error) {
	if old != nil && old.Source == "interrupted_apply" {
		source = "interrupted_apply"
	}
	token, err := newMassToken()
	if err != nil {
		return MassChangeAdmission{}, massChangeError(MassChangeCodePersistence)
	}
	status := MassChangeStatus{
		Direction:       string(e.direction),
		PeerID:          e.peerID,
		PeerName:        e.peerName,
		State:           "awaiting_decision",
		DeleteCount:     e.counts.DeleteCount,
		ReplaceCount:    e.counts.ReplaceCount,
		BaselineFiles:   e.counts.BaselineFiles,
		DeleteExamples:  nonNilStrings(e.counts.DeleteExamples),
		ReplaceExamples: nonNilStrings(e.counts.ReplaceExamples),
		Token:           token,
		ReasonCode:      "threshold_exceeded",
		Reason:          massReason(e.counts),
	}
	if source == "interrupted_apply" {
		status.ReasonCode = "interrupted_apply"
		status.Reason = "An earlier inbound apply was interrupted; the remaining candidate must be reviewed again."
	}
	next := &massRecord{
		Schema:              massRecordSchema,
		Status:              status,
		Source:              source,
		StoreID:             e.storeID,
		Binding:             e.binding,
		ConfirmedGeneration: e.confirmedGeneration,
		BaselineGeneration:  e.baselineGeneration,
		BaselineDigest:      e.baselineDigest,
		CandidateDigest:     e.candidateDigest,
		SelectedDigest:      e.selectedDigest,
		RemoteEpoch:         e.remoteEpoch,
		RemoteCursor:        e.remoteCursor,
	}
	if err := f.persistMassRecordLocked(next); err != nil {
		return MassChangeAdmission{}, err
	}
	if old != nil {
		f.invalidatePendingMassRequest(old, MassChangeCodeStale)
	}
	return admission(MassChangeDecisionRequired, e.counts, "", nil), nil
}

func admission(state MassChangeAdmissionState, counts massCounts, requestID string, permit *MassChangePermit) MassChangeAdmission {
	return MassChangeAdmission{
		State: state,
		Counts: MassChangeCounts{
			BaselineFiles:   counts.BaselineFiles,
			DeleteCount:     counts.DeleteCount,
			ReplaceCount:    counts.ReplaceCount,
			DeleteExamples:  cloneStrings(counts.DeleteExamples),
			ReplaceExamples: cloneStrings(counts.ReplaceExamples),
		},
		RequestID: requestID,
		Permit:    permit,
	}
}

func massReason(c massCounts) string {
	return fmt.Sprintf("This candidate would delete %d and replace %d of %d existing files.", c.DeleteCount, c.ReplaceCount, c.BaselineFiles)
}

func prepareMassAssessment(a MassChangeAssessment) (preparedMassAssessment, error) {
	if a.Direction != MassChangeOutbound && a.Direction != MassChangeInbound {
		return preparedMassAssessment{}, massChangeError(MassChangeCodeInvalid)
	}
	if a.Source != MassChangeSourceScan && a.Source != MassChangeSourcePeer && a.Source != MassChangeSourceRoot {
		return preparedMassAssessment{}, massChangeError(MassChangeCodeInvalid)
	}
	if a.Direction == MassChangeOutbound {
		if a.Source == MassChangeSourcePeer || a.PeerID != "" || a.PeerName != "" || a.RemoteEpoch != "" || a.RemoteCursor != 0 {
			return preparedMassAssessment{}, massChangeError(MassChangeCodeInvalid)
		}
		if (a.Source == MassChangeSourceRoot) != (a.RootBinding != nil) {
			return preparedMassAssessment{}, massChangeError(MassChangeCodeInvalid)
		}
	} else {
		if a.Source != MassChangeSourcePeer || !validMassPeerID(a.PeerID) || !validMassEpoch(a.RemoteEpoch) || !validMassText(a.PeerName, 255, true) || a.RootBinding != nil {
			return preparedMassAssessment{}, massChangeError(MassChangeCodeInvalid)
		}
	}

	baseline, err := canonicalMassRecords(a.Baseline)
	if err != nil {
		return preparedMassAssessment{}, massChangeError(MassChangeCodeInvalid)
	}
	candidateDigest, err := massCandidateDigest(a.Direction, a.Candidate, a.PeerID, a.RemoteEpoch, a.RemoteCursor)
	if err != nil {
		return preparedMassAssessment{}, massChangeError(MassChangeCodeInvalid)
	}
	if a.CandidateContextDigest != ([32]byte{}) {
		candidateDigest = combineScanCandidateDigest(candidateDigest, a.CandidateContextDigest)
	}
	baselineDigest, err := massDigest(baseline)
	if err != nil {
		return preparedMassAssessment{}, massChangeError(MassChangeCodeInvalid)
	}
	canonicalSelected, err := canonicalMassRecords(a.Selected)
	if err != nil {
		return preparedMassAssessment{}, massChangeError(MassChangeCodeInvalid)
	}
	selectedDigest, err := massDigest(canonicalSelected)
	if err != nil {
		return preparedMassAssessment{}, massChangeError(MassChangeCodeInvalid)
	}
	live := make(map[string]*FileInfo, len(baseline))
	for i := range baseline {
		fi := baseline[i]
		live[fi.Name] = &fi
	}
	counts, err := classifyMassChanges(live, a.Selected)
	if err != nil {
		return preparedMassAssessment{}, massChangeError(MassChangeCodeInvalid)
	}

	prepared := preparedMassAssessment{
		evidence: massEvidence{
			direction:          a.Direction,
			source:             a.Source,
			peerID:             a.PeerID,
			peerName:           a.PeerName,
			remoteEpoch:        a.RemoteEpoch,
			remoteCursor:       a.RemoteCursor,
			baselineGeneration: a.BaselineGeneration,
			baselineDigest:     baselineDigest,
			candidateDigest:    candidateDigest,
			selectedDigest:     selectedDigest,
			counts:             counts,
		},
		selectedCount: len(canonicalSelected),
	}
	if a.RootBinding != nil {
		binding := rootBinding{Path: a.RootBinding.Path, Device: a.RootBinding.Device, Inode: a.RootBinding.Inode}
		if !validMassBinding(binding) {
			return preparedMassAssessment{}, massChangeError(MassChangeCodeInvalid)
		}
		prepared.rootBinding = &binding
	}
	return prepared, nil
}

func massCandidateDigest(direction MassChangeDirection, records []FileInfo, peerID, epoch string, cursor uint64) ([32]byte, error) {
	recordDigest, err := massDigest(records)
	if err != nil {
		return [32]byte{}, err
	}
	return massCandidateDigestFromDigest(direction, peerID, epoch, cursor, recordDigest), nil
}

func massCandidateDigestFromDigest(direction MassChangeDirection, peerID, epoch string, cursor uint64, recordDigest [32]byte) [32]byte {
	h := sha256.New()
	_, _ = h.Write([]byte("sharedir/mass-candidate/v1"))
	_, _ = h.Write([]byte{0})
	writeMassString(h, string(direction))
	writeMassString(h, peerID)
	writeMassString(h, epoch)
	writeMassUint64(h, cursor)
	_, _ = h.Write(recordDigest[:])
	var digest [32]byte
	copy(digest[:], h.Sum(nil))
	return digest
}

func massDigestStoredVisible(files []storeFile, ignore []string) ([32]byte, error) {
	count := 0
	previous := ""
	for i, file := range files {
		if !validName(file.Name) || i > 0 && file.Name <= previous {
			return [32]byte{}, fmt.Errorf("noncanonical durable mass record %q", file.Name)
		}
		previous = file.Name
		if !ignoredWith(ignore, file.Name) {
			count++
		}
	}

	h := sha256.New()
	_, _ = h.Write([]byte(massDigestDomain))
	writeMassUint64(h, uint64(count))
	for _, file := range files {
		if ignoredWith(ignore, file.Name) {
			continue
		}
		writeMassString(h, file.Name)
		writeMassString(h, file.Hash)
		writeMassBool(h, file.Deleted)
		writeMassInt64(h, file.Size)
		writeMassBool(h, file.Exec)
		writeMassInt64(h, file.ModTime)
		writeMassUint64(h, uint64(len(file.Version)))
		previousPeer := ""
		for i, pair := range file.Version {
			if pair.Peer == "" || i > 0 && pair.Peer <= previousPeer {
				return [32]byte{}, fmt.Errorf("noncanonical durable version for %q", file.Name)
			}
			previousPeer = pair.Peer
			writeMassString(h, pair.Peer)
			writeMassUint64(h, pair.Counter)
		}
	}
	var digest [32]byte
	copy(digest[:], h.Sum(nil))
	return digest, nil
}

func sameMassOwner(r *massRecord, e massEvidence) bool {
	if r == nil || r.Status.Direction != string(e.direction) {
		return false
	}
	if e.direction == MassChangeInbound {
		return r.Status.PeerID == e.peerID && e.source == MassChangeSourcePeer &&
			(r.Source == "peer" || r.Source == "interrupted_apply")
	}
	return r.Source == string(e.source)
}

func sameMassEvidence(r *massRecord, e massEvidence) bool {
	if r == nil || !sameMassOwner(r, e) || r.StoreID != e.storeID || r.Binding != e.binding ||
		r.ConfirmedGeneration != e.confirmedGeneration || r.BaselineGeneration != e.baselineGeneration ||
		r.BaselineDigest != e.baselineDigest || r.CandidateDigest != e.candidateDigest ||
		r.SelectedDigest != e.selectedDigest || r.RemoteEpoch != e.remoteEpoch || r.RemoteCursor != e.remoteCursor {
		return false
	}
	return sameCounts(r.Status, e.counts)
}

func sameCounts(status MassChangeStatus, counts massCounts) bool {
	return status.BaselineFiles == counts.BaselineFiles && status.DeleteCount == counts.DeleteCount &&
		status.ReplaceCount == counts.ReplaceCount && equalStrings(status.DeleteExamples, counts.DeleteExamples) &&
		equalStrings(status.ReplaceExamples, counts.ReplaceExamples)
}

// RequestMassChangeDecision implements POST idempotency. It records only
// revalidation intent; no call here grants mutation or ACK authority.
func (f *Folder) RequestMassChangeDecision(direction MassChangeDirection, peerID, token string, decision MassChangeDecision) (MassChangeRequest, error) {
	if f == nil || (direction != MassChangeOutbound && direction != MassChangeInbound) ||
		(decision != MassChangeApprove && decision != MassChangeDecline) || !validMassToken(token) ||
		(direction == MassChangeOutbound && peerID != "") ||
		(direction == MassChangeInbound && !validMassPeerID(peerID)) {
		return MassChangeRequest{}, massChangeError(MassChangeCodeInvalid)
	}
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()

	tokenHash := sha256.Sum256([]byte(token))
	f.mu.Lock()
	if !f.massEnabled {
		f.mu.Unlock()
		return MassChangeRequest{}, massChangeError(MassChangeCodeInvalid)
	}
	if previous, ok := f.massTokens[tokenHash]; ok {
		result, resultOK := f.massResults[previous.requestID]
		f.mu.Unlock()
		if previous.direction != direction || previous.peerID != peerID || !resultOK || result.State == "stale" {
			return MassChangeRequest{}, massChangeError(MassChangeCodeStale)
		}
		if previous.decision != decision {
			return MassChangeRequest{}, massChangeError(MassChangeCodeConflict)
		}
		return MassChangeRequest{RequestID: previous.requestID, State: "revalidating"}, nil
	}
	f.mu.Unlock()

	current, err := f.ensureMassReadyLocked()
	if err != nil {
		return MassChangeRequest{}, err
	}
	if current == nil || current.Status.State != "awaiting_decision" || current.Status.Token != token ||
		current.Status.Direction != string(direction) || current.Status.PeerID != peerID {
		return MassChangeRequest{}, massChangeError(MassChangeCodeStale)
	}
	f.mu.Lock()
	blocked := f.blocked != nil
	f.mu.Unlock()
	if blocked && current.Source != "root_rebind" {
		return MassChangeRequest{}, massChangeError(MassChangeCodeRootBlocked)
	}
	requestID, err := newMassRequestID()
	if err != nil {
		return MassChangeRequest{}, massChangeError(MassChangeCodePersistence)
	}
	next := cloneMassRecord(current)
	next.Status.State = "approval_requested"
	next.Status.Token = ""
	next.RequestID = requestID
	next.Decision = string(decision)
	next.Result = ""
	if err := f.persistMassRecordLocked(next); err != nil {
		return MassChangeRequest{}, err
	}

	f.mu.Lock()
	f.rememberMassRequestLocked(tokenHash, massRequestMeta{
		requestID: requestID,
		direction: direction,
		peerID:    peerID,
		decision:  decision,
	}, MassChangeDecisionResult{RequestID: requestID, State: "pending"})
	if direction == MassChangeOutbound {
		f.outboundDeadline = time.Time{}
	}
	if f.massWake != nil {
		select {
		case f.massWake <- struct{}{}:
		default:
		}
	}
	f.mu.Unlock()
	return MassChangeRequest{RequestID: requestID, State: "revalidating"}, nil
}

func newMassRequestID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(raw[:]), nil
}

// MassChangeRequestWake returns the folder's coalescing mass-change signal.
// It may represent a pending decision request or a changed outbound deadline;
// the daemon consumer must always re-read both the pending request and deadline.
// No callback runs under a Folder lock.
func (f *Folder) MassChangeRequestWake() <-chan struct{} {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.massWake
}
func (f *Folder) notifyMassScheduler() {
	if f == nil {
		return
	}
	f.mu.Lock()
	wake := f.massWake
	f.mu.Unlock()
	if wake == nil {
		return
	}
	select {
	case wake <- struct{}{}:
	default:
	}
}

// PendingMassChangeRequest returns the one current request owner, if any.
func (f *Folder) PendingMassChangeRequest() (MassChangeDecisionRequest, bool) {
	if f == nil {
		return MassChangeDecisionRequest{}, false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	r := f.massRecord
	if r == nil || r.RequestID == "" || (r.Status.State != "approval_requested" && r.Status.State != "waiting_for_history") {
		return MassChangeDecisionRequest{}, false
	}
	return MassChangeDecisionRequest{
		RequestID: r.RequestID,
		Direction: MassChangeDirection(r.Status.Direction),
		PeerID:    r.Status.PeerID,
		Decision:  MassChangeDecision(r.Decision),
	}, true
}

// MassChangeDecisionResult implements GET by request ID. Terminal results stay
// in a bounded in-memory history even after the durable sidecar is cleared.
func (f *Folder) MassChangeDecisionResult(requestID string) (MassChangeDecisionResult, error) {
	if f == nil || !validMassRequestID(requestID) {
		return MassChangeDecisionResult{}, massChangeError(MassChangeCodeInvalid)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	result, ok := f.massResults[requestID]
	if !ok {
		return MassChangeDecisionResult{}, massChangeError(MassChangeCodeStale)
	}
	return result, nil
}

// MassChangeStatus returns a defensive status snapshot. It never reads disk,
// never returns a token outside awaiting_decision, and hides tokens while a
// persistence outcome is being reconciled.
func (f *Folder) MassChangeStatus() *MassChangeStatus {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.massRecord == nil {
		return nil
	}
	status := cloneMassStatus(f.massRecord.Status)
	if status.State != "awaiting_decision" || f.massFault {
		status.Token = ""
	}
	return &status
}

// MarkMassChangeWaitingForHistory releases an inbound permit without consuming
// its approval. A later exact assessment may resume only after the history
// owner has established capacity; this method itself performs no mutation.
func (f *Folder) MarkMassChangeWaitingForHistory(permit *MassChangePermit) error {
	if f == nil || permit == nil {
		return massChangeError(MassChangeCodeInvalid)
	}
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	current, err := f.ensureMassReadyLocked()
	if err != nil {
		return err
	}
	f.mu.Lock()
	valid := f.massPermit != nil && f.massPermit.nonce == permit.nonce
	f.mu.Unlock()
	if !valid || current == nil || current.Status.State != "applying" || current.RequestID != permit.requestID {
		return massChangeError(MassChangeCodeStale)
	}
	next := cloneMassRecord(current)
	next.Status.State = "waiting_for_history"
	next.Status.Token = ""
	next.Status.ReasonCode = "history_capacity"
	next.Status.Reason = "Waiting for required history capacity before applying this candidate."
	if err := f.persistMassRecordLocked(next); err != nil {
		f.mu.Lock()
		f.massPermit = nil
		f.mu.Unlock()
		return err
	}
	f.mu.Lock()
	f.massPermit = nil
	f.setMassRequestResultLocked(current.RequestID, "blocked", "history_capacity")
	f.mu.Unlock()
	return nil
}

// AbortMassChange fails closed after a permit cannot finish. Inbound evidence
// becomes interrupted_apply and requires exact reassessment; outbound evidence
// receives a fresh token because it has not been published by this method.
func (f *Folder) AbortMassChange(permit *MassChangePermit, reasonCode string) error {
	if f == nil || permit == nil || !validMassCode(reasonCode, 64) {
		return massChangeError(MassChangeCodeInvalid)
	}
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	current, err := f.ensureMassReadyLocked()
	if err != nil {
		return err
	}
	f.mu.Lock()
	valid := f.massPermit != nil && f.massPermit.nonce == permit.nonce
	if valid {
		f.massPermit = nil
	}
	f.mu.Unlock()
	if !valid || current == nil || current.RequestID != permit.requestID {
		return massChangeError(MassChangeCodeStale)
	}
	next := cloneMassRecord(current)
	next.Status.Token = ""
	next.RequestID = ""
	next.Result = ""
	if current.Status.Direction == string(MassChangeInbound) {
		next.Source = "interrupted_apply"
		next.Status.State = "interrupted_apply"
		next.Decision = "approve"
		next.Status.ReasonCode = "interrupted_apply"
		next.Status.Reason = "An earlier inbound apply was interrupted; the remaining candidate must be reviewed again."
	} else {
		next.Status.State = "stale"
		next.Decision = ""
		next.Status.ReasonCode = reasonCode
		next.Status.Reason = "The approved candidate was not durably completed; review it again before retrying."
	}
	if err := f.persistMassRecordLocked(next); err != nil {
		f.mu.Lock()
		f.massPermit = nil
		f.mu.Unlock()
		return err
	}
	f.mu.Lock()
	f.setMassRequestResultLocked(current.RequestID, "blocked", reasonCode)
	f.mu.Unlock()
	return nil
}

// CompleteMassChange clears evidence only after the exact candidate has reached
// a durable safe boundary. For inbound work, completed.Selected must be empty
// and its baseline generation must equal the current durable generation. For
// outbound work, the original exact assessment is supplied and the published
// generation must have advanced. Root rebind additionally requires that the
// separate root confirmation has completed.
func (f *Folder) CompleteMassChange(permit *MassChangePermit, completed MassChangeAssessment) error {
	if f == nil || permit == nil {
		return massChangeError(MassChangeCodeInvalid)
	}
	prepared, err := prepareMassAssessment(completed)
	if err != nil {
		return err
	}
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	return f.completeMassChangeLocked(permit, prepared, completed)
}

func (f *Folder) completeMassChangeLocked(permit *MassChangePermit, prepared preparedMassAssessment, completed MassChangeAssessment) error {
	current, err := f.ensureMassReadyLocked()
	if err != nil {
		return err
	}
	f.mu.Lock()
	active := f.massPermit
	storeID := [16]byte{}
	peerSetEpoch := uint64(0)
	var storeFiles []storeFile
	if f.store != nil {
		storeID = f.store.state.StoreID
		peerSetEpoch = f.store.state.Control.PeerSetEpoch
		storeFiles = f.store.state.Files
	}
	ignore := append([]string(nil), f.ignore...)
	binding, confirmed, generation := f.binding, f.confirmedGeneration, f.durableGeneration
	blocked := f.blocked != nil
	f.mu.Unlock()
	if active == nil || active.nonce != permit.nonce {
		return massChangeError(MassChangeCodeStale)
	}
	if f.store == nil || permit.evidence.peerSetEpoch != peerSetEpoch {
		return f.invalidateMassPermitLocked(permit, current, MassChangeCodeStale)
	}
	if current == nil || current.RequestID != permit.requestID {
		return f.invalidateMassPermitLocked(permit, current, MassChangeCodeStale)
	}
	prepared.evidence.storeID = storeID
	prepared.evidence.peerSetEpoch = peerSetEpoch
	if permit.evidence.source == MassChangeSourceRoot {
		if prepared.rootBinding == nil {
			return massChangeError(MassChangeCodeStale)
		}
		prepared.evidence.binding = *prepared.rootBinding
		prepared.evidence.confirmedGeneration = permit.evidence.confirmedGeneration
	} else {
		prepared.evidence.binding = binding
		prepared.evidence.confirmedGeneration = confirmed
	}
	if permit.evidence.direction == MassChangeOutbound {
		durableDigest, digestErr := massDigestStoredVisible(storeFiles, ignore)
		if digestErr != nil {
			return massChangeError(MassChangeCodePersistence)
		}
		durableCandidate := massCandidateDigestFromDigest(MassChangeOutbound, "", "", 0, durableDigest)
		if completed.CandidateContextDigest != ([32]byte{}) {
			durableCandidate = combineScanCandidateDigest(durableCandidate, completed.CandidateContextDigest)
		}
		if durableCandidate != permit.evidence.candidateDigest {
			return f.invalidateMassPermitLocked(permit, current, MassChangeCodeStale)
		}
	}
	if permit.evidence.direction == MassChangeInbound {
		if prepared.evidence.direction != permit.evidence.direction || prepared.evidence.source != MassChangeSourcePeer ||
			prepared.evidence.peerID != permit.evidence.peerID || prepared.evidence.remoteEpoch != permit.evidence.remoteEpoch ||
			prepared.evidence.remoteCursor != permit.evidence.remoteCursor || prepared.evidence.candidateDigest != permit.evidence.candidateDigest ||
			prepared.evidence.storeID != permit.evidence.storeID || prepared.evidence.binding != permit.evidence.binding ||
			prepared.evidence.confirmedGeneration != permit.evidence.confirmedGeneration {
			return f.invalidateMassPermitLocked(permit, current, MassChangeCodeStale)
		}
	} else if !samePermitCandidate(permit.evidence, prepared.evidence) {
		return f.invalidateMassPermitLocked(permit, current, MassChangeCodeStale)
	}
	if permit.evidence.direction == MassChangeInbound {
		if current.Status.State != "applying" || len(completed.Selected) != 0 || completed.BaselineGeneration != generation ||
			prepared.evidence.binding != binding || prepared.evidence.confirmedGeneration != confirmed {
			return f.invalidateMassPermitLocked(permit, current, MassChangeCodeStale)
		}
	} else if permit.evidence.source == MassChangeSourceRoot {
		if !permit.rootConfirmation || current.Status.State != "approved_waiting_root_confirmation" || blocked ||
			binding != permit.evidence.binding || confirmed == permit.evidence.confirmedGeneration || generation <= permit.evidence.baselineGeneration {
			return f.invalidateMassPermitLocked(permit, current, MassChangeCodeRootBlocked)
		}
	} else if current.Status.State != "approval_requested" || binding != permit.evidence.binding ||
		confirmed != permit.evidence.confirmedGeneration || generation <= permit.evidence.baselineGeneration {
		return f.invalidateMassPermitLocked(permit, current, MassChangeCodeStale)
	}

	f.mu.Lock()
	f.massPermit = nil
	f.mu.Unlock()
	if err := f.persistMassRecordLocked(nil); err != nil {
		return err
	}
	f.mu.Lock()
	f.setMassRequestResultLocked(permit.requestID, "approved", "")
	f.mu.Unlock()
	return nil
}

func (f *Folder) invalidateMassPermitLocked(permit *MassChangePermit, current *massRecord, code string) error {
	f.mu.Lock()
	active := f.massPermit
	if active == nil || active.nonce != permit.nonce {
		f.mu.Unlock()
		return massChangeError(MassChangeCodeStale)
	}
	f.massPermit = nil
	f.mu.Unlock()
	if current == nil {
		f.mu.Lock()
		f.massFault = true
		f.mu.Unlock()
		return massChangeError(MassChangeCodePersistence)
	}
	next := cloneMassRecord(current)
	next.Status.Token = ""
	next.RequestID = ""
	next.Result = ""
	if current.Status.Direction == string(MassChangeInbound) {
		next.Source = "interrupted_apply"
		next.Status.State = "interrupted_apply"
		next.Decision = "approve"
		next.Status.ReasonCode = "interrupted_apply"
		next.Status.Reason = "An earlier inbound apply was interrupted; the remaining candidate must be reviewed again."
	} else {
		next.Status.State = "stale"
		next.Decision = ""
		next.Status.ReasonCode = code
		next.Status.Reason = "The candidate changed before durable completion; review a fresh assessment."
	}
	if err := f.persistMassRecordLocked(next); err != nil {
		return err
	}
	f.mu.Lock()
	f.setMassRequestResultLocked(current.RequestID, "stale", code)
	f.mu.Unlock()
	return massChangeError(code)
}

// AuthorizeMassChangeRootRebind requires both the exact mass decision and the
// independent root-confirmation token. It only returns a permit; it never
// clears RootError or changes the root itself.
func (f *Folder) AuthorizeMassChangeRootRebind(a MassChangeAssessment, rootToken string) (*MassChangePermit, error) {
	if f == nil || rootToken == "" {
		return nil, massChangeError(MassChangeCodeInvalid)
	}
	prepared, err := prepareMassAssessment(a)
	if err != nil {
		return nil, err
	}
	if a.Source != MassChangeSourceRoot || a.Direction != MassChangeOutbound {
		return nil, massChangeError(MassChangeCodeInvalid)
	}
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	return f.authorizeMassChangeRootRebindLocked(prepared, rootToken)
}

func (f *Folder) authorizeMassChangeRootRebindLocked(prepared preparedMassAssessment, rootToken string) (*MassChangePermit, error) {
	current, err := f.ensureMassReadyLocked()
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	blocked := f.blocked
	storeID := [16]byte{}
	if f.store != nil {
		storeID = f.store.state.StoreID
	}
	generation, confirmed := f.durableGeneration, f.confirmedGeneration
	f.mu.Unlock()
	if current == nil || current.Source != "root_rebind" || current.Status.State != "approved_waiting_root_confirmation" ||
		blocked == nil || len(rootToken) != len(blocked.Token) || subtle.ConstantTimeCompare([]byte(rootToken), []byte(blocked.Token)) != 1 ||
		!sameMassEvidence(current, massEvidenceWithBinding(prepared.evidence, *prepared.rootBinding, storeID, confirmed)) ||
		generation != prepared.evidence.baselineGeneration {
		return nil, massChangeError(MassChangeCodeRootBlocked)
	}
	f.mu.Lock()
	if f.massPermit != nil {
		f.mu.Unlock()
		return nil, massChangeError(MassChangeCodeBusy)
	}
	permit, err := f.newMassPermit(massEvidenceWithBinding(prepared.evidence, *prepared.rootBinding, storeID, confirmed), current.RequestID, true)
	if err == nil {
		f.massPermit = permit
	}
	f.mu.Unlock()
	if err != nil {
		return nil, massChangeError(MassChangeCodePersistence)
	}
	return permit, nil
}

func massEvidenceWithBinding(e massEvidence, binding rootBinding, storeID [16]byte, confirmed uint64) massEvidence {
	e.binding, e.storeID, e.confirmedGeneration = binding, storeID, confirmed
	return e
}

func (f *Folder) newMassPermit(e massEvidence, requestID string, rootConfirmation bool) (*MassChangePermit, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	return &MassChangePermit{nonce: nonce, requestID: requestID, evidence: e, rootConfirmation: rootConfirmation}, nil
}

func samePermitCandidate(a, b massEvidence) bool {
	return a.direction == b.direction && a.source == b.source && a.peerID == b.peerID &&
		a.remoteEpoch == b.remoteEpoch && a.remoteCursor == b.remoteCursor &&
		a.peerSetEpoch == b.peerSetEpoch &&
		a.candidateDigest == b.candidateDigest && a.selectedDigest == b.selectedDigest &&
		a.baselineGeneration == b.baselineGeneration && a.baselineDigest == b.baselineDigest &&
		a.storeID == b.storeID && a.binding == b.binding && a.confirmedGeneration == b.confirmedGeneration
}

func permitMatchesRecord(permit *MassChangePermit, record *massRecord) bool {
	return permit != nil && record != nil && permit.requestID == record.RequestID &&
		permit.evidence.direction == MassChangeDirection(record.Status.Direction) &&
		permit.evidence.peerID == record.Status.PeerID && permit.evidence.candidateDigest == record.CandidateDigest
}

func cloneMassRecord(r *massRecord) *massRecord {
	if r == nil {
		return nil
	}
	copy := *r
	copy.Status = cloneMassStatus(r.Status)
	return &copy
}

func cloneMassStatus(status MassChangeStatus) MassChangeStatus {
	status.DeleteExamples = cloneStrings(status.DeleteExamples)
	status.ReplaceExamples = cloneStrings(status.ReplaceExamples)
	return status
}

func cloneStrings(values []string) []string {
	if values == nil {
		return nil
	}
	cloned := make([]string, len(values))
	copy(cloned, values)
	return cloned
}

func nonNilStrings(values []string) []string {
	if values == nil {
		return []string{}
	}
	return cloneStrings(values)
}

func massRecordsEqual(a, b *massRecord) bool { return reflect.DeepEqual(a, b) }

// ensureMassReadyLocked is called with scanMu → saveMu held. It verifies the
// complete durable document, including its membership epoch, barrier and fences.
func (f *Folder) ensureMassReadyLocked() (*massRecord, error) {
	f.mu.Lock()
	enabled := f.massEnabled
	cached := cloneMassDocument(f.massDoc)
	fault := f.massFault
	membershipFault := f.massMembershipFault
	activePermit := f.massPermit
	f.mu.Unlock()
	if !enabled {
		return nil, massChangeError(MassChangeCodeInvalid)
	}
	if membershipFault {
		return nil, massChangeError(MassChangeCodePersistence)
	}
	if f.store == nil {
		f.setMassFault()
		return nil, massChangeError(MassChangeCodePersistence)
	}
	peerSetEpoch := f.store.state.Control.PeerSetEpoch
	disk, legacy, err := f.readMassDocument()
	if err != nil {
		f.setMassFault()
		return nil, massChangeError(MassChangeCodePersistence)
	}
	if disk == nil {
		disk = emptyMassDocument()
	}
	if legacy {
		disk, err = migrateMassDocumentV1(disk, peerSetEpoch)
		if err != nil {
			f.setMassFault()
			return nil, massChangeError(MassChangeCodePersistence)
		}
	}
	if !fault && (cached == nil || !reflect.DeepEqual(cached, disk)) {
		f.setMassFault()
		return nil, massChangeError(MassChangeCodePersistence)
	}
	if fault {
		if cached == nil || !reflect.DeepEqual(cached, disk) {
			return nil, massChangeError(MassChangeCodePersistence)
		}
		if err := f.syncMassRecordDir(); err != nil {
			return nil, massChangeError(MassChangeCodePersistence)
		}
		f.mu.Lock()
		f.massFault = false
		f.mu.Unlock()
		f.notifyMassScheduler()
		return nil, massChangeError(MassChangeCodePersistence)
	}
	if legacy {
		f.setMassFault()
		return nil, massChangeError(MassChangeCodePersistence)
	}

	next := cloneMassDocument(disk)
	changed := false
	var invalidatedRequest string
	if next.Active != nil {
		original := cloneMassRecord(next.Active)
		epochChanged := next.MembershipEpoch == nil || *next.MembershipEpoch != peerSetEpoch
		record := cloneMassRecord(next.Active)
		if epochChanged || record.Status.State == "applying" && activePermit == nil {
			record = normalizeMassRecordForMembership(record, epochChanged)
		}
		if epochChanged {
			epoch := peerSetEpoch
			next.MembershipEpoch = &epoch
			changed = true
		}
		permitMatches := activePermit != nil && permitMatchesRecord(activePermit, record)
		if record.StoreID != f.store.state.StoreID || !permitMatches && (record.Source == "root_rebind" &&
			(record.ConfirmedGeneration != f.confirmedGeneration || record.BaselineGeneration != f.durableGeneration) ||
			record.Source != "interrupted_apply" && record.Source != "root_rebind" &&
				(record.Binding != f.binding || record.ConfirmedGeneration != f.confirmedGeneration ||
					record.BaselineGeneration != f.durableGeneration)) {
			if record.Status.State != "interrupted_apply" && record.Status.State != "declined" {
				record.Status.State = "stale"
				record.Status.Token = ""
				record.Status.ReasonCode = MassChangeCodeStale
				record.Status.Reason = "The saved candidate no longer matches the accepted folder state. Review a fresh assessment."
				record.RequestID, record.Decision, record.Result = "", "", ""
			}
		}
		if !massRecordsEqual(original, record) {
			if invalidatedRequest == "" && original.RequestID != "" &&
				(original.RequestID != record.RequestID || record.Status.State == "stale" ||
					record.Status.State == "interrupted_apply") {
				invalidatedRequest = original.RequestID
			}
			next.Active = record
			changed = true
		}
	}
	if changed {
		if err := f.persistMassDocumentLocked(disk, next, true); err != nil {
			return nil, err
		}
		if invalidatedRequest != "" {
			f.mu.Lock()
			f.setMassRequestResultLocked(invalidatedRequest, "stale", MassChangeCodeStale)
			f.mu.Unlock()
		}
	}
	f.mu.Lock()
	current := cloneMassRecord(f.massRecord)
	f.mu.Unlock()
	return current, nil
}

// interruptedInboundMassRecord reports whether an inbound owner may already have
// applied part of its candidate. That evidence must survive as a dormant fence
// whenever its active owner is retired by a revocation or a root switch.
func interruptedInboundMassRecord(record *massRecord) bool {
	if record == nil || record.Status.Direction != string(MassChangeInbound) {
		return false
	}
	switch record.Status.State {
	case "applying", "interrupted_apply", "waiting_for_history":
		return true
	}
	return record.Source == "interrupted_apply"
}

// retireMassOwnerDocument returns a cloned document with its active owner
// retired. Interrupted inbound work becomes a dormant fence for its full peer
// ID, so a remaining candidate still needs a fresh review even when it falls
// below the threshold on a new baseline. Unrelated fences, the removal barrier
// and every other field are preserved; membership is never changed here.
func retireMassOwnerDocument(doc *massDocument) (*massDocument, error) {
	if doc == nil || doc.Active == nil {
		return doc, nil
	}
	next := cloneMassDocument(doc)
	if interruptedInboundMassRecord(next.Active) {
		fences, err := addMassFence(next.Fences, next.Active.Status.PeerID)
		if err != nil {
			return nil, err
		}
		next.Fences = fences
	}
	next.Active = nil
	next.MembershipEpoch = nil
	return next, nil
}

// retireMassEvidenceForRootSwitchLocked publishes one durable transition before
// a root switch, with scanMu then saveMu held. Every active proposal carries
// evidence bound to the root and baseline being left, so none may survive it.
// Interrupted inbound work is preserved as a dormant fence before the switch
// commits, and unrelated fences, the removal barrier and membership are left
// untouched. A failure keeps the active owner, so the previous protection
// survives a refused, aborted or crashed switch. inboundsOnly leaves an
// outbound root-rebind proposal for the confirmation that alone consumes it.
func (f *Folder) retireMassEvidenceForRootSwitchLocked(inboundsOnly bool) error {
	f.mu.Lock()
	enabled := f.massEnabled
	f.mu.Unlock()
	if !enabled {
		return nil
	}
	if _, err := f.ensureMassReadyLocked(); err != nil {
		return err
	}
	// ensureMassReadyLocked proved the sidecar matches this snapshot, including
	// any normalization it just published.
	f.mu.Lock()
	doc := cloneMassDocument(f.massDoc)
	f.mu.Unlock()
	if doc == nil || doc.Active == nil ||
		inboundsOnly && doc.Active.Status.Direction != string(MassChangeInbound) {
		return nil
	}
	next, err := retireMassOwnerDocument(doc)
	if err != nil {
		// A full fence table cannot carry the remaining obligation: keep the
		// active owner and refuse the switch instead of dropping protection.
		f.setMassFault()
		return errors.Join(massChangeError(MassChangeCodePersistence), err)
	}
	return f.persistMassDocumentLocked(doc, next, true)
}

func recoverUntrustedMassRecord(record *massRecord) (*massRecord, error) {
	next := cloneMassRecord(record)
	switch next.Status.State {
	case "applying":
		next.Source = "interrupted_apply"
		next.Status.State = "interrupted_apply"
		next.Status.Token = ""
		next.Status.ReasonCode = "interrupted_apply"
		next.Status.Reason = "An earlier inbound apply was interrupted; the remaining candidate must be reviewed again."
		next.RequestID, next.Decision, next.Result = "", "approve", ""
	case "approval_requested", "approved_waiting_root_confirmation", "waiting_for_history":
		token, err := newMassToken()
		if err != nil {
			return nil, err
		}
		next.Status.State = "awaiting_decision"
		next.Status.Token = token
		next.RequestID, next.Decision, next.Result = "", "", ""
		if next.Source == "interrupted_apply" {
			next.Status.ReasonCode = "interrupted_apply"
			next.Status.Reason = "An earlier inbound apply was interrupted; the remaining candidate must be reviewed again."
		}
	}
	return next, next.validate()
}

func (f *Folder) persistMassRecordLocked(next *massRecord) error {
	f.mu.Lock()
	cached := cloneMassDocument(f.massDoc)
	old := cloneMassRecord(f.massRecord)
	wakeOutbound := next == nil && old != nil &&
		old.Status.Direction == string(MassChangeInbound) && f.scanWindow != nil
	f.outboundDeadline = time.Time{}
	f.mu.Unlock()

	epoch := uint64(0)
	if f.store != nil {
		epoch = f.store.state.Control.PeerSetEpoch
	} else if next != nil {
		f.setMassFault()
		return massChangeError(MassChangeCodePersistence)
	}
	prior, legacy, err := f.readMassDocument()
	if err == nil {
		if prior == nil {
			prior = emptyMassDocument()
		} else if legacy {
			if f.store == nil {
				err = errors.New("cannot migrate mass-change document without durable membership state")
			} else {
				prior, err = migrateMassDocumentV1(prior, epoch)
			}
		}
	}
	if err == nil && (cached == nil || !reflect.DeepEqual(cached, prior)) {
		err = errors.New("complete mass-change document differs from in-memory snapshot")
	}
	if err == nil && !massRecordsEqual(prior.Active, old) {
		err = errors.New("active mass-change record differs from in-memory gate")
	}
	if err != nil {
		f.setMassFault()
		return errors.Join(massChangeError(MassChangeCodePersistence), err)
	}

	nextDoc := massDocumentWithActiveRecord(prior, next, epoch)
	if next != nil && next.Status.Direction == string(MassChangeInbound) &&
		next.Source == "interrupted_apply" {
		nextDoc.Fences = removeMassFence(nextDoc.Fences, next.Status.PeerID)
	}
	if next != nil && next.Status.Direction == string(MassChangeInbound) &&
		nextDoc.RemovalIntent == next.Status.PeerID {
		f.setMassFault()
		return massChangeError(MassChangeCodeStale)
	}
	if err := f.persistMassDocumentLocked(prior, nextDoc, true); err != nil {
		f.notifyMassScheduler()
		return err
	}

	wakeDeadline := time.Time{}
	if wakeOutbound {
		wakeDeadline = time.Now()
	}
	f.mu.Lock()
	f.outboundDeadline = wakeDeadline
	f.mu.Unlock()
	f.notifyMassScheduler()
	return nil
}

func (f *Folder) invalidatePendingMassRequest(record *massRecord, code string) {
	if record == nil || record.RequestID == "" {
		return
	}
	f.mu.Lock()
	if previous, ok := f.massResults[record.RequestID]; ok && previous.State == "pending" {
		f.setMassRequestResultLocked(record.RequestID, "stale", code)
	}
	f.mu.Unlock()
}

func (f *Folder) rememberMassRequestLocked(tokenHash [32]byte, meta massRequestMeta, result MassChangeDecisionResult) {
	if f.massResults == nil {
		f.massResults = make(map[string]MassChangeDecisionResult)
		f.massTokens = make(map[[32]byte]massRequestMeta)
		f.massOrder = nil
	}
	if _, exists := f.massResults[meta.requestID]; !exists {
		f.massOrder = append(f.massOrder, meta.requestID)
	}
	f.massResults[meta.requestID] = result
	f.massTokens[tokenHash] = meta
	for len(f.massOrder) > massRequestHistoryLimit {
		oldest := f.massOrder[0]
		f.massOrder = f.massOrder[1:]
		delete(f.massResults, oldest)
		for hash, oldMeta := range f.massTokens {
			if oldMeta.requestID == oldest {
				delete(f.massTokens, hash)
			}
		}
	}
}

func (f *Folder) setMassRequestResultLocked(requestID, state, code string) {
	if requestID == "" || f.massResults == nil {
		return
	}
	if _, ok := f.massResults[requestID]; !ok {
		return
	}
	f.massResults[requestID] = MassChangeDecisionResult{RequestID: requestID, State: state, ErrorCode: code}
}
