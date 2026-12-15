package folder

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"os"
	"path"
	"sort"
	"time"

	"golang.org/x/sys/unix"
	"sharedir/internal/identity"
)

// InboundSnapshotEvidence is an immutable, in-process view of one complete
// inbound snapshot assessment. It retains only selected record identities,
// never the complete snapshot or file bodies. Pending assessments retain no
// selected records and cannot authorize membership checks.
type InboundSnapshotEvidence struct {
	peerID              string
	peerName            string
	decisionPeer        string
	remoteEpoch         string
	remoteCursor        uint64
	candidateDigest     [32]byte
	peerSetEpoch        uint64
	storeID             [16]byte
	binding             rootBinding
	confirmedGeneration uint64
	baselineGeneration  uint64
	baselineDigest      [32]byte
	admissionState      MassChangeAdmissionState
	permit              *MassChangePermit
	selected            map[string]FileInfo
	preimages           map[string]inboundLocalPreimage
}

// AdmissionState reports whether this session is ordinary admitted work,
// exact approved work, or not yet authorized.
func (e *InboundSnapshotEvidence) AdmissionState() MassChangeAdmissionState {
	if e == nil {
		return ""
	}
	return e.admissionState
}

// CandidateDigest returns the digest of every record in the complete snapshot,
// bound to its authenticated peer, epoch, and cursor.
func (e *InboundSnapshotEvidence) CandidateDigest() [32]byte {
	if e == nil {
		return [32]byte{}
	}
	return e.candidateDigest
}

// PeerID returns the authenticated full peer identity bound to this evidence.
func (e *InboundSnapshotEvidence) PeerID() string {
	if e == nil {
		return ""
	}
	return e.peerID
}

// PeerName returns the display name captured for this assessment.
func (e *InboundSnapshotEvidence) PeerName() string {
	if e == nil {
		return ""
	}
	return e.peerName
}

// DecisionPeer returns the short peer key used by apply's decide path.
func (e *InboundSnapshotEvidence) DecisionPeer() string {
	if e == nil {
		return ""
	}
	return e.decisionPeer
}

// RemoteEpoch returns the peer store epoch bound to this evidence.
func (e *InboundSnapshotEvidence) RemoteEpoch() string {
	if e == nil {
		return ""
	}
	return e.remoteEpoch
}

// RemoteCursor returns the peer cursor bound to this evidence.
func (e *InboundSnapshotEvidence) RemoteCursor() uint64 {
	if e == nil {
		return 0
	}
	return e.remoteCursor
}

// Permit returns the opaque permit only for an exact approved admission.
func (e *InboundSnapshotEvidence) Permit() *MassChangePermit {
	if e == nil || e.admissionState != MassChangePermitGranted {
		return nil
	}
	return e.permit
}

// BaselineGeneration binds this evidence to the coherent local snapshot used
// for the initial assessment. It may advance as this exact snapshot is applied.
func (e *InboundSnapshotEvidence) BaselineGeneration() uint64 {
	if e == nil {
		return 0
	}
	return e.baselineGeneration
}

// BaselineDigest returns the digest of visible local state used for initial
// admission. Completion always recomputes against current durable state.
func (e *InboundSnapshotEvidence) BaselineDigest() [32]byte {
	if e == nil {
		return [32]byte{}
	}
	return e.baselineDigest
}

// StoreID returns the durable local store identity captured at assessment.
func (e *InboundSnapshotEvidence) StoreID() [16]byte {
	if e == nil {
		return [16]byte{}
	}
	return e.storeID
}

// RootBinding returns the root identity captured at assessment.
func (e *InboundSnapshotEvidence) RootBinding() MassChangeRootBinding {
	if e == nil {
		return MassChangeRootBinding{}
	}
	return MassChangeRootBinding{Path: e.binding.Path, Device: e.binding.Device, Inode: e.binding.Inode}
}

// ConfirmedGeneration binds this evidence to explicit root confirmation state.
func (e *InboundSnapshotEvidence) ConfirmedGeneration() uint64 {
	if e == nil {
		return 0
	}
	return e.confirmedGeneration
}

// Allows reports exact membership for a selected operation. The decision key
// is the short peer key used by apply's decide path; the display name is never
// used as identity. Disk-only metadata is ignored.
func (e *InboundSnapshotEvidence) Allows(peerID, decisionPeer, remoteEpoch string, remoteCursor uint64, fi FileInfo) bool {
	if e == nil || (e.admissionState != MassChangeAllowed && e.admissionState != MassChangePermitGranted) ||
		e.peerID != peerID || e.decisionPeer != decisionPeer || e.remoteEpoch != remoteEpoch || e.remoteCursor != remoteCursor {
		return false
	}
	selected, ok := e.selected[fi.Name]
	return ok && sameMassRecord(selected, fi)
}

// ValidateInboundSnapshotEvidence checks one selected operation against its
// assessed local preimage and the still-active admission.
func (f *Folder) ValidateInboundSnapshotEvidence(evidence *InboundSnapshotEvidence, peerID, decisionPeer, remoteEpoch string, remoteCursor uint64, fi FileInfo) error {
	return f.validateInboundSnapshotEvidence(evidence, peerID, decisionPeer, remoteEpoch, remoteCursor, []FileInfo{fi})
}

// ValidateInboundSnapshotEvidenceBatch checks a coherent set of selected work
// under one root/gate/preimage lock interval. The records slice remains caller-owned.
func (f *Folder) ValidateInboundSnapshotEvidenceBatch(evidence *InboundSnapshotEvidence, peerID, decisionPeer, remoteEpoch string, remoteCursor uint64, records []FileInfo) error {
	return f.validateInboundSnapshotEvidence(evidence, peerID, decisionPeer, remoteEpoch, remoteCursor, records)
}

func (f *Folder) validateInboundSnapshotEvidence(evidence *InboundSnapshotEvidence, peerID, decisionPeer, remoteEpoch string, remoteCursor uint64, records []FileInfo) error {
	if f == nil || evidence == nil {
		return massChangeError(MassChangeCodeStale)
	}
	for _, fi := range records {
		if !evidence.Allows(peerID, decisionPeer, remoteEpoch, remoteCursor, fi) {
			return massChangeError(MassChangeCodeStale)
		}
	}
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	if err := f.guardRootWithSaveLock(true); err != nil {
		return err
	}
	return f.validateInboundSnapshotEvidenceLocked(evidence, peerID, decisionPeer, remoteEpoch, remoteCursor, records)
}

// validateInboundSnapshotEvidenceLocked requires scanMu and saveMu. It never
// calls a public lock-taking getter, so group serialization can reuse it.
func (f *Folder) validateInboundSnapshotEvidenceLocked(evidence *InboundSnapshotEvidence, peerID, decisionPeer, remoteEpoch string, remoteCursor uint64, records []FileInfo) error {
	if f == nil || evidence == nil || evidence.peerID != peerID || evidence.decisionPeer != decisionPeer ||
		evidence.remoteEpoch != remoteEpoch || evidence.remoteCursor != remoteCursor ||
		identity.ShortID(peerID) != decisionPeer {
		return massChangeError(MassChangeCodeStale)
	}
	if _, err := f.ensureMassReadyLocked(); err != nil {
		return err
	}
	peerSetEpoch, member := f.peerMembershipLocked(peerID)
	if !member || peerSetEpoch != evidence.peerSetEpoch {
		return massChangeError(MassChangeCodeStale)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.massEnabled || f.massFault || f.blocked != nil || f.store == nil ||
		f.store.state.StoreID != evidence.storeID || f.store.state.Generation != f.durableGeneration ||
		f.binding != evidence.binding || f.confirmedGeneration != evidence.confirmedGeneration ||
		f.massDoc == nil || f.massDoc.RemovalIntent == peerID ||
		f.massDoc.Active != nil && (f.massDoc.MembershipEpoch == nil ||
			*f.massDoc.MembershipEpoch != peerSetEpoch) {
		return massChangeError(MassChangeCodeStale)
	}
	permit := evidence.Permit()
	if permit == nil {
		if f.massPermit != nil || f.massRecord != nil {
			return massChangeError(MassChangeCodeStale)
		}
	} else {
		record := f.massRecord
		permitEvidence := permit.evidence
		if f.massPermit == nil || f.massPermit.nonce != permit.nonce || f.massPermit.requestID != permit.requestID ||
			permitEvidence.peerID != evidence.peerID || permitEvidence.remoteEpoch != evidence.remoteEpoch ||
			permitEvidence.remoteCursor != evidence.remoteCursor || permitEvidence.candidateDigest != evidence.candidateDigest ||
			permitEvidence.baselineGeneration != evidence.baselineGeneration || permitEvidence.baselineDigest != evidence.baselineDigest ||
			permitEvidence.storeID != evidence.storeID || permitEvidence.binding != evidence.binding ||
			permitEvidence.confirmedGeneration != evidence.confirmedGeneration ||
			permitEvidence.peerSetEpoch != evidence.peerSetEpoch ||
			permitEvidence.peerSetEpoch != peerSetEpoch ||
			record == nil || record.Status.State != "applying" || record.Status.Direction != string(MassChangeInbound) ||
			(record.Source != "peer" && record.Source != "interrupted_apply") || record.Decision != "approve" ||
			record.Status.PeerID != evidence.peerID || record.RequestID != permit.requestID ||
			record.RemoteEpoch != evidence.remoteEpoch || record.RemoteCursor != evidence.remoteCursor ||
			record.CandidateDigest != evidence.candidateDigest || record.SelectedDigest != permitEvidence.selectedDigest ||
			record.StoreID != evidence.storeID || record.Binding != evidence.binding ||
			record.ConfirmedGeneration != evidence.confirmedGeneration ||
			record.BaselineGeneration != evidence.baselineGeneration || record.BaselineDigest != evidence.baselineDigest ||
			f.durableGeneration < evidence.baselineGeneration {
			return massChangeError(MassChangeCodeStale)
		}
	}
	for _, fi := range records {
		if !evidence.Allows(peerID, decisionPeer, remoteEpoch, remoteCursor, fi) {
			return massChangeError(MassChangeCodeStale)
		}
		preimage, ok := evidence.preimages[fi.Name]
		if !ok || ignoredWith(f.ignore, fi.Name) || f.retiredCoversLocked(fi) {
			return massChangeError(MassChangeCodeStale)
		}
		local, present := f.files[fi.Name]
		if preimage.present != present {
			return massChangeError(MassChangeCodeStale)
		}
		if present && (!sameMassRecord(preimage.record, *local) ||
			preimage.record.Disk != local.Disk || preimage.record.StoreDeletedAt != local.StoreDeletedAt) {
			return massChangeError(MassChangeCodeStale)
		}
		if f.decide(local, &fi, decisionPeer) != preimage.decision {
			return massChangeError(MassChangeCodeStale)
		}
		if preimage.decision == skip &&
			!(local != nil && fi.Deleted && !local.Deleted && fi.Version.Compare(local.Version) == Concurrent) {
			return massChangeError(MassChangeCodeStale)
		}
	}
	return nil
}

// ValidateInboundSnapshotMembership rechecks the full-ID membership fence at
// the last peer boundary, after durable apply and immediately before ACK.
func (f *Folder) ValidateInboundSnapshotMembership(evidence *InboundSnapshotEvidence) error {
	if f == nil || evidence == nil ||
		(evidence.admissionState != MassChangeAllowed && evidence.admissionState != MassChangePermitGranted) ||
		!validMassPeerID(evidence.peerID) || evidence.decisionPeer != identity.ShortID(evidence.peerID) {
		return massChangeError(MassChangeCodeStale)
	}
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	if _, err := f.ensureMassReadyLocked(); err != nil {
		return err
	}
	if err := f.guardRootWithSaveLock(true); err != nil {
		return err
	}
	peerSetEpoch, member := f.peerMembershipLocked(evidence.peerID)
	if !member || peerSetEpoch != evidence.peerSetEpoch {
		return massChangeError(MassChangeCodeStale)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.massEnabled || f.massFault || f.blocked != nil || f.store == nil ||
		f.store.state.StoreID != evidence.storeID || f.store.state.Generation != f.durableGeneration ||
		f.binding != evidence.binding || f.confirmedGeneration != evidence.confirmedGeneration ||
		f.massPermit != nil || f.massRecord != nil || f.massDoc == nil ||
		f.massDoc.Active != nil && (f.massDoc.MembershipEpoch == nil ||
			*f.massDoc.MembershipEpoch != peerSetEpoch) || f.massDoc.RemovalIntent == evidence.peerID {
		return massChangeError(MassChangeCodeStale)
	}
	return nil
}

// ErrInboundSnapshotInvalidated stops a batch before any returned body can be
// staged or committed after exact evidence is known to be stale.
var ErrInboundSnapshotInvalidated = errors.New("inbound snapshot evidence invalidated")

type inboundLocalPreimage struct {
	present  bool
	decision action
	record   FileInfo
}

type inboundSnapshotState struct {
	assessment         MassChangeAssessment
	prepared           preparedMassAssessment
	candidateDigest    [32]byte
	selected           []FileInfo
	preimages          map[string]inboundLocalPreimage
	storeID            [16]byte
	binding            rootBinding
	confirmed          uint64
	peerSetEpoch       uint64
	baselineGeneration uint64
	baselineDigest     [32]byte
	activePermitNonce  [16]byte
	activeRequestID    string
}

// AssessInboundSnapshot produces evidence only from an explicitly complete
// reset response for an unnamed full-index request. The caller must pass the
// full certificate-derived ID and the same short peer key supplied to apply.
// Reset and completeness must both be explicit, and named responses are never
// accepted as evidence. records and their Version maps remain caller-owned and
// must not be mutated concurrently with this call.
func (f *Folder) AssessInboundSnapshot(
	peerID, peerName, decisionPeer, remoteEpoch string,
	remoteCursor uint64, reset, complete, named bool, records []FileInfo,
) (MassChangeAdmission, *InboundSnapshotEvidence, error) {
	if f == nil || !reset || !complete || named || !validMassPeerID(peerID) ||
		!validMassText(peerName, 255, true) || !validMassEpoch(remoteEpoch) ||
		decisionPeer != identity.ShortID(peerID) {
		return MassChangeAdmission{}, nil, massChangeError(MassChangeCodeInvalid)
	}
	if err := validateInboundSnapshot(records); err != nil {
		return MassChangeAdmission{}, nil, err
	}
	remoteRecordDigest, err := massDigest(records)
	if err != nil {
		return MassChangeAdmission{}, nil, massChangeError(MassChangeCodeInvalid)
	}
	candidateDigest := massCandidateDigestFromDigest(MassChangeInbound, peerID, remoteEpoch, remoteCursor, remoteRecordDigest)

	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()

	state, err := f.inboundSnapshotLocked(peerID, peerName, decisionPeer, remoteEpoch, remoteCursor, records, candidateDigest)
	if err != nil {
		return MassChangeAdmission{}, nil, err
	}
	f.mu.Lock()
	current := f.massRecord
	historyWaitChanged := current != nil && current.Status.State == "waiting_for_history" &&
		current.Status.Direction == string(MassChangeInbound) && current.Status.PeerID == peerID &&
		state.prepared.selectedCount > 0 && !sameMassEvidence(current, state.prepared.evidence)
	f.mu.Unlock()
	var admission MassChangeAdmission
	if historyWaitChanged {
		admission, err = f.createMassProposalLocked(state.prepared.evidence, "interrupted_apply", current)
	} else {
		admission, err = f.assessMassChangeLocked(state.prepared)
	}
	if err != nil {
		return admission, nil, err
	}
	evidence := inboundEvidenceFor(state, admission)
	return admission, evidence, nil
}

// CompleteInboundSnapshot recomputes remaining selected work from the same
// complete remote evidence and the current durable local state. It clears an
// approved gate only when no selected operation remains. Partial, named, or
// non-reset responses never clear pending/interrupted state. records and their
// Version maps remain caller-owned and must not be mutated concurrently.
func (f *Folder) CompleteInboundSnapshot(evidence *InboundSnapshotEvidence, reset, complete, named bool, records []FileInfo) (bool, error) {
	if f == nil || evidence == nil {
		return false, massChangeError(MassChangeCodeInvalid)
	}
	if !reset || !complete || named {
		return false, massChangeError(MassChangeCodeInvalid)
	}
	if evidence.admissionState != MassChangeAllowed && evidence.admissionState != MassChangePermitGranted {
		return false, massChangeError(MassChangeCodePending)
	}
	if evidence.admissionState == MassChangePermitGranted && evidence.permit == nil {
		return false, massChangeError(MassChangeCodeStale)
	}
	if err := validateInboundSnapshot(records); err != nil {
		return false, err
	}
	remoteRecordDigest, err := massDigest(records)
	if err != nil {
		return false, massChangeError(MassChangeCodeInvalid)
	}
	candidateDigest := massCandidateDigestFromDigest(MassChangeInbound, evidence.peerID, evidence.remoteEpoch, evidence.remoteCursor, remoteRecordDigest)

	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	state, snapshotErr := f.inboundSnapshotLocked(
		evidence.peerID, evidence.peerName, evidence.decisionPeer,
		evidence.remoteEpoch, evidence.remoteCursor, records, candidateDigest,
	)
	if snapshotErr != nil {
		return false, snapshotErr
	}
	if state.peerSetEpoch != evidence.peerSetEpoch ||
		evidence.permit != nil && evidence.permit.evidence.peerSetEpoch != evidence.peerSetEpoch {
		return false, massChangeError(MassChangeCodeStale)
	}
	if evidence.permit != nil &&
		(state.activePermitNonce != evidence.permit.nonce || state.activeRequestID != evidence.permit.requestID) {
		return false, massChangeError(MassChangeCodeStale)
	}

	// The candidate is pinned to every full-snapshot record. Passing a changed
	// candidate to CompleteMassChange lets the gate invalidate the active permit
	// durably; an ordinary admission simply has to be assessed again.
	if err := f.guardRootWithSaveLock(true); err != nil {
		return false, err
	}
	invalidatePermit := func() error {
		prepared, err := prepareMassAssessment(state.assessment)
		if err != nil {
			return err
		}
		return f.completeMassChangeLocked(evidence.permit, prepared, state.assessment)
	}
	if state.candidateDigest != evidence.candidateDigest {
		if evidence.permit != nil {
			return false, invalidatePermit()
		}
		return false, massChangeError(MassChangeCodeStale)
	}
	if state.storeID != evidence.storeID || state.binding != evidence.binding || state.confirmed != evidence.confirmedGeneration {
		if evidence.permit != nil {
			return false, invalidatePermit()
		}
		return false, massChangeError(MassChangeCodeStale)
	}
	for _, selected := range state.selected {
		if !evidence.Allows(evidence.peerID, evidence.decisionPeer, evidence.remoteEpoch, evidence.remoteCursor, selected) {
			if evidence.permit != nil {
				return false, invalidatePermit()
			}
			return false, massChangeError(MassChangeCodeStale)
		}
	}
	if len(state.selected) != 0 {
		return false, nil
	}
	if evidence.permit == nil {
		f.mu.Lock()
		blocked := f.massPermit != nil || f.massRecord != nil
		f.mu.Unlock()
		if blocked {
			return false, massChangeError(MassChangeCodeStale)
		}
		return true, nil
	}
	prepared, err := prepareMassAssessment(state.assessment)
	if err != nil {
		return false, err
	}
	if err := f.completeMassChangeLocked(evidence.permit, prepared, state.assessment); err != nil {
		return false, err
	}
	return true, nil
}

func validateInboundSnapshot(records []FileInfo) error {
	if len(records) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(records))
	for _, fi := range records {
		if len(fi.Name) > 4096 || len(fi.Version) > 64 || !validName(fi.Name) || fi.Size < 0 {
			return massChangeError(MassChangeCodeInvalid)
		}
		if _, ok := seen[fi.Name]; ok {
			return massChangeError(MassChangeCodeInvalid)
		}
		seen[fi.Name] = struct{}{}
		if !fi.Deleted && !validSHA256(fi.Hash) {
			return massChangeError(MassChangeCodeInvalid)
		}
		if fi.Deleted && len(fi.Version) == 0 {
			return massChangeError(MassChangeCodeInvalid)
		}
		for peer, counter := range fi.Version {
			if peer == "" || counter == 0 || (fi.Deleted && len(peer) > 256) {
				return massChangeError(MassChangeCodeInvalid)
			}
		}
	}
	return nil
}

func addInboundExample(examples []string, name string) []string {
	index := sort.SearchStrings(examples, name)
	if index == len(examples) && len(examples) == 10 {
		return examples
	}
	if index < len(examples) && examples[index] == name {
		return examples
	}
	examples = append(examples, "")
	copy(examples[index+1:], examples[index:])
	examples[index] = name
	if len(examples) > 10 {
		examples = examples[:10]
	}
	return examples
}

// inboundSnapshotLocked requires scanMu → saveMu and takes mu only while
// capturing published state. It performs no filesystem/network I/O; the only
// later I/O is the existing serialized durable assessment/completion path.
func (f *Folder) inboundSnapshotLocked(
	peerID, peerName, decisionPeer, remoteEpoch string,
	remoteCursor uint64, remote []FileInfo, candidateDigest [32]byte,
) (inboundSnapshotState, error) {
	state := inboundSnapshotState{}
	peerSetEpoch, member := f.peerMembershipLocked(peerID)
	if !member {
		return state, massChangeError(MassChangeCodeStale)
	}
	f.mu.Lock()
	if !f.massEnabled || f.massFault || f.massDoc != nil && f.massDoc.RemovalIntent == peerID {
		f.mu.Unlock()
		return state, massChangeError(MassChangeCodeStale)
	}
	if f.store == nil || f.store.state.Generation != f.durableGeneration {
		f.mu.Unlock()
		return state, massChangeError(MassChangeCodePersistence)
	}
	state.storeID = f.store.state.StoreID
	state.binding = f.binding
	state.confirmed = f.confirmedGeneration
	state.baselineGeneration = f.durableGeneration
	state.peerSetEpoch = peerSetEpoch
	if f.massPermit != nil {
		state.activePermitNonce = f.massPermit.nonce
		state.activeRequestID = f.massPermit.requestID
	}
	ignore := append([]string(nil), f.ignore...)
	baseline := make([]FileInfo, 0, len(f.files))
	counts := massCounts{}
	for _, local := range f.files {
		if ignoredWith(ignore, local.Name) {
			continue
		}
		visible := *local
		visible.Disk = ""
		visible.StoreDeletedAt = 0
		baseline = append(baseline, visible)
		if !visible.Deleted {
			counts.BaselineFiles++
		}
	}
	selected := make([]FileInfo, 0)
	preimages := make(map[string]inboundLocalPreimage)
	for i := range remote {
		r := remote[i]
		if ignoredWith(ignore, r.Name) || f.retiredCoversLocked(r) {
			continue
		}
		local := f.files[r.Name]
		act := f.decide(local, &r, decisionPeer)
		concurrentDeleteMerge := act == skip && local != nil && r.Deleted && !local.Deleted && r.Version.Compare(local.Version) == Concurrent
		if act == skip && !concurrentDeleteMerge {
			continue
		}
		preimage := inboundLocalPreimage{decision: act}
		if local != nil {
			preimage.present = true
			preimage.record = *local
			preimage.record.Version = local.Version.Copy()
		}
		preimages[r.Name] = preimage
		r.Disk = ""
		r.StoreDeletedAt = 0
		selected = append(selected, r)
		if local == nil || local.Deleted {
			continue
		}
		if r.Deleted {
			if act != skip { // concurrent delete losing to a live local file is vector reconciliation only
				counts.DeleteCount++
				counts.DeleteExamples = addInboundExample(counts.DeleteExamples, r.Name)
			}
		} else if r.Hash != local.Hash && (act == take || act == takeWithConflict) {
			counts.ReplaceCount++
			counts.ReplaceExamples = addInboundExample(counts.ReplaceExamples, r.Name)
		}
	}
	f.mu.Unlock()

	baselineDigest, err := massDigest(baseline)
	if err != nil {
		return state, massChangeError(MassChangeCodePersistence)
	}
	selectedDigest, err := massDigest(selected)
	if err != nil {
		return state, massChangeError(MassChangeCodeInvalid)
	}
	counts.DeleteExamples = nonNilStrings(counts.DeleteExamples)
	counts.ReplaceExamples = nonNilStrings(counts.ReplaceExamples)
	membershipContext := inboundMembershipContextDigest(state.peerSetEpoch)
	state.candidateDigest = combineScanCandidateDigest(candidateDigest, membershipContext)
	state.selected = selected
	state.preimages = preimages
	state.baselineDigest = baselineDigest
	state.assessment = MassChangeAssessment{
		Direction:              MassChangeInbound,
		Source:                 MassChangeSourcePeer,
		BaselineGeneration:     state.baselineGeneration,
		Baseline:               baseline,
		Candidate:              remote,
		Selected:               selected,
		PeerID:                 peerID,
		PeerName:               peerName,
		RemoteEpoch:            remoteEpoch,
		RemoteCursor:           remoteCursor,
		CandidateContextDigest: membershipContext,
	}
	state.prepared = preparedMassAssessment{
		evidence: massEvidence{
			direction:           MassChangeInbound,
			source:              MassChangeSourcePeer,
			peerID:              peerID,
			peerName:            peerName,
			remoteEpoch:         remoteEpoch,
			remoteCursor:        remoteCursor,
			peerSetEpoch:        state.peerSetEpoch,
			storeID:             state.storeID,
			binding:             state.binding,
			confirmedGeneration: state.confirmed,
			baselineGeneration:  state.baselineGeneration,
			baselineDigest:      baselineDigest,
			candidateDigest:     state.candidateDigest,
			selectedDigest:      selectedDigest,
			counts:              counts,
		},
		selectedCount:           len(selected),
		completeInboundSnapshot: true,
	}
	return state, nil
}

func inboundMembershipContextDigest(epoch uint64) [32]byte {
	const domain = "sharedir/inbound-membership/v1\x00"
	var encoded [len(domain) + 8]byte
	copy(encoded[:], domain)
	binary.BigEndian.PutUint64(encoded[len(domain):], epoch)
	return sha256.Sum256(encoded[:])
}

func inboundPreIntentError(f *Folder, err error) error {
	if err == nil || f == nil {
		return err
	}
	var rootErr *RootError
	if !errors.As(err, &rootErr) {
		return err
	}
	f.mu.Lock()
	enabled := f.massEnabled
	f.mu.Unlock()
	if !enabled {
		return err
	}
	return errors.Join(massChangeError(MassChangeCodeStale), err)
}

// validateInboundApply rejects protected mutations before staging or fetch.
// Each operation is checked against its own immutable evidence context.
func (f *Folder) validateInboundApply(ctx context.Context, peer string, steps []step) error {
	if len(steps) == 0 || !f.MassProtectionEnabled() {
		return nil
	}
	evidence := inboundSnapshotFromContext(ctx)
	if evidence == nil {
		return massChangeError(MassChangeCodeStale)
	}
	records := make([]FileInfo, len(steps))
	seen := make(map[string]struct{}, len(steps))
	for i, st := range steps {
		if _, exists := seen[st.r.Name]; exists {
			return massChangeError(MassChangeCodeStale)
		}
		seen[st.r.Name] = struct{}{}
		records[i] = st.r
	}
	return f.ValidateInboundSnapshotEvidenceBatch(
		evidence, evidence.peerID, peer, evidence.remoteEpoch, evidence.remoteCursor, records,
	)
}

// validateInboundGroupLocked requires scanMu and saveMu. It binds the original
// admitted record to this request's context, exact Before image, and planned
// effect immediately before G2.
func (f *Folder) validateInboundGroupLocked(g groupIntent, requests []*groupRequest) error {
	f.mu.Lock()
	enabled := f.massEnabled
	f.mu.Unlock()
	if !enabled {
		return nil
	}
	entries := make(map[string]*groupIntentEntry, len(g.Entries))
	for i := range g.Entries {
		entry := &g.Entries[i]
		name := ""
		if entry.After != nil {
			name = entry.After.Name
		} else if entry.Before != nil {
			name = entry.Before.Name
		}
		if name == "" || entries[name] != nil {
			return massChangeError(MassChangeCodeStale)
		}
		entries[name] = entry
	}
	if len(entries) != len(requests) {
		return massChangeError(MassChangeCodeStale)
	}
	for _, req := range requests {
		if req == nil || req.apply == nil {
			return massChangeError(MassChangeCodeStale)
		}
		op := req.apply
		evidence := inboundSnapshotFromContext(req.Context)
		if evidence == nil || op.original.Name == "" || op.original.Name != op.step.r.Name {
			return massChangeError(MassChangeCodeStale)
		}
		original := op.original
		record := [1]FileInfo{original}
		if err := f.validateInboundSnapshotEvidenceLocked(
			evidence, evidence.peerID, op.peer, evidence.remoteEpoch, evidence.remoteCursor, record[:],
		); err != nil {
			return err
		}
		preimage, ok := evidence.preimages[original.Name]
		if !ok || op.step.act != preimage.decision ||
			(preimage.present != (op.step.l != nil)) {
			return massChangeError(MassChangeCodeStale)
		}
		if preimage.present && !sameInboundPreimageRecord(preimage.record, *op.step.l) {
			return massChangeError(MassChangeCodeStale)
		}
		entry := entries[original.Name]
		if entry == nil {
			return massChangeError(MassChangeCodeStale)
		}
		if preimage.present {
			if entry.Before == nil || !sameInboundPreimageRecord(preimage.record, *entry.Before) {
				return massChangeError(MassChangeCodeStale)
			}
		} else if entry.Before != nil {
			return massChangeError(MassChangeCodeStale)
		}
		if err := f.validateInboundDiskPreimage(preimage, original, op.staged); err != nil {
			return err
		}
		var expected FileInfo
		switch op.step.act {
		case take, takeWithConflict:
			expected = original
			if op.step.act == takeWithConflict ||
				(preimage.present && preimage.record.Deleted && !original.Deleted) {
				expected.Version = original.Version.Merge(preimage.record.Version)
			}
			if !original.Deleted {
				timestamp := unix.NsecToTimeval(original.ModTime)
				expected.ModTime = time.Unix(timestamp.Sec, int64(timestamp.Usec)*int64(time.Microsecond)).UnixNano()
			}
			if !sameMassRecord(op.step.r, expected) {
				return massChangeError(MassChangeCodeStale)
			}
			expected = op.step.r
		case mergeOnly, skip:
			if !sameMassRecord(op.step.r, original) || !preimage.present {
				return massChangeError(MassChangeCodeStale)
			}
			expected = preimage.record
			expected.Version = preimage.record.Version.Merge(original.Version)
		default:
			return massChangeError(MassChangeCodeStale)
		}
		if entry.After == nil || !sameMassRecord(*entry.After, expected) {
			return massChangeError(MassChangeCodeStale)
		}
		if op.step.act == takeWithConflict {
			if entry.Conflict == "" || !validName(entry.Conflict) || path.Dir(entry.Conflict) != path.Dir(original.Name) {
				return massChangeError(MassChangeCodeStale)
			}
		} else if entry.Conflict != "" {
			return massChangeError(MassChangeCodeStale)
		}
	}
	return nil
}

func sameInboundPreimageRecord(expected, actual FileInfo) bool {
	return sameMassRecord(expected, actual) && expected.Disk == actual.Disk &&
		expected.StoreDeletedAt == actual.StoreDeletedAt
}

func (f *Folder) validateInboundDiskPreimage(preimage inboundLocalPreimage, original FileInfo, staged *stagedApply) error {
	disk := original.Name
	if preimage.present {
		disk = preimage.record.diskPath()
	}
	if !validDisk(original.Name, disk) {
		return massChangeError(MassChangeCodeStale)
	}
	if !preimage.present || preimage.record.Deleted {
		file, err := f.root.openRead(disk)
		if err == nil {
			_ = file.Close()
			return massChangeError(MassChangeCodeStale)
		}
		if !os.IsNotExist(err) {
			return massChangeError(MassChangeCodeStale)
		}
		return nil
	}
	if staged == nil || staged.local == nil || staged.info == nil ||
		staged.disk != disk || staged.hash != preimage.record.Hash {
		return massChangeError(MassChangeCodeStale)
	}
	file, err := f.root.openRead(disk)
	if err != nil {
		return massChangeError(MassChangeCodeStale)
	}
	hash, info, _, hashErr := stableHash(file)
	closeErr := file.Close()
	if hashErr != nil || closeErr != nil || !os.SameFile(staged.info, info) ||
		hash != preimage.record.Hash || info.Size() != preimage.record.Size ||
		info.ModTime().UnixNano() != preimage.record.ModTime ||
		(info.Mode().Perm()&0100 != 0) != preimage.record.Exec {
		return massChangeError(MassChangeCodeStale)
	}
	return nil
}

func inboundEvidenceFor(state inboundSnapshotState, admission MassChangeAdmission) *InboundSnapshotEvidence {
	evidence := &InboundSnapshotEvidence{
		peerID:              state.prepared.evidence.peerID,
		peerName:            state.prepared.evidence.peerName,
		decisionPeer:        identity.ShortID(state.prepared.evidence.peerID),
		remoteEpoch:         state.prepared.evidence.remoteEpoch,
		remoteCursor:        state.prepared.evidence.remoteCursor,
		candidateDigest:     state.candidateDigest,
		peerSetEpoch:        state.peerSetEpoch,
		storeID:             state.storeID,
		binding:             state.binding,
		confirmedGeneration: state.confirmed,
		baselineGeneration:  state.baselineGeneration,
		baselineDigest:      state.baselineDigest,
		admissionState:      admission.State,
		permit:              admission.Permit,
	}
	if admission.State != MassChangeAllowed && admission.State != MassChangePermitGranted {
		return evidence
	}
	evidence.selected = make(map[string]FileInfo, len(state.selected))
	for _, fi := range state.selected {
		fi.Disk = ""
		fi.StoreDeletedAt = 0
		fi.Version = fi.Version.Copy()
		evidence.selected[fi.Name] = fi
	}
	// The assessment already detached local vectors under the folder lock.
	evidence.preimages = state.preimages
	return evidence
}
