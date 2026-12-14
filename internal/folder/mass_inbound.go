package folder

import (
	"errors"
	"sort"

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
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.massEnabled || f.massFault || f.blocked != nil || f.store == nil ||
		f.store.state.StoreID != evidence.storeID || f.binding != evidence.binding ||
		f.confirmedGeneration != evidence.confirmedGeneration {
		return massChangeError(MassChangeCodeStale)
	}
	permit := evidence.Permit()
	if permit == nil {
		if f.massPermit != nil || f.massRecord != nil {
			return massChangeError(MassChangeCodeStale)
		}
	} else {
		record := f.massRecord
		if f.massPermit == nil || f.massPermit.nonce != permit.nonce || f.massPermit.requestID != permit.requestID ||
			permit.evidence.peerID != evidence.peerID || permit.evidence.remoteEpoch != evidence.remoteEpoch ||
			permit.evidence.remoteCursor != evidence.remoteCursor || permit.evidence.candidateDigest != evidence.candidateDigest ||
			record == nil || record.Status.State != "applying" || record.Status.Direction != string(MassChangeInbound) ||
			record.Status.PeerID != evidence.peerID || record.RequestID != permit.requestID ||
			record.RemoteEpoch != evidence.remoteEpoch || record.RemoteCursor != evidence.remoteCursor ||
			record.CandidateDigest != evidence.candidateDigest || f.durableGeneration < evidence.baselineGeneration {
			return massChangeError(MassChangeCodeStale)
		}
	}
	for _, fi := range records {
		preimage, ok := evidence.preimages[fi.Name]
		if !ok || !preimage.eligible || ignoredWith(f.ignore, fi.Name) || f.retiredCoversLocked(fi) {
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

// ErrInboundSnapshotInvalidated stops a batch before any returned body can be
// staged or committed after exact evidence is known to be stale.
var ErrInboundSnapshotInvalidated = errors.New("inbound snapshot evidence invalidated")

type inboundLocalPreimage struct {
	present  bool
	eligible bool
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
	admission, err := f.assessMassChangeLocked(state.prepared)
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
	f.saveMu.Lock()
	state, snapshotErr := f.inboundSnapshotLocked(
		evidence.peerID, evidence.peerName, evidence.decisionPeer,
		evidence.remoteEpoch, evidence.remoteCursor, records, candidateDigest,
	)
	f.saveMu.Unlock()
	f.scanMu.Unlock()
	if snapshotErr != nil {
		return false, snapshotErr
	}
	if evidence.permit != nil &&
		(state.activePermitNonce != evidence.permit.nonce || state.activeRequestID != evidence.permit.requestID) {
		return false, massChangeError(MassChangeCodeStale)
	}

	// The candidate is pinned to every full-snapshot record. Passing a changed
	// candidate to CompleteMassChange lets the gate invalidate the active permit
	// durably; an ordinary admission simply has to be assessed again.
	if candidateDigest != evidence.candidateDigest {
		if evidence.permit != nil {
			return false, f.CompleteMassChange(evidence.permit, state.assessment)
		}
		return false, massChangeError(MassChangeCodeStale)
	}
	if state.storeID != evidence.storeID || state.binding != evidence.binding || state.confirmed != evidence.confirmedGeneration {
		if evidence.permit != nil {
			return false, f.CompleteMassChange(evidence.permit, state.assessment)
		}
		return false, massChangeError(MassChangeCodeStale)
	}
	for _, selected := range state.selected {
		if !evidence.Allows(evidence.peerID, evidence.decisionPeer, evidence.remoteEpoch, evidence.remoteCursor, selected) {
			if evidence.permit != nil {
				return false, f.CompleteMassChange(evidence.permit, state.assessment)
			}
			return false, massChangeError(MassChangeCodeStale)
		}
	}
	if len(state.selected) != 0 {
		return false, nil
	}
	if evidence.permit == nil {
		return true, nil
	}
	if err := f.CompleteMassChange(evidence.permit, state.assessment); err != nil {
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
	f.mu.Lock()
	if f.store == nil || f.store.state.Generation != f.durableGeneration {
		f.mu.Unlock()
		return state, massChangeError(MassChangeCodePersistence)
	}
	state.storeID = f.store.state.StoreID
	state.binding = f.binding
	state.confirmed = f.confirmedGeneration
	state.baselineGeneration = f.durableGeneration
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
		preimage := inboundLocalPreimage{eligible: true, decision: act}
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
	state.candidateDigest = candidateDigest
	state.selected = selected
	state.preimages = preimages
	state.baselineDigest = baselineDigest
	state.assessment = MassChangeAssessment{
		Direction:          MassChangeInbound,
		Source:             MassChangeSourcePeer,
		BaselineGeneration: state.baselineGeneration,
		Baseline:           baseline,
		Candidate:          remote,
		Selected:           selected,
		PeerID:             peerID,
		PeerName:           peerName,
		RemoteEpoch:        remoteEpoch,
		RemoteCursor:       remoteCursor,
	}
	state.prepared = preparedMassAssessment{
		evidence: massEvidence{
			direction:           MassChangeInbound,
			source:              MassChangeSourcePeer,
			peerID:              peerID,
			peerName:            peerName,
			remoteEpoch:         remoteEpoch,
			remoteCursor:        remoteCursor,
			storeID:             state.storeID,
			binding:             state.binding,
			confirmedGeneration: state.confirmed,
			baselineGeneration:  state.baselineGeneration,
			baselineDigest:      baselineDigest,
			candidateDigest:     candidateDigest,
			selectedDigest:      selectedDigest,
			counts:              counts,
		},
		selectedCount: len(selected),
	}
	return state, nil
}

func inboundEvidenceFor(state inboundSnapshotState, admission MassChangeAdmission) *InboundSnapshotEvidence {
	evidence := &InboundSnapshotEvidence{
		peerID:              state.prepared.evidence.peerID,
		peerName:            state.prepared.evidence.peerName,
		decisionPeer:        identity.ShortID(state.prepared.evidence.peerID),
		remoteEpoch:         state.prepared.evidence.remoteEpoch,
		remoteCursor:        state.prepared.evidence.remoteCursor,
		candidateDigest:     state.candidateDigest,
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
	evidence.preimages = make(map[string]inboundLocalPreimage, len(state.preimages))
	for name, preimage := range state.preimages {
		preimage.record.Version = preimage.record.Version.Copy()
		evidence.preimages[name] = preimage
	}
	return evidence
}
