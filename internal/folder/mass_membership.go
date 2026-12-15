package folder

import (
	"errors"
	"fmt"
	"reflect"
	"sort"
	"time"
)

func canonicalPeerIDs(ids []string) ([]string, error) {
	canonical := append([]string(nil), ids...)
	sort.Strings(canonical)
	for i, id := range canonical {
		if id == "" || i > 0 && canonical[i-1] == id {
			return nil, ErrPeerState
		}
	}
	return canonical, nil
}

func peerIDsEqual(ids []string, members []storeMember) bool {
	if len(ids) != len(members) {
		return false
	}
	for i := range ids {
		if ids[i] != members[i].ID {
			return false
		}
	}
	return true
}

func containsMassFence(fences []string, peerID string) bool {
	i := sort.SearchStrings(fences, peerID)
	return i < len(fences) && fences[i] == peerID
}

func removeMassFence(fences []string, peerID string) []string {
	i := sort.SearchStrings(fences, peerID)
	if i == len(fences) || fences[i] != peerID {
		return append([]string{}, fences...)
	}
	next := make([]string, 0, len(fences)-1)
	next = append(next, fences[:i]...)
	next = append(next, fences[i+1:]...)
	return next
}

func addMassFence(fences []string, peerID string) ([]string, error) {
	i := sort.SearchStrings(fences, peerID)
	if i < len(fences) && fences[i] == peerID {
		return append([]string{}, fences...), nil
	}
	if len(fences) >= massDocumentMaxFences {
		return nil, fmt.Errorf("%w: dormant peer fence count exceeds %d", ErrMassDocumentCapacity, massDocumentMaxFences)
	}
	next := make([]string, len(fences)+1)
	copy(next, fences[:i])
	next[i] = peerID
	copy(next[i+1:], fences[i:])
	return next, nil
}

func normalizeMassRecordForMembership(record *massRecord, epochChanged bool) *massRecord {
	next := cloneMassRecord(record)
	if next == nil {
		return nil
	}
	interrupted := next.Source == "interrupted_apply" || next.Status.State == "applying" ||
		next.Status.State == "interrupted_apply" || next.Status.State == "waiting_for_history"
	if interrupted {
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
		return next
	}
	if epochChanged {
		if next.Status.State == "declined" {
			next.Status.Token = ""
			next.Decision = "decline"
			return next
		}
		next.Status.State = "stale"
		next.Status.Token = ""
		next.Status.ReasonCode = MassChangeCodeStale
		next.Status.Reason = "The saved candidate belongs to an earlier membership epoch. Review a fresh assessment."
		next.RequestID, next.Decision, next.Result = "", "", ""
	}
	return next
}

func (f *Folder) setMassFault() {
	if f == nil {
		return
	}
	f.mu.Lock()
	f.massFault = true
	f.mu.Unlock()
}

// MassProtectionHealthy reports whether enabled protection can authorize work.
// A false result makes the daemon stop all peer runners until reconciliation.
func (f *Folder) MassProtectionHealthy() bool {
	if f == nil {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return !f.massEnabled || !f.massFault && !f.massMembershipFault
}

func (f *Folder) massMembershipDocumentLocked() (*massDocument, error) {
	f.mu.Lock()
	enabled, cached, fault := f.massEnabled, cloneMassDocument(f.massDoc), f.massFault
	f.mu.Unlock()
	if !enabled {
		return nil, nil
	}
	doc, legacy, err := f.readMassDocument()
	if err != nil {
		f.setMassFault()
		return nil, errors.Join(massChangeError(MassChangeCodePersistence), err)
	}
	if legacy {
		f.setMassFault()
		return nil, errors.Join(massChangeError(MassChangeCodePersistence), errors.New("legacy mass-change document requires protected startup migration"))
	}
	if doc == nil {
		doc = emptyMassDocument()
	}
	if cached == nil || !reflect.DeepEqual(cached, doc) {
		f.setMassFault()
		return nil, errors.Join(massChangeError(MassChangeCodePersistence), errors.New("complete mass-change document differs from in-memory snapshot"))
	}
	if fault {
		if err := f.syncMassRecordDir(); err != nil {
			f.setMassFault()
			return nil, errors.Join(massChangeError(MassChangeCodePersistence), err)
		}
		f.mu.Lock()
		f.massFault = false
		f.mu.Unlock()
	}
	return doc, nil
}

// persistMassDocumentLocked publishes one complete document transition. The
// caller holds scanMu and saveMu, and prior must equal the cached snapshot.
func (f *Folder) persistMassDocumentLocked(prior, next *massDocument, rollbackUncertain bool) error {
	if prior == nil {
		prior = emptyMassDocument()
	}
	if next == nil {
		next = emptyMassDocument()
	}
	f.mu.Lock()
	cached := cloneMassDocument(f.massDoc)
	oldRecord := cloneMassRecord(f.massRecord)
	f.massFault = true
	f.outboundDeadline = time.Time{}
	f.mu.Unlock()
	if cached == nil || !reflect.DeepEqual(cached, prior) {
		f.notifyMassScheduler()
		return errors.Join(massChangeError(MassChangeCodePersistence), errors.New("mass-change document changed before durable transition"))
	}
	if err := f.writeMassDocumentChecked(next); err != nil {
		if rollbackUncertain && isMassDocumentUncertainWrite(err) {
			_ = f.writeMassDocumentChecked(prior)
		}
		f.mu.Lock()
		f.massDoc = cached
		f.massRecord = oldRecord
		f.massFault = true
		f.mu.Unlock()
		f.notifyMassScheduler()
		return errors.Join(massChangeError(MassChangeCodePersistence), err)
	}

	wakeOutbound := (next.Active == nil && oldRecord != nil &&
		oldRecord.Status.Direction == string(MassChangeInbound)) ||
		(oldRecord != nil && next.Active != nil &&
			oldRecord.Status.Direction == string(MassChangeOutbound) &&
			(next.Active.Status.State == "stale" || next.Active.RequestID != oldRecord.RequestID))
	f.mu.Lock()
	if oldRecord != nil && oldRecord.RequestID != "" &&
		(next.Active == nil || next.Active.RequestID != oldRecord.RequestID) {
		if previous, ok := f.massResults[oldRecord.RequestID]; ok && previous.State == "pending" {
			f.setMassRequestResultLocked(oldRecord.RequestID, "stale", MassChangeCodeStale)
		}
	}
	if f.massPermit != nil && (next.Active == nil || next.Active.Status.State != "applying" ||
		next.Active.RequestID != f.massPermit.requestID || next.MembershipEpoch == nil ||
		f.massPermit.evidence.peerSetEpoch != *next.MembershipEpoch) {
		f.massPermit = nil
	}
	f.massDoc = cloneMassDocument(next)
	f.massRecord = cloneMassRecord(next.Active)
	f.massFault = false
	if wakeOutbound && f.scanWindow != nil {
		f.outboundDeadline = time.Now()
	}
	f.mu.Unlock()
	f.notifyMassScheduler()
	return nil
}

func (f *Folder) publishRemovalBarrierLocked(doc *massDocument, peerID string) (*massDocument, error) {
	if doc.RemovalIntent == peerID {
		return doc, nil
	}
	if doc.RemovalIntent != "" {
		return nil, massChangeError(MassChangeCodeBusy)
	}
	next := cloneMassDocument(doc)
	next.RemovalIntent = peerID
	if err := f.persistMassDocumentLocked(doc, next, false); err != nil {
		return nil, err
	}
	return next, nil
}

// BeginPeerRemoval durably blocks one authenticated ID before config.Save.
// It does not clear a decision or create a dormant fence.
func (f *Folder) BeginPeerRemoval(peerID string) error {
	if f == nil || !validMassPeerID(peerID) {
		return massChangeError(MassChangeCodeInvalid)
	}
	if !f.MassProtectionEnabled() {
		return nil
	}
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	published := false
	defer func() {
		if !published {
			f.mu.Lock()
			f.massMembershipFault = true
			f.mu.Unlock()
		}
	}()
	if err := f.resolvePendingIntentLocked(); err != nil {
		f.setMassFault()
		return errors.Join(massChangeError(MassChangeCodePersistence), err)
	}
	doc, err := f.massMembershipDocumentLocked()
	if err != nil {
		return err
	}
	_, err = f.publishRemovalBarrierLocked(doc, peerID)
	if err == nil {
		published = true
	}
	return err
}

// CancelPeerRemoval restores the uncommitted state after config.Save fails.
func (f *Folder) CancelPeerRemoval(peerID string) error {
	if f == nil || !validMassPeerID(peerID) {
		return massChangeError(MassChangeCodeInvalid)
	}
	if !f.MassProtectionEnabled() {
		return nil
	}
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	doc, err := f.massMembershipDocumentLocked()
	if err != nil {
		return err
	}
	if doc.RemovalIntent == "" {
		return nil
	}
	if doc.RemovalIntent != peerID {
		return massChangeError(MassChangeCodeBusy)
	}
	next := cloneMassDocument(doc)
	next.RemovalIntent = ""
	return f.persistMassDocumentLocked(doc, next, false)
}

// PreparePeerMembershipReconciliation installs an exact-removal barrier before
// an injected membership writer can publish the target set.
func (f *Folder) PreparePeerMembershipReconciliation(ids []string) error {
	ids, err := canonicalPeerIDs(ids)
	if err != nil || f == nil {
		return massChangeError(MassChangeCodeInvalid)
	}
	if !f.MassProtectionEnabled() {
		return nil
	}
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	doc, err := f.massMembershipDocumentLocked()
	if err != nil {
		return err
	}
	if doc.Active == nil || doc.Active.Status.Direction != string(MassChangeInbound) ||
		containsPeerID(ids, doc.Active.Status.PeerID) {
		return nil
	}
	if doc.RemovalIntent != "" && doc.RemovalIntent != doc.Active.Status.PeerID {
		return massChangeError(MassChangeCodeBusy)
	}
	_, err = f.publishRemovalBarrierLocked(doc, doc.Active.Status.PeerID)
	return err
}

func containsPeerID(ids []string, peerID string) bool {
	i := sort.SearchStrings(ids, peerID)
	return i < len(ids) && ids[i] == peerID
}

// PeerRemovalPending reports whether a durable removal retry owns this ID.
func (f *Folder) PeerRemovalPending(peerID string) bool {
	if f == nil {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.massDoc != nil && f.massDoc.RemovalIntent == peerID
}

// ReconcilePeerMembership applies the exact persisted config membership. It is
// distinct from SetPeers, which changes the durable set without removal authority.
func (f *Folder) ReconcilePeerMembership(ids []string) error {
	ids, err := canonicalPeerIDs(ids)
	if err != nil || f == nil {
		return massChangeError(MassChangeCodeInvalid)
	}
	if !f.MassProtectionEnabled() {
		return f.SetPeers(ids)
	}
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	if f.store == nil {
		return ErrPeerState
	}
	reconciled, deferred := false, false
	defer func() {
		if deferred {
			// The root latch already fences scans and applies. Latching a
			// membership fault here would outlive recovery and reject the very
			// confirmation that must run before membership can be applied.
			return
		}
		f.mu.Lock()
		f.massMembershipFault = !reconciled
		f.mu.Unlock()
	}()
	if err := f.resolvePendingIntentLocked(); err != nil {
		if rootErr, ok := err.(*RootError); ok {
			if blocked := f.Blocked(); blocked != nil && blocked.Token == rootErr.Token {
				deferred = true
				return rootErr
			}
		}
		f.setMassFault()
		return errors.Join(massChangeError(MassChangeCodePersistence), err)
	}
	doc, err := f.massMembershipDocumentLocked()
	if err != nil {
		appendErr := f.setPeersLocked(ids)
		return errors.Join(massMembershipRecoveryError(err), appendErr)
	}
	currentEpoch := f.store.state.Control.PeerSetEpoch
	if doc.Active != nil && (doc.MembershipEpoch == nil || *doc.MembershipEpoch != currentEpoch) {
		normalized := cloneMassDocument(doc)
		normalized.Active = normalizeMassRecordForMembership(doc.Active, true)
		epoch := currentEpoch
		normalized.MembershipEpoch = &epoch
		if err := f.persistMassDocumentLocked(doc, normalized, false); err != nil {
			appendErr := f.setPeersLocked(ids)
			return errors.Join(massMembershipRecoveryError(err), appendErr)
		}
		doc = normalized
	}

	// A barrier left by a config-save failure is canceled only when the exact
	// persisted config still includes its owner.
	if doc.RemovalIntent != "" && containsPeerID(ids, doc.RemovalIntent) {
		canceled := cloneMassDocument(doc)
		canceled.RemovalIntent = ""
		if err := f.persistMassDocumentLocked(doc, canceled, false); err != nil {
			appendErr := f.setPeersLocked(ids)
			return errors.Join(massMembershipRecoveryError(err), appendErr)
		}
		doc = canceled
	}

	currentIDs := make([]string, len(f.store.state.Control.Members))
	for i, member := range f.store.state.Control.Members {
		currentIDs[i] = member.ID
	}
	removals := make([]string, 0)
	for _, id := range currentIDs {
		if !containsPeerID(ids, id) {
			removals = append(removals, id)
		}
	}
	if doc.Active != nil && doc.Active.Status.Direction == string(MassChangeInbound) &&
		!containsPeerID(ids, doc.Active.Status.PeerID) && !containsPeerID(removals, doc.Active.Status.PeerID) {
		removals = append(removals, doc.Active.Status.PeerID)
	}
	if doc.RemovalIntent != "" && !containsPeerID(ids, doc.RemovalIntent) &&
		!containsPeerID(removals, doc.RemovalIntent) {
		removals = append(removals, doc.RemovalIntent)
	}
	sort.Strings(removals)
	if doc.RemovalIntent != "" && !containsPeerID(ids, doc.RemovalIntent) {
		for i, id := range removals {
			if id == doc.RemovalIntent {
				copy(removals[1:i+1], removals[0:i])
				removals[0] = id
				break
			}
		}
	}

	for _, removalID := range removals {
		currentIDs = currentIDs[:0]
		for _, member := range f.store.state.Control.Members {
			currentIDs = append(currentIDs, member.ID)
		}
		changesMembership := containsPeerID(currentIDs, removalID)
		staged := cloneMassDocument(doc)
		staged.RemovalIntent = removalID
		if staged.Active != nil && staged.Active.Status.Direction == string(MassChangeInbound) &&
			staged.Active.Status.PeerID == removalID {
			interrupted := staged.Active.Source == "interrupted_apply" ||
				staged.Active.Status.State == "applying" || staged.Active.Status.State == "interrupted_apply" ||
				staged.Active.Status.State == "waiting_for_history"
			if interrupted {
				fences, addErr := addMassFence(staged.Fences, removalID)
				if addErr != nil {
					barrier := cloneMassDocument(doc)
					barrier.RemovalIntent = removalID
					if !reflect.DeepEqual(doc, barrier) {
						if barrierErr := f.persistMassDocumentLocked(doc, barrier, false); barrierErr != nil {
							addErr = errors.Join(addErr, barrierErr)
						}
					}
					f.setMassFault()
					appendErr := f.setPeersLocked(ids)
					return errors.Join(massMembershipRecoveryError(addErr), appendErr)
				}
				staged.Fences = fences
			}
			staged.Active = nil
			staged.MembershipEpoch = nil
		} else if staged.Active != nil && changesMembership {
			if f.store.state.Control.PeerSetEpoch == ^uint64(0) {
				f.setMassFault()
				appendErr := f.setPeersLocked(ids)
				return errors.Join(massMembershipRecoveryError(ErrPeerState), appendErr)
			}
			nextEpoch := f.store.state.Control.PeerSetEpoch + 1
			staged.Active = normalizeMassRecordForMembership(staged.Active, true)
			staged.MembershipEpoch = &nextEpoch
		}
		if staged.Active == nil {
			staged.MembershipEpoch = nil
		}
		if !reflect.DeepEqual(doc, staged) {
			if err := f.persistMassDocumentLocked(doc, staged, false); err != nil {
				appendErr := f.setPeersLocked(ids)
				return errors.Join(massMembershipRecoveryError(err), appendErr)
			}
			doc = staged
		}

		if changesMembership {
			remaining := removePeerID(currentIDs, removalID)
			f.setMassFault()
			if err := f.setPeersLocked(remaining); err != nil {
				return errors.Join(massMembershipRecoveryError(err), massChangeError(MassChangeCodePersistence), err)
			}
		}
		final := cloneMassDocument(doc)
		if final.Active != nil {
			epoch := f.store.state.Control.PeerSetEpoch
			final.MembershipEpoch = &epoch
		} else {
			final.MembershipEpoch = nil
		}
		if final.RemovalIntent == removalID {
			final.RemovalIntent = ""
		}
		if !reflect.DeepEqual(doc, final) {
			if err := f.persistMassDocumentLocked(doc, final, false); err != nil {
				return errors.Join(massMembershipRecoveryError(err), err)
			}
			doc = final
		}
	}

	currentIDs = currentIDs[:0]
	for _, member := range f.store.state.Control.Members {
		currentIDs = append(currentIDs, member.ID)
	}
	if !peerIDsEqual(ids, f.store.state.Control.Members) {
		if f.store.state.Control.PeerSetEpoch == ^uint64(0) {
			f.setMassFault()
			return errors.Join(massMembershipRecoveryError(ErrPeerState), ErrPeerState)
		}
		staged := cloneMassDocument(doc)
		if staged.Active != nil {
			nextEpoch := f.store.state.Control.PeerSetEpoch + 1
			staged.Active = normalizeMassRecordForMembership(staged.Active, true)
			staged.MembershipEpoch = &nextEpoch
		}
		if !reflect.DeepEqual(doc, staged) {
			if err := f.persistMassDocumentLocked(doc, staged, false); err != nil {
				appendErr := f.setPeersLocked(ids)
				return errors.Join(massMembershipRecoveryError(err), appendErr)
			}
			doc = staged
		}
		f.setMassFault()
		if err := f.setPeersLocked(ids); err != nil {
			return errors.Join(massMembershipRecoveryError(err), massChangeError(MassChangeCodePersistence), err)
		}
		final := cloneMassDocument(doc)
		if final.Active != nil {
			epoch := f.store.state.Control.PeerSetEpoch
			final.MembershipEpoch = &epoch
		}
		if !reflect.DeepEqual(doc, final) {
			if err := f.persistMassDocumentLocked(doc, final, false); err != nil {
				return errors.Join(massMembershipRecoveryError(err), err)
			}
			doc = final
		}
	}
	f.mu.Lock()
	f.massFault = false
	f.massMembershipFault = false
	f.mu.Unlock()
	reconciled = true
	return nil
}

func removePeerID(ids []string, peerID string) []string {
	i := sort.SearchStrings(ids, peerID)
	if i == len(ids) || ids[i] != peerID {
		return append([]string{}, ids...)
	}
	next := make([]string, 0, len(ids)-1)
	next = append(next, ids[:i]...)
	next = append(next, ids[i+1:]...)
	return next
}

func massMembershipRecoveryError(err error) error {
	return fmt.Errorf("exact peer membership reconciliation is fail-closed; preserve mass-change.json and the index, then retry Unpair or restart after resolving the reported storage/capacity error: %w", err)
}
