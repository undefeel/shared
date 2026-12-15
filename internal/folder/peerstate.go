package folder

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"sort"
)

var ErrPeerState = errors.New("invalid peer acknowledgement state")

func cloneControl(c storeControl) storeControl {
	c.Members = append([]storeMember(nil), c.Members...)
	c.GCFloor = append([]storePair(nil), c.GCFloor...)
	c.ACK = append([]storeAck(nil), c.ACK...)
	for i := range c.ACK {
		c.ACK[i].Version = append([]storePair(nil), c.ACK[i].Version...)
	}
	c.Retired = append([]storeRetired(nil), c.Retired...)
	for i := range c.Retired {
		c.Retired[i].Version = append([]storePair(nil), c.Retired[i].Version...)
	}
	if c.Blocked != nil {
		b := *c.Blocked
		c.Blocked = &b
	}
	return c
}

// appendControlLocked requires scanMu and saveMu. State is published by append
// only after the log flush; callers must never retain mutable aliases.
// A pending group intent is resolved first: a published group is cleaned up,
// an unfinished one must not be overtaken.
func (f *Folder) appendControlLocked(c storeControl, kind string) error {
	s := f.store
	if s == nil {
		return ErrPeerState
	}
	if err := f.resolvePendingIntentLocked(); err != nil {
		return err
	}
	frame := storeFrame{Kind: kind, PreviousGeneration: s.state.Generation, Generation: s.state.Generation + 1, Clock: s.state.Clock, Control: &c}
	if _, err := rand.Read(frame.TxID[:]); err != nil {
		return err
	}
	if err := s.append(frame); err != nil {
		return err
	}
	f.mu.Lock()
	f.generation, f.durableGeneration = frame.Generation, frame.Generation
	f.mu.Unlock()
	return nil
}

func (f *Folder) SetPeers(ids []string) error {
	ids, err := canonicalPeerIDs(ids)
	if err != nil {
		return err
	}
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	if f.store == nil {
		return ErrPeerState
	}
	same := peerIDsEqual(ids, f.store.state.Control.Members)
	if same {
		return nil
	}
	if f.store.state.Control.PeerSetEpoch == ^uint64(0) {
		return ErrPeerState
	}

	f.mu.Lock()
	enabled := f.massEnabled
	cached := cloneMassDocument(f.massDoc)
	f.mu.Unlock()
	var prior, next *massDocument
	if enabled {
		var legacy bool
		prior, legacy, err = f.readMassDocument()
		if err != nil {
			f.setMassFault()
			return errors.Join(ErrPeerState, massChangeError(MassChangeCodePersistence), err)
		}
		if prior == nil {
			prior = emptyMassDocument()
		} else if legacy {
			f.setMassFault()
			return errors.Join(ErrPeerState, massChangeError(MassChangeCodePersistence), errors.New("legacy mass-change document requires protected startup migration"))
		}
		if cached == nil || !reflect.DeepEqual(cached, prior) {
			f.setMassFault()
			return errors.Join(ErrPeerState, massChangeError(MassChangeCodePersistence), errors.New("complete mass-change document differs from in-memory snapshot"))
		}
		next = cloneMassDocument(prior)
		if next.Active != nil {
			next.Active = normalizeMassRecordForMembership(next.Active, true)
			epoch := f.store.state.Control.PeerSetEpoch + 1
			next.MembershipEpoch = &epoch
			if err := f.persistMassDocumentLocked(prior, next, true); err != nil {
				return errors.Join(ErrPeerState, err)
			}
		}
	}
	if err := f.setPeersLocked(ids); err != nil {
		if enabled && next != nil && next.Active != nil {
			f.mu.Lock()
			current := cloneMassDocument(f.massDoc)
			f.mu.Unlock()
			if restoreErr := f.persistMassDocumentLocked(current, prior, true); restoreErr != nil {
				f.setMassFault()
				return errors.Join(err, restoreErr)
			}
		}
		return err
	}
	return nil
}

// setPeersLocked writes a new durable member set. The caller holds scanMu and
// saveMu; exact reconciliation stages its sidecar barrier before this append.
func (f *Folder) setPeersLocked(ids []string) error {
	if f.store == nil {
		return ErrPeerState
	}
	c := cloneControl(f.store.state.Control)
	if peerIDsEqual(ids, c.Members) {
		return nil
	}
	if c.PeerSetEpoch == ^uint64(0) {
		return ErrPeerState
	}
	c.PeerSetEpoch++
	c.Members = make([]storeMember, len(ids))
	for i, id := range ids {
		c.Members[i].ID = id
	}
	c.ACK = nil
	return f.appendControlLocked(c, "Control")
}

// peerMembershipLocked requires saveMu and checks the authenticated full ID.
// The epoch and membership answer are one coherent durable control snapshot.
func (f *Folder) peerMembershipLocked(peerID string) (uint64, bool) {
	if f.store == nil {
		return 0, false
	}
	control := f.store.state.Control
	i := sort.Search(len(control.Members), func(i int) bool { return control.Members[i].ID >= peerID })
	return control.PeerSetEpoch, i < len(control.Members) && control.Members[i].ID == peerID
}

func (f *Folder) PeerACKState() (string, uint64, []string) {
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	if f.store == nil {
		return "", 0, nil
	}
	s := f.store.state
	ids := make([]string, len(s.Control.Members))
	for i, m := range s.Control.Members {
		ids[i] = m.ID
	}
	return hex.EncodeToString(s.StoreID[:]), s.Control.PeerSetEpoch, ids
}

// PeerACKEpoch returns the store and membership epochs without copying the peer list.
func (f *Folder) PeerACKEpoch() (string, uint64) {
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	if f.store == nil {
		return "", 0
	}
	return hex.EncodeToString(f.store.state.StoreID[:]), f.store.state.Control.PeerSetEpoch
}

// BeginPeerBaseline explicitly issues a fresh challenge, invalidating any
// previous pending challenge for this peer.
func (f *Folder) BeginPeerBaseline(peer, remoteEpoch, targetEpoch string, membershipEpoch, checkpoint uint64) (string, uint64, error) {
	return f.writePeerBaseline(peer, remoteEpoch, targetEpoch, membershipEpoch, checkpoint, false)
}

// EnsurePeerBaseline reuses a still-pending challenge only when the exact full
// reset checkpoint and both peer incarnations remain unchanged.
func (f *Folder) EnsurePeerBaseline(peer, remoteEpoch, targetEpoch string, membershipEpoch, checkpoint uint64) (string, uint64, error) {
	return f.writePeerBaseline(peer, remoteEpoch, targetEpoch, membershipEpoch, checkpoint, true)
}

func (f *Folder) writePeerBaseline(peer, remoteEpoch, targetEpoch string, membershipEpoch, checkpoint uint64, reusePending bool) (string, uint64, error) {
	if remoteEpoch == "" {
		return "", 0, ErrPeerState
	}
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	if f.store == nil {
		return "", 0, ErrPeerState
	}
	s := f.store
	if targetEpoch != hex.EncodeToString(s.state.StoreID[:]) ||
		membershipEpoch != s.state.Control.PeerSetEpoch || checkpoint != s.state.Generation {
		return "", 0, ErrPeerState
	}
	i := sort.Search(len(s.state.Control.Members), func(i int) bool { return s.state.Control.Members[i].ID >= peer })
	if i == len(s.state.Control.Members) || s.state.Control.Members[i].ID != peer {
		return "", 0, ErrPeerState
	}
	if err := f.resolvePendingIntentLocked(); err != nil {
		return "", 0, err
	}
	if targetEpoch != hex.EncodeToString(s.state.StoreID[:]) ||
		membershipEpoch != s.state.Control.PeerSetEpoch || checkpoint != s.state.Generation {
		return "", 0, ErrPeerState
	}
	i = sort.Search(len(s.state.Control.Members), func(i int) bool { return s.state.Control.Members[i].ID >= peer })
	if i == len(s.state.Control.Members) || s.state.Control.Members[i].ID != peer {
		return "", 0, ErrPeerState
	}
	member := &s.state.Control.Members[i]
	if reusePending && member.Challenge != "" && !member.Baseline &&
		member.RemoteEpoch == remoteEpoch && member.Checkpoint == checkpoint {
		return member.Challenge, checkpoint, nil
	}

	preAppendCursor := s.state.Generation
	postAppendCursor := preAppendCursor + 1
	c := cloneControl(s.state.Control)
	// This Control append changes no indexed data or membership. Preserve only
	// pending challenges proven to target this exact pre-append checkpoint.
	for j := range c.Members {
		m := &c.Members[j]
		if j != i && m.Challenge != "" && !m.Baseline && m.RemoteEpoch != "" &&
			m.Checkpoint == preAppendCursor {
			m.Checkpoint = postAppendCursor
		}
	}
	member = &c.Members[i]
	var token [24]byte
	if _, err := rand.Read(token[:]); err != nil {
		return "", 0, err
	}
	member.RemoteEpoch = remoteEpoch
	member.Challenge = hex.EncodeToString(token[:])
	member.Baseline = false
	member.Checkpoint = postAppendCursor
	for j := len(c.ACK) - 1; j >= 0; j-- {
		if c.ACK[j].Peer == peer {
			c.ACK = append(c.ACK[:j], c.ACK[j+1:]...)
		}
	}
	if err := f.appendControlLocked(c, "Control"); err != nil {
		return "", 0, err
	}
	return member.Challenge, postAppendCursor, nil
}

// Acknowledge accepts only exact durable tombstones. Baseline evidence is the
// challenge issued for this peer and incarnation, not a caller-provided flag.
func (f *Folder) Acknowledge(peer, storeEpoch, remoteEpoch string, membershipEpoch uint64, deletions []FileInfo, baselineChallenge string) error {
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	if f.store == nil {
		return ErrPeerState
	}
	s := f.store.state
	if storeEpoch != hex.EncodeToString(s.StoreID[:]) || membershipEpoch != s.Control.PeerSetEpoch {
		return ErrPeerState
	}
	c := cloneControl(s.Control)
	i := sort.Search(len(c.Members), func(i int) bool { return c.Members[i].ID >= peer })
	if i == len(c.Members) || c.Members[i].ID != peer {
		return ErrPeerState
	}
	m := &c.Members[i]
	if remoteEpoch == "" || m.RemoteEpoch != remoteEpoch {
		return ErrPeerState
	}
	if baselineChallenge != "" {
		if m.Challenge == "" || baselineChallenge != m.Challenge {
			return ErrPeerState
		}
		m.Baseline = true
	}
	if !m.Baseline {
		return ErrPeerState
	}
	for _, fi := range deletions {
		if !fi.Deleted || !validName(fi.Name) || len(fi.Version) == 0 {
			return ErrPeerState
		}
		ix := sort.Search(len(s.Files), func(i int) bool { return s.Files[i].Name >= fi.Name })
		if ix == len(s.Files) || s.Files[ix].Name != fi.Name || !s.Files[ix].Deleted || !reflect.DeepEqual(s.Files[ix].Version, recoveryFile(&fi).Version) {
			return fmt.Errorf("%w: unknown deletion", ErrPeerState)
		}
		a := storeAck{Peer: peer, Name: fi.Name, Version: append([]storePair(nil), s.Files[ix].Version...)}
		j := sort.Search(len(c.ACK), func(j int) bool { return c.ACK[j].Peer > peer || (c.ACK[j].Peer == peer && c.ACK[j].Name >= fi.Name) })
		if j < len(c.ACK) && c.ACK[j].Peer == peer && c.ACK[j].Name == fi.Name {
			c.ACK[j] = a
		} else {
			c.ACK = append(c.ACK, storeAck{})
			copy(c.ACK[j+1:], c.ACK[j:])
			c.ACK[j] = a
		}
	}
	if reflect.DeepEqual(c, s.Control) {
		return nil
	}
	return f.appendControlLocked(c, "PeerAck")
}

// CanAcknowledgeDeletion checks durable local evidence without relying on
// receipt of an index. A concurrent edit does not cover the deletion.
func (f *Folder) CanAcknowledgeDeletion(deletion FileInfo) bool {
	if !deletion.Deleted || !validName(deletion.Name) || len(deletion.Version) == 0 {
		return false
	}
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	if f.store == nil {
		return false
	}
	retired := f.store.state.Control.Retired
	j := sort.Search(len(retired), func(i int) bool { return retired[i].Name >= deletion.Name })
	want := recoveryFile(&deletion).Version
	for ; j < len(retired) && retired[j].Name == deletion.Name; j++ {
		if reflect.DeepEqual(retired[j].Version, want) {
			return true
		}
	}
	files := f.store.state.Files
	i := sort.Search(len(files), func(i int) bool { return files[i].Name >= deletion.Name })
	if i == len(files) || files[i].Name != deletion.Name {
		return false
	}
	v := make(Vector, len(files[i].Version))
	for _, p := range files[i].Version {
		v[p.Peer] = p.Counter
	}
	order := v.Compare(deletion.Version)
	return (files[i].Deleted && order == Equal) || (!files[i].Deleted && order == Greater)
}

// NeedsPeerBaseline reports whether the current peer incarnation and remote
// store epoch have completed the checkpoint handshake.
func (f *Folder) NeedsPeerBaseline(peer, remoteEpoch string) bool {
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	if f.store == nil {
		return true
	}
	ms := f.store.state.Control.Members
	i := sort.Search(len(ms), func(i int) bool { return ms[i].ID >= peer })
	return i == len(ms) || ms[i].ID != peer || !ms[i].Baseline || ms[i].RemoteEpoch != remoteEpoch
}
