package folder

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"

	"os"
	"path"
	"reflect"
	"strings"

	"golang.org/x/sys/unix"
)

type historyStageRegistration struct {
	key      historyPolicyKey
	binding  rootBinding
	identity captureIdentity
	ready    bool
	settled  chan struct{}
}

// stageHistorySnapshot pins the current validated root long enough to open the
// history directory, then clones through that descriptor without holding
// scanMu/saveMu. The caller retains the ticket through the durable group intent.
func (f *Folder) stageHistorySnapshot(st step, disk, hash string, local *os.File, info os.FileInfo) (*historyTicket, error) {
	if local == nil || info == nil || st.act != take {
		return nil, nil
	}
	if !info.Mode().IsRegular() || !validSHA256(hash) || info.Size() < 0 {
		return nil, errLocalChanged
	}
	dev, ino, err := fileDevice(local)
	if err != nil {
		return nil, err
	}
	dev = f.deviceMap().device(dev)
	current, err := local.Stat()
	if err != nil {
		return nil, err
	}
	if scanStatFromInfo(info) != scanStatFromInfo(current) {
		return nil, errLocalChanged
	}
	id, err := newHistoryID()
	if err != nil {
		return nil, err
	}
	createdAt := f.persistHooks.clockNow().UnixNano()
	if createdAt <= 0 {
		return nil, fmt.Errorf("invalid history event time")
	}

	f.scanMu.Lock()
	f.saveMu.Lock()
	unlock := func() {
		f.saveMu.Unlock()
		f.scanMu.Unlock()
	}
	if err = f.guardRootWithSaveLock(true); err != nil {
		unlock()
		return nil, err
	}
	var stageKey historyPolicyKey
	if f.historyPolicyState() != nil {
		stageKey, err = f.historyPolicyKeyLocked()
		if err != nil {
			unlock()
			return nil, historyAdmissionError(err)
		}
	}
	if st.history != nil && (stageKey != st.history.key || st.history.state.Load() != 0) {
		unlock()
		return nil, historyErrorf(HistoryStale, "history reservation changed before snapshot staging")
	}
	dir, err := f.openHistoryDir(true)
	if err != nil {
		unlock()
		return nil, err
	}
	binding, err := bindingOf(f.root, f.Root)
	if err == nil {
		f.mu.Lock()
		currentBinding := f.binding
		f.mu.Unlock()
		if binding != currentBinding || (stageKey.storeID != ([16]byte{}) && binding != stageKey.binding) ||
			dev != binding.Device || ino == 0 {
			err = errLocalChanged
		}
	}
	unlock()
	if err != nil {
		_ = dir.Close()
		return nil, err
	}
	closeDir := true
	defer func() {
		if closeDir {
			_ = dir.Close()
		}
	}()
	for _, leaf := range []string{id.stageLeaf(), id.snapshotLeaf(), id.carrierLeaf(), id.manifestLeaf()} {
		if err = historyLeafAbsent(dir, leaf, f.deviceMap()); err != nil {
			return nil, fmt.Errorf("history ID collision: %w", err)
		}
	}
	before := FileInfo{
		Name: st.r.Name, Disk: disk, Hash: hash, Size: info.Size(),
		ModTime: info.ModTime().UnixNano(), Exec: info.Mode().Perm()&0o100 != 0,
	}
	if st.l != nil {
		before.Version = st.l.Version.Copy()
	}
	var stage *os.File
	var stageIdentity captureIdentity
	if st.r.Deleted || hash != st.r.Hash {
		stage, stageIdentity, err = f.cloneTrackedHistorySnapshot(local, dir, id, before, stageKey, binding)
		if err != nil {
			return nil, err
		}
	}
	ticket := &historyTicket{
		ID: id, CreatedAt: createdAt, Event: "replaced", key: stageKey, binding: binding,
		origin: captureIdentity{Device: dev, Inode: ino}, dir: dir, stage: stage,
	}
	if st.r.Deleted {
		ticket.Event = "deleted"
	}
	if stage != nil {
		ticket.Snapshot = stageIdentity
		if ticket.Snapshot.Device != binding.Device || ticket.Snapshot.Inode == 0 || ticket.Snapshot == ticket.origin {
			ticket.close(f)
			closeDir = false
			return nil, errCloneChanged
		}
	}
	closeDir = false
	return ticket, nil
}

// historyFileIdentity reports a descriptor's identity in the durable units of
// the root volume, so it stays comparable across a macOS device renumbering.
func historyFileIdentity(file *os.File, devices deviceMap) (captureIdentity, error) {
	dev, ino, err := fileDevice(file)
	if err != nil {
		return captureIdentity{}, err
	}
	return captureIdentity{Device: devices.device(dev), Inode: ino}, nil
}

func historyLeafAbsent(dir *os.File, leaf string, devices deviceMap) error {
	_, exists, err := historyLeafIdentity(dir, leaf, devices)
	if err != nil {
		return err
	}
	if exists {
		return unix.EEXIST
	}
	return nil
}

// historyLeafIdentity uses lstat semantics and accepts only regular files.
func historyLeafIdentity(dir *os.File, leaf string, devices deviceMap) (captureIdentity, bool, error) {
	var st unix.Stat_t
	err := unix.Fstatat(int(dir.Fd()), leaf, &st, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return captureIdentity{}, false, nil
	}
	if err != nil {
		return captureIdentity{}, false, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return captureIdentity{}, true, fmt.Errorf("history leaf %q is not regular", leaf)
	}
	return captureIdentity{Device: devices.device(uint64(st.Dev)), Inode: uint64(st.Ino)}, true, nil
}

func openHistoryIdentity(dir *os.File, leaf string, expected captureIdentity, devices deviceMap) (*os.File, error) {
	file, err := openRegularAt(dir, leaf, unix.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	actual, err := historyFileIdentity(file, devices)
	if err != nil {
		file.Close()
		return nil, err
	}
	if actual != expected {
		file.Close()
		return nil, errCloneChanged
	}
	return file, nil
}

func (t *historyTicket) close(f *Folder) {
	if t == nil {
		return
	}
	if t.stage != nil {
		if t.dir != nil {
			referenced, refErr := f.historyTicketReferenced(t.ID)
			f.historyStageMu.Lock()
			registration, registered := f.historyStages[t.ID]
			owned := registered && registration.ready && registration.key == t.key &&
				registration.binding == t.binding && registration.identity == t.Snapshot
			if owned {
				registration.ready = false
				registration.settled = make(chan struct{})
				f.historyStages[t.ID] = registration
			}
			f.historyStageMu.Unlock()
			if owned && refErr == nil && !referenced {
				if err := removeHistoryClone(t.dir, t.ID.stageLeaf(), t.stage); err == nil {
					_ = f.syncHistoryDirectory(t.dir)
				}
			}
			f.historyStageMu.Lock()
			if current, ok := f.historyStages[t.ID]; ok && current == registration {
				if current.settled != nil {
					close(current.settled)
				}
				delete(f.historyStages, t.ID)
			}
			f.historyStageMu.Unlock()
		}
		_ = t.stage.Close()
		t.stage = nil
	}
	if t.dir != nil {
		_ = t.dir.Close()
		t.dir = nil
	}
}

func (f *Folder) unregisterCreatingHistoryStage(id historyID, binding rootBinding) {
	f.historyStageMu.Lock()
	if registration, ok := f.historyStages[id]; ok &&
		registration.binding == binding && !registration.ready {
		if registration.settled != nil {
			close(registration.settled)
		}
		delete(f.historyStages, id)
	}
	f.historyStageMu.Unlock()
}

func (f *Folder) failCreatingHistoryStage(id historyID, binding rootBinding) {
	f.historyStageMu.Lock()
	if registration, ok := f.historyStages[id]; ok &&
		registration.binding == binding && !registration.ready {
		if registration.settled != nil {
			close(registration.settled)
			registration.settled = nil
			f.historyStages[id] = registration
		}
	}
	f.historyStageMu.Unlock()
}

func (f *Folder) cloneTrackedHistorySnapshot(src, dir *os.File, id historyID, before FileInfo, key historyPolicyKey, binding rootBinding) (*os.File, captureIdentity, error) {

	f.historyStageMu.Lock()
	if f.historyStages == nil {
		f.historyStages = make(map[historyID]historyStageRegistration)
	}
	if _, exists := f.historyStages[id]; exists {
		f.historyStageMu.Unlock()
		return nil, captureIdentity{}, unix.EEXIST
	}
	f.historyStages[id] = historyStageRegistration{key: key, binding: binding, settled: make(chan struct{})}
	f.historyStageMu.Unlock()

	stage, err := cloneHistorySnapshotWithAccounting(src, dir, id.stageLeaf(), before, f.persistHooks.writeAccounting)
	if err != nil || stage == nil {
		if stage != nil {
			cleanupErr := removeHistoryClone(dir, id.stageLeaf(), stage)
			closeErr := stage.Close()
			if cleanupErr == nil {
				f.unregisterCreatingHistoryStage(id, binding)
			} else {
				f.failCreatingHistoryStage(id, binding)
			}
			return nil, captureIdentity{}, errors.Join(err, cleanupErr, closeErr)
		}
		_, exists, leafErr := historyLeafIdentity(dir, id.stageLeaf(), f.deviceMap())
		if leafErr == nil && !exists {
			f.unregisterCreatingHistoryStage(id, binding)
		} else {
			f.failCreatingHistoryStage(id, binding)
		}
		return nil, captureIdentity{}, errors.Join(err, leafErr)
	}
	identity, identityErr := historyFileIdentity(stage, f.deviceMap())
	if identityErr == nil && (identity.Device != binding.Device || identity.Inode == 0) {
		identityErr = errCloneChanged
	}
	if identityErr != nil {
		cleanupErr := removeHistoryClone(dir, id.stageLeaf(), stage)
		closeErr := stage.Close()
		if cleanupErr == nil {
			f.unregisterCreatingHistoryStage(id, binding)
		} else {
			f.failCreatingHistoryStage(id, binding)
		}
		return nil, captureIdentity{}, errors.Join(identityErr, cleanupErr, closeErr)
	}

	f.historyStageMu.Lock()
	registration, registered := f.historyStages[id]
	if registered && registration.key == key && registration.binding == binding && !registration.ready {
		registration.identity = identity
		registration.ready = true
		if registration.settled != nil {
			close(registration.settled)
			registration.settled = nil
		}
		f.historyStages[id] = registration
	}
	f.historyStageMu.Unlock()
	if !registered || registration.key != key || registration.binding != binding || !registration.ready {
		cleanupErr := removeHistoryClone(dir, id.stageLeaf(), stage)
		closeErr := stage.Close()
		if cleanupErr == nil {
			f.unregisterCreatingHistoryStage(id, binding)
		} else {
			f.failCreatingHistoryStage(id, binding)
		}
		return nil, captureIdentity{}, errors.Join(errCloneChanged, cleanupErr, closeErr)
	}
	return stage, identity, nil
}

// historyTicketReferenced fails closed: an unreadable or malformed marker is
// never evidence that a staged object is safe to remove.
func (f *Folder) historyTicketReferenced(id historyID) (bool, error) {
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	data, err := os.ReadFile(f.intentPath())
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return true, err
	}
	var header struct{ Schema uint32 }
	if err = json.Unmarshal(data, &header); err != nil {
		return true, err
	}
	if header.Schema == 0 {
		return false, nil
	}
	if header.Schema != storeSchema && header.Schema != groupIntentHistorySchema {
		return true, fmt.Errorf("unknown intent schema %d", header.Schema)
	}
	var g groupIntent
	if err = json.Unmarshal(data, &g); err != nil || g.Schema != header.Schema {
		if err == nil {
			err = fmt.Errorf("intent schema mismatch")
		}
		return true, err
	}
	if err = g.validate(f.binding, f.confirmedGeneration); err != nil {
		return true, err
	}
	for _, entry := range g.Entries {
		if entry.History != nil && entry.History.ID == id {
			return true, nil
		}
	}
	return false, nil
}

func historyTicketEligible(e groupIntentEntry) bool {
	return e.Capture != "" && e.Before != nil && !e.Before.Deleted &&
		e.Identity.Device != 0 && e.Identity.Inode != 0
}

func historyEligible(e groupIntentEntry) bool {
	return e.Conflict == "" && historyTicketEligible(e)
}

func historyEvent(e groupIntentEntry) string {
	if e.After == nil || e.After.Deleted {
		return "deleted"
	}
	return "replaced"
}

func deterministicLegacyHistoryTicket(g groupIntent, ordinal int, e groupIntentEntry) *historyTicket {
	h := sha256.New()
	h.Write(g.StoreID[:])
	h.Write(g.TxID[:])
	var number [8]byte
	binary.BigEndian.PutUint64(number[:], uint64(ordinal))
	h.Write(number[:])
	binary.BigEndian.PutUint64(number[:], e.Identity.Device)
	h.Write(number[:])
	binary.BigEndian.PutUint64(number[:], e.Identity.Inode)
	h.Write(number[:])
	sum := h.Sum(nil)
	var id historyID
	copy(id[:], sum[:len(id)])
	if id == (historyID{}) {
		id[len(id)-1] = 1
	}
	createdAt := int64(1)
	if e.After != nil && e.After.StoreDeletedAt > 0 {
		createdAt = e.After.StoreDeletedAt
	} else if e.Before != nil && e.Before.ModTime > 0 {
		createdAt = e.Before.ModTime
	}
	return &historyTicket{ID: id, CreatedAt: createdAt, Event: historyEvent(e)}
}

func legacyHistoryTxID(tx string, generation uint64, identity captureIdentity) [16]byte {
	h := sha256.New()
	h.Write([]byte(tx))
	var number [8]byte
	binary.BigEndian.PutUint64(number[:], generation)
	h.Write(number[:])
	binary.BigEndian.PutUint64(number[:], identity.Device)
	h.Write(number[:])
	binary.BigEndian.PutUint64(number[:], identity.Inode)
	h.Write(number[:])
	var id [16]byte
	copy(id[:], h.Sum(nil)[:len(id)])
	if id == ([16]byte{}) {
		id[len(id)-1] = 1
	}
	return id
}

func historyEvidenceError(reason string) error {
	return &RootError{Code: "recovery_ambiguous", Message: reason, Token: captureToken()}
}

// historyManifestFor derives every path and transaction field from validated
// local intent metadata. No leaf from an intent or manifest is ever trusted.
func historyManifestFor(g groupIntent, ordinal int, e groupIntentEntry, t *historyTicket, legacy bool) historyManifest {
	state := "retained"
	if legacy {
		state = "protected-conflict"
	}
	return historyManifest{
		Schema: historyManifestSchema, ID: t.ID, StoreID: g.StoreID, TxID: g.TxID,
		Ordinal: ordinal, Binding: g.Binding, ConfirmedGeneration: g.ConfirmedGeneration,
		Before: *e.Before, Event: t.Event, CreatedAt: t.CreatedAt,
		Carrier: e.Identity, Snapshot: t.Snapshot, State: state,
	}
}

// handoffHistoryCapture implements the same no-replace recovery state machine
// for G5, live retries, and committed replay. legacy permits evidence of an
// already-completed pre-ticket cleanup only when no carrier/manifest survived.
func (f *Folder) handoffHistoryCapture(g groupIntent, ordinal int, e groupIntentEntry, c *capture, t *historyTicket, legacy bool) error {
	if !historyEligible(e) || c == nil || t == nil || t.ID == (historyID{}) || t.CreatedAt <= 0 || t.Event != historyEvent(e) {
		return historyEvidenceError("ineligible or malformed history handoff")
	}
	if g.Binding != f.binding || g.StoreID == ([16]byte{}) || g.TxID == ([16]byte{}) || e.Identity.Device != g.Binding.Device || e.Identity.Inode == 0 {
		return historyEvidenceError("history handoff binding or carrier identity differs")
	}
	if !legacy && t.origin != (captureIdentity{}) && t.origin != e.Identity {
		return historyEvidenceError("staged history source identity differs")
	}
	if t.Snapshot != (captureIdentity{}) && (t.Snapshot.Device != g.Binding.Device || t.Snapshot.Inode == 0 || t.Snapshot == e.Identity) {
		return historyEvidenceError("history snapshot identity differs")
	}

	sourceFile, sourceErr := openRegularAt(c.parent, path.Base(e.Capture), unix.O_RDONLY, 0)
	sourceExists := sourceErr == nil
	if sourceErr != nil && !errors.Is(sourceErr, os.ErrNotExist) && !errors.Is(sourceErr, unix.ENOENT) {
		return sourceErr
	}
	if sourceExists {
		defer sourceFile.Close()
		identity, err := historyFileIdentity(sourceFile, f.deviceMap())
		if err != nil {
			return err
		}
		if identity != e.Identity {
			return historyEvidenceError("captured source identity differs")
		}
	}

	historyDir, err := f.openHistoryDir(false)
	if errors.Is(err, os.ErrNotExist) && legacy && !sourceExists {
		return nil
	}
	if errors.Is(err, os.ErrNotExist) && legacy && sourceExists {
		historyDir, err = f.openHistoryDir(true)
	}
	if err != nil {
		return err
	}
	defer historyDir.Close()
	dirDev, _, err := fileDevice(historyDir)
	if err != nil {
		return err
	}
	dirDev = f.deviceMap().device(dirDev)
	if dirDev != g.Binding.Device {
		return historyEvidenceError("history directory is on a different device")
	}
	if t.dir != nil {
		pinnedInfo, pinnedErr := t.dir.Stat()
		actualInfo, actualErr := historyDir.Stat()
		if pinnedErr != nil || actualErr != nil {
			return errors.Join(pinnedErr, actualErr)
		}
		if !os.SameFile(pinnedInfo, actualInfo) {
			return historyEvidenceError("history directory identity changed after staging")
		}
	}

	manifest := historyManifestFor(g, ordinal, e, t, legacy)
	if err = manifest.validate(); err != nil {
		return err
	}
	existingManifest, manifestErr := f.readHistoryManifest(historyDir, t.ID)
	manifestExists := manifestErr == nil
	if manifestErr != nil && !isHistoryNotExist(manifestErr) {
		return manifestErr
	}
	if manifestExists && !reflect.DeepEqual(existingManifest, manifest) {
		return historyEvidenceError("history manifest conflicts with the committed ticket")
	}

	// Finalize and verify a promised immutable snapshot before moving the source.
	if err = f.finalizeHistorySnapshot(historyDir, e, t); err != nil {
		return err
	}

	carrierLeaf := t.ID.carrierLeaf()
	carrierIdentity, carrierExists, err := historyLeafIdentity(historyDir, carrierLeaf, f.deviceMap())
	if err != nil {
		return err
	}
	if carrierExists && carrierIdentity != e.Identity {
		return historyEvidenceError("history carrier destination identity differs")
	}
	if !sourceExists && !carrierExists {
		if legacy && !manifestExists {
			// Previous storeSchema binaries removed captures after G4. Preserve
			// that historical success evidence, but never use it for new tickets.
			return nil
		}
		return historyEvidenceError("history carrier is missing from both source and destination")
	}
	aliasExists := sourceExists && carrierExists
	if aliasExists {
		if carrierIdentity != e.Identity {
			return historyEvidenceError("source and carrier identities differ")
		}
	} else if sourceExists {
		if err = c.ops.renameNoReplace(c.parent, path.Base(e.Capture), historyDir, carrierLeaf); err != nil {
			return err
		}
	}

	carrier, err := openHistoryIdentity(historyDir, carrierLeaf, e.Identity, f.deviceMap())
	if err != nil {
		return err
	}
	if err = f.persistHooks.durableFile(carrier, "history-carrier"); err != nil {
		carrier.Close()
		return err
	}
	if err = carrier.Close(); err != nil {
		return err
	}
	carrierIdentity, carrierExists, err = historyLeafIdentity(historyDir, carrierLeaf, f.deviceMap())
	if err != nil || !carrierExists || carrierIdentity != e.Identity {
		if err == nil {
			err = historyEvidenceError("history carrier changed before manifest installation")
		}
		return err
	}
	if err = f.flushGroupDirs([]*os.File{c.parent, historyDir}, "G5"); err != nil {
		return err
	}
	if aliasExists {
		if err = c.discard(); err != nil {
			return err
		}
		if err = f.flushGroupDirs([]*os.File{c.parent, historyDir}, "G5"); err != nil {
			return err
		}
	}
	if err = f.writeHistoryManifest(historyDir, manifest); err != nil {
		return err
	}
	// Reflush both changed parents after manifest installation. The intent
	// remains until this and the manifest's own metadata barrier succeed.
	if err = f.flushGroupDirs([]*os.File{c.parent, historyDir}, "G5"); err != nil {
		return err
	}
	return f.syncHistoryDirectory(historyDir)
}

func (f *Folder) finalizeHistorySnapshot(dir *os.File, e groupIntentEntry, t *historyTicket) error {
	stageLeaf, snapshotLeaf := t.ID.stageLeaf(), t.ID.snapshotLeaf()
	if t.Snapshot == (captureIdentity{}) {
		if err := historyLeafAbsent(dir, stageLeaf, f.deviceMap()); err != nil {
			return historyEvidenceError("unexpected unpromised history stage")
		}
		if err := historyLeafAbsent(dir, snapshotLeaf, f.deviceMap()); err != nil {
			return historyEvidenceError("unexpected unpromised history snapshot")
		}
		return nil
	}
	stageIdentity, stageExists, err := historyLeafIdentity(dir, stageLeaf, f.deviceMap())
	if err != nil {
		return err
	}
	snapshotIdentity, snapshotExists, err := historyLeafIdentity(dir, snapshotLeaf, f.deviceMap())
	if err != nil {
		return err
	}
	if stageExists && stageIdentity != t.Snapshot {
		return historyEvidenceError("history stage identity differs from ticket")
	}
	if snapshotExists && snapshotIdentity != t.Snapshot {
		return historyEvidenceError("history snapshot identity differs from ticket")
	}
	if stageExists && snapshotExists {
		return historyEvidenceError("history stage and final snapshot both exist")
	}
	if !stageExists && !snapshotExists {
		return historyEvidenceError("promised history snapshot is missing")
	}
	if stageExists {
		stage, err := openHistoryIdentity(dir, stageLeaf, t.Snapshot, f.deviceMap())
		if err != nil {
			return err
		}
		if err = verifyHistorySnapshotFile(dir, stageLeaf, stage, e.Before, f.deviceMap()); err != nil {
			stage.Close()
			return err
		}
		if err = cRenameNoReplace(dir, stageLeaf, snapshotLeaf); err != nil {
			stage.Close()
			return err
		}
		if err = f.syncHistoryDirectory(dir); err != nil {
			stage.Close()
			return err
		}
		if err = stage.Close(); err != nil {
			return err
		}
	}
	snapshot, err := openHistoryIdentity(dir, snapshotLeaf, t.Snapshot, f.deviceMap())
	if err != nil {
		return err
	}
	defer snapshot.Close()
	if err = verifyHistorySnapshotFile(dir, snapshotLeaf, snapshot, e.Before, f.deviceMap()); err != nil {
		return err
	}
	return f.persistHooks.durableFile(snapshot, "history-snapshot")
}

func cRenameNoReplace(dir *os.File, from, to string) error {
	return renameNoReplace(dir, from, dir, to)
}

func verifyHistorySnapshotFile(dir *os.File, leaf string, file *os.File, before *FileInfo, devices deviceMap) error {
	if before == nil {
		return historyEvidenceError("history snapshot has no Before metadata")
	}
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != before.Size || info.Mode().Perm() != 0o600 {
		return historyEvidenceError("history snapshot metadata differs")
	}
	identity, err := historyFileIdentity(file, devices)
	if err != nil {
		return err
	}
	if err = verifyHistoryLeaf(dir, leaf, file); err != nil {
		return err
	}
	hash, err := hashHistoryDescriptor(file, before.Size)
	if err != nil {
		return err
	}
	after, err := file.Stat()
	if err != nil {
		return err
	}
	if !strings.EqualFold(hash, before.Hash) || scanStatFromInfo(info) != scanStatFromInfo(after) {
		return historyEvidenceError("promised history snapshot contents differ")
	}
	actual, exists, err := historyLeafIdentity(dir, leaf, devices)
	if err != nil || !exists || actual != identity {
		if err == nil {
			err = historyEvidenceError("history snapshot leaf changed during verification")
		}
		return err
	}
	return nil
}

func (f *Folder) verifyHistorySourceBeforeG2(g groupIntent, e groupIntentEntry, t *historyTicket) error {
	if t == nil || t.origin != e.Identity || !historyEligible(e) || e.History != t {
		return historyEvidenceError("history stage is not bound to its capture")
	}
	file, err := f.root.openRead(e.Target)
	if err != nil {
		return err
	}
	defer file.Close()
	identity, err := historyFileIdentity(file, f.deviceMap())
	if err != nil {
		return err
	}
	if identity != e.Identity || identity.Device != g.Binding.Device {
		return errLocalChanged
	}
	hash, info, _, err := stableHash(file)
	if err != nil {
		return err
	}
	if e.Before == nil || e.Before.Deleted || hash != e.Before.Hash || info.Size() != e.Before.Size ||
		info.ModTime().UnixNano() != e.Before.ModTime || (info.Mode().Perm()&0o100 != 0) != e.Before.Exec {
		return errLocalChanged
	}
	return nil
}

// validateGroupHistoryStages is the serialized G2 gate. It binds the staged
// CoW bytes and pinned target inode to the authoritative Before without
// changing Before's synchronized metadata (notably ModTime).
func (f *Folder) validateGroupHistoryStages(g groupIntent) error {
	for _, e := range g.Entries {
		if e.History == nil {
			continue
		}
		t := e.History
		if err := f.verifyHistorySourceBeforeG2(g, e, t); err != nil {
			return err
		}
		var dir *os.File
		var err error
		if t.dir != nil {
			dir, err = f.openHistoryDir(false)
		} else {
			return historyEvidenceError("history directory descriptor was not staged")
		}
		if err != nil {
			return err
		}
		pinnedInfo, pinnedErr := t.dir.Stat()
		actualInfo, actualErr := dir.Stat()
		if pinnedErr != nil || actualErr != nil {
			dir.Close()
			return errors.Join(pinnedErr, actualErr)
		}
		if !os.SameFile(pinnedInfo, actualInfo) {
			dir.Close()
			return historyEvidenceError("history directory identity changed before G2")
		}
		defer dir.Close()
		if t.Snapshot == (captureIdentity{}) {
			if t.stage != nil {
				return historyEvidenceError("unpromised history stage descriptor")
			}
			if err = historyLeafAbsent(dir, t.ID.stageLeaf(), f.deviceMap()); err != nil {
				return historyEvidenceError("unpromised history stage exists")
			}
		} else {
			if t.stage == nil {
				return historyEvidenceError("promised history stage descriptor is absent")
			}
			identity, e2 := historyFileIdentity(t.stage, f.deviceMap())
			if e2 != nil || identity != t.Snapshot {
				if e2 == nil {
					e2 = errCloneChanged
				}
				return e2
			}
			if err = verifyHistorySnapshotFile(dir, t.ID.stageLeaf(), t.stage, e.Before, f.deviceMap()); err != nil {
				return err
			}
		}
		for _, leaf := range []string{t.ID.carrierLeaf(), t.ID.snapshotLeaf(), t.ID.manifestLeaf()} {
			if err = historyLeafAbsent(dir, leaf, f.deviceMap()); err != nil {
				return fmt.Errorf("history identity collision: %w", err)
			}
		}
	}
	return nil
}

func (f *Folder) discardRolledBackHistory(g groupIntent, e groupIntentEntry) error {
	t := e.History
	if t == nil {
		return nil
	}
	protected := e.Target
	if e.Conflict != "" {
		protected = e.Conflict
	}
	if err := f.checkRecoveryIdentity(protected, e.Identity); err != nil {
		return err
	}
	dir, err := f.openHistoryDir(false)
	if err != nil {
		return err
	}
	defer dir.Close()
	for _, leaf := range []string{t.ID.carrierLeaf(), t.ID.snapshotLeaf(), t.ID.manifestLeaf()} {
		if err = historyLeafAbsent(dir, leaf, f.deviceMap()); err != nil {
			return historyEvidenceError("uncommitted history has a finalized object")
		}
	}
	stageLeaf := t.ID.stageLeaf()
	stageIdentity, stageExists, err := historyLeafIdentity(dir, stageLeaf, f.deviceMap())
	if err != nil {
		return err
	}
	if t.Snapshot == (captureIdentity{}) {
		if stageExists {
			return historyEvidenceError("unpromised rollback stage exists")
		}
	} else if stageExists {
		if stageIdentity != t.Snapshot {
			return historyEvidenceError("rollback stage identity differs from ticket")
		}
		stage, openErr := openHistoryIdentity(dir, stageLeaf, t.Snapshot, f.deviceMap())
		if openErr != nil {
			return openErr
		}
		if err = verifyHistorySnapshotFile(dir, stageLeaf, stage, e.Before, f.deviceMap()); err != nil {
			stage.Close()
			return err
		}
		if err = removeHistoryClone(dir, stageLeaf, stage); err != nil {
			stage.Close()
			return err
		}
		if err = stage.Close(); err != nil {
			return err
		}
	}
	if err = f.syncHistoryDirectory(dir); err != nil {
		return err
	}
	return historyLeafAbsent(dir, stageLeaf, f.deviceMap())
}

func (f *Folder) handoffVisibleHistoryConflict(c *capture, e groupIntentEntry) error {
	if c == nil || e.Conflict == "" || e.Identity.Device != f.binding.Device || e.Identity.Inode == 0 {
		return historyEvidenceError("invalid visible conflict evidence")
	}
	sourceLeaf, conflictLeaf := path.Base(e.Capture), path.Base(e.Conflict)
	source, sourceErr := openRegularAt(c.parent, sourceLeaf, unix.O_RDONLY, 0)
	sourceExists := sourceErr == nil
	if sourceErr != nil && !errors.Is(sourceErr, os.ErrNotExist) && !errors.Is(sourceErr, unix.ENOENT) {
		return sourceErr
	}
	if sourceExists {
		defer source.Close()
		identity, err := historyFileIdentity(source, f.deviceMap())
		if err != nil {
			return err
		}
		if identity != e.Identity {
			return historyEvidenceError("visible conflict source identity differs")
		}
	}
	destination, destinationErr := openRegularAt(c.parent, conflictLeaf, unix.O_RDONLY, 0)
	destinationExists := destinationErr == nil
	if destinationErr != nil && !errors.Is(destinationErr, os.ErrNotExist) && !errors.Is(destinationErr, unix.ENOENT) {
		return destinationErr
	}
	if destinationExists {
		defer destination.Close()
		identity, err := historyFileIdentity(destination, f.deviceMap())
		if err != nil {
			return err
		}
		if identity != e.Identity {
			return historyEvidenceError("visible conflict destination identity differs")
		}
	}
	if !sourceExists && !destinationExists {
		return historyEvidenceError("visible conflict is missing from source and destination")
	}
	if sourceExists && !destinationExists {
		if err := c.ops.renameNoReplace(c.parent, sourceLeaf, c.parent, conflictLeaf); err != nil {
			return err
		}
	}
	if err := f.flushGroupDirs([]*os.File{c.parent}, "G5"); err != nil {
		return err
	}
	installed, err := openRegularAt(c.parent, conflictLeaf, unix.O_RDONLY, 0)
	if err != nil {
		return err
	}
	identity, err := historyFileIdentity(installed, f.deviceMap())
	closeErr := installed.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if identity != e.Identity {
		return historyEvidenceError("visible conflict changed during handoff")
	}
	if sourceExists && destinationExists {
		// Both names are aliases to the captured inode. Remove only the
		// private alias after the visible destination is durable.
		if err := c.discard(); err != nil {
			return err
		}
		return f.flushGroupDirs([]*os.File{c.parent}, "G5")
	}
	return nil
}

// recoverOrphanHistoryStages cannot infer ownership from a stage-shaped leaf:
// a crash may have left an owned stage, or another object may have replaced it.
// The durable intent is the only recovery ownership evidence; unreferenced
// stages are preserved and reported as an actionable root block.
func (f *Folder) recoverOrphanHistoryStages() error {
	if err := f.guardRoot(); err != nil {
		return err
	}
	dir, err := f.openHistoryDir(false)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer dir.Close()
	fd, err := unix.Openat(int(dir.Fd()), ".", dirFlags, 0)
	if err != nil {
		return err
	}
	stream := os.NewFile(uintptr(fd), "history stage recovery")
	entries, readErr := stream.ReadDir(-1)
	closeErr := stream.Close()
	if readErr != nil {
		return readErr
	}
	if closeErr != nil {
		return closeErr
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "stage-") {
			return &RootError{
				Code:    "history_stage_ambiguous",
				Message: fmt.Sprintf("preserved unreferenced history stage %q; inspect and remove only after verifying ownership", entry.Name()),
				Token:   captureToken(),
			}
		}
	}
	return nil
}
