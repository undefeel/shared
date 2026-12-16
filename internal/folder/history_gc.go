package folder

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"sort"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

const (
	historyGCCursorSchema     = 1
	historyDeleteSchema       = 1
	historyGCCursorLeaf       = "gc.json"
	historyDeleteLeafPrefix   = "delete-"
	historyGCCursorPhase      = "history-gc"
	historyDeletePersistPhase = "history-delete"
	historyGCTempPrefix       = ".history-gc-"
	historyDeleteTempPrefix   = ".history-delete-"
)

var errHistoryDeletePreserved = errors.New("history deletion stopped: changed carrier was preserved as protected-conflict")

type historyGCCursor struct {
	Schema           uint32 `json:"schema"`
	LastSuccessfulGC int64  `json:"last_successful_gc"`
}

type historyDeleteObject struct {
	Leaf     string          `json:"leaf"`
	Identity captureIdentity `json:"identity"`
	Size     int64           `json:"size"`
	Hash     string          `json:"hash"`
	Exec     bool            `json:"exec"`
}

// A durable marker is the exact, ordered deletion authorization. Committed is
// set only after the deleting manifest is durable; SnapshotRemoved is set only
// after absence of the exact snapshot is directory-synced. The original and
// deleting manifest inode identities bind replay to this exact operation.
type historyDeleteMarker struct {
	Schema                   uint32                `json:"schema"`
	ID                       string                `json:"id"`
	Kind                     string                `json:"kind"`
	Original                 historyManifestJSON   `json:"original"`
	OriginalManifestIdentity captureIdentity       `json:"original_manifest_identity"`
	ManifestIdentity         captureIdentity       `json:"manifest_identity"`
	Objects                  []historyDeleteObject `json:"objects"`
	Committed                bool                  `json:"committed"`
	SnapshotRemoved          bool                  `json:"snapshot_removed"`
	CarrierChanged           bool                  `json:"carrier_changed"`
}

// collectHistory is called under scanMu then saveMu after root validation and
// committed G5 resolution. It does not acquire Folder locks. A pass returns
// without reading inventory when the UTC nanosecond cursor is not due. Only a
// fully completed pass advances gc.json.
func (f *Folder) collectHistory(dir *os.File, now time.Time) (int, error) {
	if err := f.historyDeleteEntry(dir); err != nil {
		return 0, err
	}
	if now.IsZero() || now.UnixNano() <= 0 {
		return 0, fmt.Errorf("history collection requires a positive clock")
	}
	last, cursorID, hasCursor, err := f.readHistoryGCCursor(dir)
	if err != nil {
		return 0, err
	}
	if hasCursor {
		lastTime := time.Unix(0, last)
		if now.Before(lastTime) || now.Sub(lastTime) < 24*time.Hour {
			return 0, nil
		}
	}

	preserved := false
	if err = f.recoverHistoryDeletes(dir); err != nil {
		if errors.Is(err, errHistoryDeletePreserved) {
			preserved = true
		} else {
			return 0, err
		}
	}
	items, _, err := f.historyInventory(dir)
	if err != nil {
		return 0, err
	}

	deleted := 0
	for i := len(items) - 1; i >= 0; i-- { // inventory is newest-first
		item := items[i]
		m := item.Manifest
		if m.State != "retained" {
			continue
		}
		if item.StaleGeneration || m.ConfirmedGeneration != f.confirmedGeneration {
			continue
		}
		if item.Changed {
			next := m
			next.State = "protected-conflict"
			if err = f.replaceHistoryManifest(dir, m, next); err != nil {
				return deleted, err
			}
			continue
		}
		if !historyExpired(m.Event, m.CreatedAt, now) {
			continue
		}
		removed, deleteErr := f.startHistoryDeletion(dir, m, "gc")
		if errors.Is(deleteErr, errHistoryDeletePreserved) {
			preserved = true
			continue
		}
		if deleteErr != nil {
			return deleted, deleteErr
		}
		if removed {
			deleted++
		}
	}
	if err = f.writeHistoryGCCursor(dir, last, cursorID, hasCursor, now.UTC().UnixNano()); err != nil {
		return deleted, err
	}
	if preserved {
		return deleted, errHistoryDeletePreserved
	}
	return deleted, nil
}

// deleteHistoryItem is an explicit-only path. The API caller must have checked
// user confirmation and request generation. This helper verifies the manifest
// generation, store, binding, both object identities, and stable content again.
// Protected versions are authorized here, never by collectHistory.
func (f *Folder) deleteHistoryItem(dir *os.File, id historyID) error {
	if err := f.historyDeleteEntry(dir); err != nil {
		return err
	}
	if err := f.recoverHistoryDeletes(dir); err != nil {
		return err
	}
	m, err := f.readHistoryManifest(dir, id)
	if err != nil {
		return err
	}
	if m.StoreID != f.store.state.StoreID || m.Binding != f.binding ||
		m.ConfirmedGeneration != f.confirmedGeneration {
		return fmt.Errorf("history deletion ID is stale or belongs to another store or root")
	}
	if m.State != "retained" && m.State != "protected-conflict" {
		return fmt.Errorf("history deletion state %q is not explicitly deletable", m.State)
	}
	if _, err = f.inspectHistoryItem(dir, m); err != nil {
		return err
	}
	_, err = f.startHistoryDeletion(dir, m, "explicit")
	return err
}

// recoverHistoryDeletes replays only exact committed deletion sequences. The
// caller holds scanMu then saveMu, guards the current root, resolves G5 before
// entry, and owns dir. The apply intent must be absent: deleting during pending
// G5 could remove history still owned by the group transaction.
func (f *Folder) recoverHistoryDeletes(dir *os.File) error {
	if err := f.historyDeleteEntry(dir); err != nil {
		return err
	}
	entries, err := historyDirectoryEntries(dir)
	if err != nil {
		return err
	}
	ids := make([]historyID, 0)
	for _, entry := range entries {
		leaf := entry.Name()
		if !strings.HasPrefix(leaf, historyDeleteLeafPrefix) {
			continue
		}
		id, parseErr := parseHistoryDeleteLeaf(leaf)
		if parseErr != nil {
			return fmt.Errorf("invalid reserved history deletion marker %q: %w", leaf, parseErr)
		}
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return bytes.Compare(ids[i][:], ids[j][:]) < 0 })

	records := make([]historyDeleteMarker, 0, len(ids))
	for _, id := range ids {
		marker, file, readErr := f.readHistoryDeleteMarker(dir, id)
		if readErr != nil {
			return readErr
		}
		closeErr := file.Close()
		if closeErr != nil {
			return closeErr
		}
		if err := f.validateHistoryDeleteAuthority(marker); err != nil {
			return err
		}
		records = append(records, marker)
	}

	preserved := false
	for _, marker := range records {
		wasPreserved, replayErr := f.replayHistoryDelete(dir, marker)
		if errors.Is(replayErr, errHistoryDeletePreserved) {
			preserved = true
			continue
		}
		if replayErr != nil {
			return replayErr
		}
		preserved = preserved || wasPreserved
	}

	// A deleting manifest without its authorization marker has ambiguous
	// evidence. Never infer authority from a filename or missing object.
	entries, err = historyDirectoryEntries(dir)
	if err != nil {
		return err
	}
	markers := make(map[historyID]struct{}, len(ids))
	for _, id := range ids {
		markers[id] = struct{}{}
	}
	for _, entry := range entries {
		leaf := entry.Name()
		if !strings.HasPrefix(leaf, "manifest") {
			continue
		}
		id, parseErr := parseHistoryManifestLeaf(leaf)
		if parseErr != nil {
			return fmt.Errorf("invalid reserved history manifest leaf %q: %w", leaf, parseErr)
		}
		m, readErr := f.readHistoryManifest(dir, id)
		if readErr != nil {
			return readErr
		}
		if m.State == "deleting" {
			if _, ok := markers[id]; !ok {
				return fmt.Errorf("history manifest %s is deleting without durable authorization", id)
			}
			// The marker may have been removed only after the manifest was
			// removed. A remaining deleting manifest is never complete.
			return fmt.Errorf("history manifest %s remains deleting after replay", id)
		}
	}
	if preserved {
		return errHistoryDeletePreserved
	}
	return nil
}

func (f *Folder) historyDeleteEntry(dir *os.File) error {
	if f == nil || f.store == nil || f.statePath == "" {
		return fmt.Errorf("history deletion requires a folder store and state path")
	}
	if err := validateHistoryDir(dir); err != nil {
		return err
	}
	if f.binding.Path == "" || f.binding.Device == 0 || f.binding.Inode == 0 || f.store.state.StoreID == ([16]byte{}) {
		return fmt.Errorf("history deletion requires a validated root and store")
	}
	var st unix.Stat_t
	if err := unix.Fstat(int(dir.Fd()), &st); err != nil {
		return err
	}
	if f.deviceMap().device(uint64(st.Dev)) != f.binding.Device {
		return fmt.Errorf("history directory is not on the bound root device")
	}
	if _, err := os.Lstat(f.intentPath()); err == nil {
		return fmt.Errorf("history deletion requires resolved apply intent and completed G5")
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("inspect apply intent before history deletion: %w", err)
	}
	return nil
}

func (f *Folder) startHistoryDeletion(dir *os.File, source historyManifest, kind string) (bool, error) {
	if kind != "gc" && kind != "explicit" {
		return false, fmt.Errorf("invalid history deletion authority")
	}
	current, err := f.readHistoryManifest(dir, source.ID)
	if err != nil {
		return false, err
	}
	if !reflect.DeepEqual(current, source) {
		return false, fmt.Errorf("stale history manifest before deletion")
	}
	if current.StoreID != f.store.state.StoreID || current.Binding != f.binding {
		return false, fmt.Errorf("history deletion store or root binding changed")
	}
	if kind == "gc" {
		if current.State != "retained" || current.ConfirmedGeneration != f.confirmedGeneration {
			return false, nil
		}
	} else if current.State != "retained" && current.State != "protected-conflict" {
		return false, fmt.Errorf("history version is not explicitly deletable")
	}
	item, err := f.inspectHistoryItem(dir, current)
	if err != nil {
		return false, err
	}
	if kind == "gc" && item.Changed {
		next := current
		next.State = "protected-conflict"
		if err := f.replaceHistoryManifest(dir, current, next); err != nil {
			return false, err
		}
		return false, nil
	}
	objects, err := historyDeleteObjects(dir, current, f.deviceMap())
	if err != nil {
		return false, err
	}
	if kind == "gc" {
		carrier := objects[len(objects)-1]
		if carrier.Size != current.Before.Size || carrier.Hash != current.Before.Hash || carrier.Exec != current.Before.Exec {
			next := current
			next.State = "protected-conflict"
			if err := f.replaceHistoryManifest(dir, current, next); err != nil {
				return false, err
			}
			return false, nil
		}
	}
	manifestIdentity, err := historyManifestFileIdentity(dir, current.ID, f.deviceMap())
	if err != nil {
		return false, err
	}
	marker := historyDeleteMarker{
		Schema: historyDeleteSchema, ID: current.ID.String(), Kind: kind,
		Original: historyManifestToJSON(current), OriginalManifestIdentity: manifestIdentity,
		Objects: objects,
	}
	if err := marker.validate(); err != nil {
		return false, err
	}
	if err := f.createHistoryDeleteMarker(dir, marker); err != nil {
		return false, err
	}
	deleting := current
	deleting.State = "deleting"
	if err := f.replaceHistoryManifest(dir, current, deleting); err != nil {
		return false, err
	}
	deletingIdentity, err := historyManifestFileIdentity(dir, current.ID, f.deviceMap())
	if err != nil {
		return false, err
	}
	committed := marker
	committed.Committed = true
	committed.ManifestIdentity = deletingIdentity
	if err := f.replaceHistoryDeleteMarker(dir, marker, committed); err != nil {
		return false, err
	}
	if err := f.recoverHistoryDeletes(dir); err != nil {
		if errors.Is(err, errHistoryDeletePreserved) {
			return false, err
		}
		return false, err
	}
	return true, nil
}

func historyDeleteObjects(dir *os.File, m historyManifest, devices deviceMap) ([]historyDeleteObject, error) {
	objects := make([]historyDeleteObject, 0, 2)
	if m.Snapshot != (captureIdentity{}) {
		object, err := inspectHistoryDeleteObject(dir, m.ID.snapshotLeaf(), m.Snapshot, devices)
		if err != nil {
			return nil, fmt.Errorf("inspect history snapshot before deletion: %w", err)
		}
		if object.Size != m.Before.Size || object.Hash != m.Before.Hash || object.Exec {
			return nil, fmt.Errorf("history snapshot differs from its manifest")
		}
		file, err := openRegularAt(dir, object.Leaf, unix.O_RDONLY, 0)
		if err != nil {
			return nil, err
		}
		info, statErr := file.Stat()
		identity, identityErr := identityOfHistoryFile(file, devices)
		leafErr := verifyHistoryLeaf(dir, object.Leaf, file)
		closeErr := file.Close()
		if statErr != nil {
			return nil, statErr
		}
		if identityErr != nil {
			return nil, identityErr
		}
		if identity != m.Snapshot {
			return nil, fmt.Errorf("history snapshot identity changed before deletion")
		}
		if leafErr != nil {
			return nil, leafErr
		}
		if closeErr != nil {
			return nil, closeErr
		}
		if info.Mode().Perm() != 0o600 {
			return nil, fmt.Errorf("history snapshot is not stored mode 0600")
		}
		objects = append(objects, object)
	}
	carrier, err := inspectHistoryDeleteObject(dir, m.ID.carrierLeaf(), m.Carrier, devices)
	if err != nil {
		return nil, fmt.Errorf("inspect history carrier before deletion: %w", err)
	}
	objects = append(objects, carrier)
	return objects, nil
}

func (marker historyDeleteMarker) validate() error {
	if marker.Schema != historyDeleteSchema {
		return fmt.Errorf("unsupported history deletion marker schema")
	}
	id, err := parseHistoryID(marker.ID)
	if err != nil {
		return err
	}
	original, err := historyManifestFromJSON(marker.Original)
	if err != nil {
		return err
	}
	if err = original.validate(); err != nil {
		return err
	}
	if original.ID != id || marker.Original.ID != marker.ID ||
		(original.State != "retained" && original.State != "protected-conflict") ||
		(marker.Kind != "gc" && marker.Kind != "explicit") {
		return fmt.Errorf("invalid history deletion authority identity")
	}
	if marker.Kind == "gc" && original.State != "retained" {
		return fmt.Errorf("automatic deletion cannot authorize protected history")
	}
	if marker.OriginalManifestIdentity.Device != original.Binding.Device || marker.OriginalManifestIdentity.Inode == 0 {
		return fmt.Errorf("invalid original history manifest identity")
	}
	if marker.Committed {
		if marker.ManifestIdentity.Device != original.Binding.Device || marker.ManifestIdentity.Inode == 0 {
			return fmt.Errorf("invalid deleting manifest identity")
		}
	} else if marker.ManifestIdentity != (captureIdentity{}) {
		return fmt.Errorf("uncommitted history deletion has a deleting manifest identity")
	}
	if marker.SnapshotRemoved && (!marker.Committed || original.Snapshot == (captureIdentity{})) {
		return fmt.Errorf("invalid history deletion snapshot progress")
	}
	if marker.CarrierChanged && (!marker.Committed || !marker.SnapshotRemoved || original.Snapshot == (captureIdentity{})) {
		return fmt.Errorf("invalid history deletion carrier-change evidence")
	}
	wantCount := 1
	if original.Snapshot != (captureIdentity{}) {
		wantCount = 2
	}
	if len(marker.Objects) != wantCount {
		return fmt.Errorf("history deletion marker has an incomplete object sequence")
	}
	index := 0
	if original.Snapshot != (captureIdentity{}) {
		snapshot := marker.Objects[0]
		if snapshot.Leaf != id.snapshotLeaf() || snapshot.Identity != original.Snapshot ||
			snapshot.Size != original.Before.Size || snapshot.Hash != original.Before.Hash || snapshot.Exec {
			return fmt.Errorf("history deletion marker snapshot does not match manifest")
		}
		index = 1
	}
	carrier := marker.Objects[index]
	if carrier.Leaf != id.carrierLeaf() || carrier.Identity != original.Carrier || carrier.Size < 0 ||
		!validSHA256(carrier.Hash) || strings.ToLower(carrier.Hash) != carrier.Hash {
		return fmt.Errorf("history deletion marker carrier does not match manifest")
	}
	if marker.Kind == "gc" && (carrier.Size != original.Before.Size || carrier.Hash != original.Before.Hash || carrier.Exec != original.Before.Exec) {
		return fmt.Errorf("automatic deletion marker does not authorize an unchanged carrier")
	}
	for _, object := range marker.Objects {
		if object.Size < 0 || !validSHA256(object.Hash) || strings.ToLower(object.Hash) != object.Hash ||
			object.Identity.Device != original.Binding.Device || object.Identity.Inode == 0 {
			return fmt.Errorf("invalid history deletion object observation")
		}
	}
	return nil
}

func (f *Folder) validateHistoryDeleteAuthority(marker historyDeleteMarker) error {
	if f == nil || f.store == nil {
		return fmt.Errorf("history deletion authority requires a current store")
	}
	original, err := historyManifestFromJSON(marker.Original)
	if err != nil {
		return err
	}
	if original.StoreID != f.store.state.StoreID || original.Binding != f.binding ||
		original.ConfirmedGeneration != f.confirmedGeneration {
		return fmt.Errorf("history deletion marker does not match the current store, root binding, and generation")
	}
	return nil
}

func (f *Folder) replayHistoryDelete(dir *os.File, marker historyDeleteMarker) (bool, error) {
	if err := marker.validate(); err != nil {
		return false, fmt.Errorf("invalid history deletion marker: %w", err)
	}
	if err := f.validateHistoryDeleteAuthority(marker); err != nil {
		return false, err
	}
	id, _ := parseHistoryID(marker.ID)
	original, _ := historyManifestFromJSON(marker.Original)
	current, err := f.readHistoryManifest(dir, id)
	if isHistoryNotExist(err) {
		if !marker.Committed {
			return false, fmt.Errorf("history deletion marker has no committed manifest")
		}
		if original.Snapshot != (captureIdentity{}) && !marker.SnapshotRemoved {
			return false, fmt.Errorf("history manifest disappeared before snapshot removal was committed")
		}
		for _, object := range marker.Objects {
			present, _, checkErr := verifyHistoryDeleteObject(dir, object, f.deviceMap())
			if checkErr != nil {
				return false, checkErr
			}
			if present {
				return false, fmt.Errorf("history manifest is missing while authorized object %q remains", object.Leaf)
			}
		}
		if err := syncHistoryGCDirectory(f, dir); err != nil {
			return false, err
		}
		return false, f.removeHistoryDeleteMarker(dir, marker)
	}
	if err != nil {
		return false, err
	}

	deleting := original
	deleting.State = "deleting"
	conflict := original
	conflict.State = "protected-conflict"
	withoutSnapshot := conflict
	withoutSnapshot.Snapshot = captureIdentity{}

	if original.Snapshot != (captureIdentity{}) && reflect.DeepEqual(current, withoutSnapshot) {
		if !marker.Committed || !marker.SnapshotRemoved || !marker.CarrierChanged {
			return false, fmt.Errorf("protected history transition lacks committed snapshot-removal evidence")
		}
		if err := requireAbsentHistoryObject(dir, id.snapshotLeaf()); err != nil {
			return false, err
		}
		if err := syncHistoryGCDirectory(f, dir); err != nil {
			return false, err
		}
		if _, err := inspectHistoryDeleteObject(dir, id.carrierLeaf(), original.Carrier, f.deviceMap()); err != nil {
			return false, fmt.Errorf("verify protected history carrier after replay: %w", err)
		}
		if err := f.removeHistoryDeleteMarker(dir, marker); err != nil {
			return false, err
		}
		return true, errHistoryDeletePreserved
	}

	switch {
	case reflect.DeepEqual(current, original):
		if marker.Committed {
			if original.State != "protected-conflict" || marker.SnapshotRemoved {
				return false, fmt.Errorf("committed history deletion reverted to its original manifest state")
			}
			identity, identityErr := historyManifestFileIdentity(dir, id, f.deviceMap())
			if identityErr != nil {
				return false, identityErr
			}
			if identity == marker.ManifestIdentity || identity == marker.OriginalManifestIdentity {
				return false, fmt.Errorf("committed protected history state has an unexpected manifest inode")
			}
			if err := f.verifyHistoryDeleteObjectsPresent(dir, marker, true); err != nil {
				return false, err
			}
			return f.clearHistoryDeleteWithoutUnlink(dir, marker, current, true)
		}
		identity, identityErr := historyManifestFileIdentity(dir, id, f.deviceMap())
		if identityErr != nil {
			return false, identityErr
		}
		if identity != marker.OriginalManifestIdentity {
			return false, fmt.Errorf("original history manifest inode changed before deletion commit")
		}
		if err := f.verifyHistoryDeleteObjectsPresent(dir, marker, true); err != nil {
			return false, err
		}
		changed, err := historyDeleteCarrierChanged(dir, marker, f.deviceMap())
		if err != nil {
			return false, err
		}
		return f.clearHistoryDeleteWithoutUnlink(dir, marker, current, changed)

	case reflect.DeepEqual(current, conflict):
		if marker.SnapshotRemoved {
			return false, fmt.Errorf("history manifest retains a snapshot after removal was committed")
		}
		if err := f.verifyHistoryDeleteObjectsPresent(dir, marker, true); err != nil {
			return false, err
		}
		if marker.Committed && original.State == "protected-conflict" {
			return false, fmt.Errorf("committed protected deletion reverted before entering deleting state")
		}
		return f.clearHistoryDeleteWithoutUnlink(dir, marker, current, original.State != "protected-conflict")

	case reflect.DeepEqual(current, deleting):
		if marker.Committed {
			manifestIdentity, identityErr := historyManifestFileIdentity(dir, id, f.deviceMap())
			if identityErr != nil {
				return false, identityErr
			}
			if manifestIdentity != marker.ManifestIdentity {
				return false, fmt.Errorf("deleting history manifest inode changed")
			}
		} else {
			if err := f.verifyHistoryDeleteObjectsPresent(dir, marker, true); err != nil {
				return false, err
			}
			changed, changeErr := historyDeleteCarrierChanged(dir, marker, f.deviceMap())
			if changeErr != nil {
				return false, changeErr
			}
			if changed {
				return f.clearHistoryDeleteWithoutUnlink(dir, marker, current, true)
			}
			manifestIdentity, identityErr := historyManifestFileIdentity(dir, id, f.deviceMap())
			if identityErr != nil {
				return false, identityErr
			}
			committed := marker
			committed.Committed = true
			committed.ManifestIdentity = manifestIdentity
			if err := f.replaceHistoryDeleteMarker(dir, marker, committed); err != nil {
				return false, err
			}
			marker = committed
		}
		return f.replayCommittedHistoryDelete(dir, marker, current)
	default:
		return false, fmt.Errorf("history deletion marker no longer matches its manifest")
	}
}

func (f *Folder) clearHistoryDeleteWithoutUnlink(dir *os.File, marker historyDeleteMarker, current historyManifest, carrierChanged bool) (bool, error) {
	original, err := historyManifestFromJSON(marker.Original)
	if err != nil {
		return false, err
	}
	if marker.SnapshotRemoved {
		return false, fmt.Errorf("cannot clear deletion evidence after snapshot removal")
	}
	if err := f.verifyHistoryDeleteObjectsPresent(dir, marker, true); err != nil {
		return false, err
	}
	preserved := carrierChanged || current.State == "protected-conflict" && original.State != "protected-conflict"
	if current.State == "deleting" {
		next := original
		if preserved {
			next.State = "protected-conflict"
		}
		if err := f.replaceHistoryManifest(dir, current, next); err != nil {
			return false, err
		}
	} else if preserved && current.State != "protected-conflict" {
		next := current
		next.State = "protected-conflict"
		if err := f.replaceHistoryManifest(dir, current, next); err != nil {
			return false, err
		}
	}
	if err := f.removeHistoryDeleteMarker(dir, marker); err != nil {
		return false, err
	}
	if preserved {
		return true, errHistoryDeletePreserved
	}
	return false, nil
}

func historyDeleteCarrierChanged(dir *os.File, marker historyDeleteMarker, devices deviceMap) (bool, error) {
	id, err := parseHistoryID(marker.ID)
	if err != nil {
		return false, err
	}
	expected, err := historyDeleteObjectFor(marker, id.carrierLeaf())
	if err != nil {
		return false, err
	}
	present, actual, err := verifyHistoryDeleteObject(dir, expected, devices)
	if err != nil {
		return false, err
	}
	if !present {
		return false, fmt.Errorf("history carrier disappeared before committed unlink")
	}
	return !sameHistoryDeleteObservation(expected, actual), nil
}

func (f *Folder) replayCommittedHistoryDelete(dir *os.File, marker historyDeleteMarker, deleting historyManifest) (bool, error) {
	id, err := parseHistoryID(marker.ID)
	if err != nil {
		return false, err
	}
	original, err := historyManifestFromJSON(marker.Original)
	if err != nil {
		return false, err
	}
	if original.Snapshot != (captureIdentity{}) {
		snapshot, err := historyDeleteObjectFor(marker, id.snapshotLeaf())
		if err != nil {
			return false, err
		}
		if marker.SnapshotRemoved {
			if err := requireAbsentHistoryObject(dir, snapshot.Leaf); err != nil {
				return false, err
			}
			if err := syncHistoryGCDirectory(f, dir); err != nil {
				return false, err
			}
		} else {
			snapshotFile, snapshotNow, snapshotExists, verifyErr := pinHistoryDeleteObject(dir, snapshot, f.deviceMap())
			if verifyErr != nil {
				return false, verifyErr
			}
			if snapshotExists {
				if !sameHistoryDeleteObservation(snapshot, snapshotNow) {
					_ = snapshotFile.Close()
					return false, fmt.Errorf("history snapshot changed before deletion")
				}
				if err := snapshotFile.Close(); err != nil {
					return false, err
				}
				carrier, carrierErr := historyDeleteObjectFor(marker, id.carrierLeaf())
				if carrierErr != nil {
					return false, carrierErr
				}
				carrierFile, carrierNow, carrierExists, carrierErr := pinHistoryDeleteObject(dir, carrier, f.deviceMap())
				if carrierErr != nil {
					return false, carrierErr
				}
				if !carrierExists {
					return false, fmt.Errorf("history carrier disappeared before its snapshot")
				}
				if !sameHistoryDeleteObservation(carrier, carrierNow) {
					_ = carrierFile.Close()
					if err := f.protectChangedDeletingHistory(dir, marker, deleting); err != nil {
						return false, err
					}
					return true, errHistoryDeletePreserved
				}
				if err := carrierFile.Close(); err != nil {
					return false, err
				}
				if err := unlinkVerifiedHistorySnapshot(dir, snapshot, f.deviceMap()); err != nil {
					return false, err
				}
				if err := syncHistoryGCDirectory(f, dir); err != nil {
					return false, err
				}
			} else if err := syncHistoryGCDirectory(f, dir); err != nil {
				return false, err
			}
			progress := marker
			progress.SnapshotRemoved = true
			if err := f.replaceHistoryDeleteMarker(dir, marker, progress); err != nil {
				return false, err
			}
			marker = progress
		}
	}
	if marker.CarrierChanged {
		if err := f.protectChangedDeletingHistory(dir, marker, deleting); err != nil {
			return false, err
		}
		return true, errHistoryDeletePreserved
	}

	carrier, err := historyDeleteObjectFor(marker, id.carrierLeaf())
	if err != nil {
		return false, err
	}
	carrierFile, carrierNow, carrierExists, err := pinHistoryDeleteObject(dir, carrier, f.deviceMap())
	if err != nil {
		return false, err
	}
	if carrierExists && !sameHistoryDeleteObservation(carrier, carrierNow) {
		if err := carrierFile.Close(); err != nil {
			return false, err
		}
		if err := f.protectChangedDeletingHistory(dir, marker, deleting); err != nil {
			return false, err
		}
		return true, errHistoryDeletePreserved
	}
	if carrierExists {
		if err := verifyHistoryLeaf(dir, carrier.Leaf, carrierFile); err != nil {
			_ = carrierFile.Close()
			return false, err
		}
		if err := unix.Unlinkat(int(dir.Fd()), carrier.Leaf, 0); err != nil {
			_ = carrierFile.Close()
			return false, err
		}
		if err := carrierFile.Close(); err != nil {
			return false, err
		}
	}
	if err := syncHistoryGCDirectory(f, dir); err != nil {
		return false, err
	}
	if err := f.removeHistoryManifestForDelete(dir, deleting, marker.ManifestIdentity); err != nil {
		return false, err
	}
	if err := f.removeHistoryDeleteMarker(dir, marker); err != nil {
		return false, err
	}
	return false, nil
}

func (f *Folder) protectChangedDeletingHistory(dir *os.File, marker historyDeleteMarker, deleting historyManifest) error {
	id, _ := parseHistoryID(marker.ID)
	carrier, err := historyDeleteObjectFor(marker, id.carrierLeaf())
	if err != nil {
		return err
	}
	present, _, err := verifyHistoryDeleteObject(dir, carrier, f.deviceMap())
	if err != nil {
		return err
	}
	if !present {
		return fmt.Errorf("cannot protect a missing history carrier")
	}
	if deleting.Snapshot != (captureIdentity{}) {
		if !marker.SnapshotRemoved {
			protected := deleting
			protected.State = "protected-conflict"
			if err := f.replaceHistoryManifest(dir, deleting, protected); err != nil {
				return err
			}
			return f.removeHistoryDeleteMarker(dir, marker)
		}
		if !marker.CarrierChanged {
			changed := marker
			changed.CarrierChanged = true
			if err := f.replaceHistoryDeleteMarker(dir, marker, changed); err != nil {
				return err
			}
			marker = changed
		}
		protected := deleting
		protected.State = "protected-conflict"
		protected.Snapshot = captureIdentity{}
		if err := f.replaceHistoryManifestAfterSnapshotRemoval(dir, deleting, protected, marker); err != nil {
			return err
		}
		return f.removeHistoryDeleteMarker(dir, marker)
	}
	protected := deleting
	protected.State = "protected-conflict"
	if err := f.replaceHistoryManifest(dir, deleting, protected); err != nil {
		return err
	}
	return f.removeHistoryDeleteMarker(dir, marker)
}

func (f *Folder) verifyHistoryDeleteObjectsPresent(dir *os.File, marker historyDeleteMarker, allowCarrierChange bool) error {
	for _, object := range marker.Objects {
		present, got, err := verifyHistoryDeleteObject(dir, object, f.deviceMap())
		if err != nil {
			return err
		}
		if !present {
			return fmt.Errorf("history deletion object %q disappeared before committed unlink", object.Leaf)
		}
		if !sameHistoryDeleteObservation(object, got) {
			if allowCarrierChange && object.Leaf == historyMustCarrierLeaf(marker) {
				continue
			}
			return fmt.Errorf("history deletion object %q changed before committed unlink", object.Leaf)
		}
	}
	return nil
}

func historyMustCarrierLeaf(marker historyDeleteMarker) string {
	id, _ := parseHistoryID(marker.ID)
	return id.carrierLeaf()
}

func historyDeleteObjectFor(marker historyDeleteMarker, leaf string) (historyDeleteObject, error) {
	for _, object := range marker.Objects {
		if object.Leaf == leaf {
			return object, nil
		}
	}
	return historyDeleteObject{}, fmt.Errorf("history deletion marker does not authorize %q", leaf)
}

func verifyHistoryDeleteObject(dir *os.File, expected historyDeleteObject, devices deviceMap) (bool, historyDeleteObject, error) {
	file, got, exists, err := pinHistoryDeleteObject(dir, expected, devices)
	if err != nil || !exists {
		return exists, got, err
	}
	closeErr := file.Close()
	if closeErr != nil {
		return false, historyDeleteObject{}, closeErr
	}
	return true, got, nil
}

func inspectHistoryDeleteObject(dir *os.File, leaf string, identity captureIdentity, devices deviceMap) (historyDeleteObject, error) {
	file, err := openRegularAt(dir, leaf, unix.O_RDONLY, 0)
	if err != nil {
		return historyDeleteObject{}, err
	}
	defer file.Close()
	hash, info, _, err := stableHash(file)
	if err != nil {
		return historyDeleteObject{}, err
	}
	actual, err := identityOfHistoryFile(file, devices)
	if err != nil {
		return historyDeleteObject{}, err
	}
	if actual != identity {
		return historyDeleteObject{}, fmt.Errorf("history deletion object %q identity differs", leaf)
	}
	if err := verifyHistoryLeaf(dir, leaf, file); err != nil {
		return historyDeleteObject{}, err
	}
	return historyDeleteObject{
		Leaf: leaf, Identity: actual, Size: info.Size(), Hash: hash,
		Exec: info.Mode().Perm()&0o100 != 0,
	}, nil
}

func unlinkVerifiedHistorySnapshot(dir *os.File, expected historyDeleteObject, devices deviceMap) error {
	file, actual, exists, err := pinHistoryDeleteObject(dir, expected, devices)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("history snapshot disappeared before unlink")
	}
	if !sameHistoryDeleteObservation(expected, actual) {
		return errors.Join(fmt.Errorf("history snapshot changed before unlink"), file.Close())
	}
	if err := verifyHistoryLeaf(dir, expected.Leaf, file); err != nil {
		return errors.Join(err, file.Close())
	}
	if err := unix.Unlinkat(int(dir.Fd()), expected.Leaf, 0); err != nil {
		return errors.Join(err, file.Close())
	}
	return file.Close()
}

func pinHistoryDeleteObject(dir *os.File, expected historyDeleteObject, devices deviceMap) (*os.File, historyDeleteObject, bool, error) {
	file, err := openRegularAt(dir, expected.Leaf, unix.O_RDONLY, 0)
	if isHistoryNotExist(err) {
		return nil, historyDeleteObject{}, false, nil
	}
	if err != nil {
		return nil, historyDeleteObject{}, false, err
	}
	hash, info, _, err := stableHash(file)
	if err != nil {
		_ = file.Close()
		return nil, historyDeleteObject{}, false, err
	}
	identity, err := identityOfHistoryFile(file, devices)
	if err != nil {
		_ = file.Close()
		return nil, historyDeleteObject{}, false, err
	}
	if identity != expected.Identity {
		_ = file.Close()
		return nil, historyDeleteObject{}, false, fmt.Errorf("history deletion object %q inode changed", expected.Leaf)
	}
	if strings.HasPrefix(expected.Leaf, "snapshot-") {
		if info.Mode().Perm() != 0o600 {
			_ = file.Close()
			return nil, historyDeleteObject{}, false, fmt.Errorf("history snapshot %q mode changed", expected.Leaf)
		}
	} else if !strings.HasPrefix(expected.Leaf, "carrier-") {
		_ = file.Close()
		return nil, historyDeleteObject{}, false, fmt.Errorf("unrecognized history deletion object %q", expected.Leaf)
	}
	got := historyDeleteObject{
		Leaf: expected.Leaf, Identity: identity, Size: info.Size(), Hash: hash,
		Exec: info.Mode().Perm()&0o100 != 0,
	}
	if err := verifyHistoryLeaf(dir, expected.Leaf, file); err != nil {
		_ = file.Close()
		return nil, historyDeleteObject{}, false, err
	}
	return file, got, true, nil
}

func unlinkHistoryLeafIfIdentity(dir *os.File, leaf string, expected captureIdentity, devices deviceMap) error {
	file, err := openRegularAt(dir, leaf, unix.O_RDONLY, 0)
	if isHistoryNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer file.Close()
	actual, err := identityOfHistoryFile(file, devices)
	if err != nil {
		return err
	}
	if actual != expected {
		return fmt.Errorf("history temporary leaf %q identity changed", leaf)
	}
	if err := verifyHistoryLeaf(dir, leaf, file); err != nil {
		return err
	}
	return unix.Unlinkat(int(dir.Fd()), leaf, 0)
}

func unlinkPinnedHistoryLeaf(dir *os.File, leaf string, file *os.File) error {
	if file == nil {
		return fmt.Errorf("missing pinned history leaf descriptor")
	}
	if err := verifyHistoryLeaf(dir, leaf, file); err != nil {
		if errors.Is(err, unix.ENOENT) || errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	return unix.Unlinkat(int(dir.Fd()), leaf, 0)
}

func sameHistoryDeleteObservation(a, b historyDeleteObject) bool {
	return a.Leaf == b.Leaf && a.Identity == b.Identity && a.Size == b.Size && a.Hash == b.Hash && a.Exec == b.Exec
}

func identityOfHistoryFile(file *os.File, devices deviceMap) (captureIdentity, error) {
	var st unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &st); err != nil {
		return captureIdentity{}, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return captureIdentity{}, fmt.Errorf("history deletion object is not a regular file")
	}
	return captureIdentity{Device: devices.device(uint64(st.Dev)), Inode: uint64(st.Ino)}, nil
}

func requireAbsentHistoryObject(dir *os.File, leaf string) error {
	var st unix.Stat_t
	err := unix.Fstatat(int(dir.Fd()), leaf, &st, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("history object %q reappeared after committed removal", leaf)
}

func (f *Folder) removeHistoryManifestForDelete(dir *os.File, expected historyManifest, identity captureIdentity) error {
	current, err := f.readHistoryManifest(dir, expected.ID)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(current, expected) {
		return fmt.Errorf("history manifest changed before deletion finalization")
	}
	file, err := openRegularAt(dir, expected.ID.manifestLeaf(), unix.O_RDONLY, 0)
	if err != nil {
		return err
	}
	defer file.Close()
	actual, err := identityOfHistoryFile(file, f.deviceMap())
	if err != nil {
		return err
	}
	if actual != identity {
		return fmt.Errorf("deleting history manifest inode changed")
	}
	if err := verifyHistoryLeaf(dir, expected.ID.manifestLeaf(), file); err != nil {
		return err
	}
	current, err = f.readHistoryManifest(dir, expected.ID)
	if err != nil || !reflect.DeepEqual(current, expected) {
		return errors.Join(fmt.Errorf("history manifest changed during deletion finalization"), err)
	}
	if err := unix.Unlinkat(int(dir.Fd()), expected.ID.manifestLeaf(), 0); err != nil {
		return err
	}
	return syncHistoryGCDirectory(f, dir)
}

func historyDirectoryEntries(dir *os.File) ([]os.DirEntry, error) {
	fd, err := unix.Openat(int(dir.Fd()), ".", dirFlags, 0)
	if err != nil {
		return nil, err
	}
	stream := os.NewFile(uintptr(fd), "history deletion stream")
	entries, readErr := stream.ReadDir(-1)
	closeErr := stream.Close()
	if readErr != nil {
		return nil, fmt.Errorf("read history deletion directory: %w", readErr)
	}
	if closeErr != nil {
		return nil, closeErr
	}
	return entries, nil
}

func parseHistoryDeleteLeaf(leaf string) (historyID, error) {
	const suffix = ".json"
	if !strings.HasPrefix(leaf, historyDeleteLeafPrefix) || !strings.HasSuffix(leaf, suffix) {
		return historyID{}, fmt.Errorf("deletion marker leaf is not canonical")
	}
	id, err := parseHistoryID(leaf[len(historyDeleteLeafPrefix) : len(leaf)-len(suffix)])
	if err != nil || historyDeleteLeaf(id) != leaf {
		return historyID{}, fmt.Errorf("deletion marker leaf is not canonical")
	}
	return id, nil
}

func historyDeleteLeaf(id historyID) string { return historyDeleteLeafPrefix + id.String() + ".json" }

func (f *Folder) readHistoryDeleteMarker(dir *os.File, id historyID) (historyDeleteMarker, *os.File, error) {
	file, err := openRegularAt(dir, historyDeleteLeaf(id), unix.O_RDONLY, 0)
	if err != nil {
		return historyDeleteMarker{}, nil, fmt.Errorf("open history deletion marker: %w", err)
	}
	data, err := io.ReadAll(io.LimitReader(file, maxHistoryManifestSize+1))
	if err != nil {
		_ = file.Close()
		return historyDeleteMarker{}, nil, err
	}
	if len(data) > maxHistoryManifestSize || !json.Valid(data) {
		_ = file.Close()
		return historyDeleteMarker{}, nil, fmt.Errorf("malformed history deletion marker")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var marker historyDeleteMarker
	if err := decoder.Decode(&marker); err != nil {
		_ = file.Close()
		return historyDeleteMarker{}, nil, fmt.Errorf("decode history deletion marker: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		_ = file.Close()
		if err == nil {
			return historyDeleteMarker{}, nil, fmt.Errorf("trailing history deletion marker data")
		}
		return historyDeleteMarker{}, nil, err
	}
	if err := marker.validate(); err != nil || marker.ID != id.String() {
		_ = file.Close()
		if err != nil {
			return historyDeleteMarker{}, nil, err
		}
		return historyDeleteMarker{}, nil, fmt.Errorf("history deletion marker ID differs from its leaf")
	}
	if err := verifyHistoryLeaf(dir, historyDeleteLeaf(id), file); err != nil {
		_ = file.Close()
		return historyDeleteMarker{}, nil, err
	}
	return marker, file, nil
}

func (f *Folder) createHistoryDeleteMarker(dir *os.File, marker historyDeleteMarker) error {
	if err := marker.validate(); err != nil {
		return err
	}
	return f.writeHistoryJSONRecord(dir, historyDeleteLeaf(mustHistoryID(marker.ID)), historyDeleteTempPrefix, historyDeletePersistPhase, marker, nil)
}

func (f *Folder) replaceHistoryDeleteMarker(dir *os.File, old, next historyDeleteMarker) error {
	if err := old.validate(); err != nil {
		return err
	}
	if err := next.validate(); err != nil {
		return err
	}
	oldCopy, nextCopy := old, next
	oldCopy.Committed, nextCopy.Committed = false, false
	oldCopy.SnapshotRemoved, nextCopy.SnapshotRemoved = false, false
	oldCopy.CarrierChanged, nextCopy.CarrierChanged = false, false
	oldCopy.ManifestIdentity, nextCopy.ManifestIdentity = captureIdentity{}, captureIdentity{}
	if !reflect.DeepEqual(oldCopy, nextCopy) ||
		(next.Committed && !old.Committed && next.ManifestIdentity == (captureIdentity{})) ||
		(next.Committed == old.Committed && next.ManifestIdentity != old.ManifestIdentity) ||
		(next.SnapshotRemoved && !old.SnapshotRemoved && !next.Committed) ||
		(!next.SnapshotRemoved && old.SnapshotRemoved) ||
		(next.CarrierChanged && !old.CarrierChanged && (!next.Committed || !next.SnapshotRemoved)) ||
		(!next.CarrierChanged && old.CarrierChanged) {
		return fmt.Errorf("history deletion marker replacement changes immutable authorization")
	}
	if next.Committed && !old.Committed && next.SnapshotRemoved {
		return fmt.Errorf("history deletion marker cannot commit snapshot progress with authority")
	}
	return f.writeHistoryJSONRecord(dir, historyDeleteLeaf(mustHistoryID(old.ID)), historyDeleteTempPrefix, historyDeletePersistPhase, next, &old)
}

func mustHistoryID(s string) historyID {
	id, _ := parseHistoryID(s)
	return id
}

func (f *Folder) removeHistoryDeleteMarker(dir *os.File, expected historyDeleteMarker) error {
	id := mustHistoryID(expected.ID)
	current, file, err := f.readHistoryDeleteMarker(dir, id)
	if err != nil {
		return err
	}
	defer file.Close()
	if !reflect.DeepEqual(current, expected) {
		return fmt.Errorf("stale history deletion marker")
	}
	if err := unlinkPinnedHistoryLeaf(dir, historyDeleteLeaf(id), file); err != nil {
		return err
	}
	return syncHistoryGCDirectory(f, dir)
}

func (f *Folder) writeHistoryJSONRecord(dir *os.File, target, tempPrefix, phase string, value any, old *historyDeleteMarker) error {
	if err := validateHistoryDir(dir); err != nil {
		return err
	}
	leaf, temp, _, err := f.writeHistoryTempJSON(dir, tempPrefix, phase, value)
	if err != nil {
		return err
	}
	installed := false
	defer func() {
		if !installed {
			_ = unlinkPinnedHistoryLeaf(dir, leaf, temp)
		}
		_ = temp.Close()
	}()

	if old == nil {
		if err := verifyHistoryLeaf(dir, leaf, temp); err != nil {
			return err
		}
		if err := renameNoReplace(dir, leaf, dir, target); err != nil {
			return err
		}
	} else {
		id := mustHistoryID(old.ID)
		current, pinned, readErr := f.readHistoryDeleteMarker(dir, id)
		if readErr != nil {
			return readErr
		}
		defer pinned.Close()
		if !reflect.DeepEqual(current, *old) {
			return fmt.Errorf("stale history deletion marker")
		}
		if err := verifyHistoryLeaf(dir, target, pinned); err != nil {
			return err
		}
		if err := verifyHistoryLeaf(dir, leaf, temp); err != nil {
			return err
		}
		if err := unix.Renameat(int(dir.Fd()), leaf, int(dir.Fd()), target); err != nil {
			return err
		}
	}
	installed = true
	if err := temp.Close(); err != nil {
		return err
	}
	return syncHistoryGCDirectory(f, dir)
}

func (f *Folder) writeHistoryTempJSON(dir *os.File, prefix, phase string, value any) (string, *os.File, captureIdentity, error) {
	marshal := f.persistHooks.marshal
	if marshal == nil {
		marshal = json.Marshal
	}
	data, err := marshal(value)
	if err != nil {
		return "", nil, captureIdentity{}, err
	}
	if len(data) > maxHistoryManifestSize {
		return "", nil, captureIdentity{}, fmt.Errorf("history persistence record is too large")
	}
	token, err := newHistoryID()
	if err != nil {
		return "", nil, captureIdentity{}, err
	}
	leaf := prefix + token.String() + ".tmp"
	file, err := openRegularAt(dir, leaf, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL, 0o600)
	if err != nil {
		return "", nil, captureIdentity{}, err
	}
	identity, err := identityOfHistoryFile(file, f.deviceMap())
	if err != nil {
		_ = file.Close()
		return "", nil, captureIdentity{}, err
	}
	keep := false
	defer func() {
		if !keep {
			_ = unlinkPinnedHistoryLeaf(dir, leaf, file)
			_ = file.Close()
		}
	}()
	n, err := f.persistHooks.write(phase, leaf, file, data)
	if err != nil {
		return "", nil, captureIdentity{}, err
	}
	if n != len(data) {
		return "", nil, captureIdentity{}, io.ErrShortWrite
	}
	if err := f.persistHooks.durableFile(file, phase); err != nil {
		return "", nil, captureIdentity{}, err
	}
	keep = true
	return leaf, file, identity, nil
}

func (f *Folder) readHistoryGCCursor(dir *os.File) (int64, captureIdentity, bool, error) {
	file, err := openRegularAt(dir, historyGCCursorLeaf, unix.O_RDONLY, 0)
	if isHistoryNotExist(err) {
		return 0, captureIdentity{}, false, nil
	}
	if err != nil {
		return 0, captureIdentity{}, false, fmt.Errorf("open history GC cursor: %w", err)
	}
	data, readErr := io.ReadAll(io.LimitReader(file, 1025))
	identity, identityErr := identityOfHistoryFile(file, f.deviceMap())
	closeErr := file.Close()
	if readErr != nil || identityErr != nil || closeErr != nil {
		return 0, captureIdentity{}, false, errors.Join(readErr, identityErr, closeErr)
	}
	if len(data) > 1024 || !json.Valid(data) {
		return 0, captureIdentity{}, false, fmt.Errorf("malformed history GC cursor")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var cursor historyGCCursor
	if err := decoder.Decode(&cursor); err != nil {
		return 0, captureIdentity{}, false, fmt.Errorf("decode history GC cursor: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return 0, captureIdentity{}, false, fmt.Errorf("trailing history GC cursor data")
		}
		return 0, captureIdentity{}, false, err
	}
	if cursor.Schema != historyGCCursorSchema || cursor.LastSuccessfulGC <= 0 {
		return 0, captureIdentity{}, false, fmt.Errorf("invalid history GC cursor")
	}
	return cursor.LastSuccessfulGC, identity, true, nil
}

func (f *Folder) writeHistoryGCCursor(dir *os.File, expected int64, expectedIdentity captureIdentity, hadCursor bool, next int64) error {
	if next <= 0 {
		return fmt.Errorf("invalid history GC cursor timestamp")
	}
	current, identity, exists, err := f.readHistoryGCCursor(dir)
	if err != nil {
		return err
	}
	if exists != hadCursor || (exists && (current != expected || identity != expectedIdentity)) {
		return fmt.Errorf("history GC cursor changed during collection")
	}
	cursor := historyGCCursor{Schema: historyGCCursorSchema, LastSuccessfulGC: next}
	leaf, temp, _, err := f.writeHistoryTempJSON(dir, historyGCTempPrefix, historyGCCursorPhase, cursor)
	if err != nil {
		return err
	}
	installed := false
	defer func() {
		if !installed {
			_ = unlinkPinnedHistoryLeaf(dir, leaf, temp)
		}
		_ = temp.Close()
	}()
	if hadCursor {
		file, openErr := openRegularAt(dir, historyGCCursorLeaf, unix.O_RDONLY, 0)
		if openErr != nil {
			return openErr
		}
		defer file.Close()
		actual, idErr := identityOfHistoryFile(file, f.deviceMap())
		if idErr != nil {
			return idErr
		}
		last, _, existsNow, cursorErr := f.readHistoryGCCursor(dir)
		if cursorErr != nil || !existsNow || last != expected || actual != expectedIdentity {
			return errors.Join(fmt.Errorf("history GC cursor changed before replacement"), cursorErr)
		}
		if err := verifyHistoryLeaf(dir, historyGCCursorLeaf, file); err != nil {
			return err
		}
		if err := verifyHistoryLeaf(dir, leaf, temp); err != nil {
			return err
		}
		if err := unix.Renameat(int(dir.Fd()), leaf, int(dir.Fd()), historyGCCursorLeaf); err != nil {
			return err
		}
	} else {
		if err := verifyHistoryLeaf(dir, leaf, temp); err != nil {
			return err
		}
		if err := renameNoReplace(dir, leaf, dir, historyGCCursorLeaf); err != nil {
			return err
		}
	}
	installed = true
	if err := temp.Close(); err != nil {
		return err
	}
	return syncHistoryGCDirectory(f, dir)
}

func syncHistoryGCDirectory(f *Folder, dir *os.File) error {
	if f.persistHooks.syncDir != nil {
		return f.persistHooks.syncDir(dir)
	}
	return f.persistHooks.fsyncOnly(dir, historyGCCursorPhase)
}

func historyManifestFileIdentity(dir *os.File, id historyID, devices deviceMap) (captureIdentity, error) {
	leaf := id.manifestLeaf()
	file, err := openRegularAt(dir, leaf, unix.O_RDONLY, 0)
	if err != nil {
		return captureIdentity{}, err
	}
	defer file.Close()
	identity, err := identityOfHistoryFile(file, devices)
	if err != nil {
		return captureIdentity{}, err
	}
	if err := verifyHistoryLeaf(dir, leaf, file); err != nil {
		return captureIdentity{}, err
	}
	return identity, nil
}
