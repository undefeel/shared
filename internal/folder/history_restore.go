package folder

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"reflect"
	"strconv"
	"strings"
	"unicode/utf8"

	"golang.org/x/sys/unix"
	"golang.org/x/text/unicode/norm"
)

const historyRestoreNameAttempts = 32

type historyRestorePreflight struct {
	manifest historyManifest
	size     int64
}

type historyRestoreParent struct {
	path     string
	dir      *os.File
	identity captureIdentity
}

type historyFileObservation struct {
	info     os.FileInfo
	state    scanStat
	identity captureIdentity
	hash     string
}

// RestoreHistory exports one pinned history object to a new visible sibling.
// It never changes the history manifest or the synchronized index.
func (f *Folder) RestoreHistory(ctx context.Context, generation uint64, id, variant string) (name string, retErr error) {
	if ctx == nil {
		return "", historyErrorf(HistoryInvalid, "context is nil")
	}
	parsedID, err := parseHistoryID(id)
	if err != nil {
		return "", historyError(HistoryInvalid, "history ID is invalid", err)
	}
	if variant != "original" && variant != "snapshot" {
		return "", historyErrorf(HistoryInvalid, "history variant must be original or snapshot")
	}
	preflight, err := f.historyRestorePreflight(ctx, generation, parsedID, variant)
	if err != nil {
		return "", err
	}

	receipt, err := f.reserveHistory(ctx, nil, preflight.size)
	if err != nil {
		return "", err
	}
	releaseStage, err := f.reserveStaging(ctx, preflight.size)
	if err != nil {
		f.releaseHistoryReservation(receipt)
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return "", historyError(HistoryUnavailable, "history restore was canceled while reserving staging", err)
		}
		return "", historyError(HistoryCapacity, "history restore could not reserve staging capacity", err)
	}

	unlock, err := f.lockHistoryRequest(ctx, generation)
	if err != nil {
		releaseStage()
		f.releaseHistoryReservation(receipt)
		return "", err
	}
	settled := false
	defer func() {
		unlock()
		releaseStage()
		if !settled {
			f.releaseHistoryReservation(receipt)
		}
	}()

	if err = ctx.Err(); err != nil {
		return "", historyError(HistoryUnavailable, "history restore was canceled", err)
	}
	historyDir, err := f.openHistoryDir(false)
	if err != nil {
		return "", historyError(HistoryUnavailable, "history directory is unavailable", err)
	}
	defer historyDir.Close()
	manifest, err := f.readHistoryManifest(historyDir, parsedID)
	if errors.Is(err, os.ErrNotExist) {
		return "", historyError(HistoryStale, "history ID is no longer available", err)
	}
	if err != nil {
		return "", historyError(HistoryUnavailable, "history manifest is unavailable", err)
	}
	if manifest.ConfirmedGeneration != generation || manifest.Binding != f.binding || manifest.StoreID != f.store.state.StoreID {
		return "", historyErrorf(HistoryStale, "history ID belongs to another generation")
	}
	if manifest.State == "deleting" {
		return "", historyErrorf(HistoryUnavailable, "history entry has an unresolved deletion")
	}
	if !sameHistoryManifest(manifest, preflight.manifest) {
		return "", historyErrorf(HistoryStale, "history entry changed during restore admission")
	}
	if historyRootPath(manifest.Before.Name) {
		return "", historyErrorf(HistoryUnavailable, "history entry names the reserved history directory")
	}

	sourceLeaf, expectedIdentity, expectedHash := historyRestoreObject(manifest, variant)
	if variant == "snapshot" && expectedIdentity == (captureIdentity{}) {
		return "", historyErrorf(HistoryUnavailable, "the requested snapshot is not available")
	}
	source, err := openRegularAt(historyDir, sourceLeaf, unix.O_RDONLY, 0)
	if err != nil {
		return "", historyError(HistoryUnavailable, "history object is unavailable", err)
	}
	defer source.Close()
	observation, err := observeHistoryFile(ctx, source, expectedIdentity, f.deviceMap())
	if err != nil {
		return "", historyError(HistoryUnavailable, "history object failed identity, stability, or hash validation", err)
	}
	if variant == "snapshot" {
		if observation.info.Mode().Perm() != 0o600 || observation.info.Size() != manifest.Before.Size || observation.hash != manifest.Before.Hash {
			return "", historyErrorf(HistoryUnavailable, "the promised snapshot does not match the captured bytes")
		}
		expectedHash = manifest.Before.Hash
	} else {
		expectedHash = observation.hash
	}
	if observation.info.Size() > preflight.size {
		return "", historyErrorf(HistoryCapacity, "the retained carrier grew after restore admission")
	}
	if err = ctx.Err(); err != nil {
		return "", historyError(HistoryUnavailable, "history restore was canceled", err)
	}

	parentDisk := manifest.Before.Disk
	if parentDisk == "" {
		parentDisk = manifest.Before.Name
	}
	parentDisk = path.Dir(parentDisk)
	parents, err := openHistoryRestoreParent(f.root, parentDisk, f.binding.Device)
	if err != nil {
		return "", historyError(HistoryUnavailable, "restore parent is unsafe or unavailable", err)
	}
	defer closeHistoryRestoreParents(parents)
	parent := parents[len(parents)-1].dir
	canonicalParent := path.Dir(manifest.Before.Name)
	if canonicalParent == "." {
		canonicalParent = ""
	}
	originalDiskLeaf := path.Base(manifest.Before.Disk)
	if manifest.Before.Disk == "" {
		originalDiskLeaf = path.Base(manifest.Before.Name)
	}

	copyBefore := FileInfo{
		Size: observation.info.Size(), ModTime: observation.info.ModTime().UnixNano(),
		Exec: observation.info.Mode().Perm()&0o100 != 0, Hash: observation.hash,
	}
	outputExec := copyBefore.Exec
	if variant == "snapshot" {
		outputExec = manifest.Before.Exec
	}
	stage, stageLeaf, err := prepareHistoryRestoreStage(ctx, source, parent, parsedID, copyBefore, f.persistHooks.writeAccounting)
	if err != nil {
		return "", historyError(HistoryUnavailable, "restore staging failed", err)
	}
	var stageFence scanStat
	defer func() {
		if stage == nil {
			return
		}
		if cleanupErr := removeHistoryClone(parent, stageLeaf, stage); cleanupErr != nil {
			retErr = errors.Join(retErr, historyError(HistoryUnavailable, "private restore stage could not be removed", cleanupErr))
		}
		if closeErr := stage.Close(); closeErr != nil {
			retErr = errors.Join(retErr, historyError(HistoryUnavailable, "restore stage close failed", closeErr))
		}
	}()

	stageObservation, err := observeHistoryFile(ctx, stage, captureIdentity{}, f.deviceMap())
	if err != nil {
		return "", historyError(HistoryUnavailable, "restore stage failed stability validation", err)
	}
	if stageObservation.identity == observation.identity || stageObservation.info.Size() != observation.info.Size() || stageObservation.hash != expectedHash {
		return "", historyErrorf(HistoryUnavailable, "restore stage does not contain an independent verified copy")
	}
	if err = stage.Chmod(incomingMode(0, false, outputExec)); err != nil {
		return "", historyError(HistoryUnavailable, "restore executable mode could not be applied", err)
	}
	stageFence, err = verifyHistoryRestoreStage(ctx, parent, stageLeaf, stage, stageObservation.identity, observation.info.Size(), expectedHash, outputExec, scanStat{}, f.deviceMap())
	if err != nil {
		return "", historyError(HistoryUnavailable, "restore stage failed post-mode verification", err)
	}
	if err = ctx.Err(); err != nil {
		return "", historyError(HistoryUnavailable, "history restore was canceled", err)
	}
	if err = f.persistHooks.durableFile(stage, "history-restore"); err != nil {
		return "", historyError(HistoryUnavailable, "restore stage could not be durably flushed", err)
	}
	stageFence, err = verifyHistoryRestoreStage(ctx, parent, stageLeaf, stage, stageObservation.identity, observation.info.Size(), expectedHash, outputExec, stageFence, f.deviceMap())
	if err != nil {
		return "", historyError(HistoryUnavailable, "restore stage changed during durable flush", err)
	}

	for attempt := 0; attempt < historyRestoreNameAttempts; attempt++ {
		canonicalLeaf := historyRestoreLeaf(path.Base(manifest.Before.Name), parsedID, attempt)
		canonicalName := canonicalLeaf
		if canonicalParent != "" {
			canonicalName = path.Join(canonicalParent, canonicalLeaf)
		}
		if !validName(canonicalName) || historyRootPath(canonicalName) {
			return "", historyErrorf(HistoryUnavailable, "restore name is not a valid synchronized path")
		}
		if f.Ignored(canonicalName) {
			continue
		}
		diskLeaf := canonicalLeaf
		if originalDiskLeaf != norm.NFC.String(originalDiskLeaf) {
			diskLeaf = norm.NFD.String(canonicalLeaf)
		}
		if restoreLeafOccupied(parent, canonicalLeaf) {
			continue
		}
		if err = ctx.Err(); err != nil {
			return "", historyError(HistoryUnavailable, "history restore was canceled", err)
		}
		if err = verifyHistoryLeaf(historyDir, sourceLeaf, source); err != nil {
			return "", historyError(HistoryUnavailable, "retained source identity changed before restore verification", err)
		}
		sourceAfter, sourceErr := observeHistoryFile(ctx, source, expectedIdentity, f.deviceMap())
		if sourceErr != nil || sourceAfter.hash != observation.hash || sourceAfter.state != observation.state {
			return "", historyError(HistoryUnavailable, "retained source changed during restore", sourceErr)
		}
		if err = verifyHistoryLeaf(historyDir, sourceLeaf, source); err != nil {
			return "", historyError(HistoryUnavailable, "retained source identity changed during final verification", err)
		}
		stageFence, err = verifyHistoryRestoreStage(ctx, parent, stageLeaf, stage, stageObservation.identity, observation.info.Size(), expectedHash, outputExec, stageFence, f.deviceMap())
		if err != nil {
			return "", historyError(HistoryUnavailable, "restore stage changed during final source verification", err)
		}
		currentManifest, manifestErr := f.readHistoryManifest(historyDir, parsedID)
		if manifestErr != nil || !sameHistoryManifest(currentManifest, manifest) {
			return "", historyError(HistoryStale, "history entry changed before restore publish", manifestErr)
		}
		if err = verifyHistoryRestoreParent(f.root, parents, f.rootIdentity()); err != nil {
			return "", historyError(HistoryUnavailable, "restore parent changed before publish", err)
		}
		if err = verifyHistoryDirStillActive(f, historyDir); err != nil {
			return "", historyError(HistoryUnavailable, "history directory changed before publish", err)
		}
		if err = verifyHistoryLeaf(parent, stageLeaf, stage); err != nil {
			return "", historyError(HistoryUnavailable, "restore stage identity changed before publish", err)
		}
		if err = ctx.Err(); err != nil {
			return "", historyError(HistoryUnavailable, "history restore was canceled", err)
		}
		if err = f.CheckRead(generation); err != nil {
			return "", historyReadError(err)
		}
		if err = f.revalidateHistoryReservationLocked(ctx, receipt, stageObservation.info.Size()); err != nil {
			return "", err
		}
		if err = f.pendingHistoryIntentLocked(); err != nil {
			return "", historyError(HistoryUnavailable, "pending recovery blocks restore publish", err)
		}
		if err = f.guardRootWithSaveLock(true); err != nil {
			return "", historyError(HistoryUnavailable, "active root changed before restore publish", err)
		}
		if err = ctx.Err(); err != nil {
			return "", historyError(HistoryUnavailable, "history restore was canceled", err)
		}
		err = renameNoReplace(parent, stageLeaf, parent, diskLeaf)
		if errors.Is(err, unix.EEXIST) {
			continue
		}
		if err != nil {
			return "", historyError(HistoryUnavailable, "restore file could not be published without replacement", err)
		}
		name = canonicalName
		settleVisibleRestore := func() error {
			// Publication cannot be rolled back safely; reconcile its physical
			// reservation even when the request context is canceled.
			if err := f.settleHistoryReservationLocked(context.Background(), receipt, nil); err != nil {
				return err
			}
			settled = true
			return nil
		}
		closeErr := stage.Close()
		stage = nil
		if closeErr != nil {
			visibleErr := historyError(HistoryUnavailable, "restored file is visible but descriptor close was uncertain", closeErr)
			if reconcileErr := settleVisibleRestore(); reconcileErr != nil {
				visibleErr = errors.Join(visibleErr, reconcileErr)
			}
			return name, visibleErr
		}
		if err = syncHistoryRestoreParents(f, parents); err != nil {
			visibleErr := historyError(HistoryUnavailable, "restored file is visible but directory durability is uncertain", err)
			if reconcileErr := settleVisibleRestore(); reconcileErr != nil {
				visibleErr = errors.Join(visibleErr, reconcileErr)
			}
			return name, visibleErr
		}
		if err = settleVisibleRestore(); err != nil {
			return name, historyError(HistoryUnavailable, "restored file is durable but capacity settlement failed", err)
		}
		if err = ctx.Err(); err != nil {
			return name, historyError(HistoryUnavailable, "restored file is durable but the request was canceled before confirmation", err)
		}
		return name, nil
	}
	return "", historyErrorf(HistoryUnavailable, "no collision-free restore name was available")
}

func verifyHistoryRestoreStage(ctx context.Context, parent *os.File, leaf string, stage *os.File, expectedIdentity captureIdentity, expectedSize int64, expectedHash string, exec bool, previous scanStat, devices deviceMap) (scanStat, error) {
	if err := ctx.Err(); err != nil {
		return scanStat{}, err
	}
	if err := verifyHistoryLeaf(parent, leaf, stage); err != nil {
		return scanStat{}, err
	}
	info, err := stage.Stat()
	if err != nil {
		return scanStat{}, err
	}
	state := scanStatFromInfo(info)
	identity := captureIdentity{Device: devices.device(state.dev), Inode: state.ino}
	wantMode := incomingMode(0, false, exec)
	if !info.Mode().IsRegular() || identity != expectedIdentity || info.Size() != expectedSize ||
		info.Mode().Perm() != wantMode || info.Mode()&(os.ModeSetuid|os.ModeSetgid|os.ModeSticky) != 0 {
		return scanStat{}, errors.New("restore stage identity, size, or executable mode is invalid")
	}
	if previous != (scanStat{}) && state == previous {
		return state, nil
	}
	observation, err := observeHistoryFile(ctx, stage, expectedIdentity, devices)
	if err != nil {
		return scanStat{}, err
	}
	if observation.info.Size() != expectedSize || observation.hash != expectedHash ||
		observation.info.Mode().Perm() != wantMode ||
		observation.info.Mode()&(os.ModeSetuid|os.ModeSetgid|os.ModeSticky) != 0 {
		return scanStat{}, errors.New("restore stage bytes or executable mode differ from expected content")
	}
	if err := verifyHistoryLeaf(parent, leaf, stage); err != nil {
		return scanStat{}, err
	}
	return observation.state, nil
}

func (f *Folder) historyRestorePreflight(ctx context.Context, generation uint64, id historyID, variant string) (historyRestorePreflight, error) {

	var result historyRestorePreflight
	unlock, err := f.lockHistoryRequest(ctx, generation)
	if err != nil {
		return result, err
	}
	defer unlock()
	dir, err := f.openHistoryDir(false)
	if err != nil {
		return result, historyError(HistoryUnavailable, "history directory is unavailable", err)
	}
	defer dir.Close()
	manifest, err := f.readHistoryManifest(dir, id)
	if errors.Is(err, os.ErrNotExist) {
		return result, historyError(HistoryStale, "history ID is no longer available", err)
	}
	if err != nil {
		return result, historyError(HistoryUnavailable, "history manifest is unavailable", err)
	}
	if manifest.ConfirmedGeneration != generation || manifest.Binding != f.binding || manifest.StoreID != f.store.state.StoreID {
		return result, historyErrorf(HistoryStale, "history ID belongs to another generation")
	}
	if manifest.State == "deleting" {
		return result, historyErrorf(HistoryUnavailable, "history entry has an unresolved deletion")
	}
	leaf, identity, _ := historyRestoreObject(manifest, variant)
	if variant == "snapshot" && identity == (captureIdentity{}) {
		return result, historyErrorf(HistoryUnavailable, "the requested snapshot is not available")
	}
	file, err := openRegularAt(dir, leaf, unix.O_RDONLY, 0)
	if err != nil {
		return result, historyError(HistoryUnavailable, "history object is unavailable", err)
	}
	info, statErr := file.Stat()
	var actual captureIdentity
	if statErr == nil {
		state := scanStatFromInfo(info)
		actual = captureIdentity{Device: f.deviceMap().device(state.dev), Inode: state.ino}
	}
	closeErr := file.Close()
	if statErr != nil {
		return result, historyError(HistoryUnavailable, "history object identity is unavailable", statErr)
	}
	if closeErr != nil {
		return result, historyError(HistoryUnavailable, "history object descriptor close failed", closeErr)
	}
	if actual != identity || info.Size() < 0 {
		return result, historyErrorf(HistoryUnavailable, "history object identity does not match its manifest")
	}
	return historyRestorePreflight{manifest: manifest, size: info.Size()}, nil
}

func historyRestoreObject(manifest historyManifest, variant string) (string, captureIdentity, string) {
	if variant == "snapshot" {
		return manifest.ID.snapshotLeaf(), manifest.Snapshot, manifest.Before.Hash
	}
	return manifest.ID.carrierLeaf(), manifest.Carrier, ""
}

func sameHistoryManifest(a, b historyManifest) bool {
	return reflect.DeepEqual(a, b)
}

func observeHistoryFile(ctx context.Context, file *os.File, expected captureIdentity, devices deviceMap) (historyFileObservation, error) {
	before, err := file.Stat()
	if err != nil {
		return historyFileObservation{}, err
	}
	if !before.Mode().IsRegular() || before.Size() < 0 {
		return historyFileObservation{}, fmt.Errorf("history source is not a regular file")
	}
	stateBefore := scanStatFromInfo(before)
	identity := captureIdentity{Device: devices.device(stateBefore.dev), Inode: stateBefore.ino}
	if expected != (captureIdentity{}) && identity != expected {
		return historyFileObservation{}, fmt.Errorf("history object identity differs from its manifest")
	}
	h := sha256.New()
	n, err := io.Copy(h, historyContextReader{ctx: ctx, reader: io.NewSectionReader(file, 0, before.Size())})
	if err != nil {
		return historyFileObservation{}, err
	}
	if n != before.Size() {
		return historyFileObservation{}, io.ErrUnexpectedEOF
	}
	after, err := file.Stat()
	if err != nil {
		return historyFileObservation{}, err
	}
	stateAfter := scanStatFromInfo(after)
	if !after.Mode().IsRegular() || stateAfter != stateBefore {
		return historyFileObservation{}, errors.New("history object changed while hashing")
	}
	return historyFileObservation{
		info: after, state: stateAfter, identity: identity, hash: hex.EncodeToString(h.Sum(nil)),
	}, nil
}

type historyContextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r historyContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}

func prepareHistoryRestoreStage(ctx context.Context, source, parent *os.File, id historyID, before FileInfo, accounting *folderWriteAccounting) (*os.File, string, error) {
	for attempt := 0; attempt < 8; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, "", err
		}
		leaf := tmpPrefix + "history-restore-" + id.String()[:12] + "-" + captureToken()
		stage, err := cloneHistorySnapshotWithAccounting(source, parent, leaf, before, accounting)
		if err == nil && stage != nil {
			return stage, leaf, nil
		}
		if err != nil {
			if errors.Is(err, unix.EEXIST) {
				continue
			}
			return nil, "", err
		}
		stage, err = openRegularAt(parent, leaf, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL, 0o600)
		if errors.Is(err, unix.EEXIST) {
			continue
		}
		if err != nil {
			return nil, "", err
		}
		if err = copyHistoryRestoreStage(ctx, source, stage, before.Size, accounting); err != nil {
			_ = removeHistoryClone(parent, leaf, stage)
			_ = stage.Close()
			return nil, "", err
		}
		return stage, leaf, nil
	}
	return nil, "", errors.New("could not reserve a private restore stage")
}

func historyRestoreLeaf(original string, id historyID, attempt int) string {
	leaf := norm.NFC.String(path.Base(original))
	extension := clipCapture(path.Ext(leaf), 32)
	base := strings.TrimSuffix(leaf, path.Ext(leaf))
	if base == "" {
		base = "restored"
	}
	suffix := "-restored-" + id.String()[:12]
	if attempt > 0 {
		suffix += "-" + strconv.Itoa(attempt+1)
	}
	maxBase := 255 - len(suffix) - len(extension)
	if maxBase < 1 {
		extension = ""
		maxBase = 255 - len(suffix)
	}
	base = clipCapture(base, maxBase)
	if base == "" {
		base = "r"
	}
	return norm.NFC.String(base + suffix + extension)
}

func restoreLeafOccupied(parent *os.File, canonicalLeaf string) bool {
	fd, err := unix.Openat(int(parent.Fd()), ".", dirFlags, 0)
	if err != nil {
		return true
	}
	stream := os.NewFile(uintptr(fd), "restore collision check")
	entries, readErr := stream.ReadDir(-1)
	closeErr := stream.Close()
	if readErr != nil || closeErr != nil {
		return true
	}
	want := norm.NFC.String(canonicalLeaf)
	for _, entry := range entries {
		if norm.NFC.String(entry.Name()) == want || strings.EqualFold(norm.NFC.String(entry.Name()), want) {
			return true
		}
	}
	return false
}

func openHistoryRestoreParent(root *rootFS, relative string, device uint64) ([]historyRestoreParent, error) {
	if root == nil || root.root == nil || (relative != "." && !diskName(relative)) {
		return nil, errors.New("invalid restore parent path")
	}
	rootDir, err := root.openDir(".", false)
	if err != nil {
		return nil, err
	}
	rootInfo, err := rootDir.Stat()
	if err != nil {
		rootDir.Close()
		return nil, err
	}
	rootState := scanStatFromInfo(rootInfo)
	if root.device(rootState.dev) != device {
		rootDir.Close()
		return nil, errors.New("restore root device changed")
	}
	parents := []historyRestoreParent{{path: ".", dir: rootDir, identity: captureIdentity{Device: root.device(rootState.dev), Inode: rootState.ino}}}
	if relative == "." {
		return parents, nil
	}
	actualPath := ""
	for _, requested := range strings.Split(relative, "/") {
		if requested == "" || requested == "." || requested == ".." || !utf8.ValidString(requested) {
			closeHistoryRestoreParents(parents)
			return nil, errors.New("invalid restore parent component")
		}
		current := parents[len(parents)-1].dir
		actualComponent, err := restoreDirectoryComponent(current, requested)
		if err != nil {
			closeHistoryRestoreParents(parents)
			return nil, err
		}
		if actualPath == "" {
			actualPath = actualComponent
		} else {
			actualPath = path.Join(actualPath, actualComponent)
		}
		dir, err := root.openDir(actualPath, false)
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOENT) {
			dir, err = root.openDir(actualPath, true)
		}
		if err != nil {
			closeHistoryRestoreParents(parents)
			return nil, err
		}
		info, err := dir.Stat()
		if err != nil {
			dir.Close()
			closeHistoryRestoreParents(parents)
			return nil, err
		}
		state := scanStatFromInfo(info)
		if !info.IsDir() || root.device(state.dev) != device {
			dir.Close()
			closeHistoryRestoreParents(parents)
			return nil, errors.New("restore parent crosses a mount or is not a directory")
		}
		parentIdentity, err := historyDirEntryIdentity(current, actualComponent, root.devices)
		if err != nil || parentIdentity != (captureIdentity{Device: root.device(state.dev), Inode: state.ino}) {
			dir.Close()
			closeHistoryRestoreParents(parents)
			if err != nil {
				return nil, err
			}
			return nil, errors.New("restore parent changed while opening")
		}
		parents = append(parents, historyRestoreParent{path: actualPath, dir: dir, identity: parentIdentity})
	}
	return parents, nil
}

func restoreDirectoryComponent(parent *os.File, requested string) (string, error) {
	fd, err := unix.Openat(int(parent.Fd()), ".", dirFlags, 0)
	if err != nil {
		return "", err
	}
	stream := os.NewFile(uintptr(fd), "restore parent entries")
	entries, readErr := stream.ReadDir(-1)
	closeErr := stream.Close()
	if readErr != nil {
		return "", readErr
	}
	if closeErr != nil {
		return "", closeErr
	}
	wanted := norm.NFC.String(requested)
	found := ""
	for _, entry := range entries {
		actual := entry.Name()
		canonical := norm.NFC.String(actual)
		if canonical == wanted {
			if found != "" && found != actual {
				return "", errors.New("restore parent has a canonical name collision")
			}
			found = actual
		} else if strings.EqualFold(canonical, wanted) {
			return "", errors.New("restore parent has a case collision")
		}
	}
	if found != "" {
		return found, nil
	}
	return requested, nil
}

func historyDirEntryIdentity(parent *os.File, leaf string, devices deviceMap) (captureIdentity, error) {
	var st unix.Stat_t
	if err := unix.Fstatat(int(parent.Fd()), leaf, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return captureIdentity{}, err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR {
		return captureIdentity{}, errors.New("restore parent component is not a directory")
	}
	return captureIdentity{Device: devices.device(uint64(st.Dev)), Inode: uint64(st.Ino)}, nil
}

func verifyHistoryRestoreParent(root *rootFS, parents []historyRestoreParent, identity rootIdentity) error {
	if len(parents) == 0 || root == nil || root.root == nil {
		return errors.New("restore parent is unavailable")
	}
	same, err := confirmRoot(root, identity)
	if err != nil {
		return err
	}
	if !same {
		return errors.New("restore root identity changed")
	}
	for _, expected := range parents {
		opened, err := root.openDir(expected.path, false)
		if err != nil {
			return err
		}
		info, statErr := opened.Stat()
		closeErr := opened.Close()
		if statErr != nil {
			return statErr
		}
		if closeErr != nil {
			return closeErr
		}
		state := scanStatFromInfo(info)
		if !info.IsDir() || (captureIdentity{Device: root.device(state.dev), Inode: state.ino}) != expected.identity {
			return errors.New("restore parent identity changed")
		}
	}
	return nil
}

func closeHistoryRestoreParents(parents []historyRestoreParent) {
	for i := len(parents) - 1; i >= 0; i-- {
		if parents[i].dir != nil {
			_ = parents[i].dir.Close()
		}
	}
}

func verifyHistoryDirStillActive(f *Folder, expected *os.File) error {
	current, err := f.openHistoryDir(false)
	if err != nil {
		return err
	}
	defer current.Close()
	expectedInfo, err := expected.Stat()
	if err != nil {
		return err
	}
	currentInfo, err := current.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(expectedInfo, currentInfo) {
		return errors.New("history directory identity changed")
	}
	return nil
}

func syncHistoryRestoreParents(f *Folder, parents []historyRestoreParent) error {
	for i := len(parents) - 1; i >= 0; i-- {
		if err := f.persistHooks.fsyncOnly(parents[i].dir, "history-restore"); err != nil {
			return err
		}
	}
	return nil
}

func copyHistoryRestoreStage(ctx context.Context, source, stage *os.File, size int64, accounting *folderWriteAccounting) error {
	if size < 0 {
		return errors.New("negative restore size")
	}
	n, err := io.Copy(stage, historyContextReader{ctx: ctx, reader: io.NewSectionReader(source, 0, size)})
	accounting.addHistoryContentBytes(n)
	if err != nil {
		return err
	}
	if n != size {
		return io.ErrUnexpectedEOF
	}
	return nil
}
