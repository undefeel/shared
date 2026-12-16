package folder

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"

	"golang.org/x/sys/unix"
)

const historyReasonUnavailable = "history_unavailable"

// HistoryStatus is the bounded, immutable history summary exposed to callers.
// A blocked status is never represented as healthy zero usage; ReasonCode names
// the machine-readable reason when inventory or capacity is unavailable.
type HistoryStatus struct {
	Generation   uint64 `json:"generation"`
	Versions     int    `json:"versions"`
	LogicalBytes int64  `json:"logical_bytes"`
	LimitBytes   uint64 `json:"limit_bytes"`
	FreeBytes    uint64 `json:"free_bytes"`
	ReserveBytes uint64 `json:"reserve_bytes"`
	Blocked      bool   `json:"blocked"`
	ReasonCode   string `json:"reason_code"`
	Reason       string `json:"reason"`
}

type historyPolicyKey struct {
	binding    rootBinding
	storeID    [16]byte
	generation uint64
}

type historyPolicyVolume struct {
	available uint64
	total     uint64
	floor     uint64
}

type historyPolicyStamp struct {
	manifest scanStat
	carrier  scanStat
	snapshot scanStat
}

type historyPolicyItem struct {
	item  historyItem
	stamp historyPolicyStamp
}

type historyPolicyCache struct {
	key       historyPolicyKey
	directory captureIdentity
	items     map[historyID]historyPolicyItem
	usage     historyUsage
	volume    historyPolicyVolume
	status    HistoryStatus
}

type historyPolicyState struct {
	mu     sync.RWMutex
	key    historyPolicyKey
	hasKey bool
	budget *historyBudget
	cache  *historyPolicyCache
	status HistoryStatus

	noHistoryDirectoryKey      historyPolicyKey
	noHistoryDirectoryVerified bool

	// Folder-local test seams, installed before concurrent use.
	volume  func(*os.File) (historyPolicyVolume, error)
	inspect func(*Folder, *os.File, historyManifest) (historyItem, error)
}

// historyReservationReceipt is an immutable admission binding plus a one-shot
// lifetime state. The underlying budget reservation remains tied to the budget
// instance active when it was acquired, so release after a root/store/generation
// transition can never debit the new lifetime.
type historyReservationReceipt struct {
	key           historyPolicyKey
	demand        []historyDemand
	activeDemand  []historyDemand
	knownIDs      map[historyID]struct{}
	downloadBytes int64
	reservation   *historyReservation
	state         atomic.Uint32 // 0 active, 1 settled, 2 released, 3 split
	pending       atomic.Bool
}

func newHistoryPolicyState() *historyPolicyState {
	return &historyPolicyState{status: HistoryStatus{
		LimitBytes: historyMaxLogicalBytes, Blocked: true,
		ReasonCode: historyReasonUnavailable,
		Reason:     "history inventory has not been initialized",
	}}
}

// HistoryStatus returns a defensive copy of the last verified summary. It never
// opens the root, stats the volume, reads manifests, or creates history storage.
func (f *Folder) HistoryStatus() HistoryStatus {
	unavailable := HistoryStatus{LimitBytes: historyMaxLogicalBytes, Blocked: true,
		ReasonCode: historyReasonUnavailable, Reason: "history folder is unavailable"}
	if f == nil {
		return unavailable
	}
	f.mu.Lock()
	generation, blocked := f.confirmedGeneration, f.blocked
	f.mu.Unlock()
	policy := f.historyPolicy
	if policy == nil {
		unavailable.Generation = generation
		return unavailable
	}
	policy.mu.RLock()
	status, key, hasKey := policy.status, policy.key, policy.hasKey
	policy.mu.RUnlock()
	if blocked != nil {
		if !hasKey || key.generation != generation {
			status = unavailable
		}
		status.Generation = generation
		status.Blocked = true
		status.ReasonCode = historyReasonUnavailable
		status.Reason = blocked.Message
		return status
	}
	if !hasKey || key.generation != generation {
		status = unavailable
		status.Generation = generation
		status.Blocked = true
		status.ReasonCode = historyReasonUnavailable
		status.Reason = "history status awaits inventory refresh for the current generation"
	}
	return status
}

func (p *historyPolicyState) forKey(key historyPolicyKey) (*historyBudget, *historyPolicyCache) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.hasKey || p.key != key {
		p.key = key
		p.hasKey = true
		p.budget = &historyBudget{}
		p.cache = nil
		if p.noHistoryDirectoryKey != key {
			p.noHistoryDirectoryVerified = false
		}
		p.status = HistoryStatus{
			Generation: key.generation, LimitBytes: historyMaxLogicalBytes,
			Blocked: true, ReasonCode: historyReasonUnavailable,
			Reason: "history inventory has not been initialized for this binding",
		}
	}
	if p.budget == nil {
		p.budget = &historyBudget{}
	}
	return p.budget, p.cache
}

func (p *historyPolicyState) publish(key historyPolicyKey, cache *historyPolicyCache) {
	p.mu.Lock()
	if p.hasKey && p.key == key {
		p.cache = cache
		p.status = cache.status
		if cache.directory == (captureIdentity{}) && len(cache.items) == 0 {
			p.noHistoryDirectoryKey = key
			p.noHistoryDirectoryVerified = true
		} else if p.noHistoryDirectoryKey == key {
			p.noHistoryDirectoryVerified = false
		}
	}
	p.mu.Unlock()
}

func (p *historyPolicyState) markNoHistoryDirectory(key historyPolicyKey) {
	p.mu.Lock()
	if p.hasKey && p.key == key && p.cache != nil &&
		(p.cache.directory != (captureIdentity{}) || len(p.cache.items) != 0) {
		p.mu.Unlock()
		return
	}
	p.noHistoryDirectoryKey = key
	p.noHistoryDirectoryVerified = true
	p.mu.Unlock()
}

func (p *historyPolicyState) hasVerifiedNoHistoryDirectory(key historyPolicyKey) bool {
	p.mu.RLock()
	verified := p.noHistoryDirectoryVerified && p.noHistoryDirectoryKey == key
	p.mu.RUnlock()
	return verified
}

func (p *historyPolicyState) invalidateNoHistoryDirectory() {
	p.mu.Lock()
	p.noHistoryDirectoryVerified = false
	p.mu.Unlock()
}

func (p *historyPolicyState) fail(key historyPolicyKey, err error) {
	code, reason := historyPolicyReason(err)
	p.mu.Lock()
	if !p.hasKey || p.key != key {
		p.key, p.hasKey = key, true
		p.budget, p.cache = &historyBudget{}, nil
		p.status = HistoryStatus{Generation: key.generation, LimitBytes: historyMaxLogicalBytes}
	}
	p.status.Generation = key.generation
	p.status.LimitBytes = historyMaxLogicalBytes
	p.status.Blocked = true
	p.status.ReasonCode = code
	p.status.Reason = reason
	p.mu.Unlock()
}

func (f *Folder) historyPolicyKeyLocked() (historyPolicyKey, error) {
	if f == nil || f.store == nil || f.store.state.StoreID == ([16]byte{}) {
		return historyPolicyKey{}, errors.New("history store is unavailable")
	}
	f.mu.Lock()
	key := historyPolicyKey{binding: f.binding, generation: f.confirmedGeneration,
		storeID: f.store.state.StoreID}
	f.mu.Unlock()
	if key.binding.Path == "" || key.binding.Device == 0 || key.binding.Inode == 0 {
		return historyPolicyKey{}, errors.New("history root binding is unavailable")
	}
	return key, nil
}

func (f *Folder) historyPolicyState() *historyPolicyState {
	if f == nil {
		return nil
	}
	return f.historyPolicy
}

func (p *historyPolicyState) volumeForRoot(root *os.File) (historyPolicyVolume, error) {
	if p.volume != nil {
		return p.volume(root)
	}
	if root == nil {
		return historyPolicyVolume{}, errors.New("pinned root descriptor is unavailable")
	}
	var stat unix.Statfs_t
	if err := unix.Fstatfs(int(root.Fd()), &stat); err != nil {
		return historyPolicyVolume{}, err
	}
	blockSize, availableBlocks, totalBlocks := int64(stat.Bsize), int64(stat.Bavail), int64(stat.Blocks)
	if blockSize <= 0 || availableBlocks < 0 || totalBlocks < 0 {
		return historyPolicyVolume{}, errors.New("filesystem free-space data is invalid")
	}
	unit := uint64(blockSize)
	availableCount, totalCount := uint64(availableBlocks), uint64(totalBlocks)
	maxUint := ^uint64(0)
	if availableCount > maxUint/unit || totalCount > maxUint/unit {
		return historyPolicyVolume{}, errors.New("filesystem free-space data overflows")
	}
	available, total := availableCount*unit, totalCount*unit
	floor := total / 10
	if total%10 != 0 {
		floor++
	}
	return historyPolicyVolume{available: available, total: total, floor: floor}, nil
}

// reserveHistory atomically reserves logical history demand and volume bytes
// before callers fetch or materialize downloads. It acquires scanMu -> saveMu
// internally; callers hold no Folder locks and must not perform network work
// inside this call. The returned receipt remains active through durable G5 or
// until cancellation/rollback is complete.
func (f *Folder) reserveHistory(ctx context.Context, demand []historyDemand, downloadBytes int64) (*historyReservationReceipt, error) {
	if f == nil {
		return nil, historyErrorf(HistoryUnavailable, "folder is unavailable")
	}
	if ctx == nil {
		return nil, historyErrorf(HistoryInvalid, "context is nil")
	}
	if downloadBytes < 0 {
		return nil, historyErrorf(HistoryInvalid, "download reservation must be nonnegative")
	}
	if err := ctx.Err(); err != nil {
		return nil, historyError(HistoryUnavailable, "history reservation was canceled", err)
	}
	policy := f.historyPolicyState()
	if policy == nil {
		return nil, historyErrorf(HistoryUnavailable, "history policy is unavailable")
	}
	if len(demand) == 0 {
		receipt, fast, err := f.reservePhysicalOnlyHistory(ctx, policy, downloadBytes)
		if err != nil || fast {
			return receipt, err
		}
	}
	f.scanMu.Lock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	defer f.scanMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, historyError(HistoryUnavailable, "history reservation was canceled", err)
	}
	if err := f.guardRootWithSaveLock(true); err != nil {
		return nil, f.historyPolicyFailure(policy, err)
	}
	key, err := f.historyPolicyKeyLocked()
	if err != nil {
		return nil, f.historyPolicyFailure(policy, err)
	}
	for _, item := range demand {
		if err = validateHistoryDemand(item); err != nil {
			return nil, historyError(HistoryInvalid, "history demand does not bind a valid original file identity", err)
		}
	}
	budget, _ := policy.forKey(key)
	if err = f.pendingHistoryIntentLocked(); err != nil {
		return nil, f.historyPolicyFailure(policy, err)
	}
	if err = f.settlePendingHistoryReservationsLocked(); err != nil {
		return nil, historyAdmissionError(err)
	}
	cache, _, err := f.refreshHistoryPolicyLocked(ctx, nil)
	if err != nil {
		return nil, historyAdmissionError(err)
	}
	volume, err := policy.volumeForRoot(f.root.root)
	if err != nil {
		return nil, f.historyPolicyFailure(policy, err)
	}
	reservation, err := budget.reserve(cache.usage, demand, downloadBytes, volume.available, volume.total)
	if err != nil {
		policy.fail(key, err)
		return nil, historyAdmissionError(err)
	}
	if len(demand) != 0 && cache.directory == (captureIdentity{}) {
		dir, openErr := f.openHistoryDir(true)
		if openErr != nil {
			reservation.release()
			return nil, f.historyPolicyFailure(policy, openErr)
		}
		closeErr := dir.Close()
		if closeErr != nil {
			reservation.release()
			return nil, f.historyPolicyFailure(policy, closeErr)
		}
		cache, _, err = f.refreshHistoryPolicyLocked(ctx, nil)
		if err != nil {
			reservation.release()
			return nil, historyAdmissionError(err)
		}
	}
	byName := make(map[string][]FileInfo, len(demand))
	for _, item := range demand {
		byName[item.Name] = append(byName[item.Name], item.Before)
	}
	knownIDs := make(map[historyID]struct{})
	for id, cached := range cache.items {
		for _, before := range byName[cached.item.Manifest.Before.Name] {
			if reflect.DeepEqual(before, cached.item.Manifest.Before) {
				knownIDs[id] = struct{}{}
				break
			}
		}
	}
	copiedDemand := make([]historyDemand, len(demand))
	for i, item := range demand {
		copiedDemand[i] = item
		if item.Before.Version != nil {
			copiedDemand[i].Before.Version = item.Before.Version.Copy()
		}
	}
	return &historyReservationReceipt{key: key, demand: copiedDemand, activeDemand: cloneHistoryDemand(copiedDemand), knownIDs: knownIDs,
		downloadBytes: downloadBytes, reservation: reservation}, nil
}

func validateHistoryDemand(demand historyDemand) error {
	if demand.Name != demand.Before.Name || demand.Bytes < demand.Before.Size {
		return errInvalidHistoryBudget
	}
	return validateHistoryOriginal(demand.Before)
}

// revalidateHistoryReservationLocked must run immediately before G2 with scanMu
// and saveMu held. materializedDownloadBytes is the exact amount of this receipt
// already staged on the bound volume and therefore already reflected by statfs.
// The shared unmaterialized obligation is updated atomically; real statfs free
// space must still cover the floor and every remaining obligation. No network or
// wait may occur while the caller holds these locks.
func (f *Folder) revalidateHistoryReservationLocked(ctx context.Context, receipt *historyReservationReceipt, materializedDownloadBytes int64) error {
	if f == nil || ctx == nil || receipt == nil || receipt.reservation == nil {
		return historyErrorf(HistoryInvalid, "history reservation receipt is invalid")
	}
	if receipt.state.Load() != 0 {
		return historyErrorf(HistoryStale, "history reservation receipt is no longer active")
	}
	if materializedDownloadBytes < 0 {
		return historyErrorf(HistoryInvalid, "materialized download bytes must be nonnegative")
	}
	if err := ctx.Err(); err != nil {
		return historyError(HistoryUnavailable, "history reservation revalidation was canceled", err)
	}
	policy := f.historyPolicyState()
	if policy == nil {
		return historyErrorf(HistoryUnavailable, "history policy is unavailable")
	}
	key, err := f.historyPolicyKeyLocked()
	if err != nil || key != receipt.key {
		if err == nil {
			err = ErrVersionUnavailable
		}
		return historyReadError(err)
	}
	if err = f.CheckRead(receipt.key.generation); err != nil {
		return historyReadError(err)
	}
	if err = f.guardRootWithSaveLock(true); err != nil {
		return f.historyPolicyFailure(policy, err)
	}
	if err = f.pendingHistoryIntentLocked(); err != nil {
		return f.historyPolicyFailure(policy, err)
	}
	cache, _, err := f.refreshHistoryPolicyLocked(ctx, nil)
	if err != nil {
		return historyAdmissionError(err)
	}
	volume, err := policy.volumeForRoot(f.root.root)
	if err != nil {
		return f.historyPolicyFailure(policy, err)
	}
	budget, _ := policy.forKey(receipt.key)
	if budget != receipt.reservation.budget {
		return historyErrorf(HistoryStale, "history reservation belongs to an earlier budget lifetime")
	}
	if err = budget.revalidate(receipt.reservation, uint64(materializedDownloadBytes), cache.usage, volume.available, volume.total); err != nil {
		policy.fail(receipt.key, err)
		return historyAdmissionError(err)
	}
	return nil
}

// settleHistoryReservationLocked runs only after durable G5, with scanMu and
// saveMu held and the intent removed. ids must be the exact new manifest IDs
// created by this G5. It publishes committed usage before releasing the receipt.
func (f *Folder) settleHistoryReservationLocked(ctx context.Context, receipt *historyReservationReceipt, ids []historyID) error {
	if f == nil || ctx == nil || receipt == nil || receipt.reservation == nil {
		return historyErrorf(HistoryInvalid, "history reservation receipt is invalid")
	}
	if receipt.state.Load() != 0 {
		return historyErrorf(HistoryStale, "history reservation receipt is no longer active")
	}
	if err := ctx.Err(); err != nil {
		return historyError(HistoryUnavailable, "history settlement was canceled", err)
	}
	key, err := f.historyPolicyKeyLocked()
	if err != nil || key != receipt.key {
		if err == nil {
			err = ErrVersionUnavailable
		}
		return historyReadError(err)
	}
	if err = f.CheckRead(receipt.key.generation); err != nil {
		return historyReadError(err)
	}
	if err = f.guardRootWithSaveLock(true); err != nil {
		return err
	}
	if err = f.pendingHistoryIntentLocked(); err != nil {
		return f.historyPolicyFailure(f.historyPolicyState(), err)
	}
	policy := f.historyPolicyState()
	cache, _, refreshErr := f.refreshHistoryPolicyLocked(ctx, nil)
	if refreshErr != nil && !errors.Is(refreshErr, errHistoryDeletePreserved) {
		return historyAdmissionError(refreshErr)
	}
	if len(ids) != len(receipt.activeDemand) {
		return f.historyPolicyFailure(policy, errors.New("settlement IDs do not match reserved history demand"))
	}
	matched := make([]bool, len(receipt.activeDemand))
	seen := make(map[historyID]struct{}, len(ids))
	for _, id := range ids {
		if id == (historyID{}) {
			return f.historyPolicyFailure(policy, errors.New("settlement contains a zero history ID"))
		}
		if _, ok := seen[id]; ok {
			return f.historyPolicyFailure(policy, errors.New("settlement contains a duplicate history ID"))
		}
		seen[id] = struct{}{}
		if _, existed := receipt.knownIDs[id]; existed {
			return f.historyPolicyFailure(policy, errors.New("settlement ID was already inventoried before this reservation"))
		}
		item, ok := cache.items[id]
		if !ok || item.item.Manifest.StoreID != key.storeID || item.item.Manifest.Binding != key.binding || item.item.Manifest.ConfirmedGeneration != key.generation {
			return f.historyPolicyFailure(policy, errors.New("settlement ID is absent or belongs to another history lifetime"))
		}
		match := -1
		for i, demand := range receipt.activeDemand {
			if !matched[i] && demand.Name == item.item.Manifest.Before.Name && reflect.DeepEqual(demand.Before, item.item.Manifest.Before) {
				match = i
				break
			}
		}
		if match == -1 {
			return f.historyPolicyFailure(policy, errors.New("settlement ID does not match the reserved original identity"))
		}
		matched[match] = true
	}
	for _, ok := range matched {
		if !ok {
			return f.historyPolicyFailure(policy, errors.New("settlement omitted a reserved original version"))
		}
	}
	if !receipt.state.CompareAndSwap(0, 1) {
		return historyErrorf(HistoryStale, "history reservation was released during settlement")
	}
	receipt.reservation.release()
	if refreshErr != nil {
		policy.fail(key, refreshErr)
		return historyError(HistoryUnavailable, "history deletion recovery preserved a changed carrier during settlement", refreshErr)
	}
	return nil
}

// releaseHistoryReservation releases only the budget lifetime captured by the
// receipt. It takes no Folder locks and is safe after cancellation, rollback,
// rebind, or an earlier release.
func (f *Folder) releaseHistoryReservation(receipt *historyReservationReceipt) {
	if receipt == nil || receipt.pending.Load() || !receipt.state.CompareAndSwap(0, 2) {
		return
	}
	receipt.reservation.release()
}

func (f *Folder) historyPolicyFailure(policy *historyPolicyState, err error) error {
	if policy != nil {
		if key, keyErr := f.historyPolicyKeyLocked(); keyErr == nil {
			policy.fail(key, err)
		}
	}
	return historyAdmissionError(err)
}

func historyAdmissionError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, errInvalidHistoryBudget):
		return historyError(HistoryInvalid, "history reservation inputs are invalid", err)
	case errors.Is(err, errHistoryPathLimit), errors.Is(err, errHistoryTotalLimit), errors.Is(err, errHistoryFreeFloor):
		return historyError(HistoryCapacity, "history reservation exceeds the shared capacity policy", err)
	case errors.Is(err, ErrVersionUnavailable):
		return historyError(HistoryStale, "history generation is stale", err)
	default:
		return historyError(HistoryUnavailable, "history reservation is unavailable", err)
	}
}

func historyPolicyReason(err error) (string, string) {
	switch {
	case errors.Is(err, errHistoryPathLimit):
		return "history_path_limit", err.Error()
	case errors.Is(err, errHistoryTotalLimit):
		return "history_capacity", err.Error()
	case errors.Is(err, errHistoryFreeFloor):
		return "history_free_floor", err.Error()
	case errors.Is(err, errHistoryDeletePreserved):
		return historyReasonUnavailable, "a changed carrier was preserved and remains accounted"
	case errors.Is(err, errInvalidHistoryBudget):
		return "history_capacity", err.Error()
	default:
		var rootErr *RootError
		if errors.As(err, &rootErr) && rootErr.Code == "history_collision" {
			return "history_collision", rootErr.Message
		}
		if err == nil {
			return historyReasonUnavailable, "history is unavailable"
		}
		return historyReasonUnavailable, err.Error()
	}
}

func historyPolicyStatus(key historyPolicyKey, cache *historyPolicyCache, blockedErr error) HistoryStatus {
	status := HistoryStatus{Generation: key.generation, LimitBytes: historyMaxLogicalBytes}
	if cache != nil {
		status.Versions = len(cache.items)
		status.LogicalBytes = cache.usage.Bytes
		status.FreeBytes = cache.volume.available
		status.ReserveBytes = cache.volume.floor
	}
	if blockedErr != nil {
		status.Blocked = true
		status.ReasonCode, status.Reason = historyPolicyReason(blockedErr)
		return status
	}
	if cache == nil {
		status.Blocked = true
		status.ReasonCode = historyReasonUnavailable
		status.Reason = "history inventory is unavailable"
		return status
	}
	if cache.usage.Bytes > int64(historyMaxLogicalBytes) {
		status.Blocked = true
		status.ReasonCode = "history_capacity"
		status.Reason = errHistoryTotalLimit.Error()
		return status
	}
	for _, count := range cache.usage.Counts {
		if count > historyMaxVersionsPerPath {
			status.Blocked = true
			status.ReasonCode = "history_path_limit"
			status.Reason = errHistoryPathLimit.Error()
			return status
		}
	}
	if cache.volume.available < cache.volume.floor {
		status.Blocked = true
		status.ReasonCode = "history_free_floor"
		status.Reason = errHistoryFreeFloor.Error()
	}
	return status
}

func (f *Folder) refreshHistoryPolicyLocked(ctx context.Context, allowedMissing map[historyID]struct{}) (*historyPolicyCache, []historyID, error) {
	if f == nil || ctx == nil {
		return nil, nil, historyErrorf(HistoryInvalid, "history refresh requires a folder and context")
	}
	policy := f.historyPolicyState()
	if policy == nil {
		return nil, nil, historyErrorf(HistoryUnavailable, "history policy is unavailable")
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, historyError(HistoryUnavailable, "history refresh was canceled", err)
	}
	key, err := f.historyPolicyKeyLocked()
	if err != nil {
		policy.fail(historyPolicyKey{}, err)
		return nil, nil, err
	}
	_, previous := policy.forKey(key)
	if err = f.pendingHistoryIntentLocked(); err != nil {
		policy.fail(key, err)
		return nil, nil, err
	}
	dir, err := f.openHistoryDir(false)
	if errors.Is(err, os.ErrNotExist) {
		if previous != nil && (previous.directory != (captureIdentity{}) || len(previous.items) != 0) {
			err = errors.New("owned history directory or inventoried data disappeared from the current root")
			policy.fail(key, err)
			return nil, nil, err
		}
		volume, volumeErr := policy.volumeForRoot(f.root.root)
		if volumeErr != nil {
			policy.fail(key, volumeErr)
			return nil, nil, volumeErr
		}
		cache := &historyPolicyCache{key: key, items: map[historyID]historyPolicyItem{}, usage: historyUsage{Counts: map[string]int{}}, volume: volume}
		cache.status = historyPolicyStatus(key, cache, nil)
		policy.publish(key, cache)
		return cache, nil, nil
	}
	if err != nil {
		policy.fail(key, err)
		return nil, nil, err
	}
	defer dir.Close()
	if err = validateHistoryDir(dir); err != nil {
		policy.fail(key, err)
		return nil, nil, err
	}
	var dirStat unix.Stat_t
	if err = unix.Fstat(int(dir.Fd()), &dirStat); err != nil {
		policy.fail(key, err)
		return nil, nil, err
	}
	directory := captureIdentity{Device: f.deviceMap().device(uint64(dirStat.Dev)), Inode: uint64(dirStat.Ino)}
	if !historyPolicyDirectoryMatches(previous, key, directory) {
		err = errors.New("owned history directory identity changed for the current binding")
		policy.fail(key, err)
		return nil, nil, err
	}
	markerIDs, err := historyPolicyDeleteMarkerIDs(dir)
	if err != nil {
		policy.fail(key, err)
		return nil, nil, err
	}
	recoveryErr := f.recoverHistoryDeletes(dir)
	if recoveryErr != nil && !errors.Is(recoveryErr, errHistoryDeletePreserved) {
		policy.fail(key, recoveryErr)
		return nil, nil, recoveryErr
	}
	allowed := make(map[historyID]struct{}, len(allowedMissing)+len(markerIDs))
	for id := range allowedMissing {
		allowed[id] = struct{}{}
	}
	for id := range markerIDs {
		allowed[id] = struct{}{}
	}
	cache, missing, err := f.readHistoryPolicyInventoryLocked(ctx, dir, key, directory, previous, allowed)
	if err != nil {
		policy.fail(key, err)
		return nil, nil, err
	}
	volume, err := policy.volumeForRoot(f.root.root)
	if err != nil {
		policy.fail(key, err)
		return nil, nil, err
	}
	cache.volume = volume
	if err = verifyHistoryDirStillActive(f, dir); err != nil {
		policy.fail(key, err)
		return nil, nil, err
	}
	var blocked error
	if recoveryErr != nil {
		blocked = recoveryErr
	}
	cache.status = historyPolicyStatus(key, cache, blocked)
	policy.publish(key, cache)
	return cache, missing, recoveryErr
}

// historyPolicyDirectoryMatches permits a zero-directory cache to transition
// once to a directory that openHistoryDir has verified as owned by this exact
// root binding. Any previously pinned directory or populated absent-cache is
// immutable evidence and cannot be replaced or adopted.
func historyPolicyDirectoryMatches(previous *historyPolicyCache, key historyPolicyKey, directory captureIdentity) bool {
	if previous == nil {
		return true
	}
	if previous.key != key {
		return false
	}
	if previous.directory == (captureIdentity{}) {
		return len(previous.items) == 0
	}
	return previous.directory == directory
}

func historyPolicyDeleteMarkerIDs(dir *os.File) (map[historyID]struct{}, error) {
	entries, err := historyDirectoryEntries(dir)
	if err != nil {
		return nil, err
	}
	ids := make(map[historyID]struct{})
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), historyDeleteLeafPrefix) {
			continue
		}
		id, parseErr := parseHistoryDeleteLeaf(entry.Name())
		if parseErr != nil {
			return nil, fmt.Errorf("invalid history deletion marker %q: %w", entry.Name(), parseErr)
		}
		ids[id] = struct{}{}
	}
	return ids, nil
}

func (f *Folder) readHistoryPolicyInventoryLocked(ctx context.Context, dir *os.File, key historyPolicyKey, directory captureIdentity, previous *historyPolicyCache, allowedMissing map[historyID]struct{}) (*historyPolicyCache, []historyID, error) {
	entries, err := f.historyInventoryEntriesLocked(ctx, dir, &key)
	if err != nil {
		return nil, nil, err
	}
	manifests := make([]historyID, 0)
	manifestLeaves := make(map[historyID]string)
	expectedObjects := make(map[string]struct{})
	for _, entry := range entries {
		leaf := entry.Name()
		switch {
		case leaf == historyOwnerFile || leaf == historyGCCursorLeaf:
		case strings.HasPrefix(leaf, "manifest"):
			id, parseErr := parseHistoryManifestLeaf(leaf)
			if parseErr != nil {
				return nil, nil, fmt.Errorf("invalid reserved history manifest leaf %q: %w", leaf, parseErr)
			}
			manifests = append(manifests, id)
			manifestLeaves[id] = leaf
		case strings.HasPrefix(leaf, historyDeleteLeafPrefix):
			return nil, nil, fmt.Errorf("history deletion marker %q remains unresolved", leaf)
		case strings.HasPrefix(leaf, "stage-"):
			// historyInventoryEntriesLocked already verified the live registration and inode.
		case strings.HasPrefix(leaf, "carrier-"):
			id, parseErr := historyPolicyObjectID(leaf, "carrier-")
			if parseErr != nil {
				return nil, nil, parseErr
			}
			expectedObjects[id.carrierLeaf()] = struct{}{}
		case strings.HasPrefix(leaf, "snapshot-"):
			id, parseErr := historyPolicyObjectID(leaf, "snapshot-")
			if parseErr != nil {
				return nil, nil, parseErr
			}
			expectedObjects[id.snapshotLeaf()] = struct{}{}
		default:
			return nil, nil, fmt.Errorf("unrecognized history evidence %q", leaf)
		}
	}
	if _, _, _, err = f.readHistoryGCCursor(dir); err != nil {
		return nil, nil, fmt.Errorf("history GC cursor is corrupt: %w", err)
	}
	if !historyPolicyDirectoryMatches(previous, key, directory) {
		return nil, nil, errors.New("history inventory directory identity changed")
	}
	cache := &historyPolicyCache{key: key, directory: directory, items: make(map[historyID]historyPolicyItem, len(manifests)), usage: historyUsage{Counts: make(map[string]int)}}
	for _, id := range manifests {
		if err = ctx.Err(); err != nil {
			return nil, nil, err
		}
		m, readErr := f.readHistoryManifest(dir, id)
		if readErr != nil {
			return nil, nil, fmt.Errorf("read history manifest %s: %w", id, readErr)
		}
		if m.Binding != key.binding || m.StoreID != key.storeID || m.ConfirmedGeneration > key.generation {
			return nil, nil, fmt.Errorf("history manifest %s does not match the current store, root, and generation", id)
		}
		leaf := manifestLeaves[id]
		manifestStamp, statErr := statHistoryPolicyLeaf(dir, leaf, captureIdentity{}, f.deviceMap())
		if statErr != nil {
			return nil, nil, fmt.Errorf("stat history manifest %s: %w", id, statErr)
		}
		var carrierStamp, snapshotStamp scanStat
		carrierStamp, statErr = statHistoryPolicyLeaf(dir, id.carrierLeaf(), m.Carrier, f.deviceMap())
		if statErr != nil {
			return nil, nil, fmt.Errorf("stat history carrier %s: %w", id, statErr)
		}
		if m.Snapshot != (captureIdentity{}) {
			snapshotStamp, statErr = statHistoryPolicyLeaf(dir, id.snapshotLeaf(), m.Snapshot, f.deviceMap())
			if statErr != nil {
				return nil, nil, fmt.Errorf("stat history snapshot %s: %w", id, statErr)
			}
		}
		stamp := historyPolicyStamp{manifest: manifestStamp, carrier: carrierStamp, snapshot: snapshotStamp}
		var cached historyPolicyItem
		var cachedOK bool
		if previous != nil {
			cached, cachedOK = previous.items[id]
		}
		if cachedOK && sameHistoryManifest(cached.item.Manifest, m) && cached.stamp == stamp {
			cache.items[id] = cached
		} else {
			item, inspectErr := f.inspectHistoryPolicyItem(dir, m)
			if inspectErr != nil {
				return nil, nil, inspectErr
			}
			afterManifest, afterErr := statHistoryPolicyLeaf(dir, leaf, captureIdentity{}, f.deviceMap())
			if afterErr != nil || afterManifest != manifestStamp {
				return nil, nil, errors.New("history manifest changed while inventory was refreshed")
			}
			afterCarrier, afterErr := statHistoryPolicyLeaf(dir, id.carrierLeaf(), m.Carrier, f.deviceMap())
			if afterErr != nil || afterCarrier != carrierStamp {
				return nil, nil, errors.New("history carrier changed while inventory was refreshed")
			}
			var afterSnapshot scanStat
			if m.Snapshot != (captureIdentity{}) {
				afterSnapshot, afterErr = statHistoryPolicyLeaf(dir, id.snapshotLeaf(), m.Snapshot, f.deviceMap())
				if afterErr != nil || afterSnapshot != snapshotStamp {
					return nil, nil, errors.New("history snapshot changed while inventory was refreshed")
				}
			}
			currentManifest, readErr := f.readHistoryManifest(dir, id)
			if readErr != nil || !sameHistoryManifest(currentManifest, m) {
				return nil, nil, errors.New("history manifest changed while inventory was refreshed")
			}
			cache.items[id] = historyPolicyItem{item: item, stamp: stamp}
		}
		expectedObjects[id.carrierLeaf()] = struct{}{}
		if m.Snapshot != (captureIdentity{}) {
			expectedObjects[id.snapshotLeaf()] = struct{}{}
		}
		if cache.usage.Counts[m.Before.Name] == int(^uint(0)>>1) || cache.items[id].item.LogicalBytes < 0 || cache.items[id].item.LogicalBytes > int64(1<<63-1)-cache.usage.Bytes {
			return nil, nil, errors.New("history usage overflows its accounting range")
		}
		cache.usage.Counts[m.Before.Name]++
		cache.usage.Bytes += cache.items[id].item.LogicalBytes
	}
	for _, entry := range entries {
		leaf := entry.Name()
		if strings.HasPrefix(leaf, "carrier-") || strings.HasPrefix(leaf, "snapshot-") {
			if _, ok := expectedObjects[leaf]; !ok {
				return nil, nil, fmt.Errorf("unmanifested history object %q is preserved as ambiguous evidence", leaf)
			}
		}
	}
	missing := make([]historyID, 0)
	if previous != nil {
		for id := range previous.items {
			if _, ok := cache.items[id]; ok {
				continue
			}
			if _, ok := allowedMissing[id]; !ok {
				return nil, nil, fmt.Errorf("previously inventoried history manifest %s disappeared without durable deletion evidence", id)
			}
			missing = append(missing, id)
		}
	}
	return cache, missing, nil
}

func historyPolicyObjectID(leaf, prefix string) (historyID, error) {
	id, err := parseHistoryID(strings.TrimPrefix(leaf, prefix))
	if err != nil || leaf != prefix+id.String() {
		return historyID{}, fmt.Errorf("invalid reserved history object leaf %q", leaf)
	}
	return id, nil
}

func statHistoryPolicyLeaf(dir *os.File, leaf string, expected captureIdentity, devices deviceMap) (scanStat, error) {
	file, err := openRegularAt(dir, leaf, unix.O_RDONLY, 0)
	if err != nil {
		return scanStat{}, err
	}
	info, statErr := file.Stat()
	if statErr != nil {
		_ = file.Close()
		return scanStat{}, statErr
	}
	state := scanStatFromInfo(info)
	identity := captureIdentity{Device: devices.device(state.dev), Inode: state.ino}
	if !info.Mode().IsRegular() || (expected != (captureIdentity{}) && identity != expected) {
		_ = file.Close()
		return scanStat{}, errors.New("history object identity or type differs from its manifest")
	}
	if err = verifyHistoryLeaf(dir, leaf, file); err != nil {
		_ = file.Close()
		return scanStat{}, err
	}
	if err = file.Close(); err != nil {
		return scanStat{}, err
	}
	return state, nil
}

func (f *Folder) inspectHistoryPolicyItem(dir *os.File, manifest historyManifest) (historyItem, error) {
	policy := f.historyPolicyState()
	if policy != nil && policy.inspect != nil {
		return policy.inspect(f, dir, manifest)
	}
	return f.inspectHistoryItem(dir, manifest)
}

// MaintainHistory resolves committed history deletion recovery before invoking
// daily expiry collection, then refreshes the verified inventory. The caller
// holds no Folder locks; this method acquires scanMu -> saveMu and never creates
// an absent history directory.
func (f *Folder) MaintainHistory(ctx context.Context) error {
	if f == nil || ctx == nil {
		return historyErrorf(HistoryInvalid, "history maintenance requires a folder and context")
	}
	if err := ctx.Err(); err != nil {
		return historyError(HistoryUnavailable, "history maintenance was canceled", err)
	}
	policy := f.historyPolicyState()
	if policy == nil {
		return historyErrorf(HistoryUnavailable, "history policy is unavailable")
	}
	f.scanMu.Lock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	defer f.scanMu.Unlock()
	if err := ctx.Err(); err != nil {
		return historyError(HistoryUnavailable, "history maintenance was canceled", err)
	}
	if err := f.guardRootWithSaveLock(true); err != nil {
		return f.historyPolicyFailure(policy, err)
	}
	key, err := f.historyPolicyKeyLocked()
	if err != nil {
		return f.historyPolicyFailure(policy, err)
	}
	if err = f.pendingHistoryIntentLocked(); err != nil {
		return f.historyPolicyFailure(policy, err)
	}
	cache, _, recoveryErr := f.refreshHistoryPolicyLocked(ctx, nil)
	if recoveryErr != nil {
		return historyError(HistoryUnavailable, "history recovery preserved changed data; garbage collection was not run", recoveryErr)
	}
	dir, err := f.openHistoryDir(false)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return f.historyPolicyFailure(policy, err)
	}
	defer dir.Close()
	now := f.persistHooks.clockNow()
	eligible := make(map[historyID]struct{})
	if cache != nil {
		for id, cached := range cache.items {
			item := cached.item
			m := item.Manifest
			if m.State == "retained" && !item.StaleGeneration && !item.Changed && m.ConfirmedGeneration == key.generation && historyExpired(m.Event, m.CreatedAt, now) {
				eligible[id] = struct{}{}
			}
		}
	}
	deleted, gcErr := f.collectHistory(dir, now)
	updated, missing, refreshErr := f.refreshHistoryPolicyLocked(ctx, eligible)
	if refreshErr != nil && !errors.Is(refreshErr, errHistoryDeletePreserved) {
		return historyError(HistoryUnavailable, "history inventory could not be refreshed after maintenance", refreshErr)
	}
	if len(missing) != deleted {
		err = fmt.Errorf("history GC removed %d versions but inventory lost %d unaccounted IDs", deleted, len(missing))
		policy.fail(key, err)
		return historyError(HistoryUnavailable, "history GC completion does not match inventory", err)
	}
	if updated == nil {
		err = errors.New("history maintenance produced no verified inventory")
		policy.fail(key, err)
		return historyError(HistoryUnavailable, "history inventory is unavailable", err)
	}
	if gcErr != nil {
		policy.fail(key, gcErr)
		return historyError(HistoryUnavailable, "history maintenance did not complete cleanly", gcErr)
	}
	if recoveryErr != nil {
		return historyError(HistoryUnavailable, "a changed carrier was preserved during history recovery", recoveryErr)
	}
	if refreshErr != nil {
		return historyError(HistoryUnavailable, "a changed carrier was preserved during history recovery", refreshErr)
	}
	return nil
}
