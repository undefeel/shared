package folder

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"reflect"
	"strings"
)

// reservePhysicalOnlyHistory provides the same budget receipt for operations
// with no history version demand. When history inventory exists, the normal
// scan/save boundary must validate it before admission.
func (f *Folder) reservePhysicalOnlyHistory(ctx context.Context, policy *historyPolicyState, downloadBytes int64) (*historyReservationReceipt, bool, error) {
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, true, historyError(HistoryUnavailable, "history reservation was canceled", err)
	}
	key, err := f.historyPolicyKeyLocked()
	if err != nil {
		return nil, true, f.historyPolicyFailure(policy, err)
	}
	if err = f.CheckRead(key.generation); err != nil {
		return nil, true, historyReadError(err)
	}
	if !policy.hasVerifiedNoHistoryDirectory(key) || len(f.pendingHistorySettlements) != 0 {
		return nil, false, nil
	}
	if err = f.pendingHistoryIntentLocked(); err != nil {
		return nil, true, f.historyPolicyFailure(policy, err)
	}
	if err = ctx.Err(); err != nil {
		return nil, true, historyError(HistoryUnavailable, "history reservation was canceled", err)
	}

	f.mu.Lock()
	root, binding, generation, blocked := f.root, f.binding, f.confirmedGeneration, f.blocked
	var volumeRoot *os.File
	var duplicateErr error
	if root != nil && root.root != nil {
		volumeRoot, duplicateErr = duplicateCloseOnExec(root.root)
	}
	f.mu.Unlock()
	if blocked != nil {
		if volumeRoot != nil {
			_ = volumeRoot.Close()
		}
		return nil, true, f.historyPolicyFailure(policy, blocked)
	}
	if binding != key.binding || generation != key.generation {
		if volumeRoot != nil {
			_ = volumeRoot.Close()
		}
		return nil, true, historyReadError(ErrVersionUnavailable)
	}
	if duplicateErr != nil || volumeRoot == nil {
		return nil, true, f.historyPolicyFailure(policy, errors.Join(errors.New("pinned root descriptor is unavailable"), duplicateErr))
	}
	volume, volumeErr := policy.volumeForRoot(volumeRoot)
	closeErr := volumeRoot.Close()
	if volumeErr != nil || closeErr != nil {
		return nil, true, f.historyPolicyFailure(policy, errors.Join(volumeErr, closeErr))
	}
	if err = ctx.Err(); err != nil {
		return nil, true, historyError(HistoryUnavailable, "history reservation was canceled", err)
	}
	budget, _ := policy.forKey(key)
	reservation, err := budget.reserve(historyUsage{}, nil, downloadBytes, volume.available, volume.total)
	if err != nil {
		policy.fail(key, err)
		return nil, true, historyAdmissionError(err)
	}
	return &historyReservationReceipt{key: key, reservation: reservation, downloadBytes: downloadBytes,
		knownIDs: make(map[historyID]struct{})}, true, nil
}

type applyPlanOutcome struct {
	fi  FileInfo
	err error
}

type applyPlan struct {
	steps    []step
	outcomes []applyPlanOutcome
	failed   int
	files    int
	bytes    int64
}

// planRemoteRecords mirrors the pre-staging selection in ApplyRemoteResults.
// A step is only a forecast; prepareApply still makes the authoritative
// decision after staging and under scanMu/saveMu.
func (f *Folder) planRemoteRecords(peer string, remote []FileInfo) applyPlan {
	var plan applyPlan
	for i := range remote {
		r := remote[i]
		r.Disk = ""
		r.StoreDeletedAt = 0
		if !r.Deleted && (r.Size < 0 || !validSHA256(r.Hash)) {
			if f.log != nil {
				f.log.Printf("%s: пропущена некорректная запись %q (размер или SHA-256)", peer, r.Name)
			}
			plan.failed++
			plan.outcomes = append(plan.outcomes, applyPlanOutcome{fi: r, err: errors.New("invalid remote size or hash")})
			continue
		}
		if !validName(r.Name) {
			if f.log != nil {
				f.log.Printf("%s: пропущен недопустимый путь %q", peer, r.Name)
			}
			plan.failed++
			plan.outcomes = append(plan.outcomes, applyPlanOutcome{fi: r, err: errors.New("invalid remote path")})
			continue
		}
		if f.retiredCovers(r) || f.Ignored(r.Name) {
			plan.outcomes = append(plan.outcomes, applyPlanOutcome{fi: r})
			continue
		}
		f.mu.Lock()
		var l *FileInfo
		if cur, ok := f.files[r.Name]; ok {
			c := *cur
			c.Version = cur.Version.Copy()
			l = &c
		}
		f.mu.Unlock()
		act := f.decide(l, &r, peer)
		if act == skip && !(l != nil && r.Deleted && !l.Deleted && r.Version.Compare(l.Version) == Concurrent) {
			plan.outcomes = append(plan.outcomes, applyPlanOutcome{fi: r})
			continue
		}
		st := step{l: l, r: r, act: act, sourceIndex: i}
		if st.needsDownload() && r.Size > math.MaxInt64-plan.bytes {
			f.log.Printf("%s: переполнение размера плана для %q", peer, r.Name)
			plan.failed++
			plan.outcomes = append(plan.outcomes, applyPlanOutcome{fi: r, err: errors.New("remote plan size overflow")})
			continue
		}
		plan.steps = append(plan.steps, st)
		if act != mergeOnly {
			plan.files++
		}
		if st.needsDownload() {
			plan.bytes += r.Size
		}
	}
	return plan
}

func historyDemandForStep(st step) (historyDemand, bool) {
	if st.act != take || st.l == nil || st.l.Deleted {
		return historyDemand{}, false
	}
	before := *st.l
	if before.Version != nil {
		before.Version = before.Version.Copy()
	}
	return historyDemand{Name: before.Name, Bytes: before.Size, Before: before}, true
}
func historyReceiptMatchesDemand(receipt *historyReservationReceipt, demand historyDemand) bool {
	return receipt != nil && receipt.state.Load() == 0 && len(receipt.activeDemand) == 1 &&
		reflect.DeepEqual(receipt.activeDemand[0].Before, demand.Before)
}

// applyMaterializationEstimate reserves the private input stage. A verified
// private input can be moved into the final sibling stage; delta reconstruction
// temporarily materializes the larger of its base and target in that same file.
func applyMaterializationEstimate(ctx context.Context, st step) (int64, error) {
	if st.act == skip || st.act == mergeOnly || st.r.Deleted {
		return 0, nil
	}
	if !st.needsDownload() {
		if st.l != nil && !st.l.Deleted {
			return st.r.Size, nil
		}
		return 0, nil
	}
	if st.r.Size < 0 {
		return 0, historyErrorf(HistoryCapacity, "incoming staging footprint overflows")
	}
	footprint := st.r.Size
	var deltaFetcher DeltaFetcher
	if ctx != nil {
		deltaFetcher, _ = ctx.Value(deltaFetcherKey{}).(DeltaFetcher)
	}
	if deltaFetcher != nil && st.l != nil && !st.l.Deleted &&
		st.r.Size >= DeltaMinSize && st.r.Size <= int64(DeltaMaxBlocks)*DeltaBlockSize {
		if st.l.Size < 0 {
			return 0, historyErrorf(HistoryInvalid, "delta base size is invalid")
		}
		if st.l.Size > footprint {
			footprint = st.l.Size
		}
	}
	return footprint, nil
}

func stepNeedsHistoryAdmission(ctx context.Context, st step) (historyDemand, int64, bool, error) {
	demand, hasDemand := historyDemandForStep(st)
	bytes, err := applyMaterializationEstimate(ctx, st)
	if err != nil {
		return historyDemand{}, 0, false, err
	}
	return demand, bytes, hasDemand || st.needsDownload() || bytes != 0, nil
}

type historyReservationPart struct {
	index         int
	demand        []historyDemand
	downloadBytes int64
}

// splitHistoryReservation transfers an aggregate admission to uniquely owned
// per-operation receipts without changing any budget counters or exposing a
// release/re-reserve window.
func splitHistoryReservation(parent *historyReservationReceipt, parts []historyReservationPart) (map[int]*historyReservationReceipt, error) {
	if parent == nil || parent.reservation == nil || parent.reservation.budget == nil {
		return nil, historyErrorf(HistoryInvalid, "aggregate history reservation is invalid")
	}
	reservation := parent.reservation
	budget := reservation.budget
	budget.mu.Lock()
	defer budget.mu.Unlock()
	if parent.state.Load() != 0 || reservation.released {
		return nil, historyErrorf(HistoryStale, "aggregate history reservation is no longer active")
	}

	var logical, download uint64
	pathCounts := make(map[string]int)
	children := make(map[int]*historyReservationReceipt, len(parts))
	for _, part := range parts {
		if part.index < 0 || part.downloadBytes < 0 {
			return nil, historyErrorf(HistoryInvalid, "aggregate history split is invalid")
		}
		if _, exists := children[part.index]; exists {
			return nil, historyErrorf(HistoryInvalid, "aggregate history split contains duplicate operation")
		}
		childLogical := uint64(0)
		childPaths := make(map[string]int)
		childDemand := cloneHistoryDemand(part.demand)
		for _, demand := range childDemand {
			if err := validateHistoryDemand(demand); err != nil {
				return nil, historyError(HistoryInvalid, "aggregate history split does not match valid demand", err)
			}
			if uint64(demand.Bytes) > math.MaxUint64-childLogical {
				return nil, historyErrorf(HistoryInvalid, "aggregate history split overflows")
			}
			childLogical += uint64(demand.Bytes)
			childPaths[demand.Name]++
		}
		childDownload := uint64(part.downloadBytes)
		if childLogical > math.MaxUint64-logical || childDownload > math.MaxUint64-download {
			return nil, historyErrorf(HistoryInvalid, "aggregate history split overflows")
		}
		logical += childLogical
		download += childDownload
		for name, count := range childPaths {
			pathCounts[name] += count
		}
		childReservation := &historyReservation{budget: budget, logicalBytes: childLogical,
			downloadBytes: childDownload, pathCounts: childPaths}
		children[part.index] = &historyReservationReceipt{key: parent.key, demand: childDemand,
			activeDemand: cloneHistoryDemand(childDemand), knownIDs: parent.knownIDs,
			downloadBytes: part.downloadBytes, reservation: childReservation}
	}
	if logical != reservation.logicalBytes || download != reservation.downloadBytes ||
		!historyPathCountsEqual(pathCounts, reservation.pathCounts) {
		return nil, historyErrorf(HistoryInvalid, "aggregate history split does not preserve reserved charges")
	}
	if !parent.state.CompareAndSwap(0, 3) {
		return nil, historyErrorf(HistoryStale, "aggregate history reservation changed during split")
	}
	// The global counters are now owned by the child reservations. Marking the
	// parent released prevents a later deferred cleanup from debiting them.
	reservation.released = true
	return children, nil
}

func historyPathCountsEqual(left, right map[string]int) bool {
	if len(left) != len(right) {
		return false
	}
	for name, count := range left {
		if right[name] != count {
			return false
		}
	}
	return true
}

func cloneHistoryDemand(demand []historyDemand) []historyDemand {
	if len(demand) == 0 {
		return nil
	}
	out := make([]historyDemand, len(demand))
	copy(out, demand)
	for i := range out {
		if out[i].Before.Version != nil {
			out[i].Before.Version = out[i].Before.Version.Copy()
		}
	}
	return out
}

func (f *Folder) reportBatchPreFetchFailure(plan applyPlan, progress Progress, outcome func(FileInfo, error), err error) (int, int) {
	failed := plan.failed
	if outcome != nil {
		for _, item := range plan.outcomes {
			outcome(item.fi, item.err)
		}
	}
	if progress != nil && plan.files > 0 {
		progress.Plan(plan.files, plan.bytes)
	}
	for _, st := range plan.steps {
		failed++
		if outcome != nil {
			outcome(st.r, err)
		}
	}
	return 0, failed
}

func (f *Folder) historyAdmissionFailure(err error) error {
	if err == nil {
		return historyErrorf(HistoryUnavailable, "history admission failed")
	}
	var opErr *HistoryOperationError
	if errors.As(err, &opErr) {
		return err
	}
	return historyAdmissionError(err)
}

func (f *Folder) revalidateHistoryGroupLocked(ctx context.Context, g groupIntent, requests []*groupRequest) error {
	byName := make(map[string]*groupRequest, len(requests))
	for _, req := range requests {
		if req == nil || req.apply == nil {
			continue
		}
		byName[req.apply.step.r.Name] = req
	}
	var receipts []*historyReservationReceipt
	materialized := make([]uint64, 0, len(g.Entries))
	for _, entry := range g.Entries {
		name := entry.After.Name
		req := byName[name]
		if req == nil {
			return historyAdmissionErrorForChangedEligibility()
		}
		receipt := req.History
		eligible := historyEligible(entry)
		if eligible {
			if receipt == nil || len(receipt.activeDemand) != 1 || !reflect.DeepEqual(receipt.activeDemand[0].Before, *entry.Before) {
				return historyAdmissionErrorForChangedEligibility()
			}
			if entry.History == nil || req.apply.staged == nil || req.apply.staged.history == nil ||
				entry.History.ID != req.apply.staged.history.ID || entry.History.origin != entry.Identity {
				return historyAdmissionErrorForChangedEligibility()
			}
		} else if receipt != nil && len(receipt.activeDemand) != 0 {
			if err := dropHistoryDemand(receipt); err != nil {
				return err
			}
		}
		if receipt != nil {
			receipts = append(receipts, receipt)
			materialized = append(materialized, receipt.reservation.downloadBytes)
		}
	}
	if len(receipts) == 0 {
		return nil
	}
	return f.revalidateHistoryReservationsLocked(ctx, receipts, materialized)
}

func dropHistoryDemand(receipt *historyReservationReceipt) error {
	if receipt == nil || receipt.reservation == nil || receipt.reservation.budget == nil {
		return historyErrorf(HistoryInvalid, "history reservation owner is invalid")
	}
	reservation := receipt.reservation
	budget := reservation.budget
	budget.mu.Lock()
	defer budget.mu.Unlock()
	if receipt.state.Load() != 0 || reservation.released {
		return historyErrorf(HistoryStale, "history reservation is no longer active")
	}
	if len(receipt.activeDemand) == 0 {
		return nil
	}
	if reservation.logicalBytes > budget.reservedLogicalBytes {
		return historyErrorf(HistoryInvalid, "history reservation accounting underflow")
	}
	for name, count := range reservation.pathCounts {
		if budget.reservedVersionsByPath[name] < count {
			return historyErrorf(HistoryInvalid, "history path reservation accounting underflow")
		}
	}
	budget.reservedLogicalBytes -= reservation.logicalBytes
	for name, count := range reservation.pathCounts {
		remaining := budget.reservedVersionsByPath[name] - count
		if remaining == 0 {
			delete(budget.reservedVersionsByPath, name)
		} else {
			budget.reservedVersionsByPath[name] = remaining
		}
	}
	reservation.logicalBytes = 0
	reservation.pathCounts = nil
	receipt.activeDemand = nil
	return nil
}

func (f *Folder) markHistoryReservationMaterialized(receipt *historyReservationReceipt, materialized uint64) error {
	if receipt == nil {
		return nil
	}
	if receipt.reservation == nil || receipt.reservation.budget == nil {
		return historyErrorf(HistoryInvalid, "history reservation owner is invalid")
	}
	if receipt.state.Load() != 0 {
		return historyErrorf(HistoryStale, "history reservation is no longer active")
	}
	reservation := receipt.reservation
	budget := reservation.budget
	budget.mu.Lock()
	defer budget.mu.Unlock()
	if receipt.state.Load() != 0 || reservation.released {
		return historyErrorf(HistoryStale, "history reservation is no longer active")
	}
	if materialized < reservation.materializedDownloadBytes || materialized > reservation.downloadBytes {
		return historyErrorf(HistoryInvalid, "history materialized bytes exceed reservation")
	}
	old := historyUnmaterializedBytes(reservation.downloadBytes, reservation.materializedDownloadBytes)
	next := historyUnmaterializedBytes(reservation.downloadBytes, materialized)
	if old < next || old-next > budget.reservedUnmaterializedDownloadBytes {
		return historyErrorf(HistoryInvalid, "history download reservation accounting underflow")
	}
	budget.reservedUnmaterializedDownloadBytes -= old - next
	reservation.materializedDownloadBytes = materialized
	return nil
}
func (f *Folder) shrinkHistoryReservationDownload(receipt *historyReservationReceipt, downloadBytes uint64) error {
	if receipt == nil {
		return nil
	}
	if receipt.reservation == nil || receipt.reservation.budget == nil {
		return historyErrorf(HistoryInvalid, "history reservation owner is invalid")
	}
	if receipt.state.Load() != 0 {
		return historyErrorf(HistoryStale, "history reservation is no longer active")
	}
	reservation := receipt.reservation
	budget := reservation.budget
	budget.mu.Lock()
	defer budget.mu.Unlock()
	if receipt.state.Load() != 0 || reservation.released {
		return historyErrorf(HistoryStale, "history reservation is no longer active")
	}
	if downloadBytes < reservation.materializedDownloadBytes || downloadBytes > reservation.downloadBytes {
		return historyErrorf(HistoryInvalid, "history download estimate cannot grow or undercount materialized bytes")
	}
	old := historyUnmaterializedBytes(reservation.downloadBytes, reservation.materializedDownloadBytes)
	next := historyUnmaterializedBytes(downloadBytes, reservation.materializedDownloadBytes)
	if next > old || old-next > budget.reservedUnmaterializedDownloadBytes {
		return historyErrorf(HistoryInvalid, "history download reservation accounting underflow")
	}
	budget.reservedUnmaterializedDownloadBytes -= old - next
	reservation.downloadBytes = downloadBytes
	receipt.downloadBytes = int64(downloadBytes)
	return nil
}

// growHistoryReservationDownloadLocked secures a second-stage fallback without
// releasing the original receipt. Callers hold scanMu and saveMu.
func (f *Folder) growHistoryReservationDownloadLocked(ctx context.Context, receipt *historyReservationReceipt, downloadBytes int64) error {
	if receipt == nil {
		return nil
	}
	if ctx == nil || downloadBytes < 0 || receipt.reservation == nil || receipt.reservation.budget == nil {
		return historyErrorf(HistoryInvalid, "history fallback reservation is invalid")
	}
	if receipt.state.Load() != 0 {
		return historyErrorf(HistoryStale, "history reservation is no longer active")
	}
	if uint64(downloadBytes) <= receipt.reservation.downloadBytes {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return historyError(HistoryUnavailable, "history fallback reservation was canceled", err)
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
	volume, err := policy.volumeForRoot(f.root.root)
	if err != nil {
		return f.historyPolicyFailure(policy, err)
	}
	budget, _ := policy.forKey(key)
	if budget != receipt.reservation.budget {
		return historyErrorf(HistoryStale, "history reservation belongs to an earlier budget lifetime")
	}
	if err = budget.growDownload(receipt.reservation, downloadBytes, volume.available, volume.total); err != nil {
		policy.fail(key, err)
		return historyAdmissionError(err)
	}
	receipt.downloadBytes = downloadBytes
	return nil
}

func (f *Folder) revalidateHistoryReservationsLocked(ctx context.Context, receipts []*historyReservationReceipt, materialized []uint64) error {
	if f == nil || ctx == nil || len(receipts) != len(materialized) {
		return historyErrorf(HistoryInvalid, "history group reservation is invalid")
	}
	policy := f.historyPolicyState()
	if policy == nil {
		return historyErrorf(HistoryUnavailable, "history policy is unavailable")
	}
	key, err := f.historyPolicyKeyLocked()
	if err != nil {
		return f.historyPolicyFailure(policy, err)
	}
	if err = f.CheckRead(key.generation); err != nil {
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
	budget, _ := policy.forKey(key)
	reservations := make([]*historyReservation, len(receipts))
	for i, receipt := range receipts {
		if receipt == nil || receipt.reservation == nil || receipt.key != key || receipt.state.Load() != 0 || receipt.reservation.budget != budget {
			return historyErrorf(HistoryStale, "history group reservation belongs to another lifetime")
		}
		reservations[i] = receipt.reservation
	}
	if err = budget.revalidateMany(reservations, materialized, cache.usage, volume.available, volume.total); err != nil {
		policy.fail(key, err)
		return historyAdmissionError(err)
	}
	return nil
}

// settleHistoryReservationsLocked verifies every new G5 item against a single
// refreshed inventory, then publishes usage before releasing any child charge.
func (f *Folder) settleHistoryReservationsLocked(ctx context.Context, receipts []*historyReservationReceipt, ids map[*historyReservationReceipt][]historyID) error {
	if f == nil || ctx == nil {
		return historyErrorf(HistoryInvalid, "history settlement is invalid")
	}
	if len(receipts) == 0 {
		return nil
	}
	key, err := f.historyPolicyKeyLocked()
	if err != nil {
		return historyReadError(err)
	}
	if err = f.CheckRead(key.generation); err != nil {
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
	budget, _ := policy.forKey(key)
	seen := make(map[historyID]struct{})
	for _, receipt := range receipts {
		if receipt == nil || receipt.reservation == nil || receipt.key != key || receipt.reservation.budget != budget || receipt.state.Load() != 0 {
			return historyErrorf(HistoryStale, "history settlement receipt belongs to another lifetime")
		}
		wanted := receipt.activeDemand
		got := ids[receipt]
		if len(got) != len(wanted) {
			return f.historyPolicyFailure(policy, errors.New("settlement IDs do not match reserved history demand"))
		}
		matched := make([]bool, len(wanted))
		for _, id := range got {
			if id == (historyID{}) {
				return f.historyPolicyFailure(policy, errors.New("settlement contains a zero history ID"))
			}
			if _, duplicate := seen[id]; duplicate {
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
			for i, demand := range wanted {
				if !matched[i] && demand.Name == item.item.Manifest.Before.Name && reflect.DeepEqual(demand.Before, item.item.Manifest.Before) {
					match = i
					break
				}
			}
			if match < 0 {
				return f.historyPolicyFailure(policy, errors.New("settlement ID does not match the reserved original identity"))
			}
			matched[match] = true
		}
		for _, ok := range matched {
			if !ok {
				return f.historyPolicyFailure(policy, errors.New("settlement omitted a reserved original version"))
			}
		}
	}
	for _, receipt := range receipts {
		if !receipt.state.CompareAndSwap(0, 1) {
			return historyErrorf(HistoryStale, "history reservation changed during settlement")
		}
	}
	for _, receipt := range receipts {
		receipt.reservation.release()
	}
	if refreshErr != nil {
		policy.fail(key, refreshErr)
		return historyError(HistoryUnavailable, "history deletion recovery preserved a changed carrier during settlement", refreshErr)
	}
	return nil
}

func historySettlementIDs(g groupIntent, requests []*groupRequest) ([]*historyReservationReceipt, map[*historyReservationReceipt][]historyID) {
	byName := make(map[string]*groupRequest, len(requests))
	for _, req := range requests {
		if req != nil && req.apply != nil {
			byName[req.apply.step.r.Name] = req
		}
	}
	receipts := make([]*historyReservationReceipt, 0, len(g.Entries))
	ids := make(map[*historyReservationReceipt][]historyID)
	seen := make(map[*historyReservationReceipt]struct{})
	for _, entry := range g.Entries {
		req := byName[entry.After.Name]
		if req == nil || req.History == nil || len(req.History.activeDemand) == 0 {
			continue
		}
		receipt := req.History
		if _, ok := seen[receipt]; !ok {
			receipts = append(receipts, receipt)
			seen[receipt] = struct{}{}
		}
		if entry.History != nil {
			ids[receipt] = append(ids[receipt], entry.History.ID)
		}
	}
	return receipts, ids
}

func (f *Folder) retainPendingHistorySettlement(g groupIntent, receipts []*historyReservationReceipt, ids map[*historyReservationReceipt][]historyID) {
	if len(receipts) == 0 {
		return
	}
	if f.pendingHistorySettlements == nil {
		f.pendingHistorySettlements = make(map[[16]byte]pendingHistorySettlement)
	}
	for _, receipt := range receipts {
		if receipt != nil {
			receipt.pending.Store(true)
		}
	}
	f.pendingHistorySettlements[g.TxID] = pendingHistorySettlement{receipts: append([]*historyReservationReceipt(nil), receipts...), ids: cloneHistorySettlementIDs(ids)}
}

type pendingHistorySettlement struct {
	receipts []*historyReservationReceipt
	ids      map[*historyReservationReceipt][]historyID
}

func cloneHistorySettlementIDs(ids map[*historyReservationReceipt][]historyID) map[*historyReservationReceipt][]historyID {
	out := make(map[*historyReservationReceipt][]historyID, len(ids))
	for receipt, list := range ids {
		out[receipt] = append([]historyID(nil), list...)
	}
	return out
}

func (f *Folder) settlePendingHistoryReservationsLocked() error {
	var receipts []*historyReservationReceipt
	ids := make(map[*historyReservationReceipt][]historyID)
	for _, pending := range f.pendingHistorySettlements {
		for _, receipt := range pending.receipts {
			if receipt == nil || receipt.state.Load() != 0 {
				continue
			}
			receipts = append(receipts, receipt)
			ids[receipt] = append(ids[receipt], pending.ids[receipt]...)
		}
	}
	if len(receipts) == 0 {
		clear(f.pendingHistorySettlements)
		return nil
	}
	err := f.settleHistoryReservationsLocked(context.Background(), receipts, ids)
	for txID, pending := range f.pendingHistorySettlements {
		allSettled := true
		for _, receipt := range pending.receipts {
			if receipt != nil && receipt.state.Load() == 0 {
				allSettled = false
				break
			}
		}
		if allSettled {
			delete(f.pendingHistorySettlements, txID)
		}
	}
	return err
}

func (f *Folder) settlePendingHistoryIntentLocked(g groupIntent) error {
	if _, ok := f.pendingHistorySettlements[g.TxID]; !ok {
		return nil
	}
	return f.settlePendingHistoryReservationsLocked()
}

func (f *Folder) reconcileHistoryAfterIntentLocked(g groupIntent) error {
	_, tracked := f.pendingHistorySettlements[g.TxID]
	if err := f.settlePendingHistoryIntentLocked(g); err != nil {
		return err
	}
	if tracked {
		return nil
	}
	_, _, err := f.refreshHistoryPolicyLocked(context.Background(), nil)
	return err
}

var errHistoryEligibilityChanged = errors.New("history eligibility changed after admission")

func historyAdmissionErrorForChangedEligibility() error {
	return historyError(HistoryUnavailable, "history eligibility changed after admission; retry after rescan", errHistoryEligibilityChanged)
}

func historyAdmissionRetryable(err error) bool {
	if errors.Is(err, errHistoryEligibilityChanged) {
		return true
	}
	var operationErr *HistoryOperationError
	return errors.As(err, &operationErr) && operationErr.Code == HistoryCapacity
}

func (f *Folder) historyInventoryEntriesLocked(ctx context.Context, dir *os.File, key *historyPolicyKey) ([]os.DirEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for attempt := 0; attempt < 64; attempt++ {
		f.historyStageMu.Lock()
		registeredStages := make(map[historyID]historyStageRegistration, len(f.historyStages))
		for id, registration := range f.historyStages {
			registeredStages[id] = registration
		}
		f.historyStageMu.Unlock()

		entries, err := historyDirectoryEntries(dir)
		if err != nil {
			return nil, err
		}
		var waitFor []<-chan struct{}
		retry := false
		for _, entry := range entries {
			leaf := entry.Name()
			if !strings.HasPrefix(leaf, "stage-") {
				continue
			}
			id, err := historyPolicyObjectID(leaf, "stage-")
			if err != nil {
				return nil, err
			}
			registration, registered := registeredStages[id]
			if !registered {
				f.historyStageMu.Lock()
				current, nowRegistered := f.historyStages[id]
				f.historyStageMu.Unlock()
				if !nowRegistered {
					return nil, fmt.Errorf("unregistered history stage %q remains after G5 recovery", leaf)
				}
				registration, registered = current, true
				retry = true
			}
			if !registration.ready {
				if registration.settled == nil {
					return nil, fmt.Errorf("history stage %q has stale in-progress ownership", leaf)
				}
				waitFor = append(waitFor, registration.settled)
				continue
			}
			actual, exists, err := historyLeafIdentity(dir, leaf, f.deviceMap())
			if err != nil {
				return nil, err
			}
			f.historyStageMu.Lock()
			current, stillRegistered := f.historyStages[id]
			f.historyStageMu.Unlock()
			if !stillRegistered || current != registration {
				retry = true
				continue
			}
			if key != nil && registration.key != *key {
				return nil, fmt.Errorf("registered history stage %q belongs to another policy lifetime", leaf)
			}
			if !exists || actual != registration.identity || registration.binding != f.binding ||
				actual.Device != f.binding.Device || actual.Inode == 0 {
				return nil, fmt.Errorf("registered history stage %q has a substituted identity", leaf)
			}
		}
		if len(waitFor) != 0 {
			for _, settled := range waitFor {
				select {
				case <-settled:
				case <-ctx.Done():
					return nil, historyError(HistoryUnavailable, "history inventory wait for private stages was canceled", ctx.Err())
				}
			}
			retry = true
		}
		if retry {
			continue
		}
		return entries, nil
	}
	return nil, fmt.Errorf("history stage inventory did not stabilize")
}
