package folder

import (
	"errors"
	"sync"
	"time"
)

const (
	historyMaxVersionsPerPath = 5
	historyMaxLogicalBytes    = uint64(10 << 30)
)

var (
	errHistoryPathLimit     = errors.New("history path version limit exceeded")
	errHistoryTotalLimit    = errors.New("history logical byte limit exceeded")
	errHistoryFreeFloor     = errors.New("history reservation would breach volume free-space floor")
	errInvalidHistoryBudget = errors.New("invalid history budget input")
)

// historyUsage is the committed logical history snapshot supplied by the caller.
// Bytes and Counts include protected carriers, conflicts, and pending versions;
// each destructive operation contributes one version to Counts.
type historyUsage struct {
	Bytes  int64
	Counts map[string]int
}

// historyDemand is the logical byte size of one destructive version. Name must
// be a canonical path, and Bytes must include the original and any divergent
// snapshot bytes as computed by historyLogicalBytes.
type historyDemand struct {
	Name  string
	Bytes int64
}

// historyBudget tracks outstanding reservations for one folder. Its zero value
// is ready to use. Per-path entries exist only while at least one reservation
// for that path is outstanding.
type historyBudget struct {
	mu sync.Mutex

	reservedLogicalBytes              uint64
	reservedDownloadBytes             uint64
	reservedMaterializedDownloadBytes uint64
	reservedVersionsByPath            map[string]int
}

// historyReservation owns the capacity reserved by one successful call to
// historyBudget.reserve. release is idempotent.
type historyReservation struct {
	budget                    *historyBudget
	logicalBytes              uint64
	downloadBytes             uint64
	materializedDownloadBytes uint64
	pathCounts                map[string]int
	released                  bool // guarded by budget.mu
}

// reserve atomically admits logical history and incoming-download capacity.
// History demand consumes the 10 GiB logical quota, while downloadBytes alone
// consumes the volume free-space budget: retained history already occupies
// the sampled free-space state, and rename/CoW does not reserve a second body.
//
// The caller must hold its stable admission boundary while it reads committed
// usage and pinned-volume free/total bytes and calls reserve. Keep the reservation
// until G5 is durable. Release it only while that same boundary is held and once
// the committed snapshot includes its history; subsequent snapshots must be
// taken after release. This prevents a stale usage snapshot from double-admitting
// work after an earlier reservation has been released. No I/O occurs here.
func (b *historyBudget) reserve(used historyUsage, demand []historyDemand, downloadBytes int64, availableBytes, totalBytes uint64) (*historyReservation, error) {
	if b == nil || used.Bytes < 0 || downloadBytes < 0 || totalBytes == 0 || availableBytes > totalBytes {
		return nil, errInvalidHistoryBudget
	}
	if uint64(used.Bytes) > historyMaxLogicalBytes {
		return nil, errHistoryTotalLimit
	}
	for name, count := range used.Counts {
		if !validName(name) || count < 0 {
			return nil, errInvalidHistoryBudget
		}
	}

	var logicalBytes uint64
	var pathCounts map[string]int
	for _, item := range demand {
		if !validName(item.Name) || item.Bytes < 0 {
			return nil, errInvalidHistoryBudget
		}
		if item.Bytes > 0 {
			bytes := uint64(item.Bytes)
			if bytes > historyMaxLogicalBytes-logicalBytes {
				return nil, errHistoryTotalLimit
			}
			logicalBytes += bytes
		}
		if pathCounts == nil {
			pathCounts = make(map[string]int)
		}
		if pathCounts[item.Name] == historyMaxVersionsPerPath {
			return nil, errHistoryPathLimit
		}
		pathCounts[item.Name]++
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	availableBytes = addHistoryVolumeBytes(availableBytes, b.reservedMaterializedDownloadBytes, totalBytes)
	for name, requested := range pathCounts {
		committed := used.Counts[name]
		reserved := b.reservedVersionsByPath[name]
		if committed > historyMaxVersionsPerPath || reserved > historyMaxVersionsPerPath-committed ||
			requested > historyMaxVersionsPerPath-committed-reserved {
			return nil, errHistoryPathLimit
		}
	}

	committedBytes := uint64(used.Bytes)
	if b.reservedLogicalBytes > historyMaxLogicalBytes-committedBytes ||
		logicalBytes > historyMaxLogicalBytes-committedBytes-b.reservedLogicalBytes {
		return nil, errHistoryTotalLimit
	}

	floor := totalBytes / 10
	if totalBytes%10 != 0 {
		floor++
	}
	if availableBytes < floor {
		return nil, errHistoryFreeFloor
	}
	freeForReservations := availableBytes - floor
	requestedDownloadBytes := uint64(downloadBytes)
	if b.reservedDownloadBytes > freeForReservations ||
		requestedDownloadBytes > freeForReservations-b.reservedDownloadBytes {
		return nil, errHistoryFreeFloor
	}

	if b.reservedVersionsByPath == nil && len(pathCounts) > 0 {
		b.reservedVersionsByPath = make(map[string]int, len(pathCounts))
	}
	for name, count := range pathCounts {
		b.reservedVersionsByPath[name] += count
	}
	b.reservedLogicalBytes += logicalBytes
	b.reservedDownloadBytes += requestedDownloadBytes

	return &historyReservation{
		budget:        b,
		logicalBytes:  logicalBytes,
		downloadBytes: requestedDownloadBytes,
		pathCounts:    pathCounts,
	}, nil
}

// release returns this reservation's capacity. It is safe to call more than once
// and removes per-path bookkeeping when the last outstanding reservation ends.
func (r *historyReservation) release() {
	if r == nil || r.budget == nil {
		return
	}
	b := r.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	if r.released {
		return
	}
	r.released = true
	b.reservedLogicalBytes -= r.logicalBytes
	b.reservedDownloadBytes -= r.downloadBytes
	b.reservedMaterializedDownloadBytes -= r.materializedDownloadBytes
	for name, count := range r.pathCounts {
		remaining := b.reservedVersionsByPath[name] - count
		if remaining == 0 {
			delete(b.reservedVersionsByPath, name)
		} else {
			b.reservedVersionsByPath[name] = remaining
		}
	}
}

// revalidate atomically updates the materialized portion of a reservation and
// grows its reserved download bytes when the verified staged body exceeds the
// estimate. Caller holds the stable folder admission boundary, so committed
// usage and pinned-volume statistics cannot move across this check. statfs
// already reflects materialized files; add all outstanding materialized bytes
// back before comparing the full reservations to avoid a double charge.
func (b *historyBudget) revalidate(r *historyReservation, materializedDownloadBytes uint64, used historyUsage, availableBytes, totalBytes uint64) error {
	if b == nil || r == nil || r.budget != b || totalBytes == 0 || availableBytes > totalBytes || used.Bytes < 0 {
		return errInvalidHistoryBudget
	}
	if uint64(used.Bytes) > historyMaxLogicalBytes {
		return errHistoryTotalLimit
	}
	for name, count := range used.Counts {
		if !validName(name) || count < 0 {
			return errInvalidHistoryBudget
		}
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if r.released {
		return errInvalidHistoryBudget
	}
	if r.materializedDownloadBytes > b.reservedMaterializedDownloadBytes {
		return errInvalidHistoryBudget
	}
	otherMaterialized := b.reservedMaterializedDownloadBytes - r.materializedDownloadBytes
	if materializedDownloadBytes > ^uint64(0)-otherMaterialized {
		return errInvalidHistoryBudget
	}
	committedBytes := uint64(used.Bytes)
	if b.reservedLogicalBytes > historyMaxLogicalBytes-committedBytes {
		return errHistoryTotalLimit
	}
	for name, reserved := range b.reservedVersionsByPath {
		committed := used.Counts[name]
		if committed > historyMaxVersionsPerPath || reserved > historyMaxVersionsPerPath-committed {
			return errHistoryPathLimit
		}
	}
	effectiveAvailable := addHistoryVolumeBytes(availableBytes, otherMaterialized, totalBytes)
	effectiveAvailable = addHistoryVolumeBytes(effectiveAvailable, materializedDownloadBytes, totalBytes)
	floor := totalBytes / 10
	if totalBytes%10 != 0 {
		floor++
	}
	if effectiveAvailable < floor {
		return errHistoryFreeFloor
	}
	freeForReservations := effectiveAvailable - floor
	if materializedDownloadBytes > r.downloadBytes {
		extra := materializedDownloadBytes - r.downloadBytes
		if b.reservedDownloadBytes > freeForReservations || extra > freeForReservations-b.reservedDownloadBytes {
			return errHistoryFreeFloor
		}
		b.reservedDownloadBytes += extra
		r.downloadBytes += extra
	}
	if materializedDownloadBytes > ^uint64(0)-otherMaterialized {
		return errInvalidHistoryBudget
	}
	b.reservedMaterializedDownloadBytes = otherMaterialized + materializedDownloadBytes
	r.materializedDownloadBytes = materializedDownloadBytes
	return nil
}

func addHistoryVolumeBytes(available, materialized, total uint64) uint64 {
	if materialized > ^uint64(0)-available || available+materialized > total {
		return total
	}
	return available + materialized
}

// historyLogicalBytes computes the logical bytes occupied by one retained
// version. An identical CoW snapshot shares the original's logical size; a
// divergent snapshot adds its bytes, with overflow rejected.
func historyLogicalBytes(original, snapshot int64, hasSnapshot, identical bool) (int64, error) {
	if original < 0 || snapshot < 0 || (identical && !hasSnapshot) {
		return 0, errInvalidHistoryBudget
	}
	if !hasSnapshot || identical {
		if hasSnapshot && snapshot != original {
			return 0, errInvalidHistoryBudget
		}
		return original, nil
	}
	const maxInt64 = int64(1<<63 - 1)
	if snapshot > maxInt64-original {
		return 0, errInvalidHistoryBudget
	}
	return original + snapshot, nil
}

// historyExpired reports whether an ordinary replaced or deleted version has
// reached its retention boundary. createdAt is Unix nanoseconds. Unknown events,
// nonpositive or future timestamps, and a zero clock are never expired. Callers
// must separately verify protection state and stable hash/mode before deletion.
func historyExpired(event string, createdAt int64, now time.Time) bool {
	if createdAt <= 0 || now.IsZero() {
		return false
	}
	var retention time.Duration
	switch event {
	case "replaced":
		retention = 7 * 24 * time.Hour
	case "deleted":
		retention = 30 * 24 * time.Hour
	default:
		return false
	}
	eventTime := time.Unix(0, createdAt)
	if now.Before(eventTime) {
		return false
	}
	return now.Sub(eventTime) >= retention
}
