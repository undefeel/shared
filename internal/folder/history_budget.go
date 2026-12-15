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

// historyDemand reserves one destructive version. Name is the canonical path,
// Before is the exact current FileInfo expected in the eventual manifest, and
// Bytes includes original plus any divergent snapshot bytes.
type historyDemand struct {
	Name   string
	Bytes  int64
	Before FileInfo
}

// historyBudget tracks outstanding reservations for one folder. Its zero value
// is ready to use. Per-path entries exist only while at least one reservation
// for that path is outstanding.
type historyBudget struct {
	mu sync.Mutex

	reservedLogicalBytes                uint64
	reservedUnmaterializedDownloadBytes uint64
	reservedVersionsByPath              map[string]int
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
// History demand consumes the 10 GiB logical quota; only unmaterialized
// downloadBytes consume additional free-space capacity. Already-materialized
// bytes are represented by statfs and must not be charged a second time.
//
// The caller must hold its stable admission boundary while it reads committed
// usage and pinned-volume free/total bytes and calls reserve. Keep the reservation
// through G5; settlement releases it only after the committed snapshot includes
// its history. Cancellation releases after rollback cleanup. No I/O occurs here.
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

	for name, requested := range pathCounts {
		committed := used.Counts[name]
		reserved := b.reservedVersionsByPath[name]
		if committed > historyMaxVersionsPerPath || reserved > historyMaxVersionsPerPath-committed ||
			requested > historyMaxVersionsPerPath-committed-reserved {
			return nil, errHistoryPathLimit
		}
	}

	if len(pathCounts) > 0 {
		committedBytes := uint64(used.Bytes)
		if b.reservedLogicalBytes > historyMaxLogicalBytes-committedBytes ||
			logicalBytes > historyMaxLogicalBytes-committedBytes-b.reservedLogicalBytes {
			return nil, errHistoryTotalLimit
		}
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
	if b.reservedUnmaterializedDownloadBytes > freeForReservations ||
		requestedDownloadBytes > freeForReservations-b.reservedUnmaterializedDownloadBytes {
		return nil, errHistoryFreeFloor
	}

	if b.reservedVersionsByPath == nil && len(pathCounts) > 0 {
		b.reservedVersionsByPath = make(map[string]int, len(pathCounts))
	}
	for name, count := range pathCounts {
		b.reservedVersionsByPath[name] += count
	}
	b.reservedLogicalBytes += logicalBytes
	b.reservedUnmaterializedDownloadBytes += requestedDownloadBytes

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
	b.reservedUnmaterializedDownloadBytes -= historyUnmaterializedBytes(r.downloadBytes, r.materializedDownloadBytes)
	for name, count := range r.pathCounts {
		remaining := b.reservedVersionsByPath[name] - count
		if remaining == 0 {
			delete(b.reservedVersionsByPath, name)
		} else {
			b.reservedVersionsByPath[name] = remaining
		}
	}
}

// revalidate updates this receipt's unmaterialized obligation from its verified
// staged size, then checks the real statfs availability against the floor plus
// every receipt's remaining obligation. Materialized bytes are never credited
// back to physical availability; statfs already accounts for them.
func (b *historyBudget) revalidate(r *historyReservation, materializedDownloadBytes uint64, used historyUsage, availableBytes, totalBytes uint64) error {
	return b.revalidateMany([]*historyReservation{r}, []uint64{materializedDownloadBytes}, used, availableBytes, totalBytes)
}

// revalidateMany updates a ready group's staged obligations in one budget
// critical section. This prevents a staged sibling from being counted once by
// statfs and again as another member's outstanding reservation.
func (b *historyBudget) revalidateMany(reservations []*historyReservation, materialized []uint64, used historyUsage, availableBytes, totalBytes uint64) error {
	if b == nil || totalBytes == 0 || availableBytes > totalBytes || used.Bytes < 0 || len(reservations) != len(materialized) {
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
	seen := make(map[*historyReservation]struct{}, len(reservations))
	b.mu.Lock()
	defer b.mu.Unlock()
	for i, r := range reservations {
		if r == nil || r.budget != b || r.released || materialized[i] > r.downloadBytes {
			return errInvalidHistoryBudget
		}
		if _, duplicate := seen[r]; duplicate {
			return errInvalidHistoryBudget
		}
		seen[r] = struct{}{}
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

	obligations := b.reservedUnmaterializedDownloadBytes
	for i, r := range reservations {
		old := historyUnmaterializedBytes(r.downloadBytes, r.materializedDownloadBytes)
		next := historyUnmaterializedBytes(r.downloadBytes, materialized[i])
		if old > obligations {
			return errInvalidHistoryBudget
		}
		obligations -= old
		if next > ^uint64(0)-obligations {
			return errInvalidHistoryBudget
		}
		obligations += next
	}
	floor := totalBytes / 10
	if totalBytes%10 != 0 {
		floor++
	}
	if availableBytes < floor || obligations > availableBytes-floor {
		return errHistoryFreeFloor
	}
	b.reservedUnmaterializedDownloadBytes = obligations
	for i, r := range reservations {
		r.materializedDownloadBytes = materialized[i]
	}
	return nil
}

// growDownload atomically adds a fallback materialization to an existing
// reservation. It keeps concurrent receipts in the same budget critical section
// and never exposes a release/re-reserve window.
func (b *historyBudget) growDownload(r *historyReservation, downloadBytes int64, availableBytes, totalBytes uint64) error {
	if b == nil || r == nil || r.budget != b || downloadBytes < 0 || totalBytes == 0 || availableBytes > totalBytes {
		return errInvalidHistoryBudget
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if r.released || uint64(downloadBytes) < r.downloadBytes || uint64(downloadBytes) < r.materializedDownloadBytes {
		return errInvalidHistoryBudget
	}
	old := historyUnmaterializedBytes(r.downloadBytes, r.materializedDownloadBytes)
	next := historyUnmaterializedBytes(uint64(downloadBytes), r.materializedDownloadBytes)
	if old > b.reservedUnmaterializedDownloadBytes {
		return errInvalidHistoryBudget
	}
	obligations := b.reservedUnmaterializedDownloadBytes - old
	if next > ^uint64(0)-obligations {
		return errInvalidHistoryBudget
	}
	obligations += next
	floor := totalBytes / 10
	if totalBytes%10 != 0 {
		floor++
	}
	if availableBytes < floor || obligations > availableBytes-floor {
		return errHistoryFreeFloor
	}
	b.reservedUnmaterializedDownloadBytes = obligations
	r.downloadBytes = uint64(downloadBytes)
	return nil
}

func historyUnmaterializedBytes(reserved, materialized uint64) uint64 {
	if materialized >= reserved {
		return 0
	}
	return reserved - materialized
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
