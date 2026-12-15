package folder

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"sort"
	"sync"
	"time"
)

const (
	defaultDownloadConcurrency       = 6
	maxStagedOperations              = 128
	maxStagedBytes             int64 = 32 << 20
)

// downloadPool accounts for network streams and all incoming work from the
// moment it is planned until its durable coordinator result has settled.
type downloadPool struct {
	mu                   sync.Mutex
	streams, streamLimit int
	operations           int
	bytes                int64
	oversized            bool
	streamWaiters        []*poolWaiter
	stageWaiters         []*poolWaiter
}

// batchPayloadAccountingKey prevents the per-file staging copy from being
// counted as another ordinary Fetcher payload.
type batchPayloadAccountingKey struct{}

// ApplyRemoteBatch atomically admits the selected operations before fetchBatch.
// The aggregate receipt is split into per-operation owners before any network
// call and remains held through each durable group result.
func (f *Folder) ApplyRemoteBatch(ctx context.Context, peer string, records []FileInfo, fetchBatch func(context.Context) (map[string][]byte, error), progress Progress, outcome func(FileInfo, error)) (int, int, error) {
	plan := f.planRemoteRecords(peer, records)
	if err := f.validateInboundApply(ctx, peer, plan.steps); err != nil {
		a, b := f.reportBatchPreFetchFailure(plan, progress, outcome, err)
		return a, b, err
	}
	parts := make([]historyReservationPart, 0, len(plan.steps))
	demands := make([]historyDemand, 0, len(plan.steps))
	var total, stagingBytes int64
	for _, st := range plan.steps {
		_, footprint, needsAdmission, err := stepNeedsHistoryAdmission(ctx, st)
		if err != nil {
			failure := f.historyAdmissionFailure(err)
			a, b := f.reportBatchPreFetchFailure(plan, progress, outcome, failure)
			return a, b, failure
		}
		if !needsAdmission {
			continue
		}
		if footprint < 0 || footprint > int64(^uint64(0)>>1)-total {
			failure := historyErrorf(HistoryCapacity, "batch staging footprint overflows")
			a, b := f.reportBatchPreFetchFailure(plan, progress, outcome, failure)
			return a, b, failure
		}
		part := historyReservationPart{index: st.sourceIndex, downloadBytes: footprint}
		if d, ok := historyDemandForStep(st); ok {
			part.demand = []historyDemand{d}
			demands = append(demands, d)
		}
		parts = append(parts, part)
		total += footprint
		if !st.r.Deleted {
			if st.r.Size < 0 || st.r.Size > int64(^uint64(0)>>1)-stagingBytes {
				failure := historyErrorf(HistoryCapacity, "batch staging-pool footprint overflows")
				a, b := f.reportBatchPreFetchFailure(plan, progress, outcome, failure)
				return a, b, failure
			}
			stagingBytes += st.r.Size
		}
	}
	releaseStage, err := f.reserveStagingCount(ctx, stagingBytes, len(plan.steps))
	if err != nil {
		a, b := f.reportBatchPreFetchFailure(plan, progress, outcome, err)
		return a, b, err
	}
	defer releaseStage()

	receipts := make(map[int]*historyReservationReceipt, len(parts))
	if len(parts) != 0 {
		aggregate, reserveErr := f.reserveHistory(ctx, demands, total)
		if reserveErr != nil {
			failure := f.historyAdmissionFailure(reserveErr)
			a, b := f.reportBatchPreFetchFailure(plan, progress, outcome, failure)
			return a, b, failure
		}
		receipts, err = splitHistoryReservation(aggregate, parts)
		if err != nil {
			f.releaseHistoryReservation(aggregate)
			failure := f.historyAdmissionFailure(err)
			a, b := f.reportBatchPreFetchFailure(plan, progress, outcome, failure)
			return a, b, failure
		}
		defer func() {
			for _, receipt := range receipts {
				f.releaseHistoryReservation(receipt)
			}
		}()
	}

	needsFetch := false
	for _, st := range plan.steps {
		needsFetch = needsFetch || st.needsDownload()
	}
	bodies := map[string][]byte(nil)
	var fetchErr error
	if needsFetch {
		if fetchBatch == nil {
			fetchErr = errors.New("no batch fetcher configured")
		} else {
			releaseStream, acquireErr := f.acquireDownload(ctx)
			if acquireErr != nil {
				fetchErr = acquireErr
			} else {
				bodies, fetchErr = fetchBatch(ctx)
				releaseStream()
			}
		}
	}
	var payload uint64
	for _, body := range bodies {
		payload += uint64(len(body))
	}
	f.persistHooks.writeAccounting.addBatchPayloadBytes(payload)
	if errors.Is(fetchErr, ErrInboundSnapshotInvalidated) {
		return 0, 0, fetchErr
	}
	fetch := func(_ context.Context, fi FileInfo, w io.Writer) error {
		body, ok := bodies[fi.Name]
		if !ok {
			return errors.New("batch body unavailable")
		}
		_, err := io.Copy(w, bytes.NewReader(body))
		return err
	}
	ctx = context.WithValue(ctx, batchPayloadAccountingKey{}, true)
	applied, failed := f.applyRemoteResults(ctx, peer, records, fetch, progress, outcome, true, receipts)
	return applied, failed, fetchErr
}

type poolWaiter struct {
	ready  chan struct{}
	stream bool
	bytes  int64
	ops    int
}

func (f *Folder) pool() *downloadPool {
	f.downloadMu.Lock()
	defer f.downloadMu.Unlock()
	if f.downloadPool == nil {
		f.downloadPool = &downloadPool{streamLimit: defaultDownloadConcurrency}
	}
	return f.downloadPool
}

// SetDownloadConcurrency configures the shared per-Folder stream limit before
// peers start. Invalid values preserve the safe default.
func (f *Folder) SetDownloadConcurrency(n int) {
	if n < 1 || n > 8 {
		n = defaultDownloadConcurrency
	}
	f.downloadMu.Lock()
	if f.downloadPool == nil {
		f.downloadPool = &downloadPool{streamLimit: n}
	} else {
		f.downloadPool.mu.Lock()
		if f.downloadPool.streams == 0 && len(f.downloadPool.streamWaiters) == 0 {
			f.downloadPool.streamLimit = n
		}
		f.downloadPool.mu.Unlock()
	}
	f.downloadMu.Unlock()
}

func (p *downloadPool) signal() {
	for len(p.streamWaiters) > 0 && p.streams < p.streamLimit {
		w := p.streamWaiters[0]
		p.streams++
		p.streamWaiters = p.streamWaiters[1:]
		close(w.ready)
	}
	for len(p.stageWaiters) > 0 {
		w := p.stageWaiters[0]
		if p.operations+w.ops > maxStagedOperations || p.oversized || (w.bytes > maxStagedBytes && (w.ops != 1 || p.operations != 0 || p.bytes != 0)) || (w.bytes <= maxStagedBytes && p.bytes+w.bytes > maxStagedBytes) {
			return
		}
		p.operations += w.ops
		if w.bytes > maxStagedBytes {
			p.oversized = true
		} else {
			p.bytes += w.bytes
		}
		p.stageWaiters = p.stageWaiters[1:]
		close(w.ready)
	}
}

func (p *downloadPool) acquire(ctx context.Context, stream bool, bytes int64, ops int) (func(), error) {
	if bytes < 0 {
		return nil, errors.New("negative staging reservation")
	}
	p.mu.Lock()
	w := &poolWaiter{ready: make(chan struct{}), stream: stream, bytes: bytes, ops: ops}
	if stream {
		p.streamWaiters = append(p.streamWaiters, w)
	} else {
		p.stageWaiters = append(p.stageWaiters, w)
	}
	p.signal()
	p.mu.Unlock()
	select {
	case <-w.ready:
		if err := ctx.Err(); err != nil {
			p.mu.Lock()
			p.releaseLocked(stream, bytes, ops)
			p.signal()
			p.mu.Unlock()
			return nil, err
		}
		var once sync.Once
		return func() {
			once.Do(func() {
				p.mu.Lock()
				p.releaseLocked(stream, bytes, ops)
				p.signal()
				p.mu.Unlock()
			})
		}, nil
	case <-ctx.Done():
		p.mu.Lock()
		waiting := false
		waiters := &p.stageWaiters
		if stream {
			waiters = &p.streamWaiters
		}
		for i, pending := range *waiters {
			if pending == w {
				*waiters = append((*waiters)[:i], (*waiters)[i+1:]...)
				waiting = true
				break
			}
		}
		if !waiting {
			p.releaseLocked(stream, bytes, ops)
		}
		p.signal()
		p.mu.Unlock()
		return nil, ctx.Err()
	}
}

func (p *downloadPool) releaseLocked(stream bool, bytes int64, ops int) {
	if stream {
		p.streams--
		return
	}
	p.operations -= ops
	if bytes > maxStagedBytes {
		p.oversized = false
	} else {
		p.bytes -= bytes
	}
}

func (f *Folder) reserveStaging(ctx context.Context, bytes int64) (func(), error) {
	return f.reserveStagingCount(ctx, bytes, 1)
}
func (f *Folder) reserveStagingCount(ctx context.Context, bytes int64, ops int) (func(), error) {
	return f.pool().acquire(ctx, false, bytes, ops)
}
func (f *Folder) acquireDownload(ctx context.Context) (func(), error) {
	return f.pool().acquire(ctx, true, 0, 0)
}

// DurableState returns a detached, canonical index snapshot and its durable
// store epoch/generation. Lock order is scanMu -> saveMu -> mu.
func (f *Folder) DurableState() ([]FileInfo, string, uint64) {
	f.scanMu.Lock()
	f.saveMu.Lock()
	f.mu.Lock()
	files := make([]FileInfo, 0, len(f.files))
	for _, fi := range f.files {
		if ignoredWith(f.ignore, fi.Name) {
			continue
		}
		c := *fi
		c.Version = fi.Version.Copy()
		files = append(files, c)
	}
	epoch, cursor := hex.EncodeToString(f.store.state.StoreID[:]), f.durableGeneration
	f.mu.Unlock()
	f.saveMu.Unlock()
	f.scanMu.Unlock()
	sort.Slice(files, func(i, j int) bool { return files[i].Name < files[j].Name })
	return files, epoch, cursor
}

// WaitDurable blocks until the durable cursor or epoch differs, timeout elapses,
// or ctx is canceled. It captures the wake channel before reading the durable
// snapshot so a commit cannot be lost between snapshot and wait registration.
func (f *Folder) WaitDurable(ctx context.Context, epoch string, cursor uint64, timeout time.Duration) error {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		f.mu.Lock()
		changed := f.changed
		f.mu.Unlock()
		currentEpoch, currentCursor := f.DurableCursor()
		if currentEpoch != epoch || currentCursor != cursor {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return nil
		}
	}
}
