package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"sharedir/internal/folder"
	"sharedir/internal/transport"
)

func (d *Daemon) applyPeerDue(ctx context.Context, client *transport.Client, addr, peerID, short, epoch string, cursor uint64, due []folder.FileInfo, queue *peerQueue, progress folder.Progress) (int, int) {
	applied, failed, _, _ := d.applyPeerDueWithEvidence(ctx, client, addr, peerID, short, epoch, cursor, due, queue, progress, nil)
	return applied, failed
}

func (d *Daemon) applyPeerDueWithEvidence(ctx context.Context, client *transport.Client, addr, peerID, short, epoch string, cursor uint64, due []folder.FileInfo, queue *peerQueue, progress folder.Progress, evidence *folder.InboundSnapshotEvidence) (int, int, bool, bool) {
	applyCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	if evidence != nil {
		applyCtx = folder.WithInboundSnapshot(applyCtx, evidence)
	}
	var small, singles []folder.FileInfo
	var bytes int64
	for _, fi := range due {
		if !fi.Deleted && fi.Size <= 256<<10 && d.folder.NeedsRemoteContent(short, fi) && len(small) < 64 && bytes+fi.Size <= 8<<20 {
			small = append(small, fi)
			bytes += fi.Size
		} else {
			singles = append(singles, fi)
		}
	}
	applied, failed := 0, 0
	var invalidated, historyBlocked, historyHandled atomic.Bool
	handleHistoryFailure := func(err error) bool {
		if evidence == nil {
			return false
		}
		var historyErr *folder.HistoryOperationError
		if !errors.As(err, &historyErr) {
			return false
		}
		invalidated.Store(true)
		cancel()
		if historyHandled.CompareAndSwap(false, true) && historyErr.Code == folder.HistoryCapacity {
			if permit := evidence.Permit(); permit != nil {
				if markErr := d.folder.MarkMassChangeWaitingForHistory(permit); markErr != nil {
					if d.Log != nil {
						d.Log.Printf("mass-change history wait: %v", markErr)
					}
				} else {
					historyBlocked.Store(true)
				}
			} else {
				historyBlocked.Store(true)
			}
		}
		return true
	}
	if len(small) > 0 {
		items := make([]transport.BatchItem, 0, len(small))
		byID := make(map[string]folder.FileInfo, len(small))
		for i, fi := range small {
			id := fmt.Sprintf("%d", i)
			items = append(items, transport.BatchItem{ID: id, Name: fi.Name, Hash: fi.Hash, Size: fi.Size})
			byID[id] = fi
		}
		var changed []folder.FileInfo
		a, f, _ := d.folder.ApplyRemoteBatch(applyCtx, short, small, func(batchCtx context.Context) (map[string][]byte, error) {
			if evidence != nil {
				if err := d.folder.ValidateInboundSnapshotEvidenceBatch(evidence, peerID, short, epoch, cursor, small); err != nil {
					invalidated.Store(true)
					return nil, folder.ErrInboundSnapshotInvalidated
				}
			}
			attemptCtx, stopAttempt := context.WithTimeout(batchCtx, 20*time.Second)
			defer stopAttempt()
			var stopEvidence bool
			var got map[string]transport.BatchResult
			var err error
			if evidence != nil {
				got, stopEvidence, err = client.FetchFilesUntil(attemptCtx, addr, items, func(header transport.BatchHeader) bool {
					if header.Status == "version_changed" || header.Status == "not_found" {
						invalidated.Store(true)
						return true
					}
					return false
				})
			} else {
				got, err = client.FetchFiles(attemptCtx, addr, items)
			}
			bodies := make(map[string][]byte)
			for id, result := range got {
				fi, ok := byID[id]
				if !ok {
					continue
				}
				if result.Header.Status == "ok" {
					bodies[fi.Name] = result.Body
				}
				if result.Header.Status == "version_changed" || result.Header.Status == "not_found" {
					if evidence != nil {
						invalidated.Store(true)
					} else {
						changed = append(changed, fi)
					}
				}
			}
			if stopEvidence {
				return bodies, folder.ErrInboundSnapshotInvalidated
			}
			if evidence != nil {
				if validateErr := d.folder.ValidateInboundSnapshotEvidenceBatch(evidence, peerID, short, epoch, cursor, small); validateErr != nil {
					invalidated.Store(true)
					return bodies, folder.ErrInboundSnapshotInvalidated
				}
			}
			return bodies, err
		}, progress, func(fi folder.FileInfo, err error) {
			qe := queue.activeEpoch(peerID)
			if err != nil {
				if handleHistoryFailure(err) {
					return
				}
				if evidence != nil && (invalidated.Load() || isMassGateError(err)) {
					invalidated.Store(true)
					cancel()
				} else {
					queue.failed(peerID, qe, fi, time.Now())
				}
			} else {
				queue.applied(peerID, qe, fi)
			}
		})
		applied += a
		failed += f
		if evidence == nil {
			for _, old := range changed {
				refreshPeerName(ctx, client, addr, peerID, epoch, cursor, old, queue)
			}
		}
		if invalidated.Load() {
			return applied, failed, true, historyBlocked.Load()
		}
	}
	if len(singles) > 0 {
		var changed []folder.FileInfo
		fetch := client.Fetcher(addr)
		delta := client.DeltaFetcher(addr)
		if evidence == nil {
			a, f := d.folder.ApplyRemoteResults(folder.WithDeltaFetcher(applyCtx, delta), short, singles, fetch, progress, func(fi folder.FileInfo, err error) {
				qe := queue.activeEpoch(peerID)
				if err != nil {
					queue.failed(peerID, qe, fi, time.Now())
					if errors.Is(err, transport.ErrVersionChanged) || errors.Is(err, transport.ErrFileUnavailable) {
						changed = append(changed, fi)
					} else if errors.Is(err, transport.ErrPeerPaused) {
						changed = append(changed, fi)
					}
				} else {
					queue.applied(peerID, qe, fi)
				}
			})
			applied += a
			failed += f
			for _, old := range changed {
				refreshPeerName(ctx, client, addr, peerID, epoch, cursor, old, queue)
			}
			return applied, failed, false, false
		}

		if err := d.folder.ValidateInboundSnapshotEvidenceBatch(evidence, peerID, short, epoch, cursor, singles); err != nil {
			return applied, failed, true, false
		}
		byName := make(map[string]folder.FileInfo, len(singles))
		for _, fi := range singles {
			byName[fi.Name] = fi
		}
		guardedFetch := folder.Fetcher(func(fetchCtx context.Context, fi folder.FileInfo, w io.Writer) error {
			if invalidated.Load() {
				return folder.ErrInboundSnapshotInvalidated
			}
			if err := d.folder.ValidateInboundSnapshotEvidence(evidence, peerID, short, epoch, cursor, fi); err != nil {
				invalidated.Store(true)
				cancel()
				return err
			}
			err := fetch(fetchCtx, fi, w)
			if errors.Is(err, transport.ErrVersionChanged) || errors.Is(err, transport.ErrFileUnavailable) {
				invalidated.Store(true)
				cancel()
				return err
			}
			if err == nil {
				if validateErr := d.folder.ValidateInboundSnapshotEvidence(evidence, peerID, short, epoch, cursor, fi); validateErr != nil {
					invalidated.Store(true)
					cancel()
					return validateErr
				}
			}
			return err
		})
		guardedDelta := folder.DeltaFetcher(func(fetchCtx context.Context, request folder.DeltaRequest, emit func(folder.DeltaBlock) error) error {
			if invalidated.Load() {
				return folder.ErrInboundSnapshotInvalidated
			}
			fi, ok := byName[request.Name]
			if !ok {
				invalidated.Store(true)
				cancel()
				return folder.ErrInboundSnapshotInvalidated
			}
			if err := d.folder.ValidateInboundSnapshotEvidence(evidence, peerID, short, epoch, cursor, fi); err != nil {
				invalidated.Store(true)
				cancel()
				return err
			}
			err := delta(fetchCtx, request, emit)
			if errors.Is(err, transport.ErrVersionChanged) || errors.Is(err, transport.ErrFileUnavailable) {
				invalidated.Store(true)
				cancel()
				return err
			}
			if err == nil {
				if validateErr := d.folder.ValidateInboundSnapshotEvidence(evidence, peerID, short, epoch, cursor, fi); validateErr != nil {
					invalidated.Store(true)
					cancel()
					return validateErr
				}
			}
			return err
		})
		a, f := d.folder.ApplyRemoteResults(folder.WithDeltaFetcher(applyCtx, guardedDelta), short, singles, guardedFetch, progress, func(item folder.FileInfo, err error) {
			qe := queue.activeEpoch(peerID)
			if err != nil {
				if handleHistoryFailure(err) {
					return
				}
				if invalidated.Load() || isMassGateError(err) {
					invalidated.Store(true)
					cancel()
				} else {
					queue.failed(peerID, qe, item, time.Now())
				}
			} else if !invalidated.Load() {
				queue.applied(peerID, qe, item)
			}
		})
		applied += a
		failed += f
	}
	return applied, failed, invalidated.Load(), historyBlocked.Load()
}

func refreshPeerName(ctx context.Context, client *transport.Client, addr, peerID, epoch string, cursor uint64, old folder.FileInfo, queue *peerQueue) {
	refreshCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	idx, err := client.IndexSince(refreshCtx, addr, epoch, cursor, old.Name)
	cancel()
	if err == nil && idx != nil && len(idx.Files) > 0 {
		// Keep the accepted whole-index cursor intact if the named snapshot
		// observed later commits. The next ordinary poll will fetch that delta.
		queue.replaceName(peerID, idx.StoreEpoch, cursor, idx.Files[0])
	}
}
