package folder

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
)

type applyOperation struct {
	peer     string
	step     step
	staged   *stagedApply
	original FileInfo
}
type applyBatch struct {
	next      map[string]*FileInfo
	clock     uint64
	trees     []*commitTree
	cleanup   []func()
	conflicts map[string]string
}

func copyApplyFiles(files map[string]*FileInfo) map[string]*FileInfo {
	next := make(map[string]*FileInfo, len(files))
	for name, fi := range files {
		c := *fi
		c.Version = fi.Version.Copy()
		next[name] = &c
	}
	return next
}
func validateGroupIncoming(g groupIntent, trees []*commitTree, devices deviceMap) error {
	if len(g.Entries) != len(trees) {
		return errors.New("group incoming preparation count differs")
	}
	for i, entry := range g.Entries {
		if entry.Tmp == "" {
			continue
		}
		tree := trees[i]
		if tree == nil || tree.incoming == nil || tree.tmpParent == nil || entry.After == nil {
			return errors.New("group incoming preparation is incomplete")
		}
		if err := verifyCloneLeaf(tree.tmpParent, path.Base(entry.Tmp), tree.incoming); err != nil {
			if errors.Is(err, errCloneChanged) {
				return errLocalChanged
			}
			return err
		}
		dev, ino, err := fileDevice(tree.incoming)
		if err != nil {
			return err
		}
		if (captureIdentity{Device: devices.device(dev), Inode: ino}) != entry.IncomingIdentity {
			return errLocalChanged
		}
		info, err := verifyIncomingFile(tree.incoming, entry.After.Hash, entry.After.Size, entry.After.Exec)
		if err != nil {
			if errors.Is(err, errCloneChanged) {
				return errLocalChanged
			}
			return err
		}
		if info.ModTime().UnixNano() != entry.After.ModTime {
			return errLocalChanged
		}
		if err := verifyCloneLeaf(tree.tmpParent, path.Base(entry.Tmp), tree.incoming); err != nil {
			if errors.Is(err, errCloneChanged) {
				return errLocalChanged
			}
			return err
		}
	}
	return nil
}

func (f *Folder) submitApply(ctx context.Context, peer string, generation uint64, st step, staged *stagedApply) (step, error) {
	original := st.r
	original.Version = st.r.Version.Copy()
	op := &applyOperation{peer: peer, step: st, staged: staged, original: original}
	f.applyMu.Lock()
	if f.applyCoordinator == nil {
		f.applyCoordinator = newGroupCoordinator(f.applyGroup)
	}
	c := f.applyCoordinator
	f.applyMu.Unlock()
	size := int64(0)
	if st.act != mergeOnly && st.act != skip && !st.r.Deleted {
		size = st.r.Size
	}
	err := c.submit(ctx, []string{st.r.Name}, generation, size, op)
	return op.step, err
}

// DrainApply is called before releasing a root or binding. Callers already
// cancel/drain peer runners before confirmation; never wait with scanMu held.
// DrainApply stops admission, cancels uncommitted requests, and waits for any
// intent-bearing group commit before a caller releases the folder generation.
func (f *Folder) DrainApply() {
	f.applyMu.Lock()
	c := f.applyCoordinator
	if c != nil {
		c.close(true)
		f.applyCoordinator = nil
	}
	f.applyMu.Unlock()
}

// PendingApplyCount reports ready operations waiting for the next durable
// group, for lifecycle diagnostics and deterministic drain tests.
func (f *Folder) PendingApplyCount() int {
	f.applyMu.Lock()
	c := f.applyCoordinator
	f.applyMu.Unlock()
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.pending)
}

func (f *Folder) applyGroup(requests []*groupRequest) error {
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	f.mu.Lock()
	batch := &applyBatch{next: copyApplyFiles(f.files), clock: f.clock, conflicts: make(map[string]string)}
	before := copyApplyFiles(f.files)
	f.mu.Unlock()
	defer func() {
		for i := len(batch.cleanup) - 1; i >= 0; i-- {
			batch.cleanup[i]()
		}
	}()
	for _, req := range requests {
		op := req.apply
		final, err := f.prepareApply(req.Context, op.peer, req.Generation, op.step, op.staged, batch)
		if err != nil {
			return err
		}
		op.step = final
	}
	// Cancellation and epoch are checked once more immediately before intent.
	for _, req := range requests {
		if err := req.Context.Err(); err != nil {
			return err
		}
		if req.Generation != f.ConfirmedGeneration() {
			return errLocalChanged
		}
	}
	g := groupIntent{Schema: groupIntentHistorySchema, StoreID: f.store.state.StoreID, BaseGeneration: f.store.state.Generation, Generation: f.store.state.Generation + 1, ConfirmedGeneration: f.confirmedGeneration, Binding: f.binding, Clock: batch.clock}
	if _, err := rand.Read(g.TxID[:]); err != nil {
		return fmt.Errorf("group tx id: %w", err)
	}
	var trees []*commitTree
	var dirs []*os.File
	for _, req := range requests {
		name := req.apply.step.r.Name
		after := batch.next[name]
		old := before[name]
		if old != nil && after != nil && storeDigest(*recoveryFile(old)) == storeDigest(*recoveryFile(after)) {
			continue
		}
		if old == nil && after == nil {
			continue
		}
		var tree *commitTree
		for _, t := range batch.trees {
			if t.intent.After.Name == name {
				tree = t
				break
			}
		}
		entry := groupIntentEntry{Target: req.apply.staged.disk, Before: old, After: after}
		if tree == nil {
			tree = &commitTree{mutate: func() error { return nil }}
		} else {
			// A newly discovered local version must be scanned/replanned before
			// capturing it: recovery Before must describe both index and old bytes.
			if tree.intent.Before != nil && old != nil && storeDigest(*recoveryFile(tree.intent.Before)) != storeDigest(*recoveryFile(old)) {
				return errLocalChanged
			}
			entry.Tmp, entry.Capture, entry.Identity = tree.intent.Tmp, tree.intent.Capture, tree.intent.Identity
			if tree.incoming != nil {
				dev, ino, err := fileDevice(tree.incoming)
				if err != nil {
					return err
				}
				entry.IncomingIdentity = captureIdentity{f.deviceMap().device(dev), ino}
			}
			// Conflict promotion must use the name reserved by the durable intent.
			if req.apply.step.act == takeWithConflict {
				entry.Conflict = path.Join(path.Dir(entry.Target), conflictLeaf(entry.Target, f.me, old.Hash, captureToken()))
				batch.conflicts[name] = entry.Conflict
			}
			if historyEligible(entry) {
				if req.History == nil || req.apply.staged == nil || req.apply.staged.history == nil ||
					req.apply.staged.history.origin != entry.Identity {
					return historyAdmissionErrorForChangedEligibility()
				}
				entry.History = req.apply.staged.history
			}
			dirs = append(dirs, tree.dirs...)
		}
		g.Entries = append(g.Entries, entry)
		trees = append(trees, tree)
	}
	if len(g.Entries) == 0 {
		if err := f.guardRootWithSaveLock(true); err != nil {
			return err
		}
		if err := f.validateInboundGroupLocked(g, requests); err != nil {
			return err
		}
		f.compactIdleLocked(0, 0)
		return nil
	}
	cleanupComplete := false
	if err := f.commitGroupLocked(g, trees, dirs, func() { f.files = batch.next; f.clock = batch.clock; f.notify() }, &cleanupComplete, func() error {
		for _, req := range requests {
			if err := req.Context.Err(); err != nil {
				return err
			}
			if req.Generation != f.ConfirmedGeneration() {
				return errLocalChanged
			}
		}
		if err := f.guardRootWithSaveLock(true); err != nil {
			return err
		}
		if err := f.validateInboundGroupLocked(g, requests); err != nil {
			return err
		}
		if err := f.revalidateHistoryGroupLocked(context.Background(), g, requests); err != nil {
			return err
		}
		return validateGroupIncoming(g, trees, f.deviceMap())
	}); err != nil {
		return err
	}
	receipts, historyIDs := historySettlementIDs(g, requests)
	if cleanupComplete {
		if err := f.settleHistoryReservationsLocked(context.Background(), receipts, historyIDs); err != nil {
			f.retainPendingHistorySettlement(g, receipts, historyIDs)
			if f.log != nil {
				f.log.Printf("history reservation settlement (will retry): %v", err)
			}
		}
	} else {
		f.retainPendingHistorySettlement(g, receipts, historyIDs)
	}
	// G4 publication is final, but its cleanup marker may still need parent
	// directories for a retry. Prune only after cleanup completed durably.
	if cleanupComplete {
		for _, e := range g.Entries {
			if e.After == nil || !e.After.Deleted {
				continue
			}
			for dir := path.Dir(e.Target); dir != "."; dir = path.Dir(dir) {
				if err := f.root.unlink(dir, true); err != nil {
					break
				}
				parent, _, err := f.root.parent(dir, false)
				if err != nil {
					if f.log != nil {
						f.log.Printf("зачистка каталога %s отложена: %v", dir, err)
					}
					break
				}
				err = f.persistHooks.fsyncOnly(parent, "prune")
				parent.Close()
				if err != nil {
					if f.log != nil {
						f.log.Printf("зачистка каталога %s отложена: %v", dir, err)
					}
					break
				}
			}
		}
	}
	// Группа завершена, интент убран (или оставлен на повтор): проверяем
	// порог размера/поколений журнала — момент «между группами».
	f.compactIdleLocked(0, 0)
	return nil
}

// recoverApplyIntent requires scanMu (root stability); Open has already
// verified/truncated the log before dispatching recovery.
func (f *Folder) recoverApplyIntent() error {
	data, err := os.ReadFile(f.intentPath())
	if errors.Is(err, os.ErrNotExist) {
		return f.recoverOrphanHistoryStages()
	}
	if err != nil {
		return err
	}
	var header struct{ Schema uint32 }
	if err = json.Unmarshal(data, &header); err != nil {
		return err
	}
	if header.Schema == 0 {
		return f.recoverIntent()
	}
	var g groupIntent
	if err = json.Unmarshal(data, &g); err != nil {
		return err
	}
	log, err := os.Open(f.store.log.Name())
	if err != nil {
		return err
	}
	defer log.Close()
	if _, err = log.Seek(logHeaderSize, io.SeekStart); err != nil {
		return err
	}
	var committed *storeFrame
	for {
		frame, e := decodeFrame(log)
		if e == io.EOF {
			break
		}
		if e != nil {
			return e
		}
		if frame.TxID == g.TxID {
			c := frame
			committed = &c
		}
	}
	if err = f.guardRoot(); err != nil {
		return err
	}
	if err = f.recoverGroupUnlocked(g, f.store.state, committed, false); err != nil {
		return err
	}
	return f.recoverOrphanHistoryStages()
}
