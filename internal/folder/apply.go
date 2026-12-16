package folder

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"golang.org/x/sys/unix"
	"io"
	"os"
	"path"
	"strings"
	"sync"
)

// Fetcher скачивает содержимое файла fi у пира в w.
type Fetcher func(ctx context.Context, fi FileInfo, w io.Writer) error

type action int

const (
	skip action = iota
	take
	takeWithConflict
	mergeOnly
)

// decide определяет, что делать с удалённой записью r при локальной l.
// Решение симметрично: пир, сравнивая те же записи со своей стороны,
// приходит к зеркальному выводу, поэтому обе стороны сходятся к одной версии.
func (f *Folder) decide(l *FileInfo, r *FileInfo, peer string) action {
	if l == nil {
		return take
	}
	switch r.Version.Compare(l.Version) {
	case Equal, Lesser:
		return skip
	case Greater:
		return take
	}
	// Параллельные изменения.
	switch {
	case l.Deleted && r.Deleted:
		return mergeOnly
	case !l.Deleted && !r.Deleted && l.Hash == r.Hash && l.Exec == r.Exec:
		return mergeOnly
	case l.Deleted:
		return take // правка важнее удаления
	case r.Deleted:
		return skip
	}
	if r.ModTime > l.ModTime || (r.ModTime == l.ModTime && peer > f.me) {
		return takeWithConflict
	}
	return skip // мы победили; пир сам сохранит свою версию как конфликтную
}

// Event — что произошло с файлом при применении изменений пира.
type Event string

const (
	EventReceived Event = "in"
	EventDeleted  Event = "deleted"
	EventConflict Event = "conflict"
)

// Progress получает план и ход применения изменений пира. Может быть nil.
type Progress interface {
	Plan(files int, bytes int64)
	Done(fi FileInfo, ev Event, bytes int64)
}

type step struct {
	l           *FileInfo
	r           FileInfo
	act         action
	sourceIndex int
	history     *historyReservationReceipt
}

// needsDownload — придётся ли тянуть содержимое с пира.
func (s step) needsDownload() bool {
	return !s.r.Deleted && (s.l == nil || s.l.Deleted || s.l.Hash != s.r.Hash || s.act == takeWithConflict)
}

// NeedsRemoteContent reports whether applying fi currently requires its body.
// It is a planning hint only; prepareApply repeats the decision before commit.
func (f *Folder) NeedsRemoteContent(peer string, fi FileInfo) bool {
	if f.retiredCovers(fi) {
		return false
	}
	f.mu.Lock()
	var local *FileInfo
	if cur := f.files[fi.Name]; cur != nil {
		c := *cur
		c.Version = cur.Version.Copy()
		local = &c
	}
	f.mu.Unlock()
	if f.Ignored(fi.Name) {
		return false
	}
	act := f.decide(local, &fi, peer)
	if act == skip && !(local != nil && fi.Deleted && !local.Deleted && fi.Version.Compare(local.Version) == Concurrent) {
		return false
	}
	st := step{l: local, r: fi, act: act}
	return st.needsDownload() && !f.hasReusableContent(fi)
}

// ApplyRemote сверяет индекс пира с локальным и подтягивает изменения.
// Возвращает число применённых записей и число неудач (их стоит повторить).
func (f *Folder) ApplyRemote(ctx context.Context, peer string, remote []FileInfo, fetch Fetcher, progress Progress) (applied, failed int) {
	return f.ApplyRemoteResults(ctx, peer, remote, fetch, progress, nil)
}

// ApplyRemoteResults is ApplyRemote with a serialized per-record durable
// outcome callback. A nil error includes records already equal to local state.
func (f *Folder) ApplyRemoteResults(ctx context.Context, peer string, remote []FileInfo, fetch Fetcher, progress Progress, outcome func(FileInfo, error)) (applied, failed int) {
	return f.applyRemoteResults(ctx, peer, remote, fetch, progress, outcome, false, nil)
}

func (f *Folder) applyRemoteResults(ctx context.Context, peer string, remote []FileInfo, fetch Fetcher, progress Progress, outcome func(FileInfo, error), stagingReserved bool, batchReceipts map[int]*historyReservationReceipt) (applied, failed int) {
	generation := f.ConfirmedGeneration()
	plan := f.planRemoteRecords(peer, remote)
	failed = plan.failed
	for _, item := range plan.outcomes {
		if outcome != nil {
			outcome(item.fi, item.err)
		}
	}
	steps := plan.steps
	if batchReceipts != nil {
		selected := steps[:0]
		for _, st := range steps {
			st.history = batchReceipts[st.sourceIndex]
			_, _, needsAdmission, admissionErr := stepNeedsHistoryAdmission(ctx, st)
			if admissionErr != nil {
				failed++
				if outcome != nil {
					outcome(st.r, admissionErr)
				}
				continue
			}
			if st.history == nil && needsAdmission {
				failed++
				if outcome != nil {
					outcome(st.r, historyAdmissionErrorForChangedEligibility())
				}
				continue
			}
			selected = append(selected, st)
		}
		steps = selected
	}
	if progress != nil && plan.files > 0 {
		progress.Plan(plan.files, plan.bytes)
	}
	if err := f.validateInboundApply(ctx, peer, steps); err != nil {
		failed += len(steps)
		if outcome != nil {
			for _, st := range steps {
				outcome(st.r, err)
			}
		}
		return 0, failed
	}

	// A fixed worker set bounds both goroutines and commit waiters. Pool permits
	// are acquired before staging and held until durable submit/cleanup returns.
	type result struct {
		st  step
		err error
	}
	results := make(chan result, 64)
	jobs := make(chan step)
	var wg sync.WaitGroup
	workers := min(64, len(steps))
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for st := range jobs {
				var release func()
				var err error
				footprint, estimateErr := applyMaterializationEstimate(ctx, st)
				if estimateErr != nil {
					err = estimateErr
				}
				if err == nil && !stagingReserved {
					poolBytes := int64(0)
					if !st.r.Deleted {
						poolBytes = st.r.Size
					}
					release, err = f.reserveStaging(ctx, poolBytes)
				}
				if err == nil && !stagingReserved {
					demand, hasDemand := historyDemandForStep(st)
					if hasDemand || st.needsDownload() || footprint != 0 {
						var demands []historyDemand
						if hasDemand {
							demands = []historyDemand{demand}
						}
						st.history, err = f.reserveHistory(ctx, demands, footprint)
					}
				}
				if err == nil {
					st, err = f.applyOne(ctx, peer, generation, st, fetch, stagingReserved, st.history)
				} else if st.history != nil {
					f.releaseHistoryReservation(st.history)
				}
				if release != nil {
					release()
				}
				results <- result{st, err}
			}
		}()
	}
	go func() {
		defer close(jobs)
		for _, st := range steps {
			select {
			case jobs <- st:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() { wg.Wait(); close(results) }()
	for res := range results {
		st := res.st
		if res.err != nil {
			if f.log != nil {
				f.log.Printf("%s: %s: %v", peer, st.r.Name, res.err)
			}
			failed++
			if outcome != nil {
				outcome(st.r, res.err)
			}
			continue
		}
		if outcome != nil {
			outcome(st.r, nil)
		}
		if st.act == skip {
			continue
		}
		applied++
		if progress != nil && st.act != mergeOnly {
			ev, n := EventReceived, int64(0)
			if st.r.Deleted {
				ev = EventDeleted
			} else if st.act == takeWithConflict {
				ev = EventConflict
			}
			if st.needsDownload() {
				n = st.r.Size
			}
			progress.Done(st.r, ev, n)
		}
	}
	return applied, failed
}

var errLocalChanged = errors.New("файл изменён локально, повторим после сканирования")

// applyOne treats step as a forecast only. Network I/O never holds scanMu.
func (f *Folder) applyOne(ctx context.Context, peer string, generation uint64, st step, fetch Fetcher, streamReserved bool, receipt *historyReservationReceipt) (step, error) {
	if e := f.Blocked(); e != nil {
		f.releaseHistoryReservation(receipt)
		return st, e
	}
	limited := fetch
	if !streamReserved {
		limited = Fetcher(func(ctx context.Context, fi FileInfo, w io.Writer) error {
			release, err := f.acquireDownload(ctx)
			if err != nil {
				return err
			}
			defer release()
			if fetch == nil {
				return errors.New("no fetcher configured")
			}
			return fetch(ctx, fi, w)
		})
	}
	if delta, ok := ctx.Value(deltaFetcherKey{}).(DeltaFetcher); ok && delta != nil && !streamReserved {
		ctx = WithDeltaFetcher(ctx, func(ctx context.Context, req DeltaRequest, emit func(DeltaBlock) error) error {
			release, err := f.acquireDownload(ctx)
			if err != nil {
				return err
			}
			defer release()
			return delta(ctx, req, emit)
		})
	}
	prepared, err := f.stageApply(ctx, st, limited)
	if err != nil {
		f.releaseHistoryReservation(receipt)
		return st, err
	}
	prepared.reservation = receipt
	defer prepared.close(f)
	if receipt != nil && prepared.tmp != "" {
		if err = f.shrinkHistoryReservationDownload(receipt, uint64(st.r.Size)); err != nil {
			return st, err
		}
		if err = f.markHistoryReservationMaterialized(receipt, uint64(st.r.Size)); err != nil {
			return st, err
		}
	}
	return f.submitApply(ctx, peer, generation, st, prepared)
}

func (f *Folder) applyStaged(ctx context.Context, peer string, generation uint64, st step, prepared *stagedApply) (step, error) {
	return f.prepareApply(ctx, peer, generation, st, prepared, nil)
}

func (f *Folder) prepareApply(ctx context.Context, peer string, generation uint64, st step, prepared *stagedApply, batch *applyBatch) (step, error) {
	r := st.r
	acceptedHash, acceptedSize := r.Hash, r.Size
	root := prepared.root
	if root == nil {
		return st, errLocalChanged
	}
	tmp := prepared.tmp
	if batch == nil {
		f.scanMu.Lock()
		defer f.scanMu.Unlock()
	}
	if f.Ignored(r.Name) {
		st.act = skip
		return st, nil
	}
	if err := ctx.Err(); err != nil {
		return st, err
	}
	if generation != f.ConfirmedGeneration() {
		return st, errLocalChanged
	}
	if err := f.guardRootWithSaveLock(batch != nil); err != nil {
		return st, err
	}
	if batch == nil {
		f.saveMu.Lock()
		defer f.saveMu.Unlock()
	}
	if f.retiredCoversLocked(r) {
		st.act = skip
		return st, nil
	}
	var next map[string]*FileInfo
	var clock uint64
	if batch != nil {
		next, clock = batch.next, batch.clock
	} else {
		f.mu.Lock()
		next = copyApplyFiles(f.files)
		clock = f.clock
		f.mu.Unlock()
	}
	save := func(tree *commitTree) error {
		if batch == nil {
			return f.commitApply(next, clock, tree)
		}
		batch.clock = clock
		if tree != nil {
			batch.trees = append(batch.trees, tree)
		}
		return nil
	}
	var deferLater []func()
	defer func() {
		for i := len(deferLater) - 1; i >= 0; i-- {
			deferLater[i]()
		}
	}()
	cleanup := func(fn func()) {
		if batch == nil {
			deferLater = append(deferLater, fn)
		} else {
			batch.cleanup = append(batch.cleanup, fn)
		}
	}
	l := next[r.Name]
	disk := r.Name
	if l != nil {
		disk = l.diskPath()
	}
	if !validDisk(r.Name, disk) {
		return st, errLocalChanged
	}
	// Register an external edit before deciding against the incoming vector.
	local, info := prepared.local, prepared.info
	if disk != prepared.disk || (l != nil && !l.Deleted) != (local != nil) {
		return st, errLocalChanged
	}
	if local == nil {
		current, openErr := root.openRead(disk)
		if openErr == nil {
			closeErr := current.Close()
			if closeErr != nil {
				return st, closeErr
			}
			return st, historyAdmissionErrorForChangedEligibility()
		}
		if !errors.Is(openErr, os.ErrNotExist) && !errors.Is(openErr, unix.ENOENT) {
			return st, openErr
		}
	}
	if local != nil {
		// Only stat under scanMu; the bytes were verified during staging.
		current, err := root.openRead(disk)
		if err != nil {
			return st, err
		}
		actual, err := current.Stat()
		current.Close()
		if err != nil {
			return st, err
		}
		if scanStatFromInfo(actual) != scanStatFromInfo(info) {
			return st, errLocalChanged
		}
		hash := prepared.hash
		if hash != l.Hash || actual.Size() != l.Size || actual.ModTime().UnixNano() != l.ModTime ||
			(actual.Mode().Perm()&0100 != 0) != l.Exec {
			c := *l
			c.Hash = hash
			c.Size = actual.Size()
			c.ModTime = actual.ModTime().UnixNano()
			c.Exec = actual.Mode().Perm()&0100 != 0
			clock++
			c.Version = l.Version.Copy()
			c.Version[f.me] = clock
			l = &c
			next[r.Name] = l
			if err := save(nil); err != nil {
				return st, err
			}
			if batch == nil {
				next = copyApplyFiles(next)
				l = next[r.Name]
			}
		}
	}
	act := f.decide(l, &r, peer)
	st = step{l: l, r: r, act: act, sourceIndex: st.sourceIndex, history: st.history}
	if demand, required := historyDemandForStep(st); required && !historyReceiptMatchesDemand(prepared.reservation, demand) {
		return st, historyAdmissionErrorForChangedEligibility()
	}
	if act == skip {
		// Concurrent edit/delete converges by remembering both vectors.
		if l != nil && r.Deleted && !l.Deleted && r.Version.Compare(l.Version) == Concurrent {
			c := *l
			c.Version = l.Version.Merge(r.Version)
			next[r.Name] = &c
			return st, save(nil)
		}
		return st, nil
	}
	if act == mergeOnly {
		c := *l
		c.Version = l.Version.Merge(r.Version)
		next[r.Name] = &c
		return st, save(nil)
	}
	if st.needsDownload() && tmp == "" {
		return st, errLocalChanged
	}
	parent, leaf, err := root.parent(disk, true)
	if err != nil {
		return st, err
	}
	cleanup(func() { parent.Close() })
	r.Disk = ""
	r.StoreDeletedAt = 0
	if disk != r.Name {
		r.Disk = disk
	}
	var incoming *os.File
	var movedFrom *os.File
	if !r.Deleted {
		// Keep intent/recovery staging as a valid sibling of the final target.
		staged := path.Join(path.Dir(disk), tmpPrefix+captureToken())
		var source *os.File
		ownedSource := prepared.tmpOwner != nil
		if ownedSource {
			if tmp == "" || tmp != prepared.tmpOwner.name {
				return st, errCloneChanged
			}
			source, err = prepared.tmpOwner.openVerifiedSource(acceptedHash, acceptedSize)
		} else if tmp != "" {
			return st, errCloneChanged
		} else if local != nil {
			source = local
			_, err = source.Seek(0, 0)
		} else {
			err = errLocalChanged
		}
		if err != nil {
			return st, err
		}

		transferred := false
		if ownedSource {
			sourceParent, duplicateErr := duplicateCloseOnExec(prepared.tmpOwner.parent)
			if duplicateErr != nil {
				_ = source.Close()
				return st, duplicateErr
			}
			transferred, err = prepared.tmpOwner.transferTo(parent, path.Base(staged), staged, root.transferOpsOverride)
			if err != nil {
				_ = source.Close()
				_ = sourceParent.Close()
				return st, err
			}
			if transferred {
				movedFrom = sourceParent
				tmp = staged
				prepared.tmp = staged
				incoming = source
				source = nil
				cleanup(func() { _ = movedFrom.Close() })
			} else {
				_ = sourceParent.Close()
			}
		}
		if !transferred {
			if ownedSource {
				if err = verifyCloneLeaf(prepared.tmpOwner.parent, prepared.tmpOwner.leaf, prepared.tmpOwner.identity); err != nil {
					_ = source.Close()
					return st, err
				}
				expected, identityErr := prepared.tmpOwner.identity.Stat()
				actual, sourceErr := source.Stat()
				if identityErr != nil || sourceErr != nil {
					_ = source.Close()
					return st, errors.Join(identityErr, sourceErr)
				}
				if !os.SameFile(expected, actual) {
					_ = source.Close()
					return st, errCloneChanged
				}
			}
			if ownedSource && prepared.reservation != nil {
				if acceptedSize > int64(^uint64(0)>>1)/2 {
					_ = source.Close()
					return st, historyErrorf(HistoryCapacity, "fallback staging footprint overflows")
				}
				if err = f.growHistoryReservationDownloadLocked(ctx, prepared.reservation, acceptedSize*2); err != nil {
					_ = source.Close()
					return st, err
				}
			}
			incoming, err = root.cloneFileWithAccounting(source, staged, acceptedSize, f.persistHooks.writeAccounting)
			if err == nil {
				cleanup(func() { incoming.Close() })
				cleanup(func() {
					if _, e := os.Stat(f.intentPath()); os.IsNotExist(e) {
						_ = removeHistoryClone(parent, path.Base(staged), incoming)
					}
				})
			}
			if ownedSource {
				if closeErr := source.Close(); err == nil {
					err = closeErr
				}
			}
			if err != nil {
				return st, err
			}
			tmp = staged
		} else {
			cleanup(func() { incoming.Close() })
		}
		if nlink, e := fileLinkCount(incoming); e != nil {
			return st, e
		} else if nlink != 1 {
			return st, errCloneChanged
		}
		var localMode os.FileMode
		if info != nil {
			localMode = info.Mode().Perm()
		}
		mode := incomingMode(localMode, local != nil, r.Exec)
		if err = incoming.Chmod(mode); err != nil {
			return st, err
		}
		times := []unix.Timespec{unix.NsecToTimespec(r.ModTime), unix.NsecToTimespec(r.ModTime)}
		if err = unix.Futimes(int(incoming.Fd()), []unix.Timeval{unix.NsecToTimeval(times[0].Nano()), unix.NsecToTimeval(times[1].Nano())}); err != nil {
			return st, err
		}
		actual, e := incoming.Stat()
		if e != nil {
			return st, e
		}
		if actual.Size() != acceptedSize || (actual.Mode().Perm()&0100 != 0) != r.Exec {
			return st, errCloneChanged
		}
		if batch == nil {
			actual, e = verifyIncomingFile(incoming, acceptedHash, acceptedSize, r.Exec)
			if e != nil {
				return st, e
			}
		}
		r.ModTime = actual.ModTime().UnixNano()
		r.Size = actual.Size()
		if receipt := prepared.reservation; receipt != nil {
			if receipt.reservation == nil {
				return st, historyErrorf(HistoryInvalid, "history reservation owner is invalid")
			}
			if err = f.markHistoryReservationMaterialized(receipt, receipt.reservation.downloadBytes); err != nil {
				return st, err
			}
		}
	}
	treeDirs := []*os.File{parent}
	if movedFrom != nil {
		treeDirs = append(treeDirs, movedFrom)
	}
	tree := &commitTree{incoming: incoming, tmpParent: parent, dirs: treeDirs, intent: journalIntent{TxID: captureToken(), Target: disk, Tmp: tmp, Binding: f.binding, Before: l, After: &r}}
	for dir := path.Dir(disk); dir != "."; dir = path.Dir(dir) {
		ancestor, e := root.openDir(path.Dir(dir), false)
		if e != nil {
			return st, e
		}
		cleanup(func() { ancestor.Close() })
		tree.dirs = append(tree.dirs, ancestor)
	}
	if r.Deleted {
		tree.intent.Tmp = ""
	}
	if local != nil {
		c, e := root.prepareCapture(disk)
		if e != nil {
			return st, e
		}
		cleanup(func() { c.Close() })
		tree.capture = c
		tree.intent.Capture = c.Recovery
		meta := scanStatFromInfo(info)
		tree.intent.Identity = captureIdentity{root.device(meta.dev), meta.ino}
		c.savedIdentity = &tree.intent.Identity
	}
	tree.mutate = func() error {
		if batch == nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if tree.capture != nil {
			captured, e := openRegularAt(parent, path.Base(tree.capture.Recovery), unix.O_RDONLY, 0)
			if e != nil {
				return e
			}
			// Post-capture hashing stays under the serialized commit lock by design.
			// A stat-only check would weaken protection against local writers.
			hash, actual, _, e := stableHash(captured)
			captured.Close()
			if e != nil {
				return e
			}
			if !os.SameFile(info, actual) || hash != l.Hash || (actual.Mode().Perm()&0100 != 0) != l.Exec {
				if batch != nil {
					return errLocalChanged
				}
				c := *l
				c.Version = l.Version.Copy()
				c.Version[f.me] = clock
				c.Hash, c.Size, c.ModTime, c.Exec = hash, actual.Size(), actual.ModTime().UnixNano(), actual.Mode().Perm()&0100 != 0
				act = f.decide(&c, &r, peer)
				if act == skip || r.Deleted {
					restored, restoreErr := tree.capture.restore(f.me, hash)
					if restoreErr != nil {
						return restoreErr
					}
					if restored != disk {
						return errLocalChanged
					}
					c.Version = c.Version.Merge(r.Version)
					*next[r.Name] = c
					st = step{l: &c, r: c, act: skip, sourceIndex: st.sourceIndex, history: st.history}
					tree.discard = func() error { return nil }
					return nil
				}
				l = &c
				r.Version = r.Version.Merge(c.Version)
				st = step{l: l, r: r, act: act, sourceIndex: st.sourceIndex, history: st.history}
			}
			if act == takeWithConflict {
				if batch != nil {
					e = renameNoReplace(parent, path.Base(tree.capture.Recovery), parent, path.Base(batch.conflicts[r.Name]))
				} else {
					_, e = tree.capture.promote(f.me, l.Hash)
				}
				if e != nil {
					return e
				}
				tree.discard = func() error { return nil }
			}
		}
		// Recheck the root and parent after capture, before installation.
		actualRoot, e := openRootFS(f.Root)
		if e != nil {
			return e
		}
		_, same, e := verifyRoot(actualRoot, f.rootIdentity())
		actualRoot.Close()
		if e != nil {
			return e
		}
		if !same {
			return errLocalChanged
		}
		// Verify pinned parent still belongs to the current rooted path.
		current, _, e := root.parent(disk, false)
		if e != nil {
			return e
		}
		defer current.Close()
		a, e := current.Stat()
		if e != nil {
			return e
		}
		b, e := parent.Stat()
		if e != nil {
			return e
		}
		if !os.SameFile(a, b) {
			return errLocalChanged
		}
		if r.Deleted {
			return nil
		}
		if err := verifyCloneLeaf(parent, path.Base(tmp), incoming); err != nil {
			if errors.Is(err, errCloneChanged) {
				return errLocalChanged
			}
			return err
		}
		if err := renameNoReplace(parent, path.Base(tmp), parent, leaf); err != nil {
			return err
		}
		if err := verifyCloneLeaf(parent, leaf, incoming); err != nil {
			if errors.Is(err, errCloneChanged) {
				return errLocalChanged
			}
			return err
		}
		return nil
	}
	if act == takeWithConflict || (l != nil && l.Deleted && !r.Deleted) {
		r.Version = r.Version.Merge(l.Version)
	}
	next[r.Name] = &r
	for _, n := range r.Version {
		clock = max(clock, n)
	}
	clock++ // Reserve a local tick for an edit discovered after capture.
	st.r = r
	err = save(tree)
	if batch == nil && err == nil && r.Deleted {
		for dir := path.Dir(disk); dir != "."; dir = path.Dir(dir) {
			if e := root.unlink(dir, true); e != nil {
				break
			}
			p, _, e := root.parent(dir, false)
			if e != nil {
				return st, e
			}
			e = syncDir(p)
			p.Close()
			if e != nil {
				return st, e
			}
		}
	}
	return st, err
}

// commitApply requires scanMu and saveMu; published records are immutable.
func (f *Folder) commitApply(next map[string]*FileInfo, clock uint64, tree *commitTree) error {
	p := persisted{Generation: f.generation + 1, Clock: clock}
	for _, fi := range next {
		p.Files = append(p.Files, fi) // next is private until durable publication
	}
	return f.commitLocked(p, tree, func() { f.files = next; f.clock = clock; f.notify() })
}

func (f *Folder) download(ctx context.Context, root *rootFS, r FileInfo, fetch Fetcher) (*stagedPayload, error) {
	if r.Size < 0 || !validSHA256(r.Hash) {
		return nil, errors.New("некорректный размер или SHA-256")
	}
	name := tmpPrefix + captureToken()
	parent, leaf, err := root.parent(name, false)
	if err != nil {
		return nil, err
	}
	tmp, err := root.create(name)
	if err != nil {
		_ = parent.Close()
		return nil, err
	}
	identity, err := duplicateCloseOnExec(tmp)
	if err != nil {
		if cleanupErr := removeHistoryClone(parent, leaf, tmp); cleanupErr != nil {
			err = errors.Join(err, cleanupErr)
		}
		if closeErr := closeDownloadedFile(tmp); closeErr != nil {
			err = errors.Join(err, closeErr)
			_ = tmp.Close()
		}
		_ = parent.Close()
		return nil, err
	}

	h := sha256.New()
	count := &countingWriter{w: io.MultiWriter(tmp, h), limit: r.Size}
	_, batchFetch := ctx.Value(batchPayloadAccountingKey{}).(bool)
	err = fetch(ctx, r, count)
	f.persistHooks.writeAccounting.addFullBodyStagingBytes(count.n)
	if !batchFetch {
		f.persistHooks.writeAccounting.addSingleFetchPayloadBytes(count.payload)
	}
	if err == nil && count.overflow {
		err = errors.New("получено больше объявленного размера")
	}
	if err == nil && count.n != r.Size {
		err = fmt.Errorf("размер не совпал: получено %d, ожидалось %d", count.n, r.Size)
	}
	if err == nil && hex.EncodeToString(h.Sum(nil)) != strings.ToLower(r.Hash) {
		err = fmt.Errorf("хеш не совпал (файл менялся во время передачи)")
	}
	if closeErr := closeDownloadedFile(tmp); closeErr != nil {
		if err == nil {
			err = closeErr
		} else {
			err = errors.Join(err, closeErr)
		}
		_ = tmp.Close()
	}
	if err == nil {
		err = verifyCloneLeaf(parent, leaf, identity)
	}
	if err != nil {
		if cleanupErr := removeHistoryClone(parent, leaf, identity); cleanupErr != nil {
			err = errors.Join(err, cleanupErr)
		}
		_ = identity.Close()
		_ = parent.Close()
		return nil, err
	}
	return &stagedPayload{name: name, parent: parent, leaf: leaf, identity: identity, transferable: true}, nil
}

// closeDownloadedFile is an unexported fault-injection hook for close errors.
var closeDownloadedFile = func(file *os.File) error { return file.Close() }

type countingWriter struct {
	w        io.Writer
	limit    int64
	n        int64
	payload  uint64
	overflow bool
}

func (w *countingWriter) Write(p []byte) (int, error) {
	w.payload += uint64(len(p))
	remaining := w.limit - w.n
	if remaining < 0 {
		return 0, errors.New("получено больше объявленного размера")
	}
	if int64(len(p)) > remaining {
		w.overflow = true
		if remaining > 0 {
			n, err := w.w.Write(p[:int(remaining)])
			w.n += int64(n)
			if err != nil {
				return n, err
			}
			if int64(n) != remaining {
				return n, io.ErrShortWrite
			}
		}
		return int(remaining), errors.New("получено больше объявленного размера")
	}
	n, err := w.w.Write(p)
	w.n += int64(n)
	return n, err
}

func validSHA256(hash string) bool {
	if len(hash) != sha256.Size*2 {
		return false
	}
	_, err := hex.DecodeString(hash)
	return err == nil
}
