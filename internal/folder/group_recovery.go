package folder

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"reflect"
	"sort"

	"golang.org/x/sys/unix"
)

func recoveryFile(fi *FileInfo) *storeFile {
	if fi == nil {
		return nil
	}
	s := &storeFile{Name: fi.Name, Disk: fi.Disk, Hash: fi.Hash, Size: fi.Size, ModTime: fi.ModTime, Exec: fi.Exec, Deleted: fi.Deleted, DeletedAt: fi.StoreDeletedAt}
	for peer, counter := range fi.Version {
		s.Version = append(s.Version, storePair{peer, counter})
	}
	sort.Slice(s.Version, func(i, j int) bool { return s.Version[i].Peer < s.Version[j].Peer })
	return s
}

// recoverGroup runs exclusively at startup, before Scan/watcher/network service.
// Call without locks: hashing runs outside scanMu/mu.
// state and commit must come from verified replay; nil commit means no complete
// frame for this TxID. No index publication or per-entry roll-forward occurs here.
func (f *Folder) recoverGroup(g groupIntent, state storeSnapshot, commit *storeFrame) error {
	if err := g.validate(f.binding, f.confirmedGeneration); err != nil {
		return err
	}
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	if err := f.guardRoot(); err != nil {
		return err
	}
	return f.recoverGroupUnlocked(g, state, commit, false)
}

// recoverGroupUnlocked requires scanMu (root stability) and no mu/saveMu; the
// caller has already guardRoot'ed. In-process rollback of an uncommitted group
// reuses this path after a concurrent local write in the group window.
func (f *Folder) recoverGroupUnlocked(g groupIntent, state storeSnapshot, commit *storeFrame, saveHeld bool) error {
	ambiguous := func() error {
		return &RootError{Code: "recovery_ambiguous", Message: "group recovery evidence differs", Token: captureToken()}
	}
	if err := g.validate(f.binding, f.confirmedGeneration); err != nil {
		return err
	}
	if state.StoreID != g.StoreID || state.Control.Binding != g.Binding || state.Control.ConfirmedGeneration != g.ConfirmedGeneration {
		return ambiguous()
	}
	committed := commit != nil
	expected := g.BaseGeneration
	if committed {
		expected = g.Generation
		if commit.validate() != nil || commit.Kind != "Commit" || commit.TxID != g.TxID || commit.PreviousGeneration != g.BaseGeneration || commit.Generation != g.Generation || commit.Clock != g.Clock || len(commit.Operations) != len(g.Entries) {
			return ambiguous()
		}
	}
	if state.Generation != expected || (committed && state.Clock != g.Clock) {
		return ambiguous()
	}
	for _, e := range g.Entries {
		name := recordName(journalIntent{Before: e.Before, After: e.After})
		var current *storeFile
		for i := range state.Files {
			if state.Files[i].Name == name {
				current = &state.Files[i]
				break
			}
		}
		want := recoveryFile(e.Before)
		if committed {
			want = recoveryFile(e.After)
		}
		if !reflect.DeepEqual(current, want) {
			return ambiguous()
		}
		if committed {
			found := false
			for _, op := range commit.Operations {
				if op.Name == name {
					var digest [32]byte
					if b := recoveryFile(e.Before); b != nil {
						digest = storeDigest(*b)
					}
					found = op.Before == digest && reflect.DeepEqual(op.After, want) && op.DeleteRecord == (want == nil)
				}
			}
			if !found {
				return ambiguous()
			}
			if e.After != nil && !e.After.Deleted {
				if err := f.checkRecoveryFile(e.Target, e.After, nil); err != nil {
					return err
				}
			}
		}
	}
	flush := f.persistHooks.syncDir
	if flush == nil {
		flush = syncDir
	}
	for i := range g.Entries {
		e := &g.Entries[i]
		if e.Capture == "" {
			continue
		} // New targets remain for the subsequent full Scan.
		c, err := f.root.openCapture(e.Target, e.Capture, e.Identity)
		if err != nil {
			return err
		}
		err = func() error {
			defer c.Close()
			if committed {
				switch {
				case e.History != nil && e.Conflict != "":
					return historyEvidenceError("committed rollback conflict unexpectedly has a history ticket")
				case e.History != nil:
					return f.handoffHistoryCapture(g, i, *e, c, e.History, false)
				case e.Conflict != "":
					return f.handoffVisibleHistoryConflict(c, *e)
				case g.Schema == storeSchema && historyEligible(*e):
					ticket := deterministicLegacyHistoryTicket(g, i, *e)
					return f.handoffHistoryCapture(g, i, *e, c, ticket, true)
				default:
					captured, captureErr := openRegularAt(c.parent, path.Base(e.Capture), unix.O_RDONLY, 0)
					if errors.Is(captureErr, os.ErrNotExist) || errors.Is(captureErr, unix.ENOENT) {
						return flush(c.parent)
					}
					if captureErr != nil {
						return captureErr
					}
					captured.Close()
					return historyEvidenceError("committed capture lacks eligible history metadata")
				}
			}
			file, err := f.root.openRead(e.Capture)
			if errors.Is(err, os.ErrNotExist) {
				if e.History != nil {
					protected := e.Target
					if e.Conflict != "" {
						protected = e.Conflict
					}
					if err = f.checkRecoveryIdentity(protected, e.Identity); err != nil {
						return err
					}
					return flush(c.parent)
				}
				if err = f.checkRecoveryFile(e.Target, e.Before, &e.Identity); err != nil {
					var rootErr *RootError
					if !errors.Is(err, os.ErrNotExist) && !errors.As(err, &rootErr) {
						return err
					}
					if e.Conflict == "" {
						return ambiguous()
					}
					if err = f.checkRecoveryFile(e.Conflict, e.Before, &e.Identity); err != nil {
						return err
					}
				}
				return flush(c.parent)
			}
			if err != nil {
				return err
			}
			// An open local writer may have changed the captured bytes after G2.
			// The pinned identity proves provenance; preserve its latest bytes.
			dev, ino, statErr := fileDevice(file)
			if statErr != nil {
				file.Close()
				return statErr
			}
			if e.Identity != (captureIdentity{f.deviceMap().device(dev), ino}) {
				file.Close()
				return ambiguous()
			}
			file.Close()
			err = c.ops.renameNoReplace(c.parent, path.Base(e.Capture), c.parent, path.Base(e.Target))
			if err == nil {
				return flush(c.parent)
			}
			if !errors.Is(err, unix.EEXIST) {
				return err
			}
			for {
				if e.Conflict == "" {
					e.Conflict = path.Join(path.Dir(e.Target), conflictLeaf(e.Target, "recovery", "", captureToken()))
					// Keep the ticket durable until the protected original and
					// its unused private stage are both accounted for.
					if err = f.writeGroupRecovery(g); err != nil {
						return err
					}
				}
				err = c.ops.renameNoReplace(c.parent, path.Base(e.Capture), c.parent, path.Base(e.Conflict))
				if errors.Is(err, unix.EEXIST) {
					e.Conflict = ""
					continue
				}
				if err != nil {
					return err
				}
				return flush(c.parent)
			}
		}()
		if err != nil {
			return err
		}
	}
	if committed {
		if err := f.guardRootWithSaveLock(saveHeld); err != nil {
			return err
		}
		return f.cleanupGroup(&g)
	}
	for _, e := range g.Entries {
		if err := f.discardRolledBackHistory(g, e); err != nil {
			return err
		}
	}
	if err := os.Remove(f.intentPath()); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := f.syncIntentDir(); err != nil {
		_ = f.writeGroupRecovery(g)
		return err
	}
	return nil
}

func (f *Folder) checkRecoveryIdentity(name string, identity captureIdentity) error {
	file, err := f.root.openRead(name)
	if err != nil {
		return err
	}
	defer file.Close()
	actual, err := historyFileIdentity(file, f.deviceMap())
	if err != nil {
		return err
	}
	if identity.Inode == 0 || actual != identity {
		return &RootError{Code: "recovery_ambiguous", Message: "recovery inode differs", Token: captureToken()}
	}
	return nil
}

func (f *Folder) checkRecoveryFile(name string, want *FileInfo, identity *captureIdentity) error {
	file, err := f.root.openRead(name)
	if err != nil {
		return err
	}
	defer file.Close()
	hash, info, _, err := stableHash(file)
	if err != nil {
		return err
	}
	var st unix.Stat_t
	if err = unix.Fstat(int(file.Fd()), &st); err != nil {
		return err
	}
	if want == nil || hash != want.Hash || info.Size() != want.Size || (info.Mode().Perm()&0111 != 0) != want.Exec || (identity != nil && *identity != (captureIdentity{f.deviceMap().device(uint64(st.Dev)), uint64(st.Ino)})) {
		return &RootError{Code: "recovery_ambiguous", Message: "recovery file differs", Token: captureToken()}
	}
	return nil
}

// Persist a changed conflict reservation before promotion; never overwrite data.
func (f *Folder) writeGroupRecovery(g groupIntent) error {
	if err := g.validate(f.binding, f.confirmedGeneration); err != nil {
		return err
	}
	b, err := json.Marshal(g)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(path.Dir(f.intentPath()), ".sharedir-intent-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	n, err := tmp.Write(b)
	if err != nil {
		return err
	}
	if n != len(b) {
		return io.ErrShortWrite
	}
	flush := f.persistHooks.syncFile
	if flush == nil {
		flush = syncFile
	}
	if err = flush(tmp); err != nil {
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmp.Name(), f.intentPath()); err != nil {
		return err
	}
	return f.syncIntentDir()
}

// deferUncommittedIntentLocked reports the durable root block for a group that
// crashed after its intent became durable but before the commit frame (G2/G3,
// no G4). The group is still owned by restart recovery: only a latch that is
// provably the single durable append after the group's base state, with the
// exact store, binding and pre-latch records, may defer startup this way.
// Without a durable latch the runtime stays strict; any extra frame, moved
// generation or record mismatch keeps the hard error.
func (f *Folder) deferUncommittedIntentLocked(g groupIntent) error {
	pending := fmt.Errorf("pending group intent requires recovery")
	blocked := f.Blocked()
	if blocked == nil || f.store == nil || g.StoreID != f.store.state.StoreID {
		return pending
	}
	pre, err := f.preLatchSnapshot(blocked)
	if err != nil {
		return pending
	}
	if pre.Generation != g.BaseGeneration || pre.StoreID != g.StoreID ||
		pre.Control.Binding != g.Binding || pre.Control.ConfirmedGeneration != g.ConfirmedGeneration {
		return pending
	}
	for _, e := range g.Entries {
		name := recordName(journalIntent{Before: e.Before, After: e.After})
		var current *storeFile
		for i := range pre.Files {
			if pre.Files[i].Name == name {
				current = &pre.Files[i]
				break
			}
		}
		if !reflect.DeepEqual(current, recoveryFile(e.Before)) {
			return pending
		}
	}
	return blocked
}

// findGroupFrame ищет кадр группы в журнале. nil означает «кадра нет»:
// группа не опубликована. Требует scanMu (журнал добротен и не меняется).
func (f *Folder) findGroupFrame(g groupIntent) (*storeFrame, error) {
	log, err := os.Open(f.store.log.Name())
	if err != nil {
		return nil, err
	}
	defer log.Close()
	if _, err = log.Seek(logHeaderSize, io.SeekStart); err != nil {
		return nil, err
	}
	for {
		frame, e := decodeFrame(log)
		if e == io.EOF {
			return nil, nil
		}
		if e != nil {
			return nil, e
		}
		if frame.TxID == g.TxID && frame.Kind == "Commit" && frame.Generation == g.Generation {
			c := frame
			return &c, nil
		}
	}
}

// resolvePendingIntentLocked требует scanMu (плюс saveMu, если он уже захвачен
// вызывающим) и отсутствие mu. Кадры, пишущиеся мимо группового коммита, сначала
// обязаны обработать оставшийся intent.json: группа уже опубликована (кадр в
// журнале, поколение догнано) — зачищаем интент повтором cleanupGroup и
// продолжаем; группа не завершена — возвращаем ошибку и не обгоняем её.
func (f *Folder) resolvePendingIntentLocked() error {
	if f.store == nil {
		return nil
	}
	data, err := os.ReadFile(f.intentPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var header struct{ Schema uint32 }
	if err = json.Unmarshal(data, &header); err != nil {
		return err
	}
	if header.Schema == 0 {
		// Однофайловый legacy-интент: восстановление только при старте.
		return fmt.Errorf("pending intent requires recovery")
	}
	var g groupIntent
	if err = json.Unmarshal(data, &g); err != nil {
		return err
	}
	if err = g.validate(f.binding, f.confirmedGeneration); err != nil {
		return fmt.Errorf("pending intent requires recovery: %w", err)
	}
	if g.StoreID != f.store.state.StoreID || g.Generation > f.store.state.Generation {
		return fmt.Errorf("pending group intent requires recovery")
	}
	commit, err := f.findGroupFrame(g)
	if err != nil {
		return err
	}
	if commit == nil {
		return f.deferUncommittedIntentLocked(g)
	}
	// Recheck the pathname and held descriptor before any G5 root access. Every
	// caller holds scanMu then saveMu; keep this guard save-lock aware.
	if err = f.guardRootWithSaveLock(true); err != nil {
		return err
	}
	// Группа опубликована, интент остался после сбоя зачистки (G5).
	// Повторяем ту же зачистку; при повторном сбое возвращаем ошибку —
	// кадр не пишется, следующая попытка отложится до разбора интента.
	if err = f.cleanupGroup(&g); err != nil {
		return fmt.Errorf("group cleanup retry: %w", err)
	}
	if err = f.reconcileHistoryAfterIntentLocked(g); err != nil {
		return fmt.Errorf("history inventory after group cleanup: %w", err)
	}
	return nil
}
