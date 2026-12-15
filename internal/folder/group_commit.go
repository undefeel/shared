package folder

import (
	"context"
	"encoding/hex"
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

// commitGroupLocked consumes already checked, pinned preparations. The caller
// holds scanMu -> saveMu, rechecks decisions/binding/cancellation before entry,
// and does all hashing outside these locks. No cancellation is checked after G2.
// preparedDirs is leaf-first and includes all directories created in staging;
// cleanupComplete is true only after G5 cleanup and its directory flushes succeed.
func (f *Folder) commitGroupLocked(g groupIntent, trees []*commitTree, preparedDirs []*os.File, publish func(), cleanupComplete *bool, beforeIntent ...func() error) (err error) {
	*cleanupComplete = false
	if err = g.validate(f.binding, f.confirmedGeneration); err != nil {
		return err
	}
	if f.store == nil || len(trees) != len(g.Entries) || g.StoreID != f.store.state.StoreID || g.BaseGeneration != f.store.state.Generation {
		return fmt.Errorf("stale group preparation")
	}
	f.mu.Lock()
	blocked := f.blocked
	f.mu.Unlock()
	if blocked != nil {
		return blocked
	}
	if err = f.guardRootWithSaveLock(true); err != nil {
		if len(beforeIntent) != 0 {
			return inboundPreIntentError(f, err)
		}
		return err
	}
	// Never overwrite a previous group's cleanup marker. Only a commit verified
	// in this process may be cleaned here; restart recovery handles uncertainty.
	if b, e := os.ReadFile(f.intentPath()); e == nil {
		var old groupIntent
		if e = json.Unmarshal(b, &old); e != nil || old.validate(f.binding, f.confirmedGeneration) != nil || old.StoreID != g.StoreID || old.Generation != f.store.state.Generation {
			return fmt.Errorf("pending intent requires recovery")
		}
		if e = f.guardRootWithSaveLock(true); e != nil {
			return e
		}
		if e = f.cleanupGroup(&old); e != nil {
			return e
		}
		if e = f.reconcileHistoryAfterIntentLocked(old); e != nil {
			return fmt.Errorf("history inventory after pending group cleanup: %w", e)
		}
	} else if !errors.Is(e, os.ErrNotExist) {
		return e
	}
	// The public FileInfo deliberately omits store-only tombstone metadata.
	// Put the exact durable fields into private intent copies before encoding.
	oldFiles := make(map[string]storeFile, len(f.store.state.Files))
	for _, fi := range f.store.state.Files {
		oldFiles[fi.Name] = fi
	}
	for i := range g.Entries {
		e := &g.Entries[i]
		if e.Before != nil {
			c := *e.Before
			c.StoreDeletedAt = oldFiles[c.Name].DeletedAt
			e.Before = &c
		}
		if e.After != nil {
			c := *e.After
			if c.Deleted {
				old := oldFiles[c.Name]
				if old.Deleted && reflect.DeepEqual(old.Version, recoveryFile(&c).Version) {
					c.StoreDeletedAt = old.DeletedAt
				} else {
					c.StoreDeletedAt = 0
				}
				if c.StoreDeletedAt == 0 {
					c.StoreDeletedAt = f.persistHooks.clockNow().UnixNano()
				}
			}
			e.After = &c
		}
	}
	frame := storeFrame{Kind: "Commit", TxID: g.TxID, PreviousGeneration: g.BaseGeneration, Generation: g.Generation, Clock: g.Clock}
	for i, e := range g.Entries {
		if trees[i] == nil || trees[i].mutate == nil {
			return fmt.Errorf("missing group preparation")
		}
		op := storeOperation{Name: recordName(journalIntent{Before: e.Before, After: e.After}), After: recoveryFile(e.After), DeleteRecord: e.After == nil}
		if e.Before != nil {
			op.Before = storeDigest(*recoveryFile(e.Before))
		}
		frame.Operations = append(frame.Operations, op)
	}
	sort.Slice(frame.Operations, func(i, j int) bool { return frame.Operations[i].Name < frame.Operations[j].Name })
	if _, err = applyStoreFrame(f.store.state, frame); err != nil {
		return err
	}
	if _, err = encodeFrame(frame); err != nil {
		return err
	} // Size limit before intent.
	intentStarted := false
	// rolledBack marks a group undone in-process (local write raced the group
	// window): no latch, a retryable error goes back to the coordinator.
	rolledBack := false
	defer func() {
		var massErr *MassChangeError
		massStale := false
		if err != nil && errors.As(err, &massErr) && massErr.Code == MassChangeCodeStale {
			f.mu.Lock()
			massStale = f.massEnabled
			f.mu.Unlock()
		}
		retryable := massStale || err == errLocalChanged || errors.Is(err, context.Canceled) ||
			errors.Is(err, context.DeadlineExceeded) || historyAdmissionRetryable(err)
		if err != nil && !rolledBack && (intentStarted || !retryable) {
			f.mu.Lock()
			if f.blocked == nil {
				f.blocked = &RootError{Code: "commit_failed", Message: err.Error(), Token: captureToken()}
			}
			f.mu.Unlock()
		}
	}()
	tx := hex.EncodeToString(g.TxID[:])
	f.persistHooks.phase(tx, "G1")
	var devices []*os.File
	for _, t := range trees {
		if t.incoming != nil {
			if err = f.persistHooks.fsyncOnly(t.incoming, "G1"); err != nil {
				return err
			}
			devices = append(devices, t.incoming)
		}
	}
	g1Dirs := append([]*os.File(nil), preparedDirs...)
	for _, e := range g.Entries {
		if e.History == nil {
			continue
		}
		if e.History.dir == nil {
			return historyEvidenceError("history directory was not pinned before G1")
		}
		g1Dirs = append(g1Dirs, e.History.dir)
		if e.History.stage != nil {
			if err = f.persistHooks.fsyncOnly(e.History.stage, "G1"); err != nil {
				return err
			}
			devices = append(devices, e.History.stage)
		}
	}
	if err = f.flushGroupDirs(g1Dirs, "G1"); err != nil {
		return err
	}
	devices = append(devices, g1Dirs...)
	if err = f.persistHooks.fullSyncDevices(devices, "G1"); err != nil {
		return err
	}
	for _, check := range beforeIntent {
		if err = check(); err != nil {
			return inboundPreIntentError(f, err)
		}
	}
	if err = f.validateGroupHistoryStages(g); err != nil {
		return err
	}
	if err = f.guardRootWithSaveLock(true); err != nil {
		return inboundPreIntentError(f, err)
	}
	intentStarted = true
	f.persistHooks.phase(tx, "G2")
	if err = f.writeGroupIntent(g); err != nil {
		return err
	}
	f.persistHooks.phase(tx, "G3")
	var dirs []*os.File
	for _, t := range trees {
		if t.capture != nil {
			if err = t.capture.take(); err != nil {
				return err
			}
			dirs = append(dirs, t.capture.parent)
		}
	}
	if err = f.flushGroupDirs(dirs, "G3a"); err != nil {
		return err
	}
	for _, t := range trees {
		if err = t.mutate(); err != nil {
			// Локальная правка или создание файла в окно группы: группа ещё не
			// закоммичена, откатываем её тем же механизмом, что и restart-recovery
			// для незакоммиченной группы, и возвращаем повторяемую ошибку.
			// Локальный файл опубликует следующий скан, конфликт разрешат векторы.
			if intentStarted && (err == errLocalChanged || errors.Is(err, os.ErrExist)) {
				if rbErr := f.guardRootWithSaveLock(true); rbErr != nil {
					return fmt.Errorf("group rollback after %v: %w", err, rbErr)
				}
				if rbErr := f.recoverGroupUnlocked(g, f.store.state, nil, true); rbErr != nil {
					// Откат не удался: состояние неопределённо, оставляем интент
					// для restart-recovery и блокируем папку как прежде.
					err = fmt.Errorf("group rollback after %v: %w", err, rbErr)
					return err
				}
				rolledBack = true
				return errLocalChanged
			}
			return err
		}
		dirs = append(dirs, t.dirs...)
	}
	if err = f.flushGroupDirs(dirs, "G3b"); err != nil {
		return err
	}
	f.persistHooks.phase(tx, "G4")
	if err = f.store.append(frame); err != nil {
		return err
	}
	f.durableGeneration = g.Generation
	f.mu.Lock()
	f.generation = g.Generation
	publish()
	f.mu.Unlock()
	f.registerOwnEvents(g)
	f.persistHooks.phase(tx, "G5")
	if err = f.guardRootWithSaveLock(true); err != nil {
		return err
	}
	cleanupErr := f.cleanupGroup(&g)
	*cleanupComplete = cleanupErr == nil
	if cleanupErr != nil && f.log != nil {
		f.log.Printf("group cleanup (will retry): %v", cleanupErr)
	}
	return nil
}

func (f *Folder) flushGroupDirs(dirs []*os.File, phase string) error {
	seen := make(map[[2]uint64]bool)
	for _, d := range dirs {
		dev, ino, err := fileDevice(d)
		if err != nil {
			return err
		}
		key := [2]uint64{dev, ino}
		if seen[key] {
			continue
		}
		seen[key] = true
		if err = f.persistHooks.fsyncOnly(d, phase); err != nil {
			return err
		}
	}
	return nil
}

func (f *Folder) writeGroupIntent(g groupIntent) error {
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
	n, err := f.persistHooks.write("intent", tmp.Name(), tmp, b)
	if err != nil {
		return err
	}
	if n != len(b) {
		return io.ErrShortWrite
	}
	if err = f.persistHooks.durableFile(tmp, "G2"); err != nil {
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

func (f *Folder) cleanupGroup(g *groupIntent) error {
	var parents []*os.File
	defer func() {
		for _, p := range parents {
			_ = p.Close()
		}
	}()
	for i := range g.Entries {
		e := &g.Entries[i]
		if e.Capture == "" {
			continue
		}
		c, err := f.root.openCapture(e.Target, e.Capture, e.Identity)
		if err != nil {
			return err
		}
		parents = append(parents, c.parent)
		switch {
		case e.History != nil:
			err = f.handoffHistoryCapture(*g, i, *e, c, e.History, false)
		case e.Conflict != "":
			err = f.handoffVisibleHistoryConflict(c, *e)
		case historyEligible(*e) && g.Schema == storeSchema:
			// Old intents predate tickets. Preserve any surviving captured inode
			// under a deterministic protected manifest; absence remains valid
			// evidence that an older binary already completed cleanup.
			ticket := deterministicLegacyHistoryTicket(*g, i, *e)
			err = f.handoffHistoryCapture(*g, i, *e, c, ticket, true)
		default:
			source, sourceErr := openRegularAt(c.parent, path.Base(e.Capture), unix.O_RDONLY, 0)
			if sourceErr == nil {
				_ = source.Close()
				err = historyEvidenceError("committed capture lacks eligible history metadata")
			} else if errors.Is(sourceErr, os.ErrNotExist) || errors.Is(sourceErr, unix.ENOENT) {
				err = nil
			} else {
				err = sourceErr
			}
		}
		if err != nil {
			return err
		}
	}
	if err := f.flushGroupDirs(parents, "G5"); err != nil {
		return err
	}
	if err := os.Remove(f.intentPath()); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := f.syncIntentDir(); err != nil {
		_ = f.writeGroupIntent(*g)
		return err
	}
	return nil
}
