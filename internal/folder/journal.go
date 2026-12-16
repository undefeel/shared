package folder

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"golang.org/x/sys/unix"
	"io"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"strings"
)

type captureIdentity struct{ Device, Inode uint64 }

type journalIntent struct {
	TxID, Target, Tmp, Capture string
	Generation                 uint64
	Binding                    rootBinding
	Before, After              *FileInfo
	Identity                   captureIdentity
}

func (f *Folder) intentPath() string { return filepath.Join(filepath.Dir(f.statePath), "intent.json") }
func (j journalIntent) validate() error {
	if j.TxID == "" || j.Generation == 0 || !diskName(j.Target) {
		return fmt.Errorf("invalid intent")
	}
	for _, fi := range []*FileInfo{j.Before, j.After} {
		if fi != nil && (!validDisk(fi.Name, fi.Disk) || fi.diskPath() != j.Target) {
			return fmt.Errorf("invalid intent record")
		}
	}
	if j.Before == nil && j.After == nil {
		return fmt.Errorf("empty intent")
	}
	for _, n := range []string{j.Tmp, j.Capture} {
		if n != "" && (!diskName(n) || path.Dir(n) != path.Dir(j.Target) || n == j.Target) {
			return fmt.Errorf("invalid intent path")
		}
	}
	if j.Tmp != "" && (!strings.HasPrefix(path.Base(j.Tmp), tmpPrefix) || j.Tmp == j.Capture) {
		return fmt.Errorf("invalid tmp")
	}
	if j.Capture != "" && (j.Identity.Inode == 0 || len(path.Base(j.Capture)) <= len(tmpPrefix+"capture-") || path.Base(j.Capture)[:len(tmpPrefix+"capture-")] != tmpPrefix+"capture-") {
		return fmt.Errorf("invalid capture")
	}
	return nil
}

func (f *Folder) writeIntent(j journalIntent) error {
	if err := j.validate(); err != nil {
		return err
	}
	data, err := json.Marshal(j)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(f.statePath), ".sharedir-intent-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	if n, e := f.persistHooks.write("intent", tmp.Name(), tmp, data); e != nil {
		return e
	} else if n != len(data) {
		return io.ErrShortWrite
	}
	flush := f.persistHooks.syncFile
	if flush == nil {
		flush = func(file *os.File) error { return f.persistHooks.durableFile(file, "G2") }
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
func (f *Folder) syncIntentDir() error {
	d, err := os.Open(filepath.Dir(f.statePath))
	if err != nil {
		return err
	}
	defer d.Close()
	flush := f.persistHooks.syncDir
	if flush == nil {
		flush = func(file *os.File) error { return f.persistHooks.fsyncOnly(file, "intent-dir") }
	}
	return flush(d)
}

// recoverIntent requires scanMu (root stability). It runs exclusively at
// startup or under root confirmation, before Scan/network service.
func (f *Folder) recoverIntent() error {
	data, err := os.ReadFile(f.intentPath())
	if errors.Is(err, os.ErrNotExist) {
		return f.recoverOrphanHistoryStages()
	}
	if err != nil {
		return err
	}
	var j journalIntent
	if err = json.Unmarshal(data, &j); err != nil {
		return err
	}
	if err = j.validate(); err != nil {
		return err
	}
	if err = f.guardRoot(); err != nil {
		return err
	}
	if j.Binding != f.binding {
		return f.blockRoot("recovery_ambiguous", "intent binding differs")
	}
	var p persisted
	if f.store != nil {
		p = storePersisted(f.store.state)
	} else {
		data, err = os.ReadFile(f.statePath)
		if err != nil {
			return err
		}
		if err = json.Unmarshal(data, &p); err != nil {
			return err
		}
	}
	var current *FileInfo
	for _, fi := range p.Files {
		if fi.Name == recordName(j) {
			current = fi
		}
	}
	committed := p.Generation == j.Generation && reflect.DeepEqual(current, j.After)
	if !committed && (p.Generation >= j.Generation || !reflect.DeepEqual(current, j.Before)) {
		return f.blockRoot("recovery_ambiguous", "index differs from intent")
	}
	if committed && j.After != nil && !j.After.Deleted {
		file, e := f.root.openRead(j.Target)
		if e != nil {
			return e
		}
		hash, _, _, he := stableHash(file)
		file.Close()
		if he != nil {
			return he
		}
		if hash != j.After.Hash {
			return f.blockRoot("recovery_ambiguous", "committed target hash differs")
		}
	}
	if !committed && j.Before == nil && j.Capture == "" && j.After != nil && !j.After.Deleted {
		file, e := f.root.openRead(j.Target)
		if e != nil && !errors.Is(e, os.ErrNotExist) {
			return e
		}
		if e == nil {
			hash, info, _, he := stableHash(file)
			if he == nil && hash == j.After.Hash && info.Size() == j.After.Size {
				he = syncFile(file)
			}
			file.Close()
			if he != nil {
				return he
			}
			if hash == j.After.Hash && info.Size() == j.After.Size {
				parent, _, e := f.root.parent(j.Target, false)
				if e != nil {
					return e
				}
				e = syncDir(parent)
				parent.Close()
				if e != nil {
					return e
				}
				if e = f.finishNewIntent(j, p); e != nil {
					return e
				}
			}
		}
	}
	if j.Capture != "" {
		c, e := f.root.openCapture(j.Target, j.Capture, j.Identity)
		if e != nil {
			return e
		}
		defer c.Close()
		file, e := f.root.openRead(j.Capture)
		if e == nil {
			var st unix.Stat_t
			e = unix.Fstat(int(file.Fd()), &st)
			file.Close()
			if e != nil {
				return e
			}
			if committed {
				e = f.preserveLegacyCapture(j, c)
			} else {
				_, e = c.restore("recovery", "")
			}
			if e != nil {
				return e
			}
		} else if !errors.Is(e, os.ErrNotExist) {
			return e
		} else if committed {
			if e = f.preserveLegacyCapture(j, c); e != nil {
				return e
			}
		} else {
			file, e = f.root.openRead(j.Target)
			if e != nil {
				if !errors.Is(e, os.ErrNotExist) {
					return e
				}
				return f.blockRoot("recovery_ambiguous", "capture and target unavailable")
			}
			hash, _, _, he := stableHash(file)
			file.Close()
			if he != nil {
				return he
			}
			if (j.Before == nil || hash != j.Before.Hash) && (j.After == nil || hash != j.After.Hash) {
				return f.blockRoot("recovery_ambiguous", "target hash differs")
			}
		}
		if err = syncDir(c.parent); err != nil {
			return err
		}
	}
	if err = os.Remove(f.intentPath()); err != nil {
		return err
	}
	if err = f.syncIntentDir(); err != nil {
		return err
	}
	return f.recoverOrphanHistoryStages()
}

func (f *Folder) preserveLegacyCapture(j journalIntent, c *capture) error {
	expected := j.Identity
	txid := legacyHistoryTxID(j.TxID, j.Generation, expected)
	token := hex.EncodeToString(txid[:])
	hash := ""
	if j.Before != nil {
		hash = j.Before.Hash
	}
	conflict := path.Join(path.Dir(j.Target), conflictLeaf(j.Target, "recovery", hash, token))
	source, sourceErr := openRegularAt(c.parent, path.Base(j.Capture), unix.O_RDONLY, 0)
	sourceExists := sourceErr == nil
	if sourceErr != nil && !errors.Is(sourceErr, os.ErrNotExist) && !errors.Is(sourceErr, unix.ENOENT) {
		return sourceErr
	}
	if sourceExists {
		defer source.Close()
		identity, err := historyFileIdentity(source, c.devices)
		if err != nil {
			return err
		}
		if identity != expected {
			return historyEvidenceError("legacy captured identity differs")
		}
	}
	destination, destinationErr := openRegularAt(c.parent, path.Base(conflict), unix.O_RDONLY, 0)
	destinationExists := destinationErr == nil
	if destinationErr != nil && !errors.Is(destinationErr, os.ErrNotExist) && !errors.Is(destinationErr, unix.ENOENT) {
		return destinationErr
	}
	if destinationExists {
		defer destination.Close()
		identity, err := historyFileIdentity(destination, c.devices)
		if err != nil {
			return err
		}
		if identity != expected {
			return historyEvidenceError("legacy visible conflict identity differs")
		}
	}
	if !sourceExists && !destinationExists {
		// Earlier schema-zero cleanup could already have discarded the capture.
		return nil
	}
	if sourceExists && !destinationExists {
		if err := c.ops.renameNoReplace(c.parent, path.Base(j.Capture), c.parent, path.Base(conflict)); err != nil {
			return err
		}
	}
	if err := f.persistHooks.fsyncOnly(c.parent, "G5"); err != nil {
		return err
	}
	if sourceExists && destinationExists {
		if err := c.discard(); err != nil {
			return err
		}
		return f.persistHooks.fsyncOnly(c.parent, "G5")
	}
	return nil
}

func recordName(j journalIntent) string {
	if j.After != nil {
		return j.After.Name
	}
	return j.Before.Name
}

// finishNewIntent requires scanMu; publish only after the recovered index is durable.
func (f *Folder) finishNewIntent(j journalIntent, p persisted) error {
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	p.Generation = j.Generation
	entry := *j.After
	entry.Version = entry.Version.Copy()
	p.Files = append(p.Files, &entry)
	if f.generation < j.Generation {
		f.generation = j.Generation
	}
	if err := f.persistLocked(p); err != nil {
		return err
	}
	f.mu.Lock()
	f.files[entry.Name] = &entry
	f.clock = p.Clock
	f.notify()
	f.mu.Unlock()
	return nil
}
