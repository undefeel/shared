package folder

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"golang.org/x/sys/unix"
	"os"
	"path/filepath"
	"testing"
)

func journalFixture(t *testing.T, phase int) (*Folder, journalIntent) {
	t.Helper()
	f := newNode(t, "local").f
	t.Cleanup(func() { f.Close() })
	hash := func(s string) string { h := sha256.Sum256([]byte(s)); return hex.EncodeToString(h[:]) }
	before := &FileInfo{Name: "a", Hash: hash("old"), Version: Vector{"local": 1}}
	after := &FileInfo{Name: "a", Hash: hash("new"), Version: Vector{"peer": 1}}
	if err := os.WriteFile(filepath.Join(f.Root, "a"), []byte("old"), 0600); err != nil {
		t.Fatal(err)
	}
	f.files["a"] = before
	if err := f.save(); err != nil {
		t.Fatal(err)
	}
	c, err := f.root.prepareCapture("a")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	file, err := f.root.openRead("a")
	if err != nil {
		t.Fatal(err)
	}
	var st unix.Stat_t
	err = unix.Fstat(int(file.Fd()), &st)
	file.Close()
	if err != nil {
		t.Fatal(err)
	}
	j := journalIntent{TxID: "test", Generation: f.durableGeneration + 1, Binding: f.binding, Before: before, After: after, Target: "a", Capture: c.Recovery, Identity: captureIdentity{uint64(st.Dev), uint64(st.Ino)}}
	if err = f.writeIntent(j); err != nil {
		t.Fatal(err)
	}
	if phase >= 1 {
		if err = c.take(); err != nil {
			t.Fatal(err)
		}
	}
	if phase >= 2 {
		if err = os.WriteFile(filepath.Join(f.Root, "a"), []byte("new"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if phase >= 3 {
		f.files["a"] = after
		if err = f.save(); err != nil {
			t.Fatal(err)
		}
	}
	return f, j
}
func recoverJournal(t *testing.T, f *Folder) {
	t.Helper()
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	if err := f.recoverIntent(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(f.intentPath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("intent remains: %v", err)
	}
}
func journalBytes(t *testing.T, f *Folder, name, want string) {
	t.Helper()
	b, e := os.ReadFile(filepath.Join(f.Root, name))
	if e != nil || string(b) != want {
		t.Fatalf("%s: %q %v", name, b, e)
	}
}
func TestJournalCrashRecovery(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		phase      int
	}{
		{"intent", "old", 0}, {"capture", "old", 1}, {"install", "new", 2}, {"index", "new", 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, j := journalFixture(t, tc.phase)
			recoverJournal(t, f)
			journalBytes(t, f, "a", tc.want)
			if tc.phase == 2 {
				entries, err := os.ReadDir(f.Root)
				if err != nil {
					t.Fatal(err)
				}
				found := false
				for _, ent := range entries {
					if ent.Name() != "a" {
						journalBytes(t, f, ent.Name(), "old")
						found = true
					}
				}
				if !found {
					t.Fatal("captured bytes lost")
				}
			}
			if tc.phase == 3 {
				if _, err := os.Stat(filepath.Join(f.Root, j.Capture)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("capture remains: %v", err)
				}
				txid := legacyHistoryTxID(j.TxID, j.Generation, j.Identity)
				leaf := conflictLeaf(j.Target, "recovery", j.Before.Hash, hex.EncodeToString(txid[:]))
				journalBytes(t, f, leaf, "old")
			}
		})
	}
}
func TestJournalRepeatedRecovery(t *testing.T) {
	f, _ := journalFixture(t, 1)
	recoverJournal(t, f)
	recoverJournal(t, f)
	journalBytes(t, f, "a", "old")
}
func TestJournalAmbiguousHashBlocks(t *testing.T) {
	f, _ := journalFixture(t, 0)
	if e := os.WriteFile(filepath.Join(f.Root, "a"), []byte("unknown"), 0600); e != nil {
		t.Fatal(e)
	}
	f.scanMu.Lock()
	e := f.recoverIntent()
	f.scanMu.Unlock()
	if e == nil || f.Blocked() == nil {
		t.Fatal("ambiguous recovery accepted")
	}
	journalBytes(t, f, "a", "unknown")
}
func TestJournalMaliciousPaths(t *testing.T) {
	for _, bad := range []string{"../outside", "/outside", "a/../outside", "a\\b", ".", "e\x00x"} {
		for _, field := range []string{"target", "capture", "tmp"} {
			t.Run(field+bad, func(t *testing.T) {
				f, j := journalFixture(t, 0)
				switch field {
				case "target":
					j.Target = bad
				case "capture":
					j.Capture = bad
				case "tmp":
					j.Tmp = bad
				}
				b, _ := json.Marshal(j)
				if e := os.WriteFile(f.intentPath(), b, 0600); e != nil {
					t.Fatal(e)
				}
				f.scanMu.Lock()
				e := f.recoverIntent()
				f.scanMu.Unlock()
				if e == nil {
					t.Fatal("malicious intent accepted")
				}
				journalBytes(t, f, "a", "old")
			})
		}
	}
}
func TestJournalReplacedCaptureFailsClosed(t *testing.T) {
	f, j := journalFixture(t, 3)
	held, e := f.root.openRead(j.Capture)
	if e != nil {
		t.Fatal(e)
	}
	defer held.Close()
	if e = os.Remove(filepath.Join(f.Root, j.Capture)); e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(filepath.Join(f.Root, j.Capture), []byte("external"), 0600); e != nil {
		t.Fatal(e)
	}
	f.scanMu.Lock()
	e = f.recoverIntent()
	f.scanMu.Unlock()
	if e == nil {
		t.Fatal("accepted a replacement capture identity")
	}
	if _, e = os.Stat(f.intentPath()); e != nil {
		t.Fatalf("ambiguous intent was removed: %v", e)
	}
	journalBytes(t, f, j.Capture, "external")
	journalBytes(t, f, "a", "new")
}

func newFileRecovery(t *testing.T, content string, exists, wantCommit bool) {
	t.Helper()
	f := newNode(t, "local").f
	defer f.Close()
	if err := f.save(); err != nil {
		t.Fatal(err)
	}
	h := sha256.Sum256([]byte("incoming"))
	after := &FileInfo{Name: "new", Size: 8, Hash: hex.EncodeToString(h[:]), Version: Vector{"peer": 7}}
	j := journalIntent{TxID: "new", Target: "new", Generation: f.durableGeneration + 1, Binding: f.binding, After: after}
	if err := f.writeIntent(j); err != nil {
		t.Fatal(err)
	}
	if exists {
		if err := os.WriteFile(filepath.Join(f.Root, "new"), []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
	}
	recoverJournal(t, f)
	p := readPersisted(t, f)
	if wantCommit {
		if len(p.Files) != 1 || p.Files[0].Version.Compare(after.Version) != Equal || p.Files[0].Hash != after.Hash || p.Generation != j.Generation {
			t.Fatalf("incoming transaction not preserved: %+v", p)
		}
		if f.files["new"] == nil || f.files["new"].Version.Compare(after.Version) != Equal {
			t.Fatal("recovered index not published")
		}
	} else if len(p.Files) != 0 || len(f.files) != 0 {
		t.Fatal("local/absent file committed")
	}
	if exists {
		journalBytes(t, f, "new", content)
	} else if _, err := os.Stat(filepath.Join(f.Root, "new")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("absent target changed: %v", err)
	}
	recoverJournal(t, f)
}
func TestJournalNewFileCrash(t *testing.T) {
	for _, tc := range []struct {
		name, content  string
		exists, commit bool
	}{
		{"matching", "incoming", true, true}, {"missing", "", false, false}, {"changed", "external", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) { newFileRecovery(t, tc.content, tc.exists, tc.commit) })
	}
}
