package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"sharedir/internal/config"
	"sharedir/internal/folder"
)

// applyUncommittedReplacement kills a real group commit at phase, after the
// intent is durable and its G3 work is applied but before the commit frame.
func applyUncommittedReplacement(t *testing.T, f *folder.Folder, name, next, phase string) {
	t.Helper()
	current, _, ok := f.Lookup(name)
	if !ok || current.Deleted {
		t.Fatalf("replacement source %q is absent: %+v", name, current)
	}
	record := current
	record.Version = current.Version.Copy()
	record.Version["history-control-peer"]++
	record.Size = int64(len(next))
	record.ModTime = time.Now().Add(time.Second).UnixNano()
	record.Deleted = false
	sum := sha256.Sum256([]byte(next))
	record.Hash = hex.EncodeToString(sum[:])
	fetch := func(_ context.Context, _ folder.FileInfo, w io.Writer) error {
		_, err := io.WriteString(w, next)
		return err
	}
	var injected atomic.Bool
	f.SetPersistenceProbe(folder.PersistenceProbe{Fault: func(kind, faultPhase string, _, _ uint64) error {
		if kind == "fsync" && faultPhase == phase && injected.CompareAndSwap(false, true) {
			return errors.New("injected " + phase + " failure")
		}
		return nil
	}})
	applied, failed := f.ApplyRemoteResults(context.Background(), "history-control-peer", []folder.FileInfo{record}, fetch, nil, nil)
	f.SetPersistenceProbe(folder.PersistenceProbe{})
	if !injected.Load() {
		t.Fatalf("%s fault was not reached", phase)
	}
	if applied != 0 || failed != 1 {
		t.Fatalf("uncommitted replacement = %d applied, %d failed", applied, failed)
	}
}

func newRootRecoveryDaemon(t *testing.T, home, root string, peers []config.Peer) *Daemon {
	t.Helper()
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := (&config.Config{Name: "root recovery test", Folder: root, Port: 0, Peers: peers}).Save(home); err != nil {
		t.Fatal(err)
	}
	d, err := newWithFolderFactory(home, log.New(io.Discard, "", 0), nil)
	if err != nil {
		t.Fatal(err)
	}
	d.folder, err = folder.Open(root, filepath.Join(home, "index.json"), d.ID.Short(), d.Log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if d.folder != nil {
			if err := d.folder.Close(); err != nil {
				t.Errorf("close root recovery folder: %v", err)
			}
		}
	})
	return d
}

func runRootRecoveryDaemon(t *testing.T, d *Daemon) (context.CancelFunc, <-chan error) {
	t.Helper()
	if d.folder != nil {
		if err := d.folder.Close(); err != nil {
			t.Fatal(err)
		}
		d.folder = nil
	}
	return runHistoryTestDaemon(t, d)
}

func stopRootRecoveryDaemon(t *testing.T, d *Daemon, cancel context.CancelFunc, done <-chan error) {
	t.Helper()
	stopHistoryTestDaemon(t, cancel, done)
	// Run closes its opened folder as part of shutdown.
	d.folder = nil
}

func reopenRootRecoveryFolder(t *testing.T, d *Daemon) {
	t.Helper()
	if d.folder != nil {
		if err := d.folder.Close(); err != nil {
			t.Fatal(err)
		}
		d.folder = nil
	}
	f, err := folder.Open(d.Config().Folder, filepath.Join(d.Home, "index.json"), d.ID.Short(), d.Log)
	if err != nil {
		t.Fatal(err)
	}
	d.folder = f
}

func TestDaemonMissingIndexedRootStartsControlAndReconcilesPeers(t *testing.T) {
	home := t.TempDir()
	root := filepath.Join(home, "root")
	peerID := membershipTestID(13)
	peers := []config.Peer{{ID: peerID, Name: "peer"}}
	d := newRootRecoveryDaemon(t, home, root, peers)
	if err := os.WriteFile(filepath.Join(root, "item"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := d.folder.Scan(); err != nil {
		t.Fatal(err)
	}
	if err := d.folder.Close(); err != nil {
		t.Fatal(err)
	}
	d.folder = nil
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	reopenRootRecoveryFolder(t, d)

	cancel, done := runRootRecoveryDaemon(t, d)
	status := awaitControlStatus(t, d, func(status Status) bool {
		return status.Running && status.FolderError != nil
	})
	if status.FolderError == nil || !d.folder.MassProtectionEnabled() {
		t.Fatalf("blocked startup status=%+v mass protection=%v", status, d.folder.MassProtectionEnabled())
	}
	if err := NewCtl(home).Reload(); err != nil {
		t.Fatalf("local reload control: %v", err)
	}
	_, _, members := d.folder.PeerACKState()
	if !reflect.DeepEqual(members, []string{peerID}) {
		t.Fatalf("reconciled members=%v, want [%s]", members, peerID)
	}
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing indexed root was recreated: %v", err)
	}
	stopRootRecoveryDaemon(t, d, cancel, done)
}

func TestDaemonBlockedRootPendingIntentRequiresOriginalRoot(t *testing.T) {
	home := t.TempDir()
	root := filepath.Join(home, "root")
	originalRoot := root + "-original"
	peerID := membershipTestID(14)
	peers := []config.Peer{{ID: peerID, Name: "peer"}}
	d := newRootRecoveryDaemon(t, home, root, peers)
	if err := os.WriteFile(filepath.Join(root, "item"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := d.folder.Scan(); err != nil {
		t.Fatal(err)
	}
	var failG5 atomic.Bool
	failG5.Store(true)
	d.folder.SetPersistenceProbe(folder.PersistenceProbe{Fault: func(kind, phase string, _, _ uint64) error {
		if kind == "fsync" && phase == "G5" && failG5.CompareAndSwap(true, false) {
			return errors.New("injected G5 cleanup failure")
		}
		return nil
	}})
	applyControlHistoryReplacement(t, d.folder, "item", "old", "new")
	if failG5.Load() {
		t.Fatal("G5 cleanup fault was not reached")
	}
	d.folder.SetPersistenceProbe(folder.PersistenceProbe{})
	intentPath := filepath.Join(home, "intent.json")
	intentBefore, err := os.ReadFile(intentPath)
	if err != nil {
		t.Fatalf("pending apply intent missing: %v", err)
	}
	oldGeneration := d.folder.ConfirmedGeneration()
	if err := d.folder.Close(); err != nil {
		t.Fatal(err)
	}
	d.folder = nil
	if err := os.Rename(root, originalRoot); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	sentinel := filepath.Join(root, ".sharedir-tmp-replacement-sentinel")
	if err := os.WriteFile(sentinel, []byte("replacement"), 0o600); err != nil {
		t.Fatal(err)
	}
	reopenRootRecoveryFolder(t, d)

	cancel, done := runRootRecoveryDaemon(t, d)
	status := awaitControlStatus(t, d, func(status Status) bool {
		return status.Running && status.FolderError != nil
	})
	if !d.folder.MassProtectionEnabled() {
		t.Fatal("mass protection was not enabled on blocked startup")
	}
	ctl := NewCtl(home)
	for _, action := range []string{"reset", "rebind"} {
		if err := ctl.ConfirmFolder(status.FolderError.Token, action); err == nil {
			t.Fatalf("%s confirmation against replacement root succeeded", action)
		}
		current := awaitControlStatus(t, d, func(current Status) bool { return current.FolderError != nil })
		if current.FolderError.Token != status.FolderError.Token {
			t.Fatalf("%s confirmation changed root latch token", action)
		}
		if got := d.folder.ConfirmedGeneration(); got != oldGeneration {
			t.Fatalf("%s confirmation changed generation from %d to %d", action, oldGeneration, got)
		}
		if got, err := os.ReadFile(intentPath); err != nil || !reflect.DeepEqual(got, intentBefore) {
			t.Fatalf("%s confirmation changed pending intent: read err=%v", action, err)
		}
		if got, err := os.ReadFile(sentinel); err != nil || string(got) != "replacement" {
			t.Fatalf("%s confirmation touched replacement sentinel: %q, err=%v", action, got, err)
		}
	}
	stopRootRecoveryDaemon(t, d, cancel, done)

	// Restart against the same replacement and confirm the latch and intent survive.
	d = newRootRecoveryDaemon(t, home, root, peers)
	cancel, done = runHistoryTestDaemon(t, d)
	status = awaitControlStatus(t, d, func(status Status) bool {
		return status.Running && status.FolderError != nil
	})
	if status.FolderError.Token == "" {
		t.Fatal("restart lost the blocked-root token")
	}
	if got, err := os.ReadFile(intentPath); err != nil || !reflect.DeepEqual(got, intentBefore) {
		t.Fatalf("restart changed pending intent: read err=%v", err)
	}
	stopRootRecoveryDaemon(t, d, cancel, done)

	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(originalRoot, root); err != nil {
		t.Fatal(err)
	}
	d = newRootRecoveryDaemon(t, home, root, peers)
	cancel, done = runHistoryTestDaemon(t, d)
	status = awaitControlStatus(t, d, func(status Status) bool {
		return status.Running && status.FolderError != nil
	})
	if err := NewCtl(home).ConfirmFolder(status.FolderError.Token, "rebind"); err != nil {
		t.Fatalf("rebind after restoring the original root: %v", err)
	}
	confirmed := awaitControlStatus(t, d, func(status Status) bool {
		return status.FolderError == nil
	})
	if confirmed.Folder != root {
		t.Fatalf("confirmed folder=%q, want %q", confirmed.Folder, root)
	}
	if got := d.folder.ConfirmedGeneration(); got != oldGeneration+1 {
		t.Fatalf("confirmed generation=%d, want %d", got, oldGeneration+1)
	}
	if _, err := os.Stat(intentPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("pending intent after trusted recovery=%v, want absent", err)
	}
	if got, err := os.ReadFile(filepath.Join(root, "item")); err != nil || string(got) != "new" {
		t.Fatalf("recovered root content=%q, err=%v", got, err)
	}
	_, _, members := d.folder.PeerACKState()
	if !reflect.DeepEqual(members, []string{peerID}) {
		t.Fatalf("members after confirmation=%v, want [%s]", members, peerID)
	}
	stopRootRecoveryDaemon(t, d, cancel, done)
}

// A group that crashed after its durable intent and G3 work but before the
// commit frame is restart recovery's, not a membership failure. The persisted
// root latch must defer startup so control stays reachable, refusal on the
// replacement root must not touch anything, and confirmation on the restored
// root must roll the group back without losing the old bytes.
func TestDaemonUncommittedIntentAcrossUnavailableRoot(t *testing.T) {
	home := t.TempDir()
	root := filepath.Join(home, "root")
	originalRoot := root + "-original"
	peerID := membershipTestID(15)
	peers := []config.Peer{{ID: peerID, Name: "peer"}}
	d := newRootRecoveryDaemon(t, home, root, peers)
	if err := os.WriteFile(filepath.Join(root, "item"), []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := d.folder.Scan(); err != nil {
		t.Fatal(err)
	}
	applyUncommittedReplacement(t, d.folder, "item", "new", "G3a")
	intentPath := filepath.Join(home, "intent.json")
	intentBefore, err := os.ReadFile(intentPath)
	if err != nil {
		t.Fatalf("pending apply intent missing: %v", err)
	}
	captures, err := filepath.Glob(filepath.Join(root, ".sharedir-tmp-capture-*"))
	if err != nil || len(captures) != 1 {
		t.Fatalf("captures after the G3 fault = %v, err=%v", captures, err)
	}
	if got, err := os.ReadFile(captures[0]); err != nil || string(got) != "old" {
		t.Fatalf("capture after the G3 fault = %q, err=%v", got, err)
	}
	if _, err := os.Lstat(filepath.Join(root, "item")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("target after the G3 capture fault = %v, want absent", err)
	}
	oldConfirmed := d.folder.ConfirmedGeneration()
	// An unpersisted in-process latch is not a durable deferred startup: a
	// runtime membership write must still refuse to overtake the intent.
	if err := d.folder.SetPeers([]string{peerID}); err == nil {
		t.Fatal("peer membership accepted an unresolved uncommitted intent")
	} else {
		var rootErr *folder.RootError
		if errors.As(err, &rootErr) {
			t.Fatalf("runtime write returned a root block: %v", err)
		}
	}
	if got, err := os.ReadFile(intentPath); err != nil || !reflect.DeepEqual(got, intentBefore) {
		t.Fatalf("runtime refusal changed the intent: read err=%v", err)
	}
	if err := d.folder.Close(); err != nil {
		t.Fatal(err)
	}
	d.folder = nil
	if err := os.Rename(root, originalRoot); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(root, 0o700); err != nil {
		t.Fatal(err)
	}
	sentinel := filepath.Join(root, ".sharedir-tmp-replacement-sentinel")
	if err := os.WriteFile(sentinel, []byte("replacement"), 0o600); err != nil {
		t.Fatal(err)
	}
	reopenRootRecoveryFolder(t, d)

	cancel, done := runRootRecoveryDaemon(t, d)
	status := awaitControlStatus(t, d, func(status Status) bool {
		return status.Running && status.FolderError != nil
	})
	if !d.folder.MassProtectionEnabled() {
		t.Fatal("mass protection was not enabled on the deferred uncommitted startup")
	}
	ctl := NewCtl(home)
	for _, action := range []string{"reset", "rebind"} {
		if err := ctl.ConfirmFolder(status.FolderError.Token, action); err == nil {
			t.Fatalf("%s confirmation against the replacement root succeeded", action)
		}
		current := awaitControlStatus(t, d, func(current Status) bool { return current.FolderError != nil })
		if current.FolderError.Token != status.FolderError.Token {
			t.Fatalf("%s confirmation changed the root latch token", action)
		}
		if got := d.folder.ConfirmedGeneration(); got != oldConfirmed {
			t.Fatalf("%s confirmation changed generation from %d to %d", action, oldConfirmed, got)
		}
		if got, err := os.ReadFile(intentPath); err != nil || !reflect.DeepEqual(got, intentBefore) {
			t.Fatalf("%s confirmation changed the pending intent: read err=%v", action, err)
		}
		if got, err := os.ReadFile(sentinel); err != nil || string(got) != "replacement" {
			t.Fatalf("%s confirmation touched the replacement sentinel: %q, err=%v", action, got, err)
		}
		if captures, err := filepath.Glob(filepath.Join(originalRoot, ".sharedir-tmp-capture-*")); err != nil || len(captures) != 1 {
			t.Fatalf("%s confirmation touched the preserved capture: %v, err=%v", action, captures, err)
		}
	}
	stopRootRecoveryDaemon(t, d, cancel, done)

	// Restart against the same replacement: the deferral must come from the
	// durable latch, not from process state.
	d = newRootRecoveryDaemon(t, home, root, peers)
	cancel, done = runHistoryTestDaemon(t, d)
	status = awaitControlStatus(t, d, func(status Status) bool {
		return status.Running && status.FolderError != nil
	})
	if status.FolderError.Token == "" {
		t.Fatal("restart lost the deferred blocked-root token")
	}
	if got, err := os.ReadFile(intentPath); err != nil || !reflect.DeepEqual(got, intentBefore) {
		t.Fatalf("restart changed the pending intent: read err=%v", err)
	}
	stopRootRecoveryDaemon(t, d, cancel, done)

	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(originalRoot, root); err != nil {
		t.Fatal(err)
	}
	d = newRootRecoveryDaemon(t, home, root, peers)
	cancel, done = runHistoryTestDaemon(t, d)
	status = awaitControlStatus(t, d, func(status Status) bool {
		return status.Running && status.FolderError != nil
	})
	if err := NewCtl(home).ConfirmFolder(status.FolderError.Token, "rebind"); err != nil {
		t.Fatalf("rebind after restoring the original root: %v", err)
	}
	confirmed := awaitControlStatus(t, d, func(status Status) bool {
		return status.FolderError == nil
	})
	if confirmed.Folder != root {
		t.Fatalf("confirmed folder=%q, want %q", confirmed.Folder, root)
	}
	if got := d.folder.ConfirmedGeneration(); got != oldConfirmed+1 {
		t.Fatalf("confirmed generation=%d, want %d", got, oldConfirmed+1)
	}
	if _, err := os.Stat(intentPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("pending intent after rollback=%v, want absent", err)
	}
	if captures, err := filepath.Glob(filepath.Join(root, ".sharedir-tmp-capture-*")); err != nil || len(captures) != 0 {
		t.Fatalf("capture after rollback=%v, err=%v", captures, err)
	}
	if got, err := os.ReadFile(filepath.Join(root, "item")); err != nil || string(got) != "old" {
		t.Fatalf("target after rollback=%q, err=%v", got, err)
	}
	if conflicts, err := filepath.Glob(filepath.Join(root, "item.sync-conflict-*")); err != nil || len(conflicts) != 0 {
		t.Fatalf("rollback invented conflict files: %v, err=%v", conflicts, err)
	}
	_, _, members := d.folder.PeerACKState()
	if !reflect.DeepEqual(members, []string{peerID}) {
		t.Fatalf("members after confirmation=%v, want [%s]", members, peerID)
	}
	stopRootRecoveryDaemon(t, d, cancel, done)
}
