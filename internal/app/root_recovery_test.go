package app

import (
	"context"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"

	"sharedir/internal/config"
	"sharedir/internal/folder"
)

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
