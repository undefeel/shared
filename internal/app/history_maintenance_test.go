package app

import (
	"context"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"testing"
	"time"

	"sharedir/internal/config"
	"sharedir/internal/folder"
	"sharedir/internal/identity"
)

func newHistoryTestDaemon(t *testing.T, root string, factory folderFactory) *Daemon {
	t.Helper()
	home := t.TempDir()
	cfg := &config.Config{Folder: root, Port: 0}
	requireNoError(t, cfg.Save(home))
	d, err := newWithFolderFactory(home, log.New(io.Discard, "", 0), factory)
	requireNoError(t, err)
	return d
}

func runHistoryTestDaemon(t *testing.T, d *Daemon) (context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- d.Run(ctx)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err, ok := <-done:
			if ok && err != nil {
				t.Errorf("daemon Run: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("daemon Run did not stop")
		}
	})
	return cancel, done
}

func awaitControlStatus(t *testing.T, d *Daemon, ready func(Status) bool) Status {
	t.Helper()
	ctl := NewCtl(d.Home)
	deadline := time.Now().Add(5 * time.Second)
	for {
		status, err := ctl.Status()
		if err == nil && status != nil && (ready == nil || ready(*status)) {
			return *status
		}
		if time.Now().After(deadline) {
			var history *HistoryStatus
			if status != nil {
				history = status.History
			}
			t.Fatalf("control status did not become ready: history=%+v status=%+v err=%v", history, status, err)
		}
		select {
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func stopHistoryTestDaemon(t *testing.T, cancel context.CancelFunc, done <-chan error) {
	t.Helper()
	cancel()
	select {
	case err, ok := <-done:
		if ok && err != nil {
			t.Fatalf("daemon Run: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("daemon Run did not stop")
	}
}

func TestDaemonHistoryStartupAndRebind(t *testing.T) {
	t.Run("empty root", func(t *testing.T) {
		root := t.TempDir()
		d := newHistoryTestDaemon(t, root, nil)
		cancel, done := runHistoryTestDaemon(t, d)
		status := awaitControlStatus(t, d, func(status Status) bool {
			return status.History != nil && !status.History.Blocked
		})
		if status.History.Generation != 0 || status.History.Versions != 0 {
			t.Fatalf("empty startup history status = %+v", status.History)
		}
		if _, err := os.Lstat(filepath.Join(root, ".sharedir-history")); !os.IsNotExist(err) {
			t.Fatalf("empty startup created private history storage: %v", err)
		}

		newRoot := t.TempDir()
		cfg := d.Config()
		cfg.Folder = newRoot
		requireNoError(t, cfg.Save(d.Home))
		ctl := NewCtl(d.Home)
		requireNoError(t, ctl.Reload())
		blocked := awaitControlStatus(t, d, func(status Status) bool { return status.FolderError != nil })
		requireNoError(t, ctl.ConfirmFolder(blocked.FolderError.Token, "reset"))
		confirmed := awaitControlStatus(t, d, func(status Status) bool {
			return status.FolderError == nil && status.History != nil && !status.History.Blocked && status.History.Generation > 0
		})
		if confirmed.History.Generation != 1 || confirmed.Folder != newRoot {
			t.Fatalf("confirmed history lifetime = %+v, folder=%q", confirmed.History, confirmed.Folder)
		}
		if _, err := os.Lstat(filepath.Join(newRoot, ".sharedir-history")); !os.IsNotExist(err) {
			t.Fatalf("empty confirmed root created private history storage: %v", err)
		}
		stopHistoryTestDaemon(t, cancel, done)
	})
}

func TestDaemonHistoryMaintenanceScheduleLifecycle(t *testing.T) {
	root := t.TempDir()
	d := newHistoryTestDaemon(t, root, nil)
	trigger := make(chan struct{})
	waits := make(chan time.Duration, 8)
	cancelled := make(chan struct{}, 1)
	runs := make(chan struct{}, 4)
	d.historyMaintenanceHook = func(ctx context.Context, f *folder.Folder) error {
		runs <- struct{}{}
		return f.MaintainHistory(ctx)
	}
	d.historyWaitHook = func(ctx context.Context, delay time.Duration) bool {
		select {
		case waits <- delay:
		case <-ctx.Done():
			return false
		}
		select {
		case <-trigger:
			return true
		case <-ctx.Done():
			select {
			case cancelled <- struct{}{}:
			default:
			}
			return false
		}
	}
	cancel, done := runHistoryTestDaemon(t, d)
	select {
	case <-runs: // startup maintenance
	case <-time.After(5 * time.Second):
		t.Fatal("startup history maintenance did not run")
	}
	select {
	case delay := <-waits:
		if delay != historyMaintenanceInterval {
			t.Fatalf("first scheduled delay = %s, want %s", delay, historyMaintenanceInterval)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("daily history schedule did not start")
	}
	d.historyScheduleMu.Lock()
	initialSchedule := d.historyDone
	d.historyScheduleMu.Unlock()
	d.startHistoryMaintenance(d.ctx, d.folder, false)
	d.startHistoryMaintenance(d.ctx, d.folder, false)
	requireNoError(t, d.SetPaused(true))
	requireNoError(t, d.SetPaused(false))
	requireNoError(t, d.Reload())
	d.historyScheduleMu.Lock()
	if d.historyDone != initialSchedule {
		d.historyScheduleMu.Unlock()
		t.Fatal("pause, resume, or reload replaced the active history schedule")
	}
	d.historyScheduleMu.Unlock()
	trigger <- struct{}{}
	select {
	case <-runs: // one daily pass without file events
	case <-time.After(5 * time.Second):
		t.Fatal("daily history maintenance did not run")
	}
	select {
	case delay := <-waits:
		if delay != historyMaintenanceInterval {
			t.Fatalf("next scheduled delay = %s, want %s", delay, historyMaintenanceInterval)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("daily maintenance did not return to its cancellable wait")
	}
	stopHistoryTestDaemon(t, cancel, done)
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("history schedule did not observe shutdown cancellation")
	}
	d.historyScheduleMu.Lock()
	defer d.historyScheduleMu.Unlock()
	if d.historyDone != nil || d.historyCancel != nil {
		t.Fatal("history schedule survived Run shutdown")
	}
}

func TestDaemonHistoryMaintenanceCancellationAndEarlyFailure(t *testing.T) {
	t.Run("startup maintenance failure keeps control live", func(t *testing.T) {
		root := t.TempDir()
		d := newHistoryTestDaemon(t, root, nil)
		d.historyMaintenanceHook = func(context.Context, *folder.Folder) error {
			return errors.New("injected history maintenance failure")
		}
		retryWait := make(chan time.Duration, 1)
		d.historyWaitHook = func(ctx context.Context, delay time.Duration) bool {
			select {
			case retryWait <- delay:
			case <-ctx.Done():
				return false
			}
			<-ctx.Done()
			return false
		}
		cancel, done := runHistoryTestDaemon(t, d)
		status := awaitControlStatus(t, d, func(status Status) bool {
			return status.Running && status.History != nil && status.History.Blocked
		})
		if status.History.ReasonCode == "" {
			t.Fatal("history maintenance failure had no visible cached diagnostic")
		}
		select {
		case delay := <-retryWait:
			if delay != historyMaintenanceRetryMin {
				t.Fatalf("startup failure retry delay = %s, want %s", delay, historyMaintenanceRetryMin)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("startup failure did not schedule a bounded retry")
		}
		stopHistoryTestDaemon(t, cancel, done)
	})

	t.Run("startup cancellation keeps control live", func(t *testing.T) {
		root := t.TempDir()
		d := newHistoryTestDaemon(t, root, nil)
		entered := make(chan struct{}, 1)
		d.historyMaintenanceHook = func(ctx context.Context, _ *folder.Folder) error {
			entered <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}
		cancel, done := runHistoryTestDaemon(t, d)
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("startup maintenance did not start")
		}
		status := awaitControlStatus(t, d, nil)
		if status.History == nil {
			t.Fatal("control status omitted cached history diagnostics during startup")
		}
		peer, err := identity.LoadOrCreate(t.TempDir())
		requireNoError(t, err)
		if err := d.Pair(peer.ID, "early peer", ""); err != nil {
			t.Fatalf("early pair: %v", err)
		}
		d.mu.Lock()
		earlyPeer := d.peers[peer.ID]
		if earlyPeer == nil || earlyPeer.cancel != nil {
			d.mu.Unlock()
			t.Fatal("early pair admitted a peer before startup history maintenance completed")
		}
		d.mu.Unlock()
		stopHistoryTestDaemon(t, cancel, done)
	})

	t.Run("listen failure joins schedule", func(t *testing.T) {
		root := t.TempDir()
		d := newHistoryTestDaemon(t, root, nil)
		cfg := d.Config()
		cfg.Port = -1
		requireNoError(t, cfg.Save(d.Home))
		d.mu.Lock()
		d.cfg = &cfg
		d.mu.Unlock()
		waitCancelled := make(chan struct{}, 1)
		d.historyWaitHook = func(ctx context.Context, _ time.Duration) bool {
			<-ctx.Done()
			waitCancelled <- struct{}{}
			return false
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- d.Run(ctx)
			close(done)
		}()
		select {
		case err, ok := <-done:
			if !ok || err == nil {
				t.Fatal("invalid listen port did not fail Run")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Run did not return after listen failure")
		}
		select {
		case <-waitCancelled:
		case <-time.After(5 * time.Second):
			t.Fatal("failed Run did not cancel its history schedule")
		}
		d.historyScheduleMu.Lock()
		defer d.historyScheduleMu.Unlock()
		if d.historyDone != nil || d.historyCancel != nil {
			t.Fatal("history schedule survived failed Run")
		}
	})
}
