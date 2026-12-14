package app

import (
	"context"
	"errors"
	"io"
	"log"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"sharedir/internal/config"
	"sharedir/internal/folder"
)

// watchDaemon — демон с рабочей (не заблокированной) папкой для тестов watchLoop.
func watchDaemon(t *testing.T) *Daemon {
	t.Helper()
	home := t.TempDir()
	cfg := &config.Config{Folder: filepath.Join(home, "root")}
	requireNoError(t, cfg.Save(home))
	d, err := New(home, log.New(io.Discard, "", 0))
	requireNoError(t, err)
	d.ctx = context.Background()
	d.folder, err = folder.Open(cfg.Folder, filepath.Join(home, "index.json"), d.ID.Short(), d.Log)
	requireNoError(t, err)
	t.Cleanup(func() { d.lifecycle.Lock(); defer d.lifecycle.Unlock(); d.stopFolder(); d.folder.Close() })
	writeTestFile(t, filepath.Join(cfg.Folder, "item"), []byte("watch"), 0600)
	mustScan(t, d.folder)
	return d
}

// TestWatchLoopRestartsWatcherAfterLoss: потеря событий (закрывшийся watcher)
// приводит к полному скану и пересозданию watcher'а — даже если первая попытка
// восстановления падает.
func TestWatchLoopRestartsWatcherAfterLoss(t *testing.T) {
	d := watchDaemon(t)

	oldDelay := watchRestartMinDelay
	watchRestartMinDelay = 5 * time.Millisecond
	t.Cleanup(func() { watchRestartMinDelay = oldDelay })

	var mu sync.Mutex
	calls := 0
	firstDone := make(chan struct{})
	d.watchPathsHook = func(ctx context.Context, emit func(folder.WatchBatch)) (func(), <-chan struct{}, error) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		switch n {
		case 1:
			return func() {}, firstDone, nil // «живой» watcher, который потом потеряет события
		case 2:
			return nil, nil, errors.New("восстановление не удалось")
		}
		done := make(chan struct{})
		go func() { <-ctx.Done(); close(done) }()
		return func() {}, done, nil
	}
	scans := make(chan folder.WatchBatch, 16)
	d.watchScanObserver = func(b folder.WatchBatch) {
		select {
		case scans <- b:
		default:
		}
	}

	watchCtx, cancel := context.WithCancel(context.Background())
	watchDone := make(chan struct{})
	go func() { defer close(watchDone); d.watchLoop(watchCtx) }()
	defer func() { cancel(); <-watchDone }()

	close(firstDone) // watcher теряет события (overflow fsnotify/FSEvents)

	fullScan := false
	deadline := time.After(5 * time.Second)
	for {
		mu.Lock()
		c := calls
		mu.Unlock()
		if !fullScan {
			select {
			case b := <-scans:
				fullScan = b.FullRequired
			default:
			}
		}
		if c >= 3 && fullScan {
			break
		}
		select {
		case <-deadline:
			t.Fatalf("watcher не восстановлен: вызовов WatchPaths=%d, полный скан=%v", c, fullScan)
		default:
			time.Sleep(5 * time.Millisecond)
		}
	}
}
