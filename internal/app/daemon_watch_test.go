package app

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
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

type watchLogCapture struct {
	mu      sync.Mutex
	output  bytes.Buffer
	entries chan string
}

func newWatchLogCapture() *watchLogCapture {
	return &watchLogCapture{entries: make(chan string, 8)}
}

func (w *watchLogCapture) Write(p []byte) (int, error) {
	w.mu.Lock()
	n, err := w.output.Write(p)
	w.mu.Unlock()
	select {
	case w.entries <- string(p):
	default:
	}
	return n, err
}

func (w *watchLogCapture) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.output.String()
}

func startWatchLoop(d *Daemon, ctx context.Context) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.watchLoop(ctx)
	}()
	return done
}

func awaitWatchScan(t *testing.T, scans <-chan folder.WatchBatch) folder.WatchBatch {
	t.Helper()
	select {
	case b := <-scans:
		return b
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for watch scan")
		return folder.WatchBatch{}
	}
}

func TestActivityWriterShutdownFlushesDirtyActivity(t *testing.T) {
	d := watchDaemon(t)
	stopActivityWriter := d.startActivityWriter(context.Background())
	ev := Event{Time: time.Now(), Kind: "in", Name: "shutdown.txt", Peer: "peer", Size: 17}
	d.act.add(ev)
	stopActivityWriter()

	reopened := loadActivity(d.act.path)
	days, events := reopened.snapshot(1, keepEvents)
	if len(days) != 1 || days[0].In != ev.Size || len(events) != 1 ||
		!events[0].Time.Equal(ev.Time) || events[0].Kind != ev.Kind || events[0].Name != ev.Name ||
		events[0].Peer != ev.Peer || events[0].Size != ev.Size {
		t.Fatalf("orderly watcher shutdown did not persist dirty activity: days=%+v events=%+v", days, events)
	}
	data, err := os.ReadFile(d.act.path)
	if err != nil {
		t.Fatal(err)
	}
	if len(data) == 0 {
		t.Fatal("orderly watcher shutdown wrote an empty activity file")
	}
}

func TestWatchLoopRetriesInitialRegistrationAndScansGap(t *testing.T) {
	d := watchDaemon(t)
	oldDelay := watchRestartMinDelay
	watchRestartMinDelay = 5 * time.Millisecond
	t.Cleanup(func() { watchRestartMinDelay = oldDelay })
	logs := newWatchLogCapture()
	d.Log = log.New(logs, "", 0)

	firstAttempt := make(chan struct{})
	returnFailure := make(chan struct{})
	var mu sync.Mutex
	calls := 0
	d.watchPathsHook = func(ctx context.Context, emit func(folder.WatchBatch)) (func(), <-chan struct{}, error) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n == 1 {
			close(firstAttempt)
			select {
			case <-returnFailure:
				return nil, nil, errors.New("initial registration failed")
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
		}
		done := make(chan struct{})
		go func() { <-ctx.Done(); close(done) }()
		return func() {}, done, nil
	}
	scans := make(chan folder.WatchBatch, 4)
	d.watchScanObserver = func(b folder.WatchBatch) { scans <- b }

	ctx, cancel := context.WithCancel(context.Background())
	watchDone := startWatchLoop(d, ctx)
	defer func() { cancel(); <-watchDone }()

	select {
	case <-firstAttempt:
	case <-time.After(5 * time.Second):
		t.Fatal("initial watcher registration did not start")
	}
	gapPath := filepath.Join(d.folder.Root, "made-during-gap")
	writeTestFile(t, gapPath, []byte("gap"), 0600)
	if _, _, ok := d.folder.Lookup("made-during-gap"); ok {
		t.Fatal("file was indexed before the replacement scan")
	}
	close(returnFailure)

	b := awaitWatchScan(t, scans)
	if !b.FullRequired || b.Generation != d.folder.ConfirmedGeneration() {
		t.Fatalf("replacement scan = %+v", b)
	}
	if _, _, ok := d.folder.Lookup("made-during-gap"); !ok {
		t.Fatal("file made during registration gap was not indexed")
	}
	if got := logs.String(); !strings.Contains(got, "retry in 5ms") || strings.Contains(got, "retry in 10ms") {
		t.Fatalf("retry log did not report the slept delay: %q", got)
	}
}

func TestWatchLoopRestartsWatcherAfterLoss(t *testing.T) {
	d := watchDaemon(t)
	oldDelay := watchRestartMinDelay
	watchRestartMinDelay = time.Millisecond
	t.Cleanup(func() { watchRestartMinDelay = oldDelay })

	firstDone := make(chan struct{})
	firstReady := make(chan struct{})
	replacementEntered := make(chan struct{})
	allowReplacement := make(chan struct{})
	var mu sync.Mutex
	calls := 0
	d.watchPathsHook = func(ctx context.Context, emit func(folder.WatchBatch)) (func(), <-chan struct{}, error) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		switch n {
		case 1:
			close(firstReady)
			return func() {}, firstDone, nil
		case 2:
			return nil, nil, errors.New("first recovery attempt failed")
		default:
			close(replacementEntered)
			select {
			case <-allowReplacement:
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
			done := make(chan struct{})
			go func() { <-ctx.Done(); close(done) }()
			return func() {}, done, nil
		}
	}
	scans := make(chan folder.WatchBatch, 8)
	d.watchScanObserver = func(b folder.WatchBatch) { scans <- b }

	ctx, cancel := context.WithCancel(context.Background())
	watchDone := startWatchLoop(d, ctx)
	defer func() {
		cancel()
		select {
		case <-allowReplacement:
		default:
			close(allowReplacement)
		}
		<-watchDone
	}()

	select {
	case <-firstReady:
	case <-time.After(5 * time.Second):
		t.Fatal("initial watcher registration did not start")
	}
	close(firstDone)
	select {
	case <-replacementEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("replacement registration did not start")
	}

	lossScan := awaitWatchScan(t, scans)
	if !lossScan.FullRequired {
		t.Fatalf("loss scan was not full: %+v", lossScan)
	}
	gapPath := filepath.Join(d.folder.Root, "changed-during-replacement")
	writeTestFile(t, gapPath, []byte("gap"), 0600)
	if _, _, ok := d.folder.Lookup("changed-during-replacement"); ok {
		t.Fatal("file was indexed before replacement registration")
	}
	close(allowReplacement)

	replacementScan := awaitWatchScan(t, scans)
	if !replacementScan.FullRequired || replacementScan.Generation != d.folder.ConfirmedGeneration() {
		t.Fatalf("post-registration scan = %+v", replacementScan)
	}
	if _, _, ok := d.folder.Lookup("changed-during-replacement"); !ok {
		t.Fatal("silent replacement did not discover the gap change")
	}
	mu.Lock()
	defer mu.Unlock()
	if calls != 3 {
		t.Fatalf("WatchPaths calls = %d, want initial + failed retry + replacement", calls)
	}
}

func TestWatchLoopCancellationJoinsRetryAndHandoff(t *testing.T) {
	t.Run("retry delay", func(t *testing.T) {
		d := watchDaemon(t)
		oldDelay := watchRestartMinDelay
		watchRestartMinDelay = time.Hour
		t.Cleanup(func() { watchRestartMinDelay = oldDelay })
		logs := newWatchLogCapture()
		d.Log = log.New(logs, "", 0)

		var mu sync.Mutex
		calls := 0
		d.watchPathsHook = func(context.Context, func(folder.WatchBatch)) (func(), <-chan struct{}, error) {
			mu.Lock()
			calls++
			mu.Unlock()
			return nil, nil, errors.New("registration failed")
		}
		ctx, cancel := context.WithCancel(context.Background())
		watchDone := startWatchLoop(d, ctx)
		select {
		case <-logs.entries:
		case <-time.After(5 * time.Second):
			cancel()
			<-watchDone
			t.Fatal("retry delay was not logged")
		}
		cancel()
		select {
		case <-watchDone:
		case <-time.After(5 * time.Second):
			t.Fatal("watch loop did not exit during retry delay")
		}
		mu.Lock()
		defer mu.Unlock()
		if calls != 1 {
			t.Fatalf("WatchPaths calls = %d after cancellation, want 1", calls)
		}
	})

	t.Run("active watcher", func(t *testing.T) {
		d := watchDaemon(t)
		oldDelay := watchRestartMinDelay
		watchRestartMinDelay = time.Millisecond
		t.Cleanup(func() { watchRestartMinDelay = oldDelay })

		releaseWatcher := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseWatcher) }) }
		stopped := make(chan struct{})
		var stopOnce sync.Once
		scanned := make(chan struct{})
		var mu sync.Mutex
		calls := 0
		d.watchPathsHook = func(ctx context.Context, emit func(folder.WatchBatch)) (func(), <-chan struct{}, error) {
			mu.Lock()
			calls++
			n := calls
			mu.Unlock()
			if n == 1 {
				return nil, nil, errors.New("initial registration failed")
			}
			done := make(chan struct{})
			go func() {
				<-ctx.Done()
				<-releaseWatcher
				close(done)
			}()
			return func() { stopOnce.Do(func() { close(stopped) }) }, done, nil
		}
		d.watchScanObserver = func(b folder.WatchBatch) {
			if b.FullRequired {
				close(scanned)
			}
		}

		ctx, cancel := context.WithCancel(context.Background())
		watchDone := startWatchLoop(d, ctx)
		defer func() {
			cancel()
			release()
			<-watchDone
		}()

		select {
		case <-scanned:
		case <-time.After(5 * time.Second):
			t.Fatal("replacement full scan did not complete")
		}
		cancel()
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Fatal("active watcher was not stopped")
		}
		select {
		case <-watchDone:
			t.Fatal("watch loop exited before joining its active watcher")
		default:
		}
		release()
		select {
		case <-watchDone:
		case <-time.After(5 * time.Second):
			t.Fatal("watch loop did not exit after active watcher joined")
		}
		mu.Lock()
		defer mu.Unlock()
		if calls != 2 {
			t.Fatalf("WatchPaths calls = %d, want initial failure and one replacement", calls)
		}
	})

	t.Run("registration handoff", func(t *testing.T) {
		d := watchDaemon(t)
		observerEntered := make(chan struct{})
		releaseObserver := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseObserver) }) }
		returnRegistration := make(chan struct{})
		registrationReturned := make(chan struct{})
		releaseWatcher := make(chan struct{})
		var releaseWatcherOnce sync.Once
		releaseWatcherDone := func() { releaseWatcherOnce.Do(func() { close(releaseWatcher) }) }
		stopped := make(chan struct{})
		var stopOnce sync.Once

		d.watchScanObserver = func(folder.WatchBatch) {
			close(observerEntered)
			<-releaseObserver
		}
		d.watchPathsHook = func(ctx context.Context, emit func(folder.WatchBatch)) (func(), <-chan struct{}, error) {
			done := make(chan struct{})
			go func() {
				<-ctx.Done()
				<-releaseWatcher
				close(done)
			}()
			emit(folder.WatchBatch{Paths: []string{"item"}, Generation: d.folder.ConfirmedGeneration()})
			select {
			case <-observerEntered:
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
			select {
			case <-returnRegistration:
			case <-ctx.Done():
				return nil, nil, ctx.Err()
			}
			defer close(registrationReturned)
			return func() { stopOnce.Do(func() { close(stopped) }) }, done, nil
		}

		ctx, cancel := context.WithCancel(context.Background())
		watchDone := startWatchLoop(d, ctx)
		defer func() {
			cancel()
			release()
			releaseWatcherDone()
			<-watchDone
		}()

		select {
		case <-observerEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("watch scan did not reach the handoff barrier")
		}
		close(returnRegistration)
		select {
		case <-registrationReturned:
		case <-time.After(5 * time.Second):
			t.Fatal("registration did not reach the handoff")
		}
		cancel()
		release()
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Fatal("replacement watcher was not stopped during shutdown")
		}
		select {
		case <-watchDone:
			t.Fatal("watch loop exited before joining the in-flight watcher")
		default:
		}
		releaseWatcherDone()
		select {
		case <-watchDone:
		case <-time.After(5 * time.Second):
			t.Fatal("watch loop deadlocked during registration handoff")
		}
	})
}
