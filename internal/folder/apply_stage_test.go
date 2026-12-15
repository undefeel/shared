package folder

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestApplyStageOutsideScanLock(t *testing.T) {
	n := applySeed(t)
	r := incoming("new", Vector{"B": 2}, 200e9)
	n.f.scanMu.Lock()
	done := make(chan error, 1)
	go func() {
		s, err := n.f.stageApply(context.Background(), step{r: r, act: take}, bodyFetch("new"))
		if s != nil {
			s.close(n.f)
		}
		done <- err
	}()
	select {
	case err := <-done:
		n.f.scanMu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		n.f.scanMu.Unlock()
		<-done
		t.Fatal("network/local hashing waited for scanMu")
	}
	assertBody(t, n, "old")
}

func TestApplyStageMetadataOnlyDoesNotFetch(t *testing.T) {
	n := applySeed(t)
	files, _ := n.f.Snapshot()
	r := files[0]
	r.Version = r.Version.Copy()
	r.Version["B"]++
	r.Exec = true
	a, b := n.f.ApplyRemote(context.Background(), "B", []FileInfo{r}, func(context.Context, FileInfo, io.Writer) error {
		t.Fatal("metadata-only fetched content")
		return nil
	}, nil)
	if a != 1 || b != 0 {
		t.Fatalf("applied=%d failed=%d", a, b)
	}
	assertBody(t, n, "old")
	files, _ = n.f.Snapshot()
	if !files[0].Exec {
		t.Fatal("Exec was not applied")
	}
}

func TestApplyStagePinsRootAcrossGenerationChangeAndOwnsTempCleanup(t *testing.T) {
	n := applySeed(t)
	oldPath := n.f.Root
	oldRoot := n.f.root
	replacementPath := t.TempDir()
	replacementRoot, err := openRootFS(replacementPath)
	if err != nil {
		t.Fatal(err)
	}
	replacementInstalled := false
	t.Cleanup(func() {
		if !replacementInstalled {
			_ = replacementRoot.Close()
		}
	})
	replacementBinding, err := bindingOf(replacementRoot, replacementPath)
	if err != nil {
		t.Fatal(err)
	}

	entered, release := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	generation := n.f.ConfirmedGeneration()
	released := false
	resultReceived := false
	var prepared *stagedApply
	result := make(chan struct {
		stage *stagedApply
		err   error
	}, 1)
	go func() {
		remote := incoming("new", Vector{"B": 1}, 200e9)
		remote.Name = "new-file"
		stage, stageErr := n.f.stageApply(ctx, step{r: remote, act: take}, func(ctx context.Context, _ FileInfo, w io.Writer) error {
			close(entered)
			select {
			case <-release:
				_, err := io.WriteString(w, "new")
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		result <- struct {
			stage *stagedApply
			err   error
		}{stage: stage, err: stageErr}
	}()
	defer func() {
		cancel()
		if !released {
			close(release)
		}
		if !resultReceived {
			select {
			case got := <-result:
				resultReceived = true
				if prepared == nil {
					prepared = got.stage
				}
			case <-time.After(5 * time.Second):
				t.Errorf("staged producer did not settle before cleanup")
			}
		}
		if prepared != nil {
			prepared.close(n.f)
		}
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("stage did not reach fetch")
	}
	n.f.mu.Lock()
	n.f.root = replacementRoot
	n.f.Root = replacementPath
	n.f.binding = replacementBinding
	n.f.confirmedGeneration++
	n.f.mu.Unlock()
	replacementInstalled = true
	if err := oldRoot.Close(); err != nil {
		t.Fatal(err)
	}
	close(release)
	released = true

	var stageErr error
	select {
	case got := <-result:
		resultReceived = true
		prepared, stageErr = got.stage, got.err
	case <-time.After(5 * time.Second):
		t.Fatal("staging did not finish after fetch release")
	}
	if stageErr != nil {
		t.Fatal(stageErr)
	}
	flags, err := unix.FcntlInt(prepared.root.root.Fd(), unix.F_GETFD, 0)
	if err != nil {
		t.Fatal(err)
	}
	if flags&unix.FD_CLOEXEC == 0 {
		t.Fatal("pinned root descriptor is not close-on-exec")
	}
	tmpPath := filepath.Join(oldPath, prepared.tmp)
	if _, err := os.Stat(tmpPath); err != nil {
		t.Fatalf("stage was not created in its pinned root: %v", err)
	}
	entries, err := os.ReadDir(replacementPath)
	if err != nil || len(entries) != 0 {
		t.Fatalf("replacement root received staged data: entries=%v err=%v", entries, err)
	}

	remote := incoming("new", Vector{"B": 1}, 200e9)
	remote.Name = "new-file"
	if _, err := n.f.applyStaged(ctx, "B", generation, step{r: remote, act: take}, prepared); err != errLocalChanged {
		t.Fatalf("stale staged apply error=%v, want %v", err, errLocalChanged)
	}
	if _, err := os.Stat(filepath.Join(replacementPath, remote.Name)); !os.IsNotExist(err) {
		t.Fatalf("stale apply mutated replacement root: %v", err)
	}

	if err := os.Remove(tmpPath); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tmpPath, []byte("foreign replacement"), 0o600); err != nil {
		t.Fatal(err)
	}
	prepared.close(n.f)
	prepared = nil
	if got, err := os.ReadFile(tmpPath); err != nil || string(got) != "foreign replacement" {
		t.Fatalf("cleanup removed a substituted temp: body=%q err=%v", got, err)
	}
	_ = os.Remove(tmpPath)
	if got, err := os.ReadFile(filepath.Join(oldPath, "x")); err != nil || string(got) != "old" {
		t.Fatalf("stale apply changed original root: body=%q err=%v", got, err)
	}
}

func TestApplyStageRejectsLocalRace(t *testing.T) {
	n := applySeed(t)
	before, _ := n.f.Snapshot()
	r := incoming("new", Vector{"B": 1}, 200e9)
	st := step{l: &before[0], r: r, act: takeWithConflict}
	generation := n.f.ConfirmedGeneration()
	prepared, err := n.f.stageApply(context.Background(), st, bodyFetch("new"))
	if err != nil {
		t.Fatal(err)
	}
	defer prepared.close(n.f)
	// The writer runs after preparation and before lock acquisition.
	n.write(t, "x", "edited", time.Unix(300, 0))
	if _, err = n.f.applyStaged(context.Background(), "B", generation, st, prepared); err != errLocalChanged {
		t.Fatalf("local race error=%v", err)
	}
	assertBody(t, n, "edited")
	after, _ := n.f.Snapshot()
	if after[0].Deleted || after[0].Hash != before[0].Hash || after[0].Version.Compare(before[0].Version) != Equal {
		t.Fatal("stale staging published an index change", after)
	}
}
