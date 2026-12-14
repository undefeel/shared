package folder

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

func setScanMassClock(f *Folder, now *time.Time) {
	probe := f.persistHooks.probe
	probe.ClockNow = func() time.Time { return *now }
	f.SetPersistenceProbe(probe)
	tracker := f.integrationStability()
	tracker.mu.Lock()
	tracker.interval = time.Nanosecond
	tracker.mu.Unlock()
}

func seedScanMassFiles(t *testing.T, f *Folder, names []string) {
	t.Helper()
	for i, name := range names {
		writeScanMassFile(t, f.Root, name, []byte(fmt.Sprintf("baseline-%02d", i)))
	}
	if err := f.Scan(); err != nil {
		t.Fatalf("seed scan: %v", err)
	}
}

func numberedScanMassFiles(count int) []string {
	names := make([]string, count)
	for i := range count {
		names[i] = fmt.Sprintf("docs/item-%02d.txt", i)
	}
	return names
}

func writeScanMassFile(t *testing.T, root, name string, data []byte) {
	t.Helper()
	path := filepath.Join(root, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func acceptedScanMassHash(t *testing.T, f *Folder, name string) string {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	fi := f.files[name]
	if fi == nil || fi.Deleted {
		t.Fatalf("accepted file %q is missing", name)
	}
	return fi.Hash
}

type scanMassAcceptedState struct {
	files    map[string]*FileInfo
	clock    uint64
	seq      uint64
	epoch    string
	cursor   uint64
	ignore   []string
	cache    map[string]scanHashCache
	lastScan time.Time
}

func captureScanMassAccepted(t *testing.T, f *Folder) scanMassAcceptedState {
	t.Helper()
	files, clock, seq := scanState(f)
	epoch, cursor := f.DurableCursor()
	f.mu.Lock()
	defer f.mu.Unlock()
	state := scanMassAcceptedState{
		files: files, clock: clock, seq: seq, epoch: epoch, cursor: cursor,
		ignore: append([]string(nil), f.ignore...), lastScan: f.lastScan,
		cache: make(map[string]scanHashCache, len(f.hashCache)),
	}
	for key, value := range f.hashCache {
		state.cache[key] = value
	}
	return state
}

func assertScanMassUnpublished(t *testing.T, f *Folder, before scanMassAcceptedState) {
	t.Helper()
	files, clock, seq := scanState(f)
	epoch, cursor := f.DurableCursor()
	f.mu.Lock()
	ignore := append([]string(nil), f.ignore...)
	cache := make(map[string]scanHashCache, len(f.hashCache))
	for key, value := range f.hashCache {
		cache[key] = value
	}
	lastScan := f.lastScan
	f.mu.Unlock()
	if !reflect.DeepEqual(files, before.files) || clock != before.clock || seq != before.seq ||
		epoch != before.epoch || cursor != before.cursor || !reflect.DeepEqual(ignore, before.ignore) ||
		!reflect.DeepEqual(cache, before.cache) || lastScan != before.lastScan {
		t.Fatalf("held scan changed accepted state: clock %d→%d seq %d→%d cursor %s/%d→%s/%d",
			before.clock, clock, before.seq, seq, before.epoch, before.cursor, epoch, cursor)
	}
}

func requireScanHeld(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, ErrScanHeld) {
		t.Fatalf("got %v, want ErrScanHeld", err)
	}
}

func TestOutboundScopedMassAdmissionAndDeclineRestart(t *testing.T) {
	t.Run("disjoint scoped deletes accumulate and approve exactly once", func(t *testing.T) {
		home := t.TempDir()
		f := newMassGateTestFolder(t, home)
		defer f.Close()
		seedScanMassFiles(t, f, []string{"a/one.txt", "b/two.txt", "c/three.txt", "d/four.txt", "e/five.txt"})
		oldInfo, oldFile, err := f.OpenVersion("b/two.txt", acceptedScanMassHash(t, f, "b/two.txt"))
		if err != nil {
			t.Fatalf("open accepted version: %v", err)
		}
		_ = oldFile.Close()
		if oldInfo.Name != "b/two.txt" {
			t.Fatalf("opened unexpected accepted version: %+v", oldInfo)
		}
		now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
		setScanMassClock(f, &now)
		before := captureScanMassAccepted(t, f)
		if err := os.Remove(filepath.Join(f.Root, "a/one.txt")); err != nil {
			t.Fatal(err)
		}
		requireScanHeld(t, f.ScanPaths(context.Background(), []string{"a"}))
		if got, want := f.NextOutboundDeadline(), now.Add(massScanQuietPeriod); !got.Equal(want) {
			t.Fatalf("first scoped hold deadline %s, want %s", got, want)
		}
		assertScanMassUnpublished(t, f, before)

		now = now.Add(3 * time.Second)
		if err := os.Remove(filepath.Join(f.Root, "b/two.txt")); err != nil {
			t.Fatal(err)
		}
		requireScanHeld(t, f.ScanPaths(context.Background(), []string{"b"}))
		status := f.MassChangeStatus()
		if status == nil || status.State != "awaiting_decision" || status.DeleteCount != 2 || status.ReplaceCount != 0 {
			t.Fatalf("scoped deletes did not produce the cumulative proposal: %+v", status)
		}
		assertScanMassUnpublished(t, f, before)

		proposalToken := status.Token
		requireScanHeld(t, f.RevalidateOutbound(context.Background()))
		status = f.MassChangeStatus()
		if status == nil || status.Token != proposalToken || status.DeleteCount != 2 {
			t.Fatalf("full revalidation changed identical proposal: %+v", status)
		}
		request, err := f.RequestMassChangeDecision(MassChangeOutbound, "", proposalToken, MassChangeApprove)
		if err != nil {
			t.Fatalf("request approval: %v", err)
		}
		writeScanMassFile(t, f.Root, "a/one.txt", []byte("baseline-00"))
		if err := os.Remove(filepath.Join(f.Root, "c/three.txt")); err != nil {
			t.Fatal(err)
		}
		now = now.Add(time.Second)
		requireScanHeld(t, f.RevalidateOutbound(context.Background()))
		staleResult, err := f.MassChangeDecisionResult(request.RequestID)
		if err != nil || staleResult.State != "stale" {
			t.Fatalf("edited same-count candidate did not stale its approval: %+v, %v", staleResult, err)
		}
		status = f.MassChangeStatus()
		if status == nil || status.State != "awaiting_decision" || status.DeleteCount != 2 || status.Token == proposalToken {
			t.Fatalf("edited path did not require a fresh exact proposal: %+v", status)
		}
		assertScanMassUnpublished(t, f, before)
		freshRequest, err := f.RequestMassChangeDecision(MassChangeOutbound, "", status.Token, MassChangeApprove)
		if err != nil {
			t.Fatalf("request fresh approval: %v", err)
		}
		if err := f.RevalidateOutbound(context.Background()); err != nil {
			t.Fatalf("approved exact candidate was not published: %v", err)
		}
		result, err := f.MassChangeDecisionResult(freshRequest.RequestID)
		if err != nil || result.State != "approved" {
			t.Fatalf("approval result = %+v, %v", result, err)
		}
		_, cursor := f.DurableCursor()
		if cursor != before.cursor+1 {
			t.Fatalf("approved candidate advanced cursor %d times: before=%d after=%d", cursor-before.cursor, before.cursor, cursor)
		}
		items, _ := f.Snapshot()
		byName := make(map[string]FileInfo, len(items))
		for _, item := range items {
			byName[item.Name] = item
		}
		if byName["a/one.txt"].Deleted || !byName["b/two.txt"].Deleted || !byName["c/three.txt"].Deleted {
			t.Fatalf("approved edited candidate omitted the exact deletions: %+v", byName)
		}
		if _, _, err := f.OpenVersion("b/two.txt", oldInfo.Hash); !errors.Is(err, ErrVersionUnavailable) {
			t.Fatalf("old version stayed readable after deletion: %v", err)
		}
	})

	t.Run("unchanged decline survives reopen", func(t *testing.T) {
		home := t.TempDir()
		f := newMassGateTestFolder(t, home)
		closed := false
		defer func() {
			if !closed {
				_ = f.Close()
			}
		}()
		seedScanMassFiles(t, f, numberedScanMassFiles(5))
		now := time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)
		setScanMassClock(f, &now)
		before := captureScanMassAccepted(t, f)
		for _, name := range []string{"docs/item-00.txt", "docs/item-01.txt"} {
			if err := os.Remove(filepath.Join(f.Root, filepath.FromSlash(name))); err != nil {
				t.Fatal(err)
			}
		}
		requireScanHeld(t, f.Scan())
		status := f.MassChangeStatus()
		if status == nil || status.State != "awaiting_decision" || status.DeleteCount != 2 {
			t.Fatalf("missing deletion proposal: %+v", status)
		}
		request, err := f.RequestMassChangeDecision(MassChangeOutbound, "", status.Token, MassChangeDecline)
		if err != nil {
			t.Fatalf("request decline: %v", err)
		}
		requireScanHeld(t, f.RevalidateOutbound(context.Background()))
		result, err := f.MassChangeDecisionResult(request.RequestID)
		if err != nil || result.State != "declined" {
			t.Fatalf("decline result = %+v, %v", result, err)
		}
		assertScanMassUnpublished(t, f, before)
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		closed = true

		reopened := newMassGateTestFolder(t, home)
		defer reopened.Close()
		beforeRestart := captureScanMassAccepted(t, reopened)
		requireScanHeld(t, reopened.Scan())
		status = reopened.MassChangeStatus()
		if status == nil || status.State != "declined" || status.Token != "" {
			t.Fatalf("unchanged decline was not preserved after reopen: %+v", status)
		}
		assertScanMassUnpublished(t, reopened, beforeRestart)
	})
}

func TestOutboundScanWindowDeadlinesAndRevalidation(t *testing.T) {
	home := t.TempDir()
	f := newMassGateTestFolder(t, home)
	defer f.Close()
	names := numberedScanMassFiles(20)
	seedScanMassFiles(t, f, names)
	now := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	setScanMassClock(f, &now)

	writeScanMassFile(t, f.Root, "docs/addition.txt", []byte("new addition"))
	if err := f.ScanPaths(context.Background(), []string{"docs/addition.txt"}); err != nil {
		t.Fatalf("pure addition was held: %v", err)
	}
	if !f.NextOutboundDeadline().IsZero() {
		t.Fatal("pure addition created a destructive deadline")
	}
	if err := os.Chmod(filepath.Join(f.Root, "docs/item-00.txt"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := f.ScanPaths(context.Background(), []string{"docs/item-00.txt"}); err != nil {
		t.Fatalf("metadata-only change was held: %v", err)
	}
	if !f.NextOutboundDeadline().IsZero() {
		t.Fatal("metadata-only change created a destructive deadline")
	}

	beforeQuiet := captureScanMassAccepted(t, f)
	revertedHash := acceptedScanMassHash(t, f, names[3])
	revertedHash2 := acceptedScanMassHash(t, f, names[4])
	writeScanMassFile(t, f.Root, names[1], []byte("replacement-01"))
	requireScanHeld(t, f.ScanPaths(context.Background(), []string{names[1]}))
	start := now
	quietDeadline := start.Add(massScanQuietPeriod)
	if got := f.NextOutboundDeadline(); !got.Equal(quietDeadline) {
		t.Fatalf("first destructive deadline %s, want %s", got, quietDeadline)
	}
	now = start.Add(2 * time.Second)
	requireScanHeld(t, f.ScanPaths(context.Background(), []string{names[1]}))
	if got := f.NextOutboundDeadline(); !got.Equal(quietDeadline) {
		t.Fatalf("unchanged retry reset quiet deadline to %s", got)
	}
	writeScanMassFile(t, f.Root, names[2], []byte("replacement-02"))
	now = start.Add(3 * time.Second)
	requireScanHeld(t, f.ScanPaths(context.Background(), []string{names[2]}))
	quietDeadline = start.Add(8 * time.Second)
	if got := f.NextOutboundDeadline(); !got.Equal(quietDeadline) {
		t.Fatalf("changed candidate deadline %s, want %s", got, quietDeadline)
	}
	assertScanMassUnpublished(t, f, beforeQuiet)
	now = start.Add(5 * time.Second)
	requireScanHeld(t, f.RevalidateOutbound(context.Background()))
	if got := f.NextOutboundDeadline(); !got.Equal(quietDeadline) {
		t.Fatalf("early revalidation changed deadline to %s", got)
	}
	now = quietDeadline
	if err := f.RevalidateOutbound(context.Background()); err != nil {
		t.Fatalf("candidate did not publish at the quiet boundary: %v", err)
	}
	if !f.NextOutboundDeadline().IsZero() {
		t.Fatal("quiet-window publication left a deadline")
	}
	_, cursorAfterQuiet := f.DurableCursor()
	if cursorAfterQuiet != beforeQuiet.cursor+1 {
		t.Fatalf("quiet release advanced cursor %d times", cursorAfterQuiet-beforeQuiet.cursor)
	}

	// A complete reversion cancels the staged destructive candidate; no staged
	// replacement bytes may leak into the accepted index.
	writeScanMassFile(t, f.Root, names[3], []byte("replacement-03"))
	now = quietDeadline.Add(time.Second)
	requireScanHeld(t, f.ScanPaths(context.Background(), []string{names[3]}))
	writeScanMassFile(t, f.Root, names[4], []byte("replacement-04"))
	now = now.Add(time.Second)
	requireScanHeld(t, f.ScanPaths(context.Background(), []string{names[4]}))
	writeScanMassFile(t, f.Root, names[3], []byte("baseline-03"))
	now = now.Add(time.Second)
	requireScanHeld(t, f.ScanPaths(context.Background(), []string{names[3]}))
	writeScanMassFile(t, f.Root, names[4], []byte("baseline-04"))
	now = now.Add(time.Second)
	if err := f.ScanPaths(context.Background(), []string{names[4]}); err != nil {
		t.Fatalf("reverting all destructive edits did not cancel the hold: %v", err)
	}
	if !f.NextOutboundDeadline().IsZero() {
		t.Fatal("reversion left an outbound hold")
	}
	items, _ := f.Snapshot()
	byName := make(map[string]FileInfo, len(items))
	for _, item := range items {
		byName[item.Name] = item
	}
	if byName[names[3]].Hash == "" || byName[names[3]].Hash != revertedHash ||
		byName[names[4]].Hash == "" || byName[names[4]].Hash != revertedHash2 {
		t.Fatalf("reversion published stale candidate bytes: item3=%+v item4=%+v", byName[names[3]], byName[names[4]])
	}

	// Four replacements are exactly 20% of the accepted 21-file index. A new
	// edit at the hard cap is assessed before publication and crosses the limit.
	windowStart := now.Add(time.Second)
	for i, offset := range []time.Duration{0, 50 * time.Second, 90 * time.Second, 119 * time.Second} {
		now = windowStart.Add(offset)
		name := names[4+i]
		writeScanMassFile(t, f.Root, name, []byte(fmt.Sprintf("cap-replacement-%d", i)))
		requireScanHeld(t, f.ScanPaths(context.Background(), []string{name}))
	}
	capDeadline := windowStart.Add(massScanHardCap)
	if got := f.NextOutboundDeadline(); !got.Equal(capDeadline) {
		t.Fatalf("continuous edits moved hard cap: got %s want %s", got, capDeadline)
	}
	beforeCap := captureScanMassAccepted(t, f)
	now = capDeadline
	writeScanMassFile(t, f.Root, names[8], []byte("late-cap-replacement"))
	requireScanHeld(t, f.RevalidateOutbound(context.Background()))
	status := f.MassChangeStatus()
	if status == nil || status.State != "awaiting_decision" || status.ReplaceCount != 5 {
		t.Fatalf("late hard-cap edit was not assessed against the exact candidate: %+v", status)
	}
	assertScanMassUnpublished(t, f, beforeCap)
	if !f.NextOutboundDeadline().IsZero() {
		t.Fatal("proposal retained a timer deadline")
	}

	t.Run("overlapped scoped scans retain both scopes", func(t *testing.T) {
		overlapHome := t.TempDir()
		overlap := newMassGateTestFolder(t, overlapHome)
		defer overlap.Close()
		seedScanMassFiles(t, overlap, []string{"a/one.txt", "b/two.txt", "c/three.txt", "d/four.txt", "e/five.txt", "f/six.txt", "g/seven.txt", "h/eight.txt", "i/nine.txt", "j/ten.txt"})
		clock := time.Date(2026, 4, 5, 6, 7, 8, 0, time.UTC)
		setScanMassClock(overlap, &clock)
		before := captureScanMassAccepted(t, overlap)
		if err := os.Remove(filepath.Join(overlap.Root, "a/one.txt")); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(overlap.Root, "b/two.txt")); err != nil {
			t.Fatal(err)
		}
		ready, release, result := make(chan struct{}), make(chan struct{}), make(chan error, 1)
		ops := overlap.rootScanIO()
		ops.beforeCommit = func() { close(ready); <-release }
		go func() {
			result <- overlap.scanPathsWithGeneration(context.Background(), []string{"a"}, ops, nil)
		}()
		select {
		case <-ready:
		case <-time.After(5 * time.Second):
			close(release)
			t.Fatal("first scoped scan did not reach its commit fence")
		}
		requireScanHeld(t, overlap.ScanPaths(context.Background(), []string{"b"}))
		close(release)
		requireScanHeld(t, <-result)
		assertScanMassUnpublished(t, overlap, before)
		requireScanHeld(t, overlap.RevalidateOutbound(context.Background()))
		deadline := overlap.NextOutboundDeadline()
		if !deadline.Equal(clock.Add(massScanQuietPeriod)) {
			t.Fatalf("full union revalidation did not retain the quiet deadline: %s", deadline)
		}
		clock = deadline
		if err := overlap.RevalidateOutbound(context.Background()); err != nil {
			t.Fatalf("publish fully revalidated union candidate: %v", err)
		}
		items, _ := overlap.Snapshot()
		deleted := map[string]bool{}
		for _, item := range items {
			deleted[item.Name] = item.Deleted
		}
		if !deleted["a/one.txt"] || !deleted["b/two.txt"] {
			t.Fatalf("full revalidation omitted a held scoped deletion: %+v", deleted)
		}
	})

	t.Run("rename is a deletion plus an addition", func(t *testing.T) {
		renameHome := t.TempDir()
		rename := newMassGateTestFolder(t, renameHome)
		defer rename.Close()
		seedScanMassFiles(t, rename, numberedScanMassFiles(4))
		oldPath := filepath.Join(rename.Root, filepath.FromSlash("docs/item-00.txt"))
		newPath := filepath.Join(rename.Root, filepath.FromSlash("docs/renamed.txt"))
		if err := os.Rename(oldPath, newPath); err != nil {
			t.Fatal(err)
		}
		requireScanHeld(t, rename.Scan())
		status := rename.MassChangeStatus()
		if status == nil || status.DeleteCount != 1 || status.ReplaceCount != 0 {
			t.Fatalf("rename was not classified as one deletion: %+v", status)
		}
		request, err := rename.RequestMassChangeDecision(MassChangeOutbound, "", status.Token, MassChangeApprove)
		if err != nil {
			t.Fatal(err)
		}
		if err := rename.RevalidateOutbound(context.Background()); err != nil {
			t.Fatal(err)
		}
		result, err := rename.MassChangeDecisionResult(request.RequestID)
		if err != nil || result.State != "approved" {
			t.Fatalf("rename approval result = %+v, %v", result, err)
		}
		items, _ := rename.Snapshot()
		byName := make(map[string]FileInfo, len(items))
		for _, item := range items {
			byName[item.Name] = item
		}
		if !byName["docs/item-00.txt"].Deleted || byName["docs/renamed.txt"].Deleted {
			t.Fatalf("approved rename did not publish both sides: %+v", byName)
		}
	})

	t.Run("ignore change remains private during hold", func(t *testing.T) {
		ignoreHome := t.TempDir()
		ignoreFolder := newMassGateTestFolder(t, ignoreHome)
		defer ignoreFolder.Close()
		seedScanMassFiles(t, ignoreFolder, numberedScanMassFiles(10))
		now := time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC)
		setScanMassClock(ignoreFolder, &now)
		before := captureScanMassAccepted(t, ignoreFolder)
		if err := os.WriteFile(filepath.Join(ignoreFolder.Root, ignoreFile), []byte("docs/item-00.txt\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		requireScanHeld(t, ignoreFolder.Scan())
		if !ignoreFolder.NextOutboundDeadline().Equal(now.Add(massScanQuietPeriod)) {
			t.Fatalf("ignore-derived deletion did not enter the quiet window: %s", ignoreFolder.NextOutboundDeadline())
		}
		assertScanMassUnpublished(t, ignoreFolder, before)
		now = now.Add(massScanQuietPeriod)
		if err := ignoreFolder.RevalidateOutbound(context.Background()); err != nil {
			t.Fatalf("revalidated ignore candidate did not publish: %v", err)
		}
		if !ignoreFolder.Ignored("docs/item-00.txt") || !ignoreFolder.NextOutboundDeadline().IsZero() {
			t.Fatal("approved ignore change was not published exactly at release")
		}
	})

}

func TestOutboundRootConfirmationInterlock(t *testing.T) {
	home := t.TempDir()
	f := newMassGateTestFolder(t, home)
	closed := false
	defer func() {
		if !closed {
			_ = f.Close()
		}
	}()
	seedScanMassFiles(t, f, numberedScanMassFiles(5))
	target := filepath.Join(home, "replacement-root")
	if err := os.MkdirAll(target, 0o755); err != nil {
		t.Fatal(err)
	}
	var configuredRootError *RootError
	if err := f.SetConfiguredRoot(target); !errors.As(err, &configuredRootError) || configuredRootError.Code != "root_changed" {
		t.Fatalf("configured root change did not establish its root latch: %v", err)
	}
	before := captureScanMassAccepted(t, f)
	rootErr := f.Blocked()
	if rootErr == nil || rootErr.Code != "root_changed" {
		t.Fatalf("configured root did not latch root_changed: %+v", rootErr)
	}
	rootToken := rootErr.Token
	requireScanHeld(t, f.Confirm(rootToken, "rebind", target))
	status := f.MassChangeStatus()
	if status == nil || status.State != "awaiting_decision" || status.DeleteCount != 5 {
		t.Fatalf("empty target did not create a root-specific proposal: %+v", status)
	}
	assertScanMassUnpublished(t, f, before)
	firstMassToken := status.Token

	request, err := f.RequestMassChangeDecision(MassChangeOutbound, "", status.Token, MassChangeApprove)
	if err != nil {
		t.Fatalf("request mass approval: %v", err)
	}
	requireScanHeld(t, f.RevalidateOutbound(context.Background()))
	if blocked := f.Blocked(); blocked == nil || blocked.Token != rootToken {
		t.Fatalf("mass approval cleared or replaced root latch: %+v", blocked)
	}
	assertScanMassUnpublished(t, f, before)

	writeScanMassFile(t, target, "new.txt", []byte("new target bytes"))
	requireScanHeld(t, f.Confirm(rootToken, "rebind", target))
	status = f.MassChangeStatus()
	if status == nil || status.State != "awaiting_decision" || status.DeleteCount != 5 || status.Token == firstMassToken {
		t.Fatalf("changed target candidate did not require a fresh exact proposal: %+v", status)
	}
	oldResult, err := f.MassChangeDecisionResult(request.RequestID)
	if err != nil || oldResult.State != "stale" {
		t.Fatalf("changed candidate did not stale its prior decision: %+v, %v", oldResult, err)
	}
	if blocked := f.Blocked(); blocked == nil || blocked.Token != rootToken {
		t.Fatalf("changed candidate cleared root latch: %+v", blocked)
	}
	assertScanMassUnpublished(t, f, before)

	newRequest, err := f.RequestMassChangeDecision(MassChangeOutbound, "", status.Token, MassChangeApprove)
	if err != nil {
		t.Fatalf("request fresh mass approval: %v", err)
	}
	requireScanHeld(t, f.RevalidateOutbound(context.Background()))
	if blocked := f.Blocked(); blocked == nil || blocked.Token != rootToken {
		t.Fatalf("fresh mass decision alone cleared root latch: %+v", blocked)
	}
	if err := f.Confirm(rootToken, "rebind", target); err != nil {
		t.Fatalf("exact root confirmation did not consume fresh mass grant: %v", err)
	}
	result, err := f.MassChangeDecisionResult(newRequest.RequestID)
	if err != nil || result.State != "approved" {
		t.Fatalf("root-bound approval result = %+v, %v", result, err)
	}
	if f.Blocked() != nil {
		t.Fatalf("successful exact confirmation left root blocked: %+v", f.Blocked())
	}
	items, _ := f.Snapshot()
	foundNew := false
	for _, item := range items {
		if item.Name == "new.txt" && !item.Deleted {
			foundNew = true
		}
	}
	if !foundNew {
		t.Fatalf("confirmed target content missing from accepted index: %+v", items)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	closed = true
	reopened, err := Open(target, filepath.Join(home, "index.json"), "local", nil)
	if err != nil {
		t.Fatalf("reopen confirmed target: %v", err)
	}
	fastFolder(reopened)
	if err := reopened.EnableMassProtection(); err != nil {
		_ = reopened.Close()
		t.Fatal(err)
	}
	defer reopened.Close()
	items, _ = reopened.Snapshot()
	foundNew = false
	for _, item := range items {
		if item.Name == "new.txt" && !item.Deleted {
			foundNew = true
		}
	}
	if !foundNew {
		t.Fatalf("confirmed target content missing after reopen: %+v", items)
	}
}
