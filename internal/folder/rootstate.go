package folder

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"time"

	"golang.org/x/sys/unix"
)

type rootBinding struct {
	Path   string `json:"path"`
	Device uint64 `json:"device"`
	Inode  uint64 `json:"inode"`
}

// RootError is a persistent latch. Only explicit confirmation may clear it.
type RootError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Token   string `json:"token"`
}

func (e *RootError) Error() string { return e.Code + ": " + e.Message }

func (f *Folder) Blocked() *RootError {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.blocked == nil {
		return nil
	}
	c := *f.blocked
	return &c
}

// rootTrusted reports whether startup verified an available root binding.
func (f *Folder) rootTrusted() bool {
	return f != nil && f.root != nil && f.Blocked() == nil
}

func bindingOf(r *rootFS, path string) (rootBinding, error) {
	var st unix.Stat_t
	if err := unix.Fstat(int(r.root.Fd()), &st); err != nil {
		return rootBinding{}, err
	}
	return rootBinding{path, uint64(st.Dev), uint64(st.Ino)}, nil
}

// blockRoot requires scanMu. A failed save keeps the in-memory latch closed.
func (f *Folder) blockRoot(code, message string) error {
	return f.blockRootWithSaveLock(code, message, false)
}

func (f *Folder) blockRootWithSaveLock(code, message string, saveHeld bool) error {
	if e := f.Blocked(); e != nil {
		return e
	}
	var token [24]byte
	if _, err := rand.Read(token[:]); err != nil {
		return err
	}
	e := &RootError{code, message, hex.EncodeToString(token[:])}
	f.mu.Lock()
	f.blocked = e
	f.mu.Unlock()
	f.Kick()
	save := f.save
	if saveHeld {
		save = f.saveLocked
	}
	if err := save(); err != nil {
		return err
	}
	return e
}

// guardRoot requires scanMu; callers recheck after download/before publication.
// Comparing both the configured pathname and the held fd detects replacement.
func (f *Folder) guardRoot() error { return f.guardRootWithSaveLock(false) }

func (f *Folder) guardRootWithSaveLock(saveHeld bool) error {
	if e := f.Blocked(); e != nil {
		return e
	}
	if f.root == nil {
		return errors.New("scan: root unavailable")
	}
	f.mu.Lock()
	binding := f.binding
	f.mu.Unlock()
	path, err := filepath.Abs(f.Root)
	if err != nil {
		return f.blockRootWithSaveLock("root_unavailable", err.Error(), saveHeld)
	}
	if path != binding.Path {
		return f.blockRootWithSaveLock("root_changed", "configured path changed", saveHeld)
	}
	current, err := openRootFS(path)
	if err != nil {
		return f.blockRootWithSaveLock("root_unavailable", err.Error(), saveHeld)
	}
	defer current.Close()
	now, err := bindingOf(current, path)
	if err != nil {
		return f.blockRootWithSaveLock("root_unavailable", err.Error(), saveHeld)
	}
	held, err := bindingOf(f.root, path)
	if err != nil {
		return f.blockRootWithSaveLock("root_unavailable", err.Error(), saveHeld)
	}
	if now != binding || held != binding {
		return f.blockRootWithSaveLock("root_changed", "root identity changed", saveHeld)
	}
	return nil
}

func (f *Folder) initRoot(data []byte) error {
	var p persisted
	if len(data) != 0 {
		if err := json.Unmarshal(data, &p); err != nil {
			return err
		}
	}
	legacy := len(data) != 0 && p.Schema == 0
	// Link atomically archives the validated legacy bytes without replacing an archive.
	if legacy {
		archive := f.statePath + ".legacy"
		if err := os.Link(f.statePath, archive); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
		dir, err := os.Open(filepath.Dir(f.statePath))
		if err != nil {
			return err
		}
		err = syncDir(dir)
		dir.Close()
		if err != nil {
			return err
		}
	}
	if len(f.files) == 0 && f.binding.Path == "" && f.blocked == nil {
		if err := os.MkdirAll(f.Root, 0o755); err != nil {
			return err
		}
	}
	r, err := openRootFS(f.Root)
	if err != nil {
		returnLatch := f.blockRoot("root_unavailable", err.Error())
		var latch *RootError
		if errors.As(returnLatch, &latch) {
			return nil
		}
		return returnLatch
	}
	f.root = r
	ok := false
	defer func() {
		if !ok {
			r.Close()
		}
	}()
	if f.binding.Path == "" {
		if len(f.files) != 0 {
			err = f.blockRoot("root_changed", "legacy index requires explicit rebind or reset")
		} else {
			f.binding, err = bindingOf(r, f.Root)
			if err == nil {
				err = f.save()
			}
		}
	} else {
		err = f.guardRoot()
	}
	var latch *RootError
	if err != nil && !errors.As(err, &latch) {
		return err
	}
	ok = true
	return nil
}

// Close requires callers to drain watcher and peer operations first.
func (f *Folder) Close() error {
	f.DrainApply()
	f.scanMu.Lock()
	f.mu.Lock()
	root := f.root
	f.root = nil
	f.mu.Unlock()
	f.scanMu.Unlock()
	var err error
	if root != nil {
		err = root.Close()
	}
	if f.store != nil {
		err = errors.Join(err, f.store.close())
	}
	return err
}

// ConfirmedGeneration tags downloads; callers compare it again under scanMu.
func (f *Folder) ConfirmedGeneration() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.confirmedGeneration
}

// ErrStaleToken means the displayed root error is no longer current.
var ErrStaleToken = errors.New("stale folder confirmation token")

// ErrPendingRootRecovery refuses a root switch that would abandon a pending
// apply intent. The intent is bound to the root that recorded it; only that
// exact root, once available again, may be replayed or replaced.
var ErrPendingRootRecovery = errors.New("pending root recovery requires the original root")

// SetConfiguredRoot serializes path changes with all tree commits.
func (f *Folder) SetConfiguredRoot(configuredPath string) error {
	f.DrainApply()
	p, err := filepath.Abs(configuredPath)
	if err != nil {
		return err
	}
	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	if p == f.Root {
		return nil
	}
	if _, err := os.Lstat(f.intentPath()); err == nil {
		return fmt.Errorf("%w: recover the pending intent on %q before changing the configured root", ErrPendingRootRecovery, f.Root)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	// Every active proposal is bound to the root being left. Retire it durably
	// before the new path is applied: interrupted inbound work becomes a dormant
	// fence, so a remaining destructive candidate cannot apply below threshold
	// after the switch. A refused or crashed switch keeps that protection.
	f.saveMu.Lock()
	retireErr := f.retireMassEvidenceForRootSwitchLocked(false)
	f.saveMu.Unlock()
	if retireErr != nil {
		return retireErr
	}
	f.mu.Lock()
	f.massPermit = nil
	f.mu.Unlock()
	f.Root = p
	f.scanWindow = nil
	f.setOutboundDeadline(time.Time{})
	f.mu.Lock()
	f.blocked = nil
	f.mu.Unlock()
	return f.blockRoot("root_changed", "configured path changed")
}

// filesFromSnapshot renders one durable snapshot as the in-memory index.
func filesFromSnapshot(s storeSnapshot) map[string]*FileInfo {
	p := storePersisted(s)
	files := make(map[string]*FileInfo, len(p.Files))
	for _, fi := range p.Files {
		files[fi.Name] = fi
	}
	return files
}

// preLatchSnapshot proves that the current latch is exactly one durable
// Control append past a fully validated state, and returns that state. A
// pending intent is bound to its pre-latch generation, so confirmation must
// replay it there; the latch frame is never rewritten or dropped and the
// durable generation never moves backwards. Compacted evidence or any extra
// frame makes the predecessor unprovable and therefore fails closed.
func (f *Folder) preLatchSnapshot(rootErr *RootError) (storeSnapshot, error) {
	s := f.store
	if s == nil {
		return storeSnapshot{}, fmt.Errorf("%w: no durable store frame records the latch", ErrPendingRootRecovery)
	}
	post := s.state
	if post.Generation == 0 || post.Control.Blocked == nil || rootErr.Token != post.Control.Blocked.Token {
		return storeSnapshot{}, fmt.Errorf("%w: the latch is not the latest durable control state", ErrPendingRootRecovery)
	}
	data, err := os.ReadFile(filepath.Join(filepath.Dir(f.statePath), "index.snapshot"))
	if err != nil {
		return storeSnapshot{}, err
	}
	snapshot, err := decodeSnapshot(bytes.NewReader(data))
	if err != nil {
		return storeSnapshot{}, err
	}
	log, err := os.Open(s.log.Name())
	if err != nil {
		return storeSnapshot{}, err
	}
	defer log.Close()
	pre, frame, err := replayStoreBeforeFrame(log, snapshot, post.Generation-1)
	if err != nil {
		return storeSnapshot{}, fmt.Errorf("%w: pre-latch state is unprovable: %v", ErrPendingRootRecovery, err)
	}
	control := frame.Control
	if frame.Kind != "Control" || len(frame.Operations) != 0 || control == nil ||
		frame.Generation != post.Generation || frame.PreviousGeneration != post.Generation-1 ||
		frame.Clock != pre.Clock || !reflect.DeepEqual(control.Blocked, post.Control.Blocked) {
		return storeSnapshot{}, fmt.Errorf("%w: the latch frame is not a pure control append", ErrPendingRootRecovery)
	}
	want := *control
	want.Blocked = nil
	if pre.Generation != post.Generation-1 || !reflect.DeepEqual(want, pre.Control) ||
		pre.StoreID != post.StoreID || !reflect.DeepEqual(pre.Files, post.Files) {
		return storeSnapshot{}, fmt.Errorf("%w: the latch frame changed more than the root latch", ErrPendingRootRecovery)
	}
	return pre, nil
}

// recoverConfirmationIntentLocked requires scanMu → saveMu. A pending intent
// may be replayed only against its exact persisted root and pre-latch
// generation. The live folder keeps its durable generation; only the recovery
// view runs at the older generation, on the original root descriptor.
func (f *Folder) recoverConfirmationIntentLocked(root *rootFS, rootPath string, binding rootBinding, token string) error {
	f.mu.Lock()
	blocked := f.blocked
	f.mu.Unlock()
	if blocked == nil || blocked.Token != token {
		return ErrStaleToken
	}
	// The common no-intent confirmation must not copy the whole index.
	if _, err := os.Lstat(f.intentPath()); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	f.mu.Lock()
	oldBinding, confirmed := f.binding, f.confirmedGeneration
	generation, durable, clock := f.generation, f.durableGeneration, f.clock
	liveFiles := f.files
	statePath, me, logger := f.statePath, f.me, f.log
	store, hooks, policy := f.store, f.persistHooks, f.historyPolicy
	ignore := append([]string(nil), f.ignore...)
	f.mu.Unlock()
	if rootPath != oldBinding.Path || binding != oldBinding {
		return fmt.Errorf("%w: restore the original root %q with its exact identity before reset or rebind", ErrPendingRootRecovery, oldBinding.Path)
	}
	pre, err := f.preLatchSnapshot(blocked)
	if err != nil {
		return err
	}
	if pre.Generation+1 != generation || pre.Control.Binding != oldBinding ||
		pre.Control.ConfirmedGeneration != confirmed {
		return fmt.Errorf("%w: the pre-latch state does not match the live binding", ErrPendingRootRecovery)
	}
	preFiles := filesFromSnapshot(pre)
	if !reflect.DeepEqual(preFiles, liveFiles) {
		return fmt.Errorf("%w: the live index is not the pre-latch state", ErrPendingRootRecovery)
	}

	recovery := &Folder{
		Root: rootPath, root: root, binding: oldBinding, statePath: statePath, me: me, log: logger,
		files: preFiles, clock: pre.Clock, generation: pre.Generation, durableGeneration: pre.Generation,
		confirmedGeneration: pre.Control.ConfirmedGeneration, persistHooks: hooks, historyPolicy: policy,
		ignore: ignore, changed: make(chan struct{}),
	}
	// Recovery may write history handoffs. Validate the reserved namespace on
	// the descriptor it will touch before replaying anything into it.
	if err := recovery.validateHistoryRoot(); err != nil {
		return fmt.Errorf("%w: %v", ErrPendingRootRecovery, err)
	}
	// The latch frame already owns the next durable generation. Recovery only
	// reads the store; any attempted append must fail rather than rewrite it.
	recovery.store = &indexStore{log: store.log, state: pre,
		write: func([]byte) (int, error) {
			return 0, errors.New("pending recovery must not extend the store")
		},
		flush: store.flush}
	recovery.scanMu.Lock()
	err = recovery.recoverApplyIntent()
	recovery.scanMu.Unlock()
	if err != nil {
		// A private recovery view may latch transiently, but that latch was never
		// durable here. Keep the persisted token so a retry can still prove it.
		return fmt.Errorf("pending recovery before root confirmation failed: %w", err)
	}
	if recovery.generation != pre.Generation {
		return fmt.Errorf("%w: pending recovery changed the durable generation", ErrPendingRootRecovery)
	}
	if _, err := os.Lstat(f.intentPath()); err == nil {
		return fmt.Errorf("%w: pending recovery intent remains", ErrPendingRootRecovery)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}

	current, err := openRootFS(rootPath)
	if err != nil {
		return fmt.Errorf("root changed during pending recovery: %w", err)
	}
	currentBinding, identityErr := bindingOf(current, rootPath)
	closeErr := current.Close()
	if identityErr != nil || closeErr != nil || currentBinding != binding {
		return errors.Join(fmt.Errorf("%w: root identity changed during pending recovery", ErrPendingRootRecovery), identityErr, closeErr)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.blocked == nil || f.blocked.Token != token || f.binding != oldBinding || f.Root != rootPath ||
		f.confirmedGeneration != confirmed || f.generation != generation || f.durableGeneration != durable {
		return ErrStaleToken
	}
	f.files, f.clock = recovery.files, recovery.clock
	if recovery.clock != clock {
		f.notify()
	}
	return nil
}

// Confirm requires callers to cancel and drain old runners and watchers first.
// Work on a private candidate so readers continue seeing the latch until durable success.
func (f *Folder) Confirm(token, action, configuredPath string) error {
	f.DrainApply()
	f.scanMu.Lock()
	locked := true
	defer func() {
		if locked {
			f.scanMu.Unlock()
		}
	}()
	blocked := f.Blocked()
	if blocked == nil || token != blocked.Token {
		return ErrStaleToken
	}
	if action != "reset" && action != "rebind" {
		return errors.New("action must be reset or rebind")
	}
	p, err := filepath.Abs(configuredPath)
	if err != nil {
		return err
	}
	r, err := openRootFS(p)
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		if !ok {
			r.Close()
		}
	}()
	binding, err := bindingOf(r, p)
	if err != nil {
		return err
	}
	f.saveMu.Lock()
	if err = f.recoverConfirmationIntentLocked(r, p, binding, token); err != nil {
		f.saveMu.Unlock()
		return err
	}
	f.mu.Lock()
	baseline := &scanBaseline{root: f.root, generation: f.generation, durable: f.durableGeneration, confirmed: f.confirmedGeneration, clock: f.clock, binding: f.binding, files: make(map[string]*FileInfo), ignore: append([]string(nil), f.ignore...)}
	if f.store != nil {
		baseline.storeID = f.store.state.StoreID
	}
	c := &Folder{Root: p, root: r, binding: binding, statePath: f.statePath, me: f.me, log: f.log,
		confirmedGeneration: f.confirmedGeneration + 1, files: map[string]*FileInfo{}, clock: f.clock,
		generation: f.generation, durableGeneration: f.durableGeneration, persistHooks: f.persistHooks,
		changed: make(chan struct{})}
	for k, v := range f.files {
		copy := *v
		copy.Version = v.Version.Copy()
		if action != "reset" {
			c.files[k] = &copy
		}
		baseline.files[k] = &copy
	}
	f.mu.Unlock()
	f.saveMu.Unlock()
	f.scanMu.Unlock()
	locked = false
	if err = c.validateHistoryCandidate(binding); err != nil {
		return err
	}
	var candidate map[string]*FileInfo
	var patterns []string
	var cache map[string]scanHashCache
	var observed map[string]scanStat
	var massPermit *MassChangePermit
	var massAssessment MassChangeAssessment
	var admissionNow time.Time
	if action == "rebind" {
		indexed := make(map[string]bool, len(c.files))
		for name, fi := range c.files {
			if !fi.Deleted {
				indexed[name] = true
			}
		}
		scanPath := p
		candidate, patterns, cache, observed, err = c.buildScan(context.Background(), c.rootScanIO(), r, indexed, true, &scanPath)
		if err != nil {
			return err
		}
		admissionNow = f.persistHooks.clockNow()
	}
	f.scanMu.Lock()
	locked = true
	blocked = f.Blocked()
	if blocked == nil || blocked.Token != token || !f.baselineMatches(baseline) {
		return ErrStaleToken
	}
	if action == "rebind" {
		if err = validateScan(r, observed, baseline.files, candidate, patterns); err != nil {
			return err
		}
	}
	saveLocked := false
	if f.store != nil {
		f.saveMu.Lock()
		saveLocked = true
	}
	defer func() {
		if saveLocked {
			f.saveMu.Unlock()
		}
	}()
	// Reject a changed candidate before resetStore or save commits the new
	// binding. A failure after that point would leave the live root behind.
	if err = c.validateHistoryCandidate(binding); err != nil {
		return err
	}
	if _, err = os.Lstat(f.intentPath()); err == nil {
		return errors.New("pending apply intent appeared before root confirmation; retry after recovery")
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	// The pending switch cannot consume gate evidence bound to the previous root
	// or, for a reset, to the store identity it replaces. Retire it durably first;
	// an interrupted inbound owner survives as a dormant fence for its full peer
	// ID. A rebind keeps its own outbound root proposal for this confirmation.
	if err = f.retireMassEvidenceForRootSwitchLocked(action == "rebind"); err != nil {
		return err
	}
	if action == "reset" {
		// Resetting discards the published baseline, so no outbound window and no
		// in-process permit may survive the switch.
		f.mu.Lock()
		f.massPermit = nil
		f.outboundDeadline = time.Time{}
		f.mu.Unlock()
	}
	if action == "reset" && f.store != nil {
		c.files = map[string]*FileInfo{}
		err = f.resetStore(c, token)
	} else if action == "reset" {
		if err = os.Link(f.statePath, f.statePath+".reset-"+token); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
		dir, e := os.Open(filepath.Dir(f.statePath))
		if e != nil {
			return e
		}
		err = syncDir(dir)
		dir.Close()
		if err != nil {
			return err
		}
		c.files = map[string]*FileInfo{}
		err = c.save()
	} else {
		c.store = f.store
		if c.store != nil {
			c.wireStore()
		}
		massPermit, massAssessment, err = c.commitScanForRebind(candidate, patterns, cache, f,
			&MassChangeRootBinding{Path: binding.Path, Device: binding.Device, Inode: binding.Inode}, token, admissionNow)
		if err == nil {
			err = c.save()
		}
	}
	if err != nil {
		if f.store != nil {
			f.wireStore()
		}
		if f.store == nil {
			_ = f.save()
		}
		return err
	}
	if c.store != nil {
		f.store = c.store
		f.retiredAvailable.Store(len(c.store.state.Control.Retired) > 0)
		f.wireStore()
	}
	old := f.root
	f.mu.Lock()
	f.root, f.Root, f.binding, f.blocked = r, p, binding, nil
	f.files, f.clock, f.confirmedGeneration = c.files, c.clock, c.confirmedGeneration
	f.ignore, f.hashCache, f.lastScan = c.ignore, c.hashCache, c.lastScan
	f.scanWindow = nil
	f.outboundDeadline = time.Time{}
	f.generation, f.durableGeneration = c.generation, c.durableGeneration
	f.notify()
	f.mu.Unlock()
	ok = true
	if saveLocked {
		f.saveMu.Unlock()
		saveLocked = false
	}
	// Release the live lock before waiting for staged readers of the old root.
	f.scanMu.Unlock()
	locked = false
	if old != nil {
		_ = old.Close()
	}
	if massPermit != nil {
		if err := f.CompleteMassChange(massPermit, massAssessment); err != nil {
			return err
		}
	}
	f.notifyMassScheduler()
	return nil
}

// revalidateRootOutbound performs a fresh full assessment for an outbound root
// proposal. It deliberately leaves the root latch and candidate unpublished.
func (f *Folder) revalidateRootOutbound(ctx context.Context) error {
	f.scanMu.Lock()
	if err := ctx.Err(); err != nil {
		f.scanMu.Unlock()
		return err
	}
	blocked := f.Blocked()
	if blocked == nil {
		f.scanMu.Unlock()
		return massChangeError(MassChangeCodeRootBlocked)
	}
	p, err := filepath.Abs(f.Root)
	if err != nil {
		f.scanMu.Unlock()
		return err
	}
	f.saveMu.Lock()
	f.mu.Lock()
	baseline := &scanBaseline{
		root: f.root, generation: f.generation, durable: f.durableGeneration,
		confirmed: f.confirmedGeneration, clock: f.clock, binding: f.binding,
		files: make(map[string]*FileInfo, len(f.files)), ignore: append([]string(nil), f.ignore...),
		cache: make(map[string]scanHashCache, len(f.hashCache)),
	}
	if f.store != nil {
		baseline.storeID = f.store.state.StoreID
	}
	for name, fi := range f.files {
		copy := *fi
		copy.Version = fi.Version.Copy()
		baseline.files[name] = &copy
	}
	f.mu.Unlock()
	f.saveMu.Unlock()
	f.scanMu.Unlock()

	r, err := openRootFS(p)
	if err != nil {
		return err
	}
	defer r.Close()
	targetBinding, err := bindingOf(r, p)
	if err != nil {
		return err
	}
	c := &Folder{Root: p, root: r, binding: targetBinding, statePath: f.statePath, me: f.me,
		files: baseline.files, clock: baseline.clock, ignore: baseline.ignore, changed: make(chan struct{})}
	if err = c.validateHistoryCandidate(targetBinding); err != nil {
		return err
	}
	indexed := make(map[string]bool, len(baseline.files))
	for name, fi := range baseline.files {
		if !fi.Deleted {
			indexed[name] = true
		}
	}
	scanPath := p
	candidate, patterns, cache, observed, err := c.buildScan(ctx, c.rootScanIO(), r, indexed, true, &scanPath)
	if err != nil {
		return err
	}
	if err = c.validateHistoryCandidate(targetBinding); err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	admissionNow := f.persistHooks.clockNow()

	f.scanMu.Lock()
	defer f.scanMu.Unlock()
	currentBlocked := f.Blocked()
	if currentBlocked == nil || currentBlocked.Token != blocked.Token || f.Root != p || !f.baselineMatches(baseline) {
		return massChangeError(MassChangeCodeStale)
	}
	currentRoot, err := openRootFS(p)
	if err != nil {
		return err
	}
	currentBinding, bindingErr := bindingOf(currentRoot, p)
	closeErr := currentRoot.Close()
	if bindingErr != nil || closeErr != nil || currentBinding != targetBinding {
		return ErrScanPending
	}
	if err = validateScan(r, observed, baseline.files, candidate, patterns); err != nil {
		return err
	}
	f.saveMu.Lock()
	defer f.saveMu.Unlock()
	plan, err := makeScanPlan(baseline.files, baseline.clock, baseline.ignore, candidate, patterns, cache, true, f.me)
	if err != nil {
		return err
	}
	assessment := MassChangeAssessment{
		Direction: MassChangeOutbound, Source: MassChangeSourceRoot,
		BaselineGeneration: baseline.durable, Baseline: plan.baseline,
		Candidate: plan.candidate, Selected: plan.selected,
		CandidateContextDigest: plan.contextDigest,
		RootBinding:            &MassChangeRootBinding{Path: targetBinding.Path, Device: targetBinding.Device, Inode: targetBinding.Inode},
	}
	prepared, err := prepareMassAssessment(assessment)
	if err != nil {
		return err
	}
	admission, err := f.assessMassChangeLocked(prepared)
	if isMassChangeCode(err, MassChangeCodeDeclined) {
		f.scanWindow = nil
		f.setOutboundDeadline(time.Time{})
		return ErrScanHeld
	}
	if err != nil {
		return err
	}
	if admission.State == MassChangeDecisionRequired || admission.State == MassChangeAwaitingRootConfirmation ||
		admission.State == MassChangeInProgress || admission.State == MassChangeRevalidating {
		f.scanWindow = nil
		f.setOutboundDeadline(time.Time{})
		return ErrScanHeld
	}
	if admission.State == MassChangeAllowed {
		if admission.Counts.DeleteCount+admission.Counts.ReplaceCount > 0 {
			window := f.stageOutboundWindowAt(prepared, admissionNow)
			if admissionNow.Before(window.scanDeadlineFor()) {
				return ErrScanHeld
			}
			f.setOutboundDeadline(time.Time{})
		} else {
			f.scanWindow = nil
			f.setOutboundDeadline(time.Time{})
		}
	}
	// The root latch still requires an explicit retry of Confirm.
	return ErrScanHeld
}

// A durable reset marker is the switch point. Restart completes replacement
// before reading any store; archives retain the complete previous causal epoch.
func (f *Folder) resetStore(c *Folder, token string) (err error) {
	dir := filepath.Dir(f.statePath)
	if err = os.Link(f.statePath, f.statePath+".reset-"+token); err != nil && !os.IsExist(err) && !os.IsNotExist(err) {
		return err
	}
	for _, name := range []string{"index.snapshot", "index.log"} {
		data, e := os.ReadFile(filepath.Join(dir, name))
		if e != nil {
			return e
		}
		if e = migrationReplace(filepath.Join(dir, name+".reset-"+token), data,
			func(file *os.File) error { return f.persistHooks.durableFile(file, "reset-archive") },
			func(file *os.File) error { return f.persistHooks.fsyncOnly(file, "reset-archive") }, &f.persistHooks); e != nil {
			return e
		}
	}
	next := storeSnapshot{Schema: storeSchema, Clock: c.clock,
		Control: storeControl{Binding: c.binding, ConfirmedGeneration: c.confirmedGeneration}}
	if _, err = rand.Read(next.StoreID[:]); err != nil {
		return err
	}
	data, err := encodeSnapshot(next)
	if err != nil {
		return err
	}
	// Any uncertain marker/replacement must fence the old writer.
	defer func() {
		if err != nil {
			f.store.failed = fmt.Errorf("reset requires recovery: %w", err)
		}
	}()
	err = migrationReplace(filepath.Join(dir, "index.reset"), data,
		func(file *os.File) error { return f.persistHooks.durableFile(file, "reset-marker") },
		func(file *os.File) error { return f.persistHooks.fsyncOnly(file, "reset-marker") }, &f.persistHooks)
	if err != nil {
		return err
	}
	if err = f.completeReset(); err != nil {
		return err
	}
	c.store, err = openIndexStore(filepath.Join(dir, "index.log"), next)
	if err != nil {
		return err
	}
	c.generation, c.durableGeneration = 0, 0
	c.wireStore()
	return f.store.close()
}

func (f *Folder) completeReset() error {
	dir := filepath.Dir(f.statePath)
	marker := filepath.Join(dir, "index.reset")
	data, err := os.ReadFile(marker)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	next, err := decodeSnapshot(bytes.NewReader(data))
	if err != nil {
		return err
	}
	flush := func(file *os.File) error { return f.persistHooks.durableFile(file, "reset") }
	syncDirectory := func(file *os.File) error { return f.persistHooks.fsyncOnly(file, "reset") }
	if err = migrationReplace(filepath.Join(dir, "index.snapshot"), data, flush, syncDirectory, &f.persistHooks); err != nil {
		return err
	}
	if err = migrationReplace(filepath.Join(dir, "index.log"), encodeLogHeader(storeLogHeader{StoreID: next.StoreID, BaseGeneration: next.Generation}), flush, syncDirectory, &f.persistHooks); err != nil {
		return err
	}
	if err = os.Remove(marker); err != nil {
		return err
	}
	return migrationSyncDir(dir, syncDirectory)
}
