package folder

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"strings"
	"time"

	"golang.org/x/sys/unix"
	"golang.org/x/text/unicode/norm"
)

type scanIO struct {
	openDir      func(*rootFS, string) (*os.File, error)
	readDir      func(*os.File) ([]os.DirEntry, error)
	info         func(*os.File, os.DirEntry) (os.FileInfo, scanStat, error)
	openRead     func(*rootFS, string) (*os.File, error)
	beforeCommit func()
}

var ErrScanPending = errors.New("scan pending: files are not stable")

func (f *Folder) rootScanIO() scanIO {
	return scanIO{func(r *rootFS, p string) (*os.File, error) { return r.openDir(p, false) },
		func(d *os.File) ([]os.DirEntry, error) { return d.ReadDir(-1) },
		infoAt,
		func(r *rootFS, p string) (*os.File, error) { return r.openRead(p) }, nil}
}

func infoAt(dir *os.File, entry os.DirEntry) (os.FileInfo, scanStat, error) {
	var st unix.Stat_t
	if err := unix.Fstatat(int(dir.Fd()), entry.Name(), &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return nil, scanStat{}, err
	}
	if st.Mode&unix.S_IFMT == unix.S_IFLNK {
		return nil, scanStat{}, nil
	}
	meta := scanStatFromSys(&st, st.Size, uint32(st.Mode))
	return scanFileInfo{name: entry.Name(), size: st.Size, mode: fileMode(uint32(st.Mode)), mtime: time.Unix(0, meta.mtime), sys: &st}, meta, nil
}

type scanFileInfo struct {
	name  string
	size  int64
	mode  os.FileMode
	mtime time.Time
	sys   *unix.Stat_t
}

func (i scanFileInfo) Name() string       { return i.name }
func (i scanFileInfo) Size() int64        { return i.size }
func (i scanFileInfo) Mode() os.FileMode  { return i.mode }
func (i scanFileInfo) ModTime() time.Time { return i.mtime }
func (i scanFileInfo) IsDir() bool        { return i.mode.IsDir() }
func (i scanFileInfo) Sys() any           { return i.sys }

func fileMode(mode uint32) os.FileMode {
	m := os.FileMode(mode & 0o777)
	switch mode & unix.S_IFMT {
	case unix.S_IFDIR:
		m |= os.ModeDir
	case unix.S_IFIFO:
		m |= os.ModeNamedPipe
	case unix.S_IFCHR:
		m |= os.ModeDevice | os.ModeCharDevice
	case unix.S_IFBLK:
		m |= os.ModeDevice
	case unix.S_IFSOCK:
		m |= os.ModeSocket
	}
	if mode&unix.S_ISUID != 0 {
		m |= os.ModeSetuid
	}
	if mode&unix.S_ISGID != 0 {
		m |= os.ModeSetgid
	}
	if mode&unix.S_ISVTX != 0 {
		m |= os.ModeSticky
	}
	return m
}

func readIgnore(ioops scanIO, r *rootFS) ([]string, error) {
	var patterns []string
	file, err := ioops.openRead(r, ignoreFile)
	if errors.Is(err, os.ErrNotExist) {
		return patterns, nil
	}
	if err != nil {
		return nil, err
	}
	sc := bufio.NewScanner(file)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line != "" && !strings.HasPrefix(line, "#") {
			patterns = append(patterns, strings.TrimSuffix(line, "/"))
		}
	}
	err = sc.Err()
	closeErr := file.Close()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		return nil, closeErr
	}
	return patterns, nil
}

func stableHash(file *os.File) (string, os.FileInfo, scanStat, error) {
	before, err := file.Stat()
	if err != nil {
		return "", nil, scanStat{}, err
	}
	if !before.Mode().IsRegular() {
		return "", nil, scanStat{}, errors.New("scan: file is no longer regular")
	}
	h := sha256.New()
	if _, err = io.Copy(h, file); err != nil {
		return "", nil, scanStat{}, err
	}
	after, err := file.Stat()
	if err != nil {
		return "", nil, scanStat{}, err
	}
	meta := scanStatFromInfo(after)
	if scanStatFromInfo(before) != meta {
		return "", nil, scanStat{}, errors.New("scan: file changed while hashing")
	}
	return hex.EncodeToString(h.Sum(nil)), after, meta, nil
}

// ScanError is transient and clears after a successful full scan.
type ScanError struct {
	Message string    `json:"message"`
	Path    string    `json:"path"`
	Time    time.Time `json:"time"`
}

func (f *Folder) LastScanError() *ScanError {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.scanError == nil {
		return nil
	}
	copy := *f.scanError
	return &copy
}

// removeOrphanTmp удаляет временные файлы, оставшиеся после краха: только
// регулярные файлы с префиксом tmpPrefix в дереве корня (staged-кандидаты,
// загрузки, capture-копии). Вызывается после восстановления интентов — сами
// интенты расставляют capture-файлы по местам раньше. Ошибки удаления
// логируются и не ломают открытие: это мусор, который скан игнорирует.
func (f *Folder) removeOrphanTmp() {
	if f.validateHistoryRoot() != nil {
		return
	}
	var walk func(dir string)
	walk = func(dir string) {
		d, err := f.root.openDir(dir, false)
		if err != nil {
			return
		}
		entries, err := d.ReadDir(-1)
		d.Close()
		if err != nil {
			if f.log != nil {
				f.log.Printf("очистка временных файлов в %s: %v", dir, err)
			}
			return
		}
		for _, entry := range entries {
			name := entry.Name()
			if dir != "." {
				name = dir + "/" + name
			} else if historyRootPath(name) {
				continue
			}
			if entry.IsDir() {
				walk(name)
				continue
			}
			if entry.Type().IsRegular() && strings.HasPrefix(entry.Name(), tmpPrefix) {
				if err = f.root.unlink(name, false); err != nil && f.log != nil {
					f.log.Printf("удаление временного файла %s: %v", name, err)
				}
			}
		}
	}
	walk(".")
}

func (f *Folder) Scan() error { return f.scanWith(f.rootScanIO()) }

// scanWith builds a complete candidate before touching published files or clocks.
func (f *Folder) scanWith(ioops scanIO) error {
	defer f.notifyMassScheduler()
	return f.scanStaged(context.Background(), 0, false, ioops)
}

// preflightStability observes metadata outside scanMu and waits at most once.
// A separate root descriptor pins the traversal while other scans can proceed.
func (f *Folder) preflightStability(ctx context.Context, ioops scanIO) error {
	return f.preflightScopes(ctx, ioops, nil)
}

func (f *Folder) preflightScopes(ctx context.Context, ioops scanIO, scopes []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f.scanMu.Lock()
	if f.root == nil {
		f.scanMu.Unlock()
		return errors.New("scan: root unavailable")
	}
	if err := f.guardRoot(); err != nil {
		f.scanMu.Unlock()
		return err
	}
	bindingRoot := f.root
	generation := f.ConfirmedGeneration()
	r, err := f.root.openDir(".", false)
	if err != nil {
		err = f.blockRoot("root_unavailable", err.Error())
		f.scanMu.Unlock()
		return err
	}
	f.scanMu.Unlock()
	latch := func(err error) error {
		var rootErr *rootProbeError
		if !errors.As(err, &rootErr) {
			return err
		}
		f.scanMu.Lock()
		defer f.scanMu.Unlock()
		if f.root != bindingRoot || f.ConfirmedGeneration() != generation {
			return ErrScanPending
		}
		return f.blockRoot("root_unavailable", err.Error())
	}
	root := &rootFS{root: r}
	defer root.Close()
	patterns, err := readIgnore(ioops, root)
	if err != nil {
		return err
	}
	probes, err := collectScopedProbes(ioops, root, patterns, scopes)
	if err != nil {
		return latch(err)
	}
	tracker := f.integrationStability()
	if scopes == nil {
		tracker.forgetAbsent(probes)
	}
	pending := false
	for name, meta := range probes {
		if !tracker.probe(name, meta) {
			pending = true
		}
	}
	if !pending {
		return nil
	}
	tracker.mu.Lock()
	delay := tracker.interval
	tracker.mu.Unlock()
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
	}
	probes, err = collectScopedProbes(ioops, root, patterns, scopes)
	if err != nil {
		return latch(err)
	}
	pending = false
	for name, meta := range probes {
		if !tracker.probe(name, meta) {
			pending = true
		}
	}
	if pending {
		return ErrScanPending
	}
	return nil
}

func (f *Folder) integrationStability() *stabilityTracker {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.stability == nil {
		f.stability = newStabilityTracker()
	}
	return f.stability
}

type rootProbeError struct{ error }

func collectScanProbes(ioops scanIO, r *rootFS, patterns []string) (map[string]scanStat, error) {
	return collectScopedProbes(ioops, r, patterns, nil)
}

func collectScopedProbes(ioops scanIO, r *rootFS, patterns []string, scopes []string) (map[string]scanStat, error) {
	probes := make(map[string]scanStat)
	canonical := make(map[string]string)
	var walk func(string) error
	walk = func(dir string) error {
		d, err := ioops.openDir(r, dir)
		if err != nil {
			if dir == "." {
				return &rootProbeError{err}
			}
			return err
		}
		defer d.Close()
		entries, err := ioops.readDir(d)
		if err != nil {
			if dir == "." {
				return &rootProbeError{err}
			}
			return err
		}
		for _, entry := range entries {
			disk := entry.Name()
			if dir != "." {
				disk = dir + "/" + disk
			}
			name := norm.NFC.String(disk)
			if !validName(name) {
				return errors.New("scan: invalid canonical name: " + disk)
			}
			if prior, ok := canonical[name]; ok && prior != disk {
				return errors.New("scan: canonical name collision: " + prior + " and " + disk)
			}
			canonical[name] = disk
			info, meta, err := ioops.info(d, entry)
			if err != nil {
				return err
			}
			if info == nil || ignoredWith(patterns, name) {
				continue
			}
			if info.IsDir() {
				if !scopeRelevant(scopes, name) {
					continue
				}
				if err := walk(disk); err != nil {
					return err
				}
				continue
			}
			if info.Mode().IsRegular() && scopeCovered(scopes, name) {
				probes[name] = meta
			}
		}
		return nil
	}
	if err := walk("."); err != nil {
		return nil, err
	}
	return probes, nil
}

// buildScan constructs a private candidate without holding the live folder locks.
func (f *Folder) buildScan(ctx context.Context, ioops scanIO, r *rootFS, indexed map[string]bool, allowEmpty bool, scanPath *string) (map[string]*FileInfo, []string, map[string]scanHashCache, map[string]scanStat, error) {
	return f.buildScopedScan(ctx, ioops, r, indexed, allowEmpty, scanPath, nil, nil)
}

func (f *Folder) buildScopedScan(ctx context.Context, ioops scanIO, r *rootFS, indexed map[string]bool, allowEmpty bool, scanPath *string, scopes []string, baseline *scanBaseline) (map[string]*FileInfo, []string, map[string]scanHashCache, map[string]scanStat, error) {
	*scanPath = ignoreFile
	ignoreBefore, ignoreErr := scanStatAt(r, ignoreFile)
	if ignoreErr != nil && !errors.Is(ignoreErr, os.ErrNotExist) {
		return nil, nil, nil, nil, ignoreErr
	}
	patterns, err := readIgnore(ioops, r)
	if err != nil {
		return nil, nil, nil, nil, err
	}
	ignoreAfter, afterErr := scanStatAt(r, ignoreFile)
	if (ignoreErr == nil) != (afterErr == nil) || (ignoreErr == nil && ignoreBefore != ignoreAfter) || (afterErr != nil && !errors.Is(afterErr, os.ErrNotExist)) {
		return nil, nil, nil, nil, ErrScanPending
	}
	candidate := map[string]*FileInfo{}
	newCache := map[string]scanHashCache{}
	canonicalDisk := map[string]string{}
	observed := map[string]scanStat{}
	if baseline != nil {
		for name, fi := range baseline.files {
			if !fi.Deleted {
				disk := fi.Disk
				if disk == "" {
					disk = name
				}
				canonicalDisk[name] = disk
				canonicalParent, diskParent := name, disk
				for {
					ci, di := strings.LastIndex(canonicalParent, "/"), strings.LastIndex(diskParent, "/")
					if ci < 0 || di < 0 {
						break
					}
					canonicalParent, diskParent = canonicalParent[:ci], diskParent[:di]
					if prior, ok := canonicalDisk[canonicalParent]; ok && prior != diskParent {
						return nil, nil, nil, nil, errors.New("scan: canonical name collision: " + prior + " and " + diskParent)
					}
					canonicalDisk[canonicalParent] = diskParent
				}
				if !scopeCovered(scopes, name) && !ignoredWith(baseline.ignore, name) {
					candidate[name] = fi
				}
			}
		}
		for disk, c := range baseline.cache {
			if !scopeCovered(scopes, norm.NFC.String(disk)) {
				newCache[disk] = c
			}
		}
	}
	var walk func(string) error
	walk = func(dir string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		*scanPath = dir
		d, err := ioops.openDir(r, dir)
		if err != nil {
			if dir == "." {
				return &rootProbeError{err}
			}
			return err
		}
		defer d.Close()
		st, err := d.Stat()
		if err != nil {
			return err
		}
		observed[dir] = scanStatFromInfo(st)
		entries, err := ioops.readDir(d)
		if err != nil {
			if dir == "." {
				return &rootProbeError{err}
			}
			return err
		}
		for _, entry := range entries {
			nameOnDisk := entry.Name()
			disk := nameOnDisk
			if dir != "." {
				disk = dir + "/" + nameOnDisk
			}

			*scanPath = disk
			name := norm.NFC.String(disk)
			if !validName(name) {
				return errors.New("scan: invalid canonical name: " + disk)
			}
			if prior, ok := canonicalDisk[name]; ok && prior != disk {
				return errors.New("scan: canonical name collision: " + prior + " and " + disk)
			}
			canonicalDisk[name] = disk
			var raw unix.Stat_t
			if err := unix.Fstatat(int(d.Fd()), entry.Name(), &raw, unix.AT_SYMLINK_NOFOLLOW); err != nil {
				return err
			}
			observed[disk] = scanStatFromSys(&raw, raw.Size, uint32(raw.Mode))
			info, meta, err := ioops.info(d, entry)
			if err != nil {
				return err
			}
			if info == nil {
				if indexed[name] {
					return errors.New("scan: indexed file changed type: " + name)
				}
				continue
			}
			if ignoredWith(patterns, name) {
				continue
			}
			if info.IsDir() {
				if !scopeRelevant(scopes, name) {
					continue
				}
				if err := walk(disk); err != nil {
					return err
				}
				continue
			}
			if !scopeCovered(scopes, name) {
				continue
			}
			if !info.Mode().IsRegular() {
				if indexed[name] {
					return errors.New("scan: indexed file changed type: " + name)
				}
				continue
			}
			if !allowEmpty && !f.integrationStability().probe(name, meta) {
				return ErrScanPending
			}
			hash, stable := "", info
			cached, cacheHit := scanHashCache{}, false
			if baseline != nil {
				cached, cacheHit = baseline.cache[disk]
				cacheHit = cacheHit && cached.scanStat == meta
			}
			if cacheHit {
				hash = cached.hash
			} else {
				file, err := ioops.openRead(r, disk)
				if err != nil {
					return err
				}
				var stableMeta scanStat
				hash, stable, stableMeta, err = stableHash(file)
				closeErr := file.Close()
				if err != nil {
					return err
				}
				if closeErr != nil {
					return closeErr
				}
				if stableMeta != meta {
					return ErrScanPending
				}
			}
			newCache[disk] = scanHashCache{scanStat: meta, hash: hash}
			fi := &FileInfo{Name: name, Size: stable.Size(), ModTime: stable.ModTime().UnixNano(), Exec: stable.Mode().Perm()&0100 != 0, Hash: hash}
			if disk != name {
				fi.Disk = disk
			}
			candidate[name] = fi
		}
		return nil
	}
	if err := walk("."); err != nil {
		return nil, nil, nil, nil, err
	}
	seenIgnore, seen := observed[ignoreFile]
	if (ignoreErr == nil) != seen || (seen && seenIgnore != ignoreBefore) {
		return nil, nil, nil, nil, ErrScanPending
	}

	return candidate, patterns, newCache, observed, nil
}

func (f *Folder) commitScan(found map[string]*FileInfo, patterns []string, hashCache map[string]scanHashCache, allowEmpty bool, admissionNow time.Time) error {
	return f.commitScanWithAdmission(found, patterns, hashCache, allowEmpty, nil, nil, admissionNow)
}

func (f *Folder) commitScanScoped(found map[string]*FileInfo, patterns []string, hashCache map[string]scanHashCache, allowEmpty bool, scopes []string, admissionNow time.Time) error {
	return f.commitScanWithAdmission(found, patterns, hashCache, allowEmpty, scopes, nil, admissionNow)
}

func (f *Folder) commitScanForRebind(found map[string]*FileInfo, patterns []string, hashCache map[string]scanHashCache, owner *Folder, rootBinding *MassChangeRootBinding, rootToken string, admissionNow time.Time) (*MassChangePermit, MassChangeAssessment, error) {
	gate := &scanCommitAdmission{owner: owner, source: MassChangeSourceRoot, rootBinding: rootBinding, rootToken: rootToken}
	err := f.commitScanWithAdmission(found, patterns, hashCache, true, nil, gate, admissionNow)
	return gate.permit, gate.assessment, err
}

func (f *Folder) commitScanWithAdmission(found map[string]*FileInfo, patterns []string, hashCache map[string]scanHashCache, allowEmpty bool, scopes []string, gate *scanCommitAdmission, admissionNow time.Time) error {
	owner := f
	source := MassChangeSourceScan
	if gate != nil {
		owner, source = gate.owner, gate.source
		if owner == nil {
			return massChangeError(MassChangeCodeInvalid)
		}
	}
	if err := f.validateHistoryRoot(); err != nil {
		if allowEmpty {
			return err
		}
		return f.latchHistoryCollision(err)
	}
	if allowEmpty {
		current, err := openRootFS(f.Root)
		if err != nil {
			return ErrScanPending
		}
		identity := f.rootIdentity()
		_, now, err := verifyRoot(current, identity)
		closeErr := current.Close()
		held, heldErr := confirmRoot(f.root, identity)
		if err != nil || closeErr != nil || heldErr != nil || !now || !held {
			return ErrScanPending
		}
	} else if err := f.guardRoot(); err != nil {
		return err
	}

	f.saveMu.Lock()
	if err := f.resolvePendingIntentLocked(); err != nil {
		f.saveMu.Unlock()
		return err
	}
	var protection, inboundOwnsGate bool
	if owner != f {
		owner.mu.Lock()
		protection = owner.massEnabled
		inboundOwnsGate = owner.massRecord != nil && owner.massRecord.Status.Direction == string(MassChangeInbound)
		owner.mu.Unlock()
	}
	f.mu.Lock()
	visibleExisting := false
	for name := range f.files {
		if !ignoredWith(patterns, name) {
			visibleExisting = true
			break
		}
	}
	if !allowEmpty && len(found) == 0 && visibleExisting {
		f.mu.Unlock()
		f.saveMu.Unlock()
		return f.blockRoot("root_empty", "scan found no regular files in a nonempty index")
	}
	if owner == f {
		protection = f.massEnabled
		inboundOwnsGate = protection && f.massRecord != nil &&
			f.massRecord.Status.Direction == string(MassChangeInbound)
	}
	if owner == f && protection && scopes != nil && (f.scanWindow != nil || inboundOwnsGate) {
		// A scan that began before a window or inbound gate appeared may not
		// publish scoped observations without a full physical revalidation.
		f.mu.Unlock()
		f.saveMu.Unlock()
		return ErrScanHeld
	}
	plan, planErr := makeScanPlan(f.files, f.clock, f.ignore, found, patterns, hashCache, protection, f.me)
	f.mu.Unlock()
	if planErr != nil {
		f.saveMu.Unlock()
		return planErr
	}
	var assessment MassChangeAssessment
	var prepared preparedMassAssessment
	var admission MassChangeAdmission
	var permit *MassChangePermit
	if protection {
		assessment = MassChangeAssessment{
			Direction: MassChangeOutbound, Source: source,
			BaselineGeneration: owner.durableGeneration,
			Baseline:           plan.baseline, Candidate: plan.candidate, Selected: plan.selected,
			CandidateContextDigest: plan.contextDigest,
		}
		if gate != nil {
			assessment.RootBinding = gate.rootBinding
			gate.assessment = assessment
		}
		prepared, planErr = prepareMassAssessment(assessment)
		if planErr != nil {
			f.saveMu.Unlock()
			return planErr
		}
		owner.mu.Lock()
		if owner.store != nil {
			prepared.evidence.storeID = owner.store.state.StoreID
		}
		prepared.evidence.confirmedGeneration = owner.confirmedGeneration
		if gate != nil && gate.rootBinding != nil {
			prepared.evidence.binding = rootBinding{
				Path: gate.rootBinding.Path, Device: gate.rootBinding.Device, Inode: gate.rootBinding.Inode,
			}
		} else {
			prepared.evidence.binding = owner.binding
		}
		owner.mu.Unlock()
		if inboundOwnsGate {
			if gate != nil {
				// Root replacement still requires its independent confirmation.
				owner.setOutboundDeadline(time.Time{})
				f.saveMu.Unlock()
				return ErrScanHeld
			}
			counts := prepared.evidence.counts
			if counts.DeleteCount+counts.ReplaceCount > 0 {
				owner.stageOutboundWindowAt(prepared, admissionNow)
				owner.setOutboundDeadline(time.Time{})
				f.saveMu.Unlock()
				return ErrScanHeld
			}
			// The full scan found no destructive evidence, so any prior hold
			// has reverted and safe additions or metadata may commit normally.
			owner.scanWindow = nil
			owner.setOutboundDeadline(time.Time{})
			admission.State = MassChangeAllowed
		}
		if !inboundOwnsGate {
			admission, planErr = owner.assessMassChangeLocked(prepared)
			if planErr != nil && !isMassChangeCode(planErr, MassChangeCodeDeclined) {
				f.saveMu.Unlock()
				return planErr
			}
			if planErr != nil {
				admission.State = MassChangeDeclinedState
			}
			if gate != nil && admission.State == MassChangeAwaitingRootConfirmation {
				permit, planErr = owner.authorizeMassChangeRootRebindLocked(prepared, gate.rootToken)
				if planErr != nil {
					f.saveMu.Unlock()
					return planErr
				}
				admission.State = MassChangePermitGranted
			} else if admission.State == MassChangePermitGranted {
				permit = admission.Permit
			}
			if gate != nil {
				gate.permit = permit
			}
		}
	}

	if protection {
		if admission.State == MassChangeDecisionRequired || admission.State == MassChangeDeclinedState ||
			admission.State == MassChangeInProgress || admission.State == MassChangeRevalidating ||
			(gate != nil && admission.State == MassChangeAwaitingRootConfirmation) {
			if gate == nil {
				f.stageOutboundWindowAt(prepared, admissionNow)
			} else {
				owner.scanWindow = nil
			}
			owner.setOutboundDeadline(time.Time{})
			f.saveMu.Unlock()
			return ErrScanHeld
		}
		if admission.State == MassChangeAllowed {
			if admission.Counts.DeleteCount+admission.Counts.ReplaceCount > 0 {
				window := owner.stageOutboundWindowAt(prepared, admissionNow)
				if admissionNow.Before(window.scanDeadlineFor()) {
					f.saveMu.Unlock()
					return ErrScanHeld
				}
			} else {
				owner.scanWindow = nil
				owner.setOutboundDeadline(time.Time{})
			}
		}
	}

	var p persisted
	if plan.dirty {
		p = persisted{Generation: f.generation + 1, Clock: plan.clock, Files: make([]*FileInfo, 0, len(plan.names))}
		for _, name := range plan.names {
			fi := plan.files[name]
			copy := *fi
			copy.Version = fi.Version.Copy()
			p.Files = append(p.Files, &copy)
		}
	}
	publish := func() {
		f.files, f.clock, f.ignore, f.hashCache = plan.files, plan.clock, append([]string(nil), plan.patterns...), plan.hashCache
		if plan.changed > 0 || plan.ignoreChanged {
			f.notify()
		}
		f.lastScan = time.Now()
		f.outboundDeadline = time.Time{}
	}
	if plan.dirty {
		if err := f.commitLocked(p, nil, publish); err != nil {
			if permit != nil {
				owner.mu.Lock()
				if owner.massPermit != nil && owner.massPermit.nonce == permit.nonce {
					owner.massPermit = nil
				}
				owner.mu.Unlock()
			}
			f.saveMu.Unlock()
			return err
		}
	} else {
		f.mu.Lock()
		publish()
		f.mu.Unlock()
	}
	if protection {
		owner.scanWindow = nil
		owner.setOutboundDeadline(time.Time{})
	}
	if protection && permit != nil && gate == nil {
		if err := owner.completeMassChangeLocked(permit, prepared, assessment); err != nil {
			f.saveMu.Unlock()
			return err
		}
	}
	f.saveMu.Unlock()
	if plan.changed > 0 && f.log != nil {
		f.log.Printf("скан: локальных изменений: %d", plan.changed)
	}
	return nil
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (f *Folder) recordScanResult(err error, scanPath string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if errors.Is(err, ErrScanHeld) {
		return
	}
	if err == nil {
		f.scanError = nil
		return
	}
	var root *RootError
	if errors.As(err, &root) {
		return
	}
	now := time.Now()
	previous := f.scanError
	if previous == nil || previous.Message != err.Error() || now.Sub(f.scanLogTime) >= 5*time.Minute {
		if f.log != nil {
			f.log.Printf("скан %s: %v", scanPath, err)
		}
		f.scanLogTime = now
	}
	f.scanError = &ScanError{Message: err.Error(), Path: scanPath, Time: now}
}

// ScanGeneration rejects events queued by a canceled watcher generation.
func (f *Folder) ScanGeneration(ctx context.Context, generation uint64) error {
	defer f.notifyMassScheduler()
	return f.scanStaged(ctx, generation, true, f.rootScanIO())
}
