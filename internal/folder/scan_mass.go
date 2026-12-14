package folder

import (
	"context"
	"crypto/sha256"
	"errors"
	"sort"
	"time"

	"golang.org/x/text/unicode/norm"
)

// ErrScanHeld is a nonfailure outcome: the candidate remains private and a
// later full revalidation is required before it can be published.
var ErrScanHeld = errors.New("scan held for outbound mass-change admission")

var errScanFullRequired = errors.New("full scan required to rebuild outbound hold")

const (
	massScanQuietPeriod = 5 * time.Second
	massScanHardCap     = 2 * time.Minute
)

type scanCommitAdmission struct {
	owner       *Folder
	source      MassChangeSource
	rootBinding *MassChangeRootBinding
	rootToken   string
	permit      *MassChangePermit
	assessment  MassChangeAssessment
}

type outboundScanWindow struct {
	storeID         [16]byte
	binding         rootBinding
	confirmed       uint64
	durable         uint64
	baselineDigest  [32]byte
	candidateDigest [32]byte
	started         time.Time
	quietUntil      time.Time
	hardDeadline    time.Time
	files           map[string]*FileInfo
	ignore          []string
	hashCache       map[string]scanHashCache
	clock           uint64
}

type scanPlan struct {
	files         map[string]*FileInfo
	patterns      []string
	hashCache     map[string]scanHashCache
	clock         uint64
	changed       int
	dirty         bool
	ignoreChanged bool
	names         []string
	baseline      []FileInfo
	candidate     []FileInfo
	selected      []FileInfo
	contextDigest [32]byte
}

// NextOutboundDeadline returns the next quiet/cap deadline, or zero when no
// timed outbound hold exists. A pending proposal has no timer deadline. The
// daemon should refresh its scheduler after each scan result and mass decision
// wake, keeping deadline waits outside watchLoop.
func (f *Folder) NextOutboundDeadline() time.Time {
	if f == nil {
		return time.Time{}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.outboundDeadline
}

// RevalidateOutbound performs a real full scan for a due held candidate or an
// outbound decision request. Root-rebind decisions are re-probed without
// consuming the independent root confirmation token.
func (f *Folder) RevalidateOutbound(ctx context.Context) error {
	if f == nil {
		return massChangeError(MassChangeCodeInvalid)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	f.scanMu.Lock()
	f.mu.Lock()
	generation := f.confirmedGeneration
	rootBlocked := f.blocked != nil
	var record *massRecord
	if f.massRecord != nil && f.massRecord.Status.Direction == string(MassChangeOutbound) {
		record = cloneMassRecord(f.massRecord)
	}
	f.mu.Unlock()
	rootWindow := f.scanWindow != nil
	f.scanMu.Unlock()
	if rootBlocked && (rootWindow || record != nil && record.Source == string(MassChangeSourceRoot)) {
		return f.revalidateRootOutbound(ctx)
	}
	return f.scanStaged(ctx, generation, true, f.rootScanIO())
}

func (f *Folder) scanWindowMatchesBaseline(b *scanBaseline) bool {
	w := f.scanWindow
	if w == nil {
		return true
	}
	if b == nil || w.rootBindingMismatch(b) {
		return false
	}
	digest, err := massDigest(visibleMassFiles(b.files, b.ignore))
	return err == nil && digest == w.baselineDigest
}

func (w *outboundScanWindow) rootBindingMismatch(b *scanBaseline) bool {
	return w.binding != b.binding || w.storeID != b.storeID || w.confirmed != b.confirmed || w.durable != b.durable
}

func visibleMassFiles(files map[string]*FileInfo, patterns []string) []FileInfo {
	if len(files) == 0 {
		return nil
	}
	out := make([]FileInfo, 0, len(files))
	for name, fi := range files {
		if fi == nil || fi.Deleted || ignoredWith(patterns, name) {
			continue
		}
		out = append(out, *fi)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func cloneScanFiles(files map[string]*FileInfo) map[string]*FileInfo {
	out := make(map[string]*FileInfo, len(files))
	for name, fi := range files {
		copy := *fi
		copy.Version = fi.Version.Copy()
		out[name] = &copy
	}
	return out
}

func makeScanPlan(baseline map[string]*FileInfo, acceptedClock uint64, acceptedIgnore []string,
	found map[string]*FileInfo, patterns []string, cache map[string]scanHashCache,
	scopes []string, window *outboundScanWindow, assess bool, device string) (*scanPlan, error) {
	plan := &scanPlan{patterns: append([]string(nil), patterns...), ignoreChanged: !equalStrings(acceptedIgnore, patterns)}
	if assess {
		plan.baseline = visibleMassFiles(baseline, acceptedIgnore)
		plan.contextDigest = scanIgnoreDigest(patterns)
	}

	if window != nil && scopes != nil {
		plan.files = window.files
		plan.hashCache = window.hashCache
		mergeScopedScan(plan.files, baseline, found, patterns, scopes)
		mergeScopedCache(plan.hashCache, cache, scopes)
	} else {
		plan.files = cloneScanFiles(baseline)
		plan.hashCache = cache
		for name, fi := range found {
			copy := *fi
			copy.Version = fi.Version.Copy()
			plan.files[name] = &copy
		}
		for name, fi := range baseline {
			if fi.Deleted || found[name] != nil || ignoredWith(patterns, name) {
				continue
			}
			plan.files[name] = &FileInfo{Name: name, Deleted: true, Version: fi.Version.Copy()}
		}
	}

	names := make([]string, 0, len(plan.files))
	for name := range plan.files {
		names = append(names, name)
	}
	sort.Strings(names)
	plan.names = names
	clock := acceptedClock
	if assess {
		plan.candidate = make([]FileInfo, 0, len(names))
		plan.selected = make([]FileInfo, 0, len(names))
	}
	for _, name := range names {
		fi := plan.files[name]
		if fi == nil {
			return nil, massChangeError(MassChangeCodeInvalid)
		}
		old := baseline[name]
		copy := *fi
		if old == nil || copy.Deleted != old.Deleted || copy.Hash != old.Hash || copy.Exec != old.Exec {
			if old == nil {
				copy.Version = Vector{}
			} else {
				copy.Version = old.Version.Copy()
			}
			clock = nextScanTick(clock, copy.Version)
			copy.Version[device] = clock
			plan.changed++
		} else {
			copy.Version = old.Version.Copy()
		}

		plan.files[name] = &copy
		if assess {
			if old != nil && !old.Deleted && ignoredWith(patterns, name) && !ignoredWith(acceptedIgnore, name) {
				deleted := FileInfo{Name: name, Deleted: true, Version: old.Version.Copy()}
				plan.selected = append(plan.selected, deleted)
			} else if !ignoredWith(patterns, name) {
				plan.candidate = append(plan.candidate, copy)
				plan.selected = append(plan.selected, copy)
			}
		}
		if old == nil || !sameScannedFile(old, &copy) {
			plan.dirty = true
		}
	}
	plan.clock = clock
	plan.dirty = plan.dirty || plan.ignoreChanged
	return plan, nil
}

func nextScanTick(clock uint64, versions Vector) uint64 {
	for _, value := range versions {
		if value > clock {
			clock = value
		}
	}
	return clock + 1
}

func sameScannedFile(a, b *FileInfo) bool {
	if a == nil || b == nil || a.Name != b.Name || a.Size != b.Size || a.ModTime != b.ModTime ||
		a.Exec != b.Exec || a.Hash != b.Hash || a.Deleted != b.Deleted || a.Disk != b.Disk || len(a.Version) != len(b.Version) {
		return false
	}
	for peer, counter := range a.Version {
		if b.Version[peer] != counter {
			return false
		}
	}
	return true
}

func mergeScopedScan(next, baseline, found map[string]*FileInfo, patterns, scopes []string) {
	for name := range next {
		if scopeCovered(scopes, name) {
			delete(next, name)
		}
	}
	for name, old := range baseline {
		if !scopeCovered(scopes, name) {
			continue
		}
		if old.Deleted {
			copy := *old
			copy.Version = old.Version.Copy()
			next[name] = &copy
			continue
		}
		if fi := found[name]; fi != nil {
			copy := *fi
			copy.Version = fi.Version.Copy()
			next[name] = &copy
		} else if ignoredWith(patterns, name) {
			copy := *old
			copy.Version = old.Version.Copy()
			next[name] = &copy
		} else {
			next[name] = &FileInfo{Name: name, Deleted: true, Version: old.Version.Copy()}
		}
	}
	for name, fi := range found {
		if !scopeCovered(scopes, name) {
			continue
		}
		if baseline[name] == nil {
			copy := *fi
			copy.Version = fi.Version.Copy()
			next[name] = &copy
		}
	}
}

func mergeScopedCache(dst, src map[string]scanHashCache, scopes []string) {
	for disk := range dst {
		if scopeCovered(scopes, norm.NFC.String(disk)) {
			delete(dst, disk)
		}
	}
	for disk, value := range src {
		if scopeCovered(scopes, norm.NFC.String(disk)) {
			dst[disk] = value
		}
	}
}

func scanIgnoreDigest(patterns []string) [32]byte {
	canonical := append([]string(nil), patterns...)
	sort.Strings(canonical)
	unique := canonical[:0]
	for _, pattern := range canonical {
		if len(unique) == 0 || unique[len(unique)-1] != pattern {
			unique = append(unique, pattern)
		}
	}
	h := sha256.New()
	_, _ = h.Write([]byte("sharedir/outbound-ignore/v1\x00"))
	writeMassUint64(h, uint64(len(unique)))
	for _, pattern := range unique {
		writeMassString(h, pattern)
	}
	var digest [32]byte
	copy(digest[:], h.Sum(nil))
	return digest
}

func combineScanCandidateDigest(recordDigest, contextDigest [32]byte) [32]byte {
	if contextDigest == ([32]byte{}) {
		return recordDigest
	}
	h := sha256.New()
	_, _ = h.Write([]byte("sharedir/outbound-candidate-context/v1\x00"))
	_, _ = h.Write(recordDigest[:])
	_, _ = h.Write(contextDigest[:])
	var digest [32]byte
	copy(digest[:], h.Sum(nil))
	return digest
}

func (f *Folder) stageOutboundWindow(owner *Folder, plan *scanPlan, prepared preparedMassAssessment) *outboundScanWindow {
	return f.stageOutboundWindowAt(plan, prepared, owner.persistHooks.clockNow())
}

func (f *Folder) stageOutboundWindowAt(plan *scanPlan, prepared preparedMassAssessment, now time.Time) *outboundScanWindow {
	e := prepared.evidence
	w := f.scanWindow
	if w == nil || w.binding != e.binding || w.storeID != e.storeID ||
		w.confirmed != e.confirmedGeneration || w.durable != e.baselineGeneration ||
		w.baselineDigest != e.baselineDigest {
		w = &outboundScanWindow{
			storeID: e.storeID, binding: e.binding, confirmed: e.confirmedGeneration,
			durable: e.baselineGeneration, baselineDigest: e.baselineDigest,
			started: now, quietUntil: now.Add(massScanQuietPeriod), hardDeadline: now.Add(massScanHardCap),
		}
	} else if w.candidateDigest != e.candidateDigest {
		w.quietUntil = now.Add(massScanQuietPeriod)
	}
	w.candidateDigest = e.candidateDigest
	w.files, w.ignore, w.hashCache, w.clock = plan.files, append([]string(nil), plan.patterns...), plan.hashCache, plan.clock
	f.scanWindow = w
	f.setOutboundDeadline(w.scanDeadlineFor())
	return w
}

func (f *Folder) setOutboundDeadline(deadline time.Time) {
	f.mu.Lock()
	f.outboundDeadline = deadline
	f.mu.Unlock()
}

func isMassChangeCode(err error, code string) bool {
	var massErr *MassChangeError
	return errors.As(err, &massErr) && massErr.Code == code
}

// scanDeadlineFor returns the earlier of the quiet period and hard cap.
func (w *outboundScanWindow) scanDeadlineFor() time.Time {
	if w == nil {
		return time.Time{}
	}
	if w.quietUntil.Before(w.hardDeadline) {
		return w.quietUntil
	}
	return w.hardDeadline
}

// RevalidateOutbound never publishes the held map directly; it executes a
// complete rooted scan so every physical observation is rechecked.
func (f *Folder) revalidateOutboundScan(ctx context.Context) error {
	return f.RevalidateOutbound(ctx)
}
