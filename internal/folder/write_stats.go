package folder

import (
	"os"
	"sync/atomic"
)

// WriteStats is an immutable snapshot of persistence I/O observed by one
// Folder lifetime. Bytes are positive counts returned by hooked Write calls;
// flush attempts are observed at persistence hooks, not inferred from file
// sizes, renames, serialization lengths, or external open descriptors.
type WriteStats struct {
	IndexBytes           uint64 `json:"index_bytes"`
	JournalBytes         uint64 `json:"journal_bytes"`
	IntentBytes          uint64 `json:"intent_bytes"`
	HistoryMetadataBytes uint64 `json:"history_metadata_bytes"`
	MassDecisionBytes    uint64 `json:"mass_decision_bytes"`
	DurableGroups        uint64 `json:"durable_groups"`
	FsyncAttempts        uint64 `json:"fsync_attempts"`
	FullSyncAttempts     uint64 `json:"full_sync_attempts"`
	BarrierFsyncAttempts uint64 `json:"barrier_fsync_attempts"`
	FlushFailures        uint64 `json:"flush_failures"`
}

// folderWriteAccounting keeps a bounded set of per-Folder atomic totals.
// A pointer is shared across candidate Folder copies during reset/rebind;
// individual atomic values are never copied after use.
type folderWriteAccounting struct {
	indexBytes           atomic.Uint64
	journalBytes         atomic.Uint64
	intentBytes          atomic.Uint64
	historyMetadataBytes atomic.Uint64
	massDecisionBytes    atomic.Uint64
	durableGroups        atomic.Uint64
	fsyncAttempts        atomic.Uint64
	fullSyncAttempts     atomic.Uint64
	barrierFsyncAttempts atomic.Uint64
	flushFailures        atomic.Uint64
}

func newPersistHooks() persistHooks {
	return persistHooks{
		sharedCounters:  &PersistenceCounters{},
		writeAccounting: &folderWriteAccounting{},
	}
}

func (a *folderWriteAccounting) addBytes(kind string, n int) {
	if a == nil || n <= 0 {
		return
	}
	amount := uint64(n)
	switch kind {
	case "index", "store":
		a.indexBytes.Add(amount)
	case "log":
		a.journalBytes.Add(amount)
	case "intent":
		a.intentBytes.Add(amount)
	case "history-owner", "history-manifest":
		a.historyMetadataBytes.Add(amount)
	case "mass-change":
		a.massDecisionBytes.Add(amount)
	}
}

func (a *folderWriteAccounting) flushAttempt(kind string) {
	if a == nil {
		return
	}
	switch kind {
	case "fsync":
		a.fsyncAttempts.Add(1)
	case "FULLFSYNC":
		a.fullSyncAttempts.Add(1)
	case "BARRIERFSYNC":
		a.barrierFsyncAttempts.Add(1)
	}
}

func (a *folderWriteAccounting) snapshot() WriteStats {
	if a == nil {
		return WriteStats{}
	}
	return WriteStats{
		IndexBytes:           a.indexBytes.Load(),
		JournalBytes:         a.journalBytes.Load(),
		IntentBytes:          a.intentBytes.Load(),
		HistoryMetadataBytes: a.historyMetadataBytes.Load(),
		MassDecisionBytes:    a.massDecisionBytes.Load(),
		DurableGroups:        a.durableGroups.Load(),
		FsyncAttempts:        a.fsyncAttempts.Load(),
		FullSyncAttempts:     a.fullSyncAttempts.Load(),
		BarrierFsyncAttempts: a.barrierFsyncAttempts.Load(),
		FlushFailures:        a.flushFailures.Load(),
	}
}

func (f *Folder) WriteStats() WriteStats {
	if f == nil {
		return WriteStats{}
	}
	return f.persistHooks.writeAccounting.snapshot()
}

func (h *persistHooks) counterPointer() *PersistenceCounters {
	if h.sharedCounters != nil {
		return h.sharedCounters
	}
	return &h.counters
}

// The override wrappers account for the configured sync hook as one attempt,
// without changing the existing probe path. Production hooks use fsyncOnly or
// durableFile directly, which already account each actual syscall separately.
func (h *persistHooks) fsyncOnlyWithOverride(file *os.File, phase string) error {
	if h.syncFile != nil {
		return h.flushOverride(file, "fsync", h.syncFile)
	}
	return h.fsyncOnly(file, phase)
}

func (h *persistHooks) durableFileWithOverride(file *os.File, phase string) error {
	if h.syncFile != nil {
		return h.flushOverride(file, "fsync", h.syncFile)
	}
	return h.durableFile(file, phase)
}

func (h *persistHooks) syncDirWithOverride(file *os.File, phase string) error {
	if h.syncDir != nil {
		return h.flushOverride(file, "fsync", h.syncDir)
	}
	return h.fsyncOnly(file, phase)
}

func (h *persistHooks) flushOverride(file *os.File, kind string, call func(*os.File) error) error {
	if _, _, err := fileDevice(file); err != nil {
		return err
	}
	if h.writeAccounting != nil {
		h.writeAccounting.flushAttempt(kind)
	}
	err := call(file)
	if err != nil && h.writeAccounting != nil {
		h.writeAccounting.flushFailures.Add(1)
	}
	return err
}
