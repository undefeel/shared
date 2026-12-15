package folder

import (
	"os"
	"sync/atomic"
)

// WriteStats is a bounded, per-Folder-lifetime snapshot of actual writes,
// persistence metadata, payloads, and flush attempts. Each atomic field is
// monotonic and individually race-safe; the snapshot is not a transactionally
// consistent cross-field cut. Payload and CoW logical-size counters are not
// part of an actual-write sum, and kernel/device write amplification is not
// observable here.
type WriteStats struct {
	IndexBytes               uint64 `json:"index_bytes"`
	JournalBytes             uint64 `json:"journal_bytes"`
	IntentBytes              uint64 `json:"intent_bytes"`
	HistoryMetadataBytes     uint64 `json:"history_metadata_bytes"`
	HistoryContentBytes      uint64 `json:"history_content_bytes"`
	MassDecisionBytes        uint64 `json:"mass_decision_bytes"`
	CloneFallbackBytes       uint64 `json:"clone_fallback_bytes"`
	CoWCloneBytes            uint64 `json:"cow_clone_bytes"`
	DeltaPatchBytes          uint64 `json:"delta_patch_bytes"`
	DeltaPayloadBytes        uint64 `json:"delta_payload_bytes"`
	DeltaNetworkBytesAvoided uint64 `json:"delta_network_bytes_avoided"`
	// FullBodyStagingBytes counts positive bytes accepted by full-body staging-file writes.
	FullBodyStagingBytes uint64 `json:"full_body_staging_bytes"`
	// SingleFetchPayloadBytes counts bytes delivered to the ordinary full-body Fetcher writer, including limit-rejected excess.
	SingleFetchPayloadBytes uint64 `json:"single_fetch_payload_bytes"`
	// BatchPayloadBytes counts decoded bodies returned by fetchBatch, including bodies unused during staging.
	BatchPayloadBytes    uint64 `json:"batch_payload_bytes"`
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
	indexBytes               atomic.Uint64
	journalBytes             atomic.Uint64
	intentBytes              atomic.Uint64
	historyMetadataBytes     atomic.Uint64
	historyContentBytes      atomic.Uint64
	massDecisionBytes        atomic.Uint64
	cloneFallbackBytes       atomic.Uint64
	cowCloneBytes            atomic.Uint64
	deltaPatchBytes          atomic.Uint64
	deltaPayloadBytes        atomic.Uint64
	deltaNetworkBytesAvoided atomic.Uint64
	fullBodyStagingBytes     atomic.Uint64
	singleFetchPayloadBytes  atomic.Uint64
	batchPayloadBytes        atomic.Uint64
	durableGroups            atomic.Uint64
	fsyncAttempts            atomic.Uint64
	fullSyncAttempts         atomic.Uint64
	barrierFsyncAttempts     atomic.Uint64
	flushFailures            atomic.Uint64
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
	case "history-owner", "history-manifest", historyGCCursorPhase, historyDeletePersistPhase:
		a.historyMetadataBytes.Add(amount)
	case "mass-change":
		a.massDecisionBytes.Add(amount)
	}
}

func (a *folderWriteAccounting) addHistoryContentBytes(n int64) {
	if a != nil && n > 0 {
		a.historyContentBytes.Add(uint64(n))
	}
}

func (a *folderWriteAccounting) addCloneFallbackBytes(n int64) {
	if a != nil && n > 0 {
		a.cloneFallbackBytes.Add(uint64(n))
	}
}

func (a *folderWriteAccounting) addCoWCloneBytes(n int64) {
	if a != nil && n > 0 {
		a.cowCloneBytes.Add(uint64(n))
	}
}

func (a *folderWriteAccounting) addDeltaPatchBytes(n int) {
	if a != nil && n > 0 {
		a.deltaPatchBytes.Add(uint64(n))
	}
}

func (a *folderWriteAccounting) addDeltaPayloadBytes(n int) {
	if a != nil && n > 0 {
		a.deltaPayloadBytes.Add(uint64(n))
	}
}
func (a *folderWriteAccounting) addFullBodyStagingBytes(n int64) {
	if a != nil && n > 0 {
		a.fullBodyStagingBytes.Add(uint64(n))
	}
}

func (a *folderWriteAccounting) addSingleFetchPayloadBytes(n uint64) {
	if a != nil && n > 0 {
		a.singleFetchPayloadBytes.Add(n)
	}
}

func (a *folderWriteAccounting) addBatchPayloadBytes(n uint64) {
	if a != nil && n > 0 {
		a.batchPayloadBytes.Add(n)
	}
}

func (a *folderWriteAccounting) addDeltaNetworkBytesAvoided(targetSize int64, received uint64) {
	if a == nil || targetSize <= 0 {
		return
	}
	target := uint64(targetSize)
	if received < target {
		a.deltaNetworkBytesAvoided.Add(target - received)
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
		IndexBytes:               a.indexBytes.Load(),
		JournalBytes:             a.journalBytes.Load(),
		IntentBytes:              a.intentBytes.Load(),
		HistoryMetadataBytes:     a.historyMetadataBytes.Load(),
		HistoryContentBytes:      a.historyContentBytes.Load(),
		MassDecisionBytes:        a.massDecisionBytes.Load(),
		CloneFallbackBytes:       a.cloneFallbackBytes.Load(),
		CoWCloneBytes:            a.cowCloneBytes.Load(),
		DeltaPatchBytes:          a.deltaPatchBytes.Load(),
		DeltaPayloadBytes:        a.deltaPayloadBytes.Load(),
		DeltaNetworkBytesAvoided: a.deltaNetworkBytesAvoided.Load(),
		FullBodyStagingBytes:     a.fullBodyStagingBytes.Load(),
		SingleFetchPayloadBytes:  a.singleFetchPayloadBytes.Load(),
		BatchPayloadBytes:        a.batchPayloadBytes.Load(),
		DurableGroups:            a.durableGroups.Load(),
		FsyncAttempts:            a.fsyncAttempts.Load(),
		FullSyncAttempts:         a.fullSyncAttempts.Load(),
		BarrierFsyncAttempts:     a.barrierFsyncAttempts.Load(),
		FlushFailures:            a.flushFailures.Load(),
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
