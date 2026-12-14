package folder

import (
	"bytes"
	"fmt"
	"os"
	"sort"
	"strings"

	"golang.org/x/sys/unix"
)

// historyItem is a read-only observation of one manifested history version.
// StaleGeneration means it belongs to an earlier confirmation of this same
// root/store and must be counted but not used by current-generation operations.
type historyItem struct {
	Manifest        historyManifest
	CarrierSize     int64
	CarrierHash     string
	CarrierExec     bool
	Changed         bool
	LogicalBytes    int64
	StaleGeneration bool
}

// inspectHistoryItem verifies the exact manifested objects through no-follow
// descriptors. The caller serializes mutations and supplies the current root,
// generation, and store state on f. An older generation on the same binding is
// retained as stale; a future generation is inconsistent and rejected.
func (f *Folder) inspectHistoryItem(dir *os.File, m historyManifest) (historyItem, error) {
	if f == nil || f.store == nil {
		return historyItem{}, fmt.Errorf("history item: folder store is unavailable")
	}
	if err := validateHistoryDir(dir); err != nil {
		return historyItem{}, fmt.Errorf("history item directory: %w", err)
	}
	if err := m.validate(); err != nil {
		return historyItem{}, fmt.Errorf("invalid history manifest: %w", err)
	}
	if m.Binding != f.binding {
		return historyItem{}, fmt.Errorf("history manifest %s belongs to a different root binding", m.ID)
	}
	if m.StoreID != f.store.state.StoreID {
		return historyItem{}, fmt.Errorf("history manifest %s belongs to a different store", m.ID)
	}
	if m.ConfirmedGeneration > f.confirmedGeneration {
		return historyItem{}, fmt.Errorf("history manifest %s belongs to a future generation", m.ID)
	}
	if m.State == "deleting" {
		return historyItem{}, fmt.Errorf("history manifest %s has an incomplete deletion", m.ID)
	}

	carrierSize, carrierHash, carrierExec, _, err := inspectHistoryObject(dir, m.ID.carrierLeaf(), m.Carrier)
	if err != nil {
		return historyItem{}, fmt.Errorf("inspect history carrier %s: %w", m.ID, err)
	}

	item := historyItem{
		Manifest:        m,
		CarrierSize:     carrierSize,
		CarrierHash:     carrierHash,
		CarrierExec:     carrierExec,
		Changed:         carrierSize != m.Before.Size || carrierHash != m.Before.Hash || carrierExec != m.Before.Exec,
		StaleGeneration: m.ConfirmedGeneration < f.confirmedGeneration,
	}

	hasSnapshot := m.Snapshot != (captureIdentity{})
	var snapshotSize int64
	var snapshotHash string
	if hasSnapshot {
		var snapshotMode os.FileMode
		snapshotSize, snapshotHash, _, snapshotMode, err = inspectHistoryObject(dir, m.ID.snapshotLeaf(), m.Snapshot)
		if err != nil {
			return historyItem{}, fmt.Errorf("inspect history snapshot %s: %w", m.ID, err)
		}
		if snapshotSize != m.Before.Size || snapshotHash != m.Before.Hash {
			return historyItem{}, fmt.Errorf("history snapshot %s differs from its promised source", m.ID)
		}
		// Snapshots are private 0600 copies; source executable state belongs to
		// Before and is deliberately not inferred from the snapshot's mode.
		if snapshotMode.Perm() != 0o600 {
			return historyItem{}, fmt.Errorf("history snapshot %s is not stored mode 0600", m.ID)
		}
	}

	identical := hasSnapshot && carrierSize == snapshotSize && carrierHash == snapshotHash
	item.LogicalBytes, err = historyLogicalBytes(carrierSize, snapshotSize, hasSnapshot, identical)
	if err != nil {
		return historyItem{}, fmt.Errorf("history logical size %s: %w", m.ID, err)
	}
	return item, nil
}

// historyInventory returns one verified row per canonical manifest. The caller
// must resolve pending G5 and deleting-record recovery before admission; private
// helper leaves without a manifest are intentionally ignored. This is an
// initial inventory or explicit safety revalidation, not a per-download hash
// cache: later cached usage must never authorize a safety decision without a
// fresh stable hash of each carrier and promised snapshot.
func (f *Folder) historyInventory(dir *os.File) ([]historyItem, historyUsage, error) {
	if f == nil || f.store == nil {
		return nil, historyUsage{}, fmt.Errorf("history inventory: folder store is unavailable")
	}
	if err := validateHistoryDir(dir); err != nil {
		return nil, historyUsage{}, fmt.Errorf("history inventory directory: %w", err)
	}

	// Opening "." relative to the pinned descriptor creates a new open file
	// description and therefore an independent directory offset. dup would
	// share the caller's offset and mutate its stream.
	fd, err := unix.Openat(int(dir.Fd()), ".", dirFlags, 0)
	if err != nil {
		return nil, historyUsage{}, fmt.Errorf("open history inventory stream: %w", err)
	}
	stream := os.NewFile(uintptr(fd), "history inventory")
	entries, readErr := stream.ReadDir(-1)
	closeErr := stream.Close()
	if readErr != nil {
		return nil, historyUsage{}, fmt.Errorf("read history inventory directory: %w", readErr)
	}
	if closeErr != nil {
		return nil, historyUsage{}, fmt.Errorf("close history inventory stream: %w", closeErr)
	}

	items := make([]historyItem, 0, len(entries))
	usage := historyUsage{Counts: make(map[string]int)}
	for _, entry := range entries {
		leaf := entry.Name()
		if !strings.HasPrefix(leaf, "manifest") {
			continue
		}
		id, err := parseHistoryManifestLeaf(leaf)
		if err != nil {
			return nil, historyUsage{}, fmt.Errorf("invalid reserved history manifest leaf %q: %w", leaf, err)
		}
		m, err := f.readHistoryManifest(dir, id)
		if err != nil {
			return nil, historyUsage{}, fmt.Errorf("read history manifest %s: %w", id, err)
		}
		item, err := f.inspectHistoryItem(dir, m)
		if err != nil {
			return nil, historyUsage{}, err
		}
		if usage.Counts[m.Before.Name] == int(^uint(0)>>1) {
			return nil, historyUsage{}, fmt.Errorf("history version count overflow for %q", m.Before.Name)
		}
		if item.LogicalBytes < 0 || item.LogicalBytes > int64(1<<63-1)-usage.Bytes {
			return nil, historyUsage{}, fmt.Errorf("history logical byte count overflow")
		}
		usage.Counts[m.Before.Name]++
		usage.Bytes += item.LogicalBytes
		items = append(items, item)
	}

	sortHistoryItems(items)
	return items, usage, nil
}

func parseHistoryManifestLeaf(leaf string) (historyID, error) {
	const prefix, suffix = "manifest-", ".json"
	if !strings.HasPrefix(leaf, prefix) || !strings.HasSuffix(leaf, suffix) {
		return historyID{}, fmt.Errorf("manifest leaf is not canonical")
	}
	id, err := parseHistoryID(leaf[len(prefix) : len(leaf)-len(suffix)])
	if err != nil {
		return historyID{}, err
	}
	if id.manifestLeaf() != leaf {
		return historyID{}, fmt.Errorf("manifest leaf is not canonical")
	}
	return id, nil
}

func sortHistoryItems(items []historyItem) {
	sort.Slice(items, func(i, j int) bool {
		if items[i].Manifest.CreatedAt != items[j].Manifest.CreatedAt {
			return items[i].Manifest.CreatedAt > items[j].Manifest.CreatedAt
		}
		return bytes.Compare(items[i].Manifest.ID[:], items[j].Manifest.ID[:]) < 0
	})
}

// inspectHistoryObject reads and hashes one no-follow regular-file descriptor.
// stableHash rejects changes during the read; the post-read fstat binds the
// observed bytes to the identity recorded by the manifest.
func inspectHistoryObject(dir *os.File, leaf string, expected captureIdentity) (size int64, hash string, executable bool, mode os.FileMode, err error) {
	file, err := openRegularAt(dir, leaf, unix.O_RDONLY, 0)
	if err != nil {
		return 0, "", false, 0, err
	}
	hash, info, _, hashErr := stableHash(file)
	var st unix.Stat_t
	statErr := unix.Fstat(int(file.Fd()), &st)
	closeErr := file.Close()
	if hashErr != nil {
		return 0, "", false, 0, hashErr
	}
	if statErr != nil {
		return 0, "", false, 0, statErr
	}
	if closeErr != nil {
		return 0, "", false, 0, closeErr
	}
	actual := captureIdentity{Device: uint64(st.Dev), Inode: uint64(st.Ino)}
	if actual != expected {
		return 0, "", false, 0, fmt.Errorf("object identity differs from manifest")
	}
	return info.Size(), hash, info.Mode().Perm()&0o100 != 0, info.Mode(), nil
}
