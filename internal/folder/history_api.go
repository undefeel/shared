package folder

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

const (
	defaultHistoryPageLimit = 50
	maxHistoryPageLimit     = 200
	maxHistoryPageBytes     = 512 << 10
	maxHistoryCursorBytes   = 256

	historyCursorVersion = 1
	historyCursorPayload = 1 + 8 + 16 + sha256.Size + 8 + 16
	historyCursorSize    = historyCursorPayload + sha256.Size
)

// HistoryEntry is the public, bounded view of one retained history version.
type HistoryEntry struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Event       string `json:"event"`
	CreatedAt   string `json:"created_at"`
	Size        int64  `json:"size"`
	Protected   bool   `json:"protected"`
	HasSnapshot bool   `json:"has_snapshot"`
	Changed     bool   `json:"changed"`
}

// HistoryPage is one generation-bound page of history entries.
type HistoryPage struct {
	Generation uint64         `json:"generation"`
	Entries    []HistoryEntry `json:"entries"`
	NextCursor string         `json:"next_cursor"`
}

// HistoryErrorCode is a stable control-contract error code.
type HistoryErrorCode string

const (
	HistoryStale       HistoryErrorCode = "history_stale"
	HistoryInvalid     HistoryErrorCode = "history_invalid"
	HistoryCapacity    HistoryErrorCode = "history_capacity"
	HistoryUnavailable HistoryErrorCode = "history_unavailable"
)

// HistoryOperationError is safe to translate to the history JSON error envelope.
type HistoryOperationError struct {
	Code    HistoryErrorCode `json:"code"`
	Message string           `json:"message"`
	Cause   error            `json:"-"`
}

func (e *HistoryOperationError) Error() string {
	if e == nil {
		return ""
	}
	return string(e.Code) + ": " + e.Message
}

func (e *HistoryOperationError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

func historyError(code HistoryErrorCode, message string, cause error) error {
	return &HistoryOperationError{Code: code, Message: message, Cause: cause}
}

func historyErrorf(code HistoryErrorCode, format string, args ...any) error {
	return historyError(code, fmt.Sprintf(format, args...), nil)
}

// lockHistoryRequest takes the existing folder lock order. It never recovers an
// intent: any pending intent fences history operations until ordinary recovery.
func (f *Folder) lockHistoryRequest(ctx context.Context, generation uint64) (func(), error) {
	if f == nil {
		return nil, historyErrorf(HistoryUnavailable, "folder is unavailable")
	}
	if ctx == nil {
		return nil, historyErrorf(HistoryInvalid, "context is nil")
	}
	if err := ctx.Err(); err != nil {
		return nil, historyError(HistoryUnavailable, "history request was canceled", err)
	}
	if err := f.CheckRead(generation); err != nil {
		return nil, historyReadError(err)
	}

	f.scanMu.Lock()
	f.saveMu.Lock()
	unlock := func() {
		f.saveMu.Unlock()
		f.scanMu.Unlock()
	}
	if err := ctx.Err(); err != nil {
		unlock()
		return nil, historyError(HistoryUnavailable, "history request was canceled", err)
	}
	if err := f.CheckRead(generation); err != nil {
		unlock()
		return nil, historyReadError(err)
	}
	if err := f.guardRootWithSaveLock(true); err != nil {
		unlock()
		return nil, historyError(HistoryUnavailable, "active root is unavailable", err)
	}
	if f.store == nil || f.store.state.StoreID == ([16]byte{}) || f.store.failed != nil {
		unlock()
		return nil, historyError(HistoryUnavailable, "history store is unavailable", f.storeFailure())
	}
	if err := f.pendingHistoryIntentLocked(); err != nil {
		unlock()
		return nil, historyError(HistoryUnavailable, "history operation is blocked by pending recovery", err)
	}
	return unlock, nil
}

func (f *Folder) storeFailure() error {
	if f == nil || f.store == nil {
		return errors.New("folder store is unavailable")
	}
	if f.store.failed != nil {
		return f.store.failed
	}
	return nil
}

func historyReadError(err error) error {
	if errors.Is(err, ErrVersionUnavailable) {
		return historyError(HistoryStale, "history generation is stale", err)
	}
	return historyError(HistoryUnavailable, "history is unavailable", err)
}

// pendingHistoryIntentLocked deliberately only checks for the marker. History
// APIs neither replay an intent nor clean any transaction stage.
func (f *Folder) pendingHistoryIntentLocked() error {
	_, err := os.Lstat(f.intentPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return errors.New("pending transaction intent")
}

type historyCursorKey struct {
	createdAt int64
	id        historyID
}

func encodeHistoryCursor(storeID [16]byte, generation uint64, name string, key historyCursorKey) string {
	payload := make([]byte, historyCursorPayload)
	payload[0] = historyCursorVersion
	binary.BigEndian.PutUint64(payload[1:9], generation)
	copy(payload[9:25], storeID[:])
	filter := sha256.Sum256([]byte(name))
	copy(payload[25:25+sha256.Size], filter[:])
	binary.BigEndian.PutUint64(payload[25+sha256.Size:33+sha256.Size], uint64(key.createdAt))
	copy(payload[33+sha256.Size:], key.id[:])
	mac := hmac.New(sha256.New, storeID[:])
	_, _ = mac.Write(payload)
	return base64.RawURLEncoding.EncodeToString(append(payload, mac.Sum(nil)...))
}

func decodeHistoryCursor(cursor string, storeID [16]byte, generation uint64, name string) (historyCursorKey, error) {
	if cursor == "" {
		return historyCursorKey{}, nil
	}
	if len(cursor) > maxHistoryCursorBytes {
		return historyCursorKey{}, errors.New("history cursor is too large")
	}
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil || len(raw) != historyCursorSize || base64.RawURLEncoding.EncodeToString(raw) != cursor {
		return historyCursorKey{}, errors.New("history cursor is malformed")
	}
	payload := raw[:historyCursorPayload]
	if payload[0] != historyCursorVersion || binary.BigEndian.Uint64(payload[1:9]) != generation {
		return historyCursorKey{}, errors.New("history cursor belongs to another generation")
	}
	if string(payload[9:25]) != string(storeID[:]) {
		return historyCursorKey{}, errors.New("history cursor belongs to another store")
	}
	filter := sha256.Sum256([]byte(name))
	if !hmac.Equal(payload[25:25+sha256.Size], filter[:]) {
		return historyCursorKey{}, errors.New("history cursor belongs to another path filter")
	}
	mac := hmac.New(sha256.New, storeID[:])
	_, _ = mac.Write(payload)
	if !hmac.Equal(raw[historyCursorPayload:], mac.Sum(nil)) {
		return historyCursorKey{}, errors.New("history cursor authentication failed")
	}
	key := historyCursorKey{
		createdAt: int64(binary.BigEndian.Uint64(payload[25+sha256.Size : 33+sha256.Size])),
	}
	copy(key.id[:], payload[33+sha256.Size:])
	if key.createdAt <= 0 || key.id == (historyID{}) {
		return historyCursorKey{}, errors.New("history cursor key is invalid")
	}
	return key, nil
}

// ListHistory returns newest-first entries. Only manifests are read while
// selecting a page; carrier and snapshot bodies are inspected for returned rows.
func (f *Folder) ListHistory(ctx context.Context, generation uint64, name, cursor string, limit int) (HistoryPage, error) {
	page := HistoryPage{Generation: generation, Entries: []HistoryEntry{}}
	if ctx == nil {
		return page, historyErrorf(HistoryInvalid, "context is nil")
	}
	if name != "" && (!validName(name) || historyRootPath(name)) {
		return page, historyErrorf(HistoryInvalid, "history path must be a canonical relative name")
	}
	if limit == 0 {
		limit = defaultHistoryPageLimit
	}
	if limit < 1 || limit > maxHistoryPageLimit {
		return page, historyErrorf(HistoryInvalid, "history limit must be between 1 and %d", maxHistoryPageLimit)
	}
	if len(cursor) > maxHistoryCursorBytes {
		return page, historyErrorf(HistoryInvalid, "history cursor is too large")
	}
	unlock, err := f.lockHistoryRequest(ctx, generation)
	if err != nil {
		return page, err
	}
	defer unlock()

	key, err := decodeHistoryCursor(cursor, f.store.state.StoreID, generation, name)
	if err != nil {
		return page, historyError(HistoryInvalid, "history cursor is invalid", err)
	}
	dir, err := f.openHistoryDir(false)
	if errors.Is(err, os.ErrNotExist) {
		return page, nil
	}
	if err != nil {
		return page, historyError(HistoryUnavailable, "history directory is unavailable", err)
	}
	defer dir.Close()
	manifests, err := f.historyPageManifests(ctx, dir, generation, name)
	if err != nil {
		return page, historyError(HistoryUnavailable, "history manifests are unavailable", err)
	}
	start := sort.Search(len(manifests), func(i int) bool {
		return historyKeyAfter(manifests[i], key)
	})
	if cursor == "" {
		start = 0
	}

	encodedEntries := 0
	for i := start; i < len(manifests); i++ {
		if err := ctx.Err(); err != nil {
			return HistoryPage{Generation: generation, Entries: []HistoryEntry{}}, historyError(HistoryUnavailable, "history request was canceled", err)
		}
		manifest := manifests[i]
		item, inspectErr := f.inspectHistoryItem(dir, manifest)
		if inspectErr != nil {
			return HistoryPage{Generation: generation, Entries: []HistoryEntry{}}, historyError(HistoryUnavailable, "history entry failed validation", inspectErr)
		}
		entry := historyEntryFromItem(item)
		more := i+1 < len(manifests)
		next := ""
		if more {
			next = encodeHistoryCursor(f.store.state.StoreID, generation, name, historyCursorKey{createdAt: manifest.CreatedAt, id: manifest.ID})
		}
		encoded, marshalErr := json.Marshal(entry)
		if marshalErr != nil {
			return HistoryPage{Generation: generation, Entries: []HistoryEntry{}}, historyError(HistoryUnavailable, "history entry cannot be encoded", marshalErr)
		}
		prospectiveSize := historyPageFixedSize(generation, next) + encodedEntries + len(encoded)
		if len(page.Entries) != 0 {
			prospectiveSize++
		}
		if prospectiveSize > maxHistoryPageBytes {
			if len(page.Entries) == 0 {
				return HistoryPage{Generation: generation, Entries: []HistoryEntry{}}, historyErrorf(HistoryUnavailable, "history entry exceeds the page size limit")
			}
			last := manifests[i-1]
			page.NextCursor = encodeHistoryCursor(f.store.state.StoreID, generation, name, historyCursorKey{createdAt: last.CreatedAt, id: last.ID})
			break
		}
		if len(page.Entries) != 0 {
			encodedEntries++
		}
		page.Entries = append(page.Entries, entry)
		encodedEntries += len(encoded)
		page.NextCursor = next
		if len(page.Entries) >= limit {
			break
		}
	}
	if err = ctx.Err(); err != nil {
		return HistoryPage{Generation: generation, Entries: []HistoryEntry{}}, historyError(HistoryUnavailable, "history request was canceled", err)
	}
	if err = f.CheckRead(generation); err != nil {
		return HistoryPage{Generation: generation, Entries: []HistoryEntry{}}, historyReadError(err)
	}
	if err = f.guardRootWithSaveLock(true); err != nil {
		return HistoryPage{Generation: generation, Entries: []HistoryEntry{}}, historyError(HistoryUnavailable, "active root changed during history listing", err)
	}
	if err = verifyHistoryDirStillActive(f, dir); err != nil {
		return HistoryPage{Generation: generation, Entries: []HistoryEntry{}}, historyError(HistoryUnavailable, "history directory changed during listing", err)
	}
	data, err := json.Marshal(page)
	if err != nil {
		return HistoryPage{Generation: generation, Entries: []HistoryEntry{}}, historyError(HistoryUnavailable, "history page cannot be encoded", err)
	}
	if len(data) > maxHistoryPageBytes {
		return HistoryPage{Generation: generation, Entries: []HistoryEntry{}}, historyErrorf(HistoryUnavailable, "history page exceeds the response limit")
	}
	return page, nil
}

func (f *Folder) historyPageManifests(ctx context.Context, dir *os.File, generation uint64, name string) ([]historyManifest, error) {
	if err := validateHistoryDir(dir); err != nil {
		return nil, err
	}
	fd, err := unix.Openat(int(dir.Fd()), ".", dirFlags, 0)
	if err != nil {
		return nil, err
	}
	stream := os.NewFile(uintptr(fd), "history list")
	entries, readErr := stream.ReadDir(-1)
	closeErr := stream.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	manifests := make([]historyManifest, 0, len(entries))
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		leaf := entry.Name()
		if !strings.HasPrefix(leaf, "manifest") {
			continue
		}
		id, err := parseHistoryManifestLeaf(leaf)
		if err != nil {
			return nil, fmt.Errorf("invalid reserved history manifest leaf %q: %w", leaf, err)
		}
		manifest, err := f.readHistoryManifest(dir, id)
		if err != nil {
			return nil, err
		}
		if manifest.Binding != f.binding || manifest.StoreID != f.store.state.StoreID {
			return nil, fmt.Errorf("history manifest %s belongs to another root or store", id)
		}
		if manifest.ConfirmedGeneration > generation {
			return nil, fmt.Errorf("history manifest %s belongs to a future generation", id)
		}
		if manifest.State == "deleting" {
			return nil, fmt.Errorf("history manifest %s has an unresolved deletion", id)
		}
		if manifest.ConfirmedGeneration != generation || (name != "" && manifest.Before.Name != name) {
			continue
		}
		manifests = append(manifests, manifest)
	}
	sort.Slice(manifests, func(i, j int) bool {
		if manifests[i].CreatedAt != manifests[j].CreatedAt {
			return manifests[i].CreatedAt > manifests[j].CreatedAt
		}
		return bytes.Compare(manifests[i].ID[:], manifests[j].ID[:]) < 0
	})
	return manifests, nil
}

func historyKeyAfter(m historyManifest, key historyCursorKey) bool {
	if key.createdAt == 0 {
		return true
	}
	if m.CreatedAt != key.createdAt {
		return m.CreatedAt < key.createdAt
	}
	return bytes.Compare(m.ID[:], key.id[:]) > 0
}

func historyEntryFromItem(item historyItem) HistoryEntry {
	m := item.Manifest
	return HistoryEntry{
		ID: m.ID.String(), Name: m.Before.Name, Event: m.Event,
		CreatedAt: time.Unix(0, m.CreatedAt).UTC().Truncate(time.Second).Format(time.RFC3339),
		Size:      item.CarrierSize, Protected: item.Changed || m.State == "protected-conflict",
		HasSnapshot: m.Snapshot != (captureIdentity{}), Changed: item.Changed,
	}
}

func historyPageFixedSize(generation uint64, cursor string) int {
	return len(`{"generation":`) + len(strconv.FormatUint(generation, 10)) + len(`,"entries":[`) +
		len(`],"next_cursor":`) + len(strconv.Quote(cursor)) + len(`}`)
}

// DeleteHistory deletes exactly one current-generation history ID. Confirmation
// is mandatory. The caller owns no Folder lock; this method acquires
// scanMu -> saveMu before revalidating root/store/generation and running the
// accepted deletion intent fence.
func (f *Folder) DeleteHistory(ctx context.Context, generation uint64, id string, confirm bool) error {
	if ctx == nil {
		return historyErrorf(HistoryInvalid, "context is nil")
	}
	if !confirm {
		return historyErrorf(HistoryInvalid, "history deletion requires explicit confirmation")
	}
	parsedID, err := parseHistoryID(id)
	if err != nil {
		return historyError(HistoryInvalid, "history ID is invalid", err)
	}
	unlock, err := f.lockHistoryRequest(ctx, generation)
	if err != nil {
		return err
	}
	defer unlock()
	if err = ctx.Err(); err != nil {
		return historyError(HistoryUnavailable, "history deletion was canceled", err)
	}
	dir, err := f.openHistoryDir(false)
	if errors.Is(err, os.ErrNotExist) {
		return historyErrorf(HistoryStale, "history ID is no longer available")
	}
	if err != nil {
		return historyError(HistoryUnavailable, "history directory is unavailable", err)
	}
	defer dir.Close()

	cache, _, refreshErr := f.refreshHistoryPolicyLocked(ctx, nil)
	if refreshErr != nil {
		return historyError(HistoryUnavailable, "history inventory is unavailable before deletion", refreshErr)
	}
	if cache == nil {
		return historyErrorf(HistoryUnavailable, "history inventory is unavailable before deletion")
	}
	if _, ok := cache.items[parsedID]; !ok {
		return historyErrorf(HistoryStale, "history ID is no longer available")
	}

	manifest, err := f.readHistoryManifest(dir, parsedID)
	if isHistoryNotExist(err) {
		return historyError(HistoryStale, "history ID is no longer available", err)
	}
	if err != nil {
		return historyError(HistoryUnavailable, "history manifest is unavailable", err)
	}
	if manifest.StoreID != f.store.state.StoreID || manifest.Binding != f.binding ||
		manifest.ConfirmedGeneration != generation || generation != f.confirmedGeneration {
		return historyErrorf(HistoryStale, "history ID belongs to another store, root, or generation")
	}
	if manifest.State != "retained" && manifest.State != "protected-conflict" {
		return historyErrorf(HistoryUnavailable, "history entry has an unresolved operation")
	}
	if err = ctx.Err(); err != nil {
		return historyError(HistoryUnavailable, "history deletion was canceled", err)
	}

	deleteErr := f.deleteHistoryItem(dir, parsedID)
	var allowedMissing map[historyID]struct{}
	if deleteErr == nil {
		allowedMissing = map[historyID]struct{}{parsedID: {}}
	}
	_, _, refreshErr = f.refreshHistoryPolicyLocked(ctx, allowedMissing)
	if refreshErr != nil && !errors.Is(refreshErr, errHistoryDeletePreserved) {
		return historyError(HistoryUnavailable, "history usage could not be reconciled after deletion", refreshErr)
	}
	if deleteErr != nil {
		if errors.Is(deleteErr, errHistoryDeletePreserved) {
			return historyError(HistoryUnavailable, "changed carrier was preserved as protected history", deleteErr)
		}
		return historyError(HistoryUnavailable, "history deletion did not complete durably", deleteErr)
	}
	if refreshErr != nil {
		return historyError(HistoryUnavailable, "history deletion recovery preserved changed data", refreshErr)
	}
	if err = ctx.Err(); err != nil {
		return historyError(HistoryUnavailable, "history deletion completed but the request was canceled before confirmation", err)
	}
	return nil
}
