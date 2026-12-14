package folder

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

const historyManifestSchema uint32 = 1

const maxHistoryManifestSize = 4 << 20

type historyID [16]byte

func newHistoryID() (historyID, error) {
	for {
		var id historyID
		if _, err := rand.Read(id[:]); err != nil {
			return historyID{}, err
		}
		if id != (historyID{}) {
			return id, nil
		}
	}
}

func (id historyID) String() string { return hex.EncodeToString(id[:]) }

func parseHistoryID(s string) (historyID, error) {
	var id historyID
	if len(s) != hex.EncodedLen(len(id)) {
		return id, fmt.Errorf("invalid history ID")
	}
	if _, err := hex.Decode(id[:], []byte(s)); err != nil || id.String() != s {
		return historyID{}, fmt.Errorf("invalid history ID")
	}
	return id, nil
}

func (id historyID) carrierLeaf() string  { return "carrier-" + id.String() }
func (id historyID) snapshotLeaf() string { return "snapshot-" + id.String() }
func (id historyID) stageLeaf() string    { return "stage-" + id.String() }
func (id historyID) manifestLeaf() string { return "manifest-" + id.String() + ".json" }

type historyManifest struct {
	Schema              uint32
	ID                  historyID
	StoreID             [16]byte
	TxID                [16]byte
	Ordinal             int
	Binding             rootBinding
	ConfirmedGeneration uint64
	Before              FileInfo
	Event               string
	CreatedAt           int64
	Carrier             captureIdentity
	Snapshot            captureIdentity
	State               string
}

type historyManifestJSON struct {
	Schema              uint32                     `json:"schema"`
	ID                  string                     `json:"id"`
	StoreID             [16]byte                   `json:"store_id"`
	TxID                [16]byte                   `json:"tx_id"`
	Ordinal             int                        `json:"ordinal"`
	Binding             rootBinding                `json:"binding"`
	ConfirmedGeneration uint64                     `json:"confirmed_generation"`
	Before              historyFileInfoJSON        `json:"before"`
	Event               string                     `json:"event"`
	CreatedAt           int64                      `json:"created_at"`
	Carrier             historyCaptureIdentityJSON `json:"carrier"`
	Snapshot            historyCaptureIdentityJSON `json:"snapshot"`
	State               string                     `json:"state"`
}

// Keep every local FileInfo value explicit in the private manifest. In particular,
// Disk and the zero-valued flags are not lost to FileInfo's omitempty tags.
type historyFileInfoJSON struct {
	Name           string `json:"name"`
	Size           int64  `json:"size"`
	ModTime        int64  `json:"mtime"`
	Exec           bool   `json:"exec"`
	Hash           string `json:"hash"`
	Deleted        bool   `json:"deleted"`
	Version        Vector `json:"version"`
	Disk           string `json:"disk"`
	StoreDeletedAt int64  `json:"store_deleted_at"`
}

type historyCaptureIdentityJSON struct {
	Device uint64 `json:"device"`
	Inode  uint64 `json:"inode"`
}

func historyFileInfoFrom(fi FileInfo) historyFileInfoJSON {
	return historyFileInfoJSON{
		Name: fi.Name, Size: fi.Size, ModTime: fi.ModTime, Exec: fi.Exec,
		Hash: fi.Hash, Deleted: fi.Deleted, Version: fi.Version, Disk: fi.Disk,
		StoreDeletedAt: fi.StoreDeletedAt,
	}
}

func (fi historyFileInfoJSON) fileInfo() FileInfo {
	return FileInfo{
		Name: fi.Name, Size: fi.Size, ModTime: fi.ModTime, Exec: fi.Exec,
		Hash: fi.Hash, Deleted: fi.Deleted, Version: fi.Version, Disk: fi.Disk,
		StoreDeletedAt: fi.StoreDeletedAt,
	}
}

func historyIdentityJSON(identity captureIdentity) historyCaptureIdentityJSON {
	return historyCaptureIdentityJSON{Device: identity.Device, Inode: identity.Inode}
}

func (identity historyCaptureIdentityJSON) captureIdentity() captureIdentity {
	return captureIdentity{Device: identity.Device, Inode: identity.Inode}
}

func historyManifestToJSON(m historyManifest) historyManifestJSON {
	return historyManifestJSON{
		Schema: m.Schema, ID: m.ID.String(), StoreID: m.StoreID, TxID: m.TxID,
		Ordinal: m.Ordinal, Binding: m.Binding, ConfirmedGeneration: m.ConfirmedGeneration,
		Before: historyFileInfoFrom(m.Before), Event: m.Event, CreatedAt: m.CreatedAt,
		Carrier: historyIdentityJSON(m.Carrier), Snapshot: historyIdentityJSON(m.Snapshot), State: m.State,
	}
}

func historyManifestFromJSON(dto historyManifestJSON) (historyManifest, error) {
	id, err := parseHistoryID(dto.ID)
	if err != nil {
		return historyManifest{}, err
	}
	return historyManifest{
		Schema: dto.Schema, ID: id, StoreID: dto.StoreID, TxID: dto.TxID,
		Ordinal: dto.Ordinal, Binding: dto.Binding, ConfirmedGeneration: dto.ConfirmedGeneration,
		Before: dto.Before.fileInfo(), Event: dto.Event, CreatedAt: dto.CreatedAt,
		Carrier: dto.Carrier.captureIdentity(), Snapshot: dto.Snapshot.captureIdentity(), State: dto.State,
	}, nil
}

func (m historyManifest) validate() error {
	if m.Schema != historyManifestSchema || m.ID == (historyID{}) || m.StoreID == ([16]byte{}) || m.TxID == ([16]byte{}) {
		return fmt.Errorf("invalid history manifest identity or schema")
	}
	// A newly bound root has generation zero until its first confirmation.
	if m.Ordinal < 0 || m.CreatedAt <= 0 {
		return fmt.Errorf("invalid history manifest transaction position")
	}
	if m.Binding.Path == "" || !filepath.IsAbs(m.Binding.Path) || filepath.Clean(m.Binding.Path) != m.Binding.Path || strings.ContainsRune(m.Binding.Path, '\x00') || m.Binding.Device == 0 || m.Binding.Inode == 0 {
		return fmt.Errorf("invalid history manifest root binding")
	}
	if !validDisk(m.Before.Name, m.Before.Disk) || m.Before.Deleted || m.Before.Size < 0 || !validSHA256(m.Before.Hash) || strings.ToLower(m.Before.Hash) != m.Before.Hash || m.Before.StoreDeletedAt < 0 {
		return fmt.Errorf("invalid history manifest source record")
	}
	for peer, counter := range m.Before.Version {
		if peer == "" || !utf8.ValidString(peer) || strings.ContainsRune(peer, '\x00') || counter == 0 {
			return fmt.Errorf("invalid history manifest version vector")
		}
	}
	if m.Carrier.Device != m.Binding.Device || m.Carrier.Inode == 0 {
		return fmt.Errorf("invalid history manifest carrier identity")
	}
	if m.Snapshot != (captureIdentity{}) && (m.Snapshot.Device != m.Binding.Device || m.Snapshot.Inode == 0 || m.Snapshot == m.Carrier) {
		return fmt.Errorf("invalid history manifest snapshot identity")
	}
	if m.Event != "deleted" && m.Event != "replaced" {
		return fmt.Errorf("invalid history manifest event")
	}
	if m.State != "retained" && m.State != "protected-conflict" && m.State != "deleting" {
		return fmt.Errorf("invalid history manifest state")
	}
	return nil
}

func (f *Folder) readHistoryManifest(dir *os.File, id historyID) (historyManifest, error) {
	if id == (historyID{}) {
		return historyManifest{}, fmt.Errorf("zero history ID")
	}
	if err := validateHistoryDir(dir); err != nil {
		return historyManifest{}, err
	}
	file, err := openRegularAt(dir, id.manifestLeaf(), unix.O_RDONLY, 0)
	if err != nil {
		return historyManifest{}, fmt.Errorf("open history manifest: %w", err)
	}
	data, readErr := io.ReadAll(io.LimitReader(file, maxHistoryManifestSize+1))
	closeErr := file.Close()
	if readErr != nil {
		return historyManifest{}, readErr
	}
	if closeErr != nil {
		return historyManifest{}, closeErr
	}
	if len(data) > maxHistoryManifestSize {
		return historyManifest{}, fmt.Errorf("history manifest is too large")
	}
	var dto historyManifestJSON
	if !utf8.Valid(data) {
		return historyManifest{}, fmt.Errorf("history manifest is not valid UTF-8")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&dto); err != nil {
		return historyManifest{}, fmt.Errorf("decode history manifest: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return historyManifest{}, fmt.Errorf("trailing history manifest data")
		}
		return historyManifest{}, fmt.Errorf("decode trailing history manifest data: %w", err)
	}
	m, err := historyManifestFromJSON(dto)
	if err != nil {
		return historyManifest{}, err
	}
	if err = m.validate(); err != nil {
		return historyManifest{}, err
	}
	if m.ID != id {
		return historyManifest{}, fmt.Errorf("history manifest ID does not match its leaf")
	}
	return m, nil
}

func (f *Folder) writeHistoryManifest(dir *os.File, m historyManifest) error {
	if err := m.validate(); err != nil {
		return err
	}
	if err := validateHistoryDir(dir); err != nil {
		return err
	}
	if existing, err := f.readHistoryManifest(dir, m.ID); err == nil {
		if !reflect.DeepEqual(existing, m) {
			return fmt.Errorf("history manifest %s already contains different metadata", m.ID)
		}
		return f.syncHistoryDirectory(dir)
	} else if !isHistoryNotExist(err) {
		return err
	}

	tempLeaf, err := f.writeHistoryManifestTemp(dir, m)
	if err != nil {
		return err
	}
	defer unix.Unlinkat(int(dir.Fd()), tempLeaf, 0)
	leaf := m.ID.manifestLeaf()
	if err := renameNoReplace(dir, tempLeaf, dir, leaf); err != nil {
		if errors.Is(err, unix.EEXIST) {
			existing, readErr := f.readHistoryManifest(dir, m.ID)
			if readErr == nil && reflect.DeepEqual(existing, m) {
				return f.syncHistoryDirectory(dir)
			}
			if readErr != nil {
				return readErr
			}
			return fmt.Errorf("history manifest %s already contains different metadata", m.ID)
		}
		return err
	}
	return f.syncHistoryDirectory(dir)
}

// replaceHistoryManifest only permits a serialized state change. The caller must
// hold the history-store serialization lock around this read/replace sequence.
func (f *Folder) replaceHistoryManifest(dir *os.File, old, next historyManifest) error {
	if err := old.validate(); err != nil {
		return err
	}
	if err := next.validate(); err != nil {
		return err
	}
	oldIdentity, nextIdentity := old, next
	oldIdentity.State, nextIdentity.State = "", ""
	if old.ID != next.ID || !reflect.DeepEqual(oldIdentity, nextIdentity) {
		return fmt.Errorf("history manifest replacement changes immutable metadata")
	}
	if err := validateHistoryDir(dir); err != nil {
		return err
	}
	current, err := f.readHistoryManifest(dir, old.ID)
	if err != nil {
		return err
	}
	if reflect.DeepEqual(current, next) {
		return f.syncHistoryDirectory(dir)
	}
	if !reflect.DeepEqual(current, old) {
		return fmt.Errorf("stale history manifest state")
	}

	tempLeaf, err := f.writeHistoryManifestTemp(dir, next)
	if err != nil {
		return err
	}
	defer unix.Unlinkat(int(dir.Fd()), tempLeaf, 0)
	current, err = f.readHistoryManifest(dir, old.ID)
	if err != nil {
		return err
	}
	if reflect.DeepEqual(current, next) {
		return f.syncHistoryDirectory(dir)
	}
	if !reflect.DeepEqual(current, old) {
		return fmt.Errorf("stale history manifest state")
	}
	if err = unix.Renameat(int(dir.Fd()), tempLeaf, int(dir.Fd()), old.ID.manifestLeaf()); err != nil {
		return err
	}
	return f.syncHistoryDirectory(dir)
}

func (f *Folder) writeHistoryManifestTemp(dir *os.File, m historyManifest) (string, error) {
	tempID, err := newHistoryID()
	if err != nil {
		return "", err
	}
	tempLeaf := ".history-manifest-" + m.ID.String() + "-" + tempID.String() + ".tmp"
	file, err := openRegularAt(dir, tempLeaf, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL, 0o600)
	if err != nil {
		return "", err
	}
	closed, installed := false, false
	defer func() {
		if !closed {
			_ = file.Close()
		}
		if !installed {
			_ = unix.Unlinkat(int(dir.Fd()), tempLeaf, 0)
		}
	}()

	dto := historyManifestToJSON(m)
	marshal := f.persistHooks.marshal
	if marshal == nil {
		marshal = json.Marshal
	}
	data, err := marshal(dto)
	if err != nil {
		return "", err
	}
	if len(data) > maxHistoryManifestSize {
		return "", fmt.Errorf("history manifest is too large")
	}
	n, err := f.persistHooks.write("history-manifest", tempLeaf, file, data)
	if err != nil {
		return "", err
	}
	if n != len(data) {
		return "", io.ErrShortWrite
	}
	if err = f.persistHooks.durableFile(file, "history-manifest"); err != nil {
		return "", err
	}
	if err = file.Close(); err != nil {
		closed = true
		return "", err
	}
	closed = true
	installed = true
	return tempLeaf, nil
}

func (f *Folder) syncHistoryDirectory(dir *os.File) error {
	if f.persistHooks.syncDir != nil {
		return f.persistHooks.syncDir(dir)
	}
	return f.persistHooks.fsyncOnly(dir, "history-manifest")
}

func validateHistoryDir(dir *os.File) error {
	if dir == nil {
		return fmt.Errorf("nil history directory")
	}
	info, err := dir.Stat()
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("history manifest parent is not a directory")
	}
	return nil
}

func isHistoryNotExist(err error) bool {
	return errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOENT)
}
