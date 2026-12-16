package folder

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"strings"

	"golang.org/x/sys/unix"
)

const (
	historyDir          = ".sharedir-history"
	historyOwnerFile    = "owner.json"
	historyOwnerVersion = 1
	maxHistoryOwnerSize = 4096
)

type historyOwner struct {
	Version int         `json:"version"`
	Binding rootBinding `json:"binding"`
	Device  uint64      `json:"device"`
	Inode   uint64      `json:"inode"`
	// Volume records the verified volume UUID of the epoch that created the
	// history. Empty means the marker predates UUID evidence; such history can
	// only be gated by the binding itself.
	Volume string `json:"volume,omitempty"`
}

func historyCollision(format string, args ...any) error {
	return &RootError{Code: "history_collision", Message: fmt.Sprintf(format, args...)}
}

// historyRootPath reserves only the root-level history namespace. Nested user
// directories with the same name remain ordinary synchronized content.
func historyRootPath(name string) bool {
	clean := strings.TrimPrefix(path.Clean(name), "./")
	if clean == "" || clean == "." || clean == "/" {
		return false
	}
	first := clean
	if i := strings.IndexByte(clean, '/'); i >= 0 {
		first = clean[:i]
	}
	return strings.EqualFold(first, historyDir)
}

// openHistoryDir requires a stable root binding and no Folder mutex. The caller
// owns the returned descriptor. It never creates on false and never repairs an
// existing name; each open validates the path, marker and device/inode tuple.
func (f *Folder) openHistoryDir(create bool) (*os.File, error) {
	if f == nil || f.root == nil || f.root.root == nil {
		return nil, errors.New("history root unavailable")
	}
	binding, err := bindingOf(f.root, f.Root)
	if err != nil {
		return nil, err
	}
	dir, err := f.root.openDir(historyDir, false)
	if err == nil {
		if policy := f.historyPolicyState(); policy != nil {
			policy.invalidateNoHistoryDirectory()
		}
		return f.validateHistoryDir(dir, binding)
	}
	if !errors.Is(err, os.ErrNotExist) {
		if policy := f.historyPolicyState(); policy != nil {
			policy.invalidateNoHistoryDirectory()
		}
		return nil, historyCollision("reserved %s name is not an owned directory: %v", historyDir, err)
	}
	alias, aliasErr := f.historyAliasExists()
	if aliasErr != nil {
		if policy := f.historyPolicyState(); policy != nil {
			policy.invalidateNoHistoryDirectory()
		}
		return nil, historyCollision("cannot verify reserved %s name: %v", historyDir, aliasErr)
	}
	if alias {
		if policy := f.historyPolicyState(); policy != nil {
			policy.invalidateNoHistoryDirectory()
		}
		return nil, historyCollision("root contains a case-insensitive alias of reserved %s; it was left untouched", historyDir)
	}
	if !create {
		return nil, fmt.Errorf("%s: %w", historyDir, os.ErrNotExist)
	}
	if err = unix.Mkdirat(int(f.root.root.Fd()), historyDir, 0o700); err != nil {
		if !errors.Is(err, unix.EEXIST) {
			return nil, err
		}
		// Another creator won the exclusive name. Accept only a fully validated
		// marker for this exact root; never repair or adopt a partial directory.
		dir, err = f.root.openDir(historyDir, false)
		if err != nil {
			return nil, historyCollision("reserved %s name appeared without a valid directory: %v", historyDir, err)
		}
		if policy := f.historyPolicyState(); policy != nil {
			policy.invalidateNoHistoryDirectory()
		}
		return f.validateHistoryDir(dir, binding)
	}
	if policy := f.historyPolicyState(); policy != nil {
		policy.invalidateNoHistoryDirectory()
	}
	dir, err = f.root.openDir(historyDir, false)
	if err != nil {
		return nil, historyCollision("created %s could not be reopened safely: %v", historyDir, err)
	}
	if err = f.writeHistoryOwner(dir, binding); err != nil {
		_ = dir.Close()
		return nil, historyCollision("could not establish durable ownership for %s; the name was left untouched: %v", historyDir, err)
	}
	if err = dir.Close(); err != nil {
		return nil, historyCollision("could not close newly initialized %s: %v", historyDir, err)
	}
	// Reopen through the pinned root after creation; the returned descriptor is
	// never the initializer's handle and is validated by the same strict path.
	dir, err = f.root.openDir(historyDir, false)
	if err != nil {
		return nil, historyCollision("created %s was replaced before validation: %v", historyDir, err)
	}
	return f.validateHistoryDir(dir, binding)
}

func (f *Folder) historyAliasExists() (bool, error) {
	root, err := f.root.openDir(".", false)
	if err != nil {
		return false, err
	}
	defer root.Close()
	entries, err := root.ReadDir(-1)
	if err != nil {
		return false, err
	}
	for _, entry := range entries {
		if entry.Name() != historyDir && strings.EqualFold(entry.Name(), historyDir) {
			return true, nil
		}
	}
	return false, nil
}

func (f *Folder) writeHistoryOwner(dir *os.File, binding rootBinding) error {
	var st unix.Stat_t
	if err := unix.Fstat(int(dir.Fd()), &st); err != nil {
		return err
	}
	if st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Mode&0o7777 != 0o700 || f.root.device(uint64(st.Dev)) != binding.Device {
		return historyCollision("new %s directory has unsafe mode or device", historyDir)
	}
	owner := historyOwner{Version: historyOwnerVersion, Binding: binding, Device: f.root.device(uint64(st.Dev)), Inode: uint64(st.Ino), Volume: f.rootIdentity().volume}
	data, err := json.Marshal(owner)
	if err != nil {
		return err
	}
	file, err := openRegularAt(dir, historyOwnerFile, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	written, writeErr := f.persistHooks.write("history-owner", historyOwnerFile, file, data)
	if writeErr == nil && written != len(data) {
		writeErr = io.ErrShortWrite
	}
	if writeErr == nil {
		writeErr = f.persistHooks.durableFile(file, "history-owner")
	}
	if writeErr == nil {
		var ownerStat unix.Stat_t
		if err = unix.Fstat(int(file.Fd()), &ownerStat); err != nil {
			writeErr = err
		} else if ownerStat.Mode&unix.S_IFMT != unix.S_IFREG || ownerStat.Mode&0o7777 != 0o600 || f.root.device(uint64(ownerStat.Dev)) != binding.Device {
			writeErr = historyCollision("new %s owner marker has unsafe mode or device", historyDir)
		}
	}
	closeErr := file.Close()
	if writeErr == nil {
		writeErr = closeErr
	}
	if writeErr != nil {
		return writeErr
	}
	if err = f.persistHooks.fsyncOnly(dir, "history-owner"); err != nil {
		return err
	}
	return f.persistHooks.fsyncOnly(f.root.root, "history-owner")
}

func (f *Folder) validateHistoryDir(dir *os.File, binding rootBinding) (*os.File, error) {
	owned := false
	defer func() {
		if !owned {
			_ = dir.Close()
		}
	}()
	var rootStat, dirStat, namedDir unix.Stat_t
	if err := unix.Fstat(int(f.root.root.Fd()), &rootStat); err != nil {
		return nil, historyCollision("cannot verify root identity for %s: %v", historyDir, err)
	}
	if err := unix.Fstat(int(dir.Fd()), &dirStat); err != nil {
		return nil, historyCollision("cannot verify %s identity: %v", historyDir, err)
	}
	if dirStat.Mode&unix.S_IFMT != unix.S_IFDIR || dirStat.Mode&0o7777 != 0o700 || dirStat.Dev != rootStat.Dev {
		return nil, historyCollision("%s has an unsafe type, mode or device; it was left untouched", historyDir)
	}
	if err := unix.Fstatat(int(f.root.root.Fd()), historyDir, &namedDir, unix.AT_SYMLINK_NOFOLLOW); err != nil ||
		namedDir.Mode&unix.S_IFMT != unix.S_IFDIR || namedDir.Dev != dirStat.Dev || namedDir.Ino != dirStat.Ino {
		return nil, historyCollision("%s was replaced or is not a no-follow directory; it was left untouched", historyDir)
	}
	ownerFile, err := openRegularAt(dir, historyOwnerFile, unix.O_RDONLY, 0)
	if err != nil {
		return nil, historyCollision("%s has no valid regular owner marker; it was left untouched: %v", historyDir, err)
	}
	defer ownerFile.Close()
	var ownerStat, namedOwner unix.Stat_t
	if err = unix.Fstat(int(ownerFile.Fd()), &ownerStat); err != nil {
		return nil, historyCollision("cannot verify %s owner marker: %v", historyDir, err)
	}
	if ownerStat.Mode&unix.S_IFMT != unix.S_IFREG || ownerStat.Mode&0o7777 != 0o600 || ownerStat.Dev != rootStat.Dev || ownerStat.Size < 0 || ownerStat.Size > maxHistoryOwnerSize {
		return nil, historyCollision("%s owner marker has an unsafe type, mode, device or size", historyDir)
	}
	data, err := io.ReadAll(io.LimitReader(ownerFile, maxHistoryOwnerSize+1))
	if err != nil || len(data) > maxHistoryOwnerSize {
		return nil, historyCollision("cannot read a bounded %s owner marker: %v", historyDir, err)
	}
	var owner historyOwner
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(&owner); err != nil {
		return nil, historyCollision("%s owner marker is malformed: %v", historyDir, err)
	}
	var trailing any
	if err = decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, historyCollision("%s owner marker has trailing or malformed data", historyDir)
	}
	if owner.Version != historyOwnerVersion || owner.Binding != binding || owner.Device != f.root.device(uint64(dirStat.Dev)) || owner.Inode != uint64(dirStat.Ino) {
		return nil, historyCollision("%s owner marker does not bind this root and directory", historyDir)
	}
	// A different volume can reuse the recorded device number and the root
	// inode; the marker's volume keeps its history from being inherited.
	if owner.Volume != "" && owner.Volume != f.rootIdentity().volume {
		return nil, historyCollision("%s owner marker belongs to another volume", historyDir)
	}
	if err = unix.Fstatat(int(dir.Fd()), historyOwnerFile, &namedOwner, unix.AT_SYMLINK_NOFOLLOW); err != nil ||
		namedOwner.Mode&unix.S_IFMT != unix.S_IFREG || namedOwner.Dev != ownerStat.Dev || namedOwner.Ino != ownerStat.Ino {
		return nil, historyCollision("%s owner marker was replaced during validation", historyDir)
	}
	if err = unix.Fstatat(int(f.root.root.Fd()), historyDir, &namedDir, unix.AT_SYMLINK_NOFOLLOW); err != nil ||
		namedDir.Mode&unix.S_IFMT != unix.S_IFDIR || namedDir.Dev != dirStat.Dev || namedDir.Ino != dirStat.Ino {
		return nil, historyCollision("%s directory was replaced during validation", historyDir)
	}
	owned = true
	return dir, nil
}

// validateHistoryRoot is a scan/open boundary check, not a per-file guard.
// A previously indexed entry in the reserved namespace is also a collision:
// filtering it would otherwise silently hide user data from the old index.
func (f *Folder) validateHistoryRoot() error {
	dir, err := f.openHistoryDir(false)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if dir != nil {
		if err = dir.Close(); err != nil {
			return historyCollision("cannot close validated %s directory: %v", historyDir, err)
		}
		// On case-sensitive volumes a second, user-owned spelling can
		// coexist with the private directory. Never silently ignore it.
		alias, aliasErr := f.historyAliasExists()
		if aliasErr != nil {
			return historyCollision("cannot verify reserved %s name: %v", historyDir, aliasErr)
		}
		if alias {
			return historyCollision("root contains a case-insensitive alias of reserved %s; it was left untouched", historyDir)
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for name := range f.files {
		if historyRootPath(name) {
			return historyCollision("index contains previously tracked user data in reserved namespace %q", name)
		}
	}
	return nil
}

func (f *Folder) observeInitialNoHistoryDirectory() {
	policy := f.historyPolicyState()
	if policy == nil {
		return
	}
	dir, err := f.openHistoryDir(false)
	if dir != nil {
		_ = dir.Close()
		return
	}
	if !errors.Is(err, os.ErrNotExist) {
		return
	}
	f.saveMu.Lock()
	key, keyErr := f.historyPolicyKeyLocked()
	f.saveMu.Unlock()
	if keyErr == nil {
		policy.markNoHistoryDirectory(key)
	}
}

func (f *Folder) validateHistoryCandidate(identity rootIdentity) error {
	current, err := openRootFS(f.Root)
	if err != nil {
		return ErrScanPending
	}
	_, now, err := verifyRoot(current, identity)
	closeErr := current.Close()
	held, heldErr := confirmRoot(f.root, identity)
	if err != nil || closeErr != nil || heldErr != nil || !now || !held {
		return ErrScanPending
	}
	return f.validateHistoryRoot()
}

func (f *Folder) latchHistoryCollision(err error) error {
	var rootErr *RootError
	if !errors.As(err, &rootErr) || rootErr.Code != "history_collision" {
		return err
	}
	return f.blockRoot("history_collision", rootErr.Message)
}

func (f *Folder) latchHistoryStageAmbiguous(err error) error {
	var rootErr *RootError
	if !errors.As(err, &rootErr) || rootErr.Code != "history_stage_ambiguous" {
		return err
	}
	blocked := f.blockRoot(rootErr.Code, rootErr.Message)
	var saved *RootError
	if errors.As(blocked, &saved) && saved.Code == rootErr.Code {
		return nil
	}
	return blocked
}

func (f *Folder) historyBlocked() bool {
	blocked := f.Blocked()
	return blocked != nil && (blocked.Code == "history_collision" || blocked.Code == "history_stage_ambiguous")
}
