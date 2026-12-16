package folder

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"

	"golang.org/x/sys/unix"
)

// stagedApply owns private staged payloads and pinned local descriptors. It has
// no authority to mutate user names or publish an index. Close/rebind callers
// must drain ApplyRemote, as they already do for downloads.
type stagedPayload struct {
	name         string
	parent       *os.File
	leaf         string
	identity     *os.File
	transferable bool
	transferred  bool
}

func (s *stagedPayload) close() error {
	return s.closeOwned(true)
}

func (s *stagedPayload) closeAfterApply(f *Folder) error {
	return s.closeOwned(!s.pendingTransferIntent(f))
}

func (s *stagedPayload) closeOwned(remove bool) error {
	if s == nil {
		return nil
	}
	var err error
	if remove && s.parent != nil {
		err = removeHistoryClone(s.parent, s.leaf, s.identity)
	}
	if s.identity != nil {
		err = errors.Join(err, s.identity.Close())
		s.identity = nil
	}
	if s.parent != nil {
		err = errors.Join(err, s.parent.Close())
		s.parent = nil
	}
	return err
}

// pendingTransferIntent keeps a moved private stage alive only when a durable
// group intent names this exact leaf and inode. A malformed or unreadable intent
// is ambiguous, so cleanup must not remove the possible recovery input.
func (s *stagedPayload) pendingTransferIntent(f *Folder) bool {
	if s == nil || !s.transferred || f == nil {
		return false
	}
	data, err := os.ReadFile(f.intentPath())
	if errors.Is(err, os.ErrNotExist) {
		return false
	}
	if err != nil {
		return true
	}
	var intent groupIntent
	if json.Unmarshal(data, &intent) != nil {
		return true
	}
	dev, ino, err := fileDevice(s.identity)
	if err != nil {
		return true
	}
	want := captureIdentity{Device: f.deviceMap().device(dev), Inode: ino}
	for _, entry := range intent.Entries {
		if entry.Tmp == s.name && entry.IncomingIdentity == want {
			return true
		}
	}
	return false
}

// openVerifiedSource checks the pinned leaf before opening it, verifies that the
// opened descriptor is the owned inode, and hashes that descriptor against the
// accepted remote record. The identity descriptor may be write-only.
func (s *stagedPayload) openVerifiedSource(hash string, size int64) (*os.File, error) {
	if s == nil || s.parent == nil || s.identity == nil {
		return nil, errCloneChanged
	}
	if err := verifyCloneLeaf(s.parent, s.leaf, s.identity); err != nil {
		return nil, err
	}
	source, err := openRegularAt(s.parent, s.leaf, unix.O_RDWR, 0)
	if err != nil {
		return nil, err
	}
	expected, err := s.identity.Stat()
	if err == nil {
		var actual os.FileInfo
		actual, err = source.Stat()
		if err == nil && !os.SameFile(expected, actual) {
			err = errCloneChanged
		}
	}
	if err == nil {
		_, err = source.Seek(0, 0)
	}
	if err == nil {
		var got string
		var info os.FileInfo
		got, info, _, err = stableHash(source)
		if err == nil && (!strings.EqualFold(got, hash) || info.Size() != size) {
			err = errCloneChanged
		}
	}
	if err == nil {
		err = verifyCloneLeaf(s.parent, s.leaf, s.identity)
	}
	if err == nil {
		_, err = source.Seek(0, 0)
	}
	if err != nil {
		_ = source.Close()
		return nil, err
	}
	return source, nil
}

// transferTo moves only an exclusive private inode. Unsupported rename features
// and cross-device moves select the safe copy path; identity changes, collisions,
// and ordinary I/O errors remain hard failures.
func (s *stagedPayload) transferTo(parent *os.File, leaf, name string, rename func(*os.File, string, *os.File, string) error) (bool, error) {
	if s == nil || !s.transferable || s.parent == nil || s.identity == nil {
		return false, nil
	}
	var stat unix.Stat_t
	if err := unix.Fstat(int(s.identity.Fd()), &stat); err != nil {
		return false, err
	}
	if stat.Nlink != 1 {
		return false, nil
	}
	if err := verifyCloneLeaf(s.parent, s.leaf, s.identity); err != nil {
		return false, err
	}
	newParent, err := duplicateCloseOnExec(parent)
	if err != nil {
		return false, err
	}
	if rename == nil {
		rename = renameNoReplace
	}
	oldParent, oldLeaf := s.parent, s.leaf
	err = rename(oldParent, oldLeaf, parent, leaf)
	if err != nil {
		sourceErr := verifyCloneLeaf(oldParent, oldLeaf, s.identity)
		targetMatches := verifyCloneLeaf(parent, leaf, s.identity) == nil
		sourceAbsent := historyCloneLeafAbsent(oldParent, oldLeaf) == nil
		if sourceAbsent && targetMatches {
			s.parent, s.leaf, s.name, s.transferred = newParent, leaf, name, true
			_ = oldParent.Close()
			return true, nil
		}
		if sourceErr != nil {
			_ = newParent.Close()
			return false, sourceErr
		}
		if historyCloneLeafAbsent(parent, leaf) == nil && transferUnsupported(err) {
			_ = newParent.Close()
			return false, nil
		}
		_ = newParent.Close()
		return false, err
	}
	s.parent, s.leaf, s.name, s.transferred = newParent, leaf, name, true
	_ = oldParent.Close()
	if err := verifyCloneLeaf(s.parent, s.leaf, s.identity); err != nil {
		return true, err
	}
	return true, nil
}

func transferUnsupported(err error) bool {
	return errors.Is(err, unix.EXDEV) || errors.Is(err, unix.EOPNOTSUPP) ||
		errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.ENOSYS)
}

func fileLinkCount(file *os.File) (uint64, error) {
	var stat unix.Stat_t
	if err := unix.Fstat(int(file.Fd()), &stat); err != nil {
		return 0, err
	}
	return uint64(stat.Nlink), nil
}

func verifyIncomingFile(file *os.File, hash string, size int64, executable bool) (os.FileInfo, error) {
	if file == nil || size < 0 {
		return nil, errCloneChanged
	}
	if _, err := file.Seek(0, 0); err != nil {
		return nil, err
	}
	got, info, _, err := stableHash(file)
	if err != nil {
		return nil, err
	}
	if !strings.EqualFold(got, hash) || info.Size() != size || (info.Mode().Perm()&0100 != 0) != executable {
		return nil, errCloneChanged
	}
	return info, nil
}

type stagedApply struct {
	tmp, disk, hash string
	root            *rootFS
	tmpOwner        *stagedPayload
	local           *os.File
	info            os.FileInfo
	history         *historyTicket
	reservation     *historyReservationReceipt
}

func (s *stagedApply) close(f *Folder) {
	if s.local != nil {
		_ = s.local.Close()
	}
	if s.history != nil {
		s.history.close(f)
	}
	f.releaseHistoryReservation(s.reservation)
	if s.tmpOwner != nil {
		_ = s.tmpOwner.closeAfterApply(f)
		s.tmpOwner = nil
	}
	if s.root != nil {
		_ = s.root.Close()
		s.root = nil
	}
}

func (f *Folder) pinRoot() (*rootFS, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.root == nil || f.root.root == nil {
		return nil, errLocalChanged
	}
	return f.root.duplicate()
}

// stageApply performs network and pre-intent hashing without scanMu/saveMu/mu.
// The forecast is never authoritative: applyOne repeats decide after staging.
func (f *Folder) stageApply(ctx context.Context, st step, fetch Fetcher) (_ *stagedApply, err error) {
	s := &stagedApply{disk: st.r.Name}
	defer func() {
		if err != nil {
			s.close(f)
		}
	}()
	s.root, err = f.pinRoot()
	if err != nil {
		return nil, err
	}
	if st.act != mergeOnly && st.needsDownload() {
		s.tmpOwner, err = f.downloadOrReuse(ctx, s.root, st.r, fetch)
		if err != nil {
			return nil, err
		}
		s.tmp = s.tmpOwner.name
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	live := false
	if l := f.files[st.r.Name]; l != nil {
		s.disk, live = l.diskPath(), !l.Deleted
	}
	f.mu.Unlock()
	if !validDisk(st.r.Name, s.disk) {
		return nil, errLocalChanged
	}
	if live {
		s.local, err = s.root.openRead(s.disk)
		if err != nil {
			return nil, err
		}
		s.hash, s.info, _, err = stableHash(s.local)
		if err != nil {
			return nil, err
		}
		if st.history != nil {
			s.history, err = f.stageHistorySnapshot(st, s.disk, s.hash, s.local, s.info)
			if err != nil {
				return nil, err
			}
		}
	}
	return s, nil
}
