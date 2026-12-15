package folder

import (
	"context"
	"errors"
	"os"
)

// stagedApply owns only private downloads and pinned local descriptors. It has
// no authority to mutate user names or publish an index. Close/rebind callers
// must drain ApplyRemote, as they already do for downloads.
type stagedPayload struct {
	name     string
	parent   *os.File
	leaf     string
	identity *os.File
}

func (s *stagedPayload) close() error {
	if s == nil {
		return nil
	}
	var err error
	if s.parent != nil {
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
		_ = s.tmpOwner.close()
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
