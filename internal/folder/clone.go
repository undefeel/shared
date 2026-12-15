package folder

import (
	"errors"
	"golang.org/x/sys/unix"
	"io"
	"os"
)

// cloneInto copies exactly size bytes and rejects a source whose length differs.
func cloneInto(src, dst *os.File, size int64) error {
	return cloneIntoWith(src, dst, size, platformClone)
}

func cloneIntoWith(src, dst *os.File, size int64, clone func(*os.File, *os.File) error) error {
	return cloneIntoWithAccounting(src, dst, size, clone, nil)
}

func cloneIntoWithAccounting(src, dst *os.File, size int64, clone func(*os.File, *os.File) error, accounting *folderWriteAccounting) error {
	if size < 0 {
		return os.ErrInvalid
	}
	if err := clone(src, dst); err == nil {
		accounting.addCoWCloneBytes(size)
		return nil
	} else if !cloneUnsupported(err) {
		return err
	}
	if _, err := src.Seek(0, 0); err != nil {
		return err
	}
	if err := dst.Truncate(0); err != nil {
		return err
	}
	if _, err := dst.Seek(0, 0); err != nil {
		return err
	}
	n, err := io.CopyN(dst, src, size)
	accounting.addCloneFallbackBytes(n)
	if err != nil {
		return err
	}
	if n != size {
		return io.ErrUnexpectedEOF
	}
	var extra [1]byte
	nExtra, err := src.Read(extra[:])
	if nExtra != 0 {
		return io.ErrShortWrite
	}
	if err != io.EOF {
		return err
	}
	return nil
}

type cloneFileOps struct {
	cloneAt       func(*os.File, *os.File, string) (bool, error)
	clone         func(*os.File, *os.File) error
	openRegularAt func(*os.File, string, int, uint32) (*os.File, error)
}

func (r *rootFS) cloneFile(src *os.File, name string, size int64) (*os.File, error) {
	return r.cloneFileWithAccounting(src, name, size, nil)
}

func (r *rootFS) cloneFileWithAccounting(src *os.File, name string, size int64, accounting *folderWriteAccounting) (*os.File, error) {
	ops := defaultCloneFileOps()
	if r.cloneOpsOverride != nil {
		ops = *r.cloneOpsOverride
	}
	return r.cloneFileWithOps(src, name, size, ops, accounting)
}

func defaultCloneFileOps() cloneFileOps {
	return cloneFileOps{
		cloneAt:       platformCloneAt,
		clone:         platformClone,
		openRegularAt: openRegularAt,
	}
}

// cloneFileWithOps keeps clone primitives injectable so cleanup and accounting
// can be tested without relying on platform CoW support.
func (r *rootFS) cloneFileWithOps(src *os.File, name string, size int64, ops cloneFileOps, accounting *folderWriteAccounting) (_ *os.File, err error) {
	p, leaf, err := r.parent(name, true)
	if err != nil {
		return nil, err
	}
	defer p.Close()
	before, err := src.Stat()
	if err != nil {
		return nil, err
	}
	if size < 0 || before.Size() != size {
		return nil, errCloneChanged
	}
	created, cloneErr := ops.cloneAt(src, p, leaf)
	if cloneErr != nil && !cloneUnsupported(cloneErr) {
		return nil, cloneErr
	}
	if created && cloneErr == nil {
		accounting.addCoWCloneBytes(size)
	}

	var dst, pinned, cleanupExpected *os.File
	finished := false
	defer func() {
		if finished {
			if pinned != nil {
				_ = pinned.Close()
			}
			return
		}
		if dst != nil && dst != cleanupExpected {
			_ = dst.Close()
			dst = nil
		}
		if cleanupExpected != nil {
			if cleanupErr := removeHistoryClone(p, leaf, cleanupExpected); cleanupErr != nil {
				err = errors.Join(err, cleanupErr)
			}
		}
		if dst != nil {
			_ = dst.Close()
		}
		if pinned != nil {
			_ = pinned.Close()
		}
	}()

	if created {
		// The clone inherits donor permissions, including a read-only mode.
		pinned, err = ops.openRegularAt(p, leaf, unix.O_RDONLY, 0)
		if pinned != nil {
			cleanupExpected = pinned
		}
		if err != nil {
			return nil, err
		}
		identity, e := pinned.Stat()
		if e == nil {
			e = pinned.Chmod(0600)
		}
		if e != nil {
			return nil, e
		}
		dst, err = ops.openRegularAt(p, leaf, unix.O_RDWR, 0)
		if err != nil {
			return nil, err
		}
		actual, e := dst.Stat()
		if e != nil {
			return nil, e
		}
		if !os.SameFile(identity, actual) {
			return nil, errCloneChanged
		}
	} else {
		dst, err = ops.openRegularAt(p, leaf, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL, 0600)
		if dst != nil {
			cleanupExpected = dst
		}
		if err != nil {
			return nil, err
		}
	}
	if !created {
		if err = cloneIntoWithAccounting(src, dst, size, ops.clone, accounting); err != nil {
			return nil, err
		}
	}
	after, e := src.Stat()
	if e != nil {
		return nil, e
	}
	if scanStatFromInfo(before) != scanStatFromInfo(after) {
		return nil, errCloneChanged
	}
	if err = dst.Chmod(0600); err != nil {
		return nil, err
	}
	finished = true
	return dst, nil
}

var errCloneChanged = errors.New("clone source changed")

func duplicateCloseOnExec(file *os.File) (*os.File, error) {
	fd, err := unix.FcntlInt(file.Fd(), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), file.Name()), nil
}

func verifyCloneLeaf(dir *os.File, leaf string, expected *os.File) error {
	err := verifyHistoryLeaf(dir, leaf, expected)
	if errors.Is(err, unix.ENOENT) {
		return errCloneChanged
	}
	return err
}
