//go:build darwin

package folder

import (
	"errors"
	"golang.org/x/sys/unix"
	"os"
)

func platformClone(src, dst *os.File) error { return unix.EOPNOTSUPP }
func cloneUnsupported(err error) bool {
	return errors.Is(err, unix.EXDEV) || errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.ENOSYS)
}

func platformCloneAt(src, parent *os.File, leaf string) (bool, error) {
	err := unix.Fclonefileat(int(src.Fd()), int(parent.Fd()), leaf, 0)
	return err == nil, err
}

func platformHistoryClone(src, dir *os.File, leaf string) (*os.File, bool, error) {
	created, err := platformCloneAt(src, dir, leaf)
	if err != nil || !created {
		return nil, created, err
	}
	dst, err := openRegularAt(dir, leaf, unix.O_RDONLY, 0)
	if err != nil {
		return nil, true, err
	}
	return dst, true, nil
}

func historyCloneUnsupported(err error) bool {
	return errors.Is(err, unix.EOPNOTSUPP) ||
		errors.Is(err, unix.ENOTSUP) ||
		errors.Is(err, unix.ENOSYS)
}

func platformHistoryClonePreservesMode() bool { return true }
