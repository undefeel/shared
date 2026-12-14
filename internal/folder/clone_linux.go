//go:build linux

package folder

import (
	"errors"
	"golang.org/x/sys/unix"
	"os"
)

func platformClone(src, dst *os.File) error { return unix.IoctlFileClone(int(dst.Fd()), int(src.Fd())) }
func cloneUnsupported(err error) bool {
	return errors.Is(err, unix.EXDEV) || errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EINVAL)
}

func platformCloneAt(src, parent *os.File, leaf string) (bool, error) { return false, unix.ENOTSUP }

func platformHistoryClone(src, dir *os.File, leaf string) (*os.File, bool, error) {
	dst, err := openRegularAt(dir, leaf, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL, 0o600)
	if err != nil {
		return nil, false, err
	}
	if err := platformClone(src, dst); err != nil {
		return dst, true, err
	}
	return dst, true, nil
}

func historyCloneUnsupported(err error) bool {
	return errors.Is(err, unix.EOPNOTSUPP) ||
		errors.Is(err, unix.ENOTSUP) ||
		errors.Is(err, unix.ENOSYS) ||
		errors.Is(err, unix.ENOTTY)
}

func platformHistoryClonePreservesMode() bool { return false }
