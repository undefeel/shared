package folder

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"golang.org/x/sys/unix"
)

// cloneHistorySnapshot makes an independent, verified CoW snapshot beneath a
// pinned destination directory. It never falls back to copying file contents.
// A nil file and nil error means the platform reported an unsupported clone
// operation and left no destination entry behind.
func cloneHistorySnapshot(src, dir *os.File, leaf string, before FileInfo) (_ *os.File, err error) {
	if src == nil || dir == nil || !diskName(leaf) || strings.Contains(leaf, "/") ||
		before.Size < 0 || !validSHA256(before.Hash) {
		return nil, os.ErrInvalid
	}

	sourceBefore, err := src.Stat()
	if err != nil {
		return nil, err
	}
	if !sourceBefore.Mode().IsRegular() {
		return nil, fmt.Errorf("history clone source is not regular: %s", sourceBefore.Mode())
	}
	dirInfo, err := dir.Stat()
	if err != nil {
		return nil, err
	}
	if !dirInfo.IsDir() {
		return nil, fmt.Errorf("history clone destination is not a directory")
	}
	sourceState := scanStatFromInfo(sourceBefore)
	if sourceState.dev != scanStatFromInfo(dirInfo).dev {
		return nil, unix.EXDEV
	}
	if err := verifyHistorySource(sourceBefore, sourceState, before); err != nil {
		return nil, err
	}
	if err := historyCloneLeafAbsent(dir, leaf); err != nil {
		return nil, err
	}

	dst, created, cloneErr := platformHistoryClone(src, dir, leaf)
	if cloneErr != nil {
		cleanupErr := error(nil)
		if created {
			cleanupErr = removeHistoryClone(dir, leaf, dst)
		}
		if historyCloneUnsupported(cloneErr) && cleanupErr == nil {
			if absentErr := historyCloneLeafAbsent(dir, leaf); absentErr == nil {
				var closeErr error
				if dst != nil {
					closeErr = dst.Close()
					dst = nil
				}
				if closeErr != nil {
					return nil, errors.Join(cloneErr, closeErr)
				}
				if sourceErr := verifyHistorySourceHash(src, sourceBefore, sourceState, before); sourceErr != nil {
					return nil, sourceErr
				}
				return nil, nil
			} else {
				cleanupErr = absentErr
			}
		}
		if dst != nil {
			_ = dst.Close()
		}
		return nil, errors.Join(cloneErr, cleanupErr)
	}
	if !created || dst == nil {
		var cleanupErr error
		if created {
			cleanupErr = removeHistoryClone(dir, leaf, dst)
		}
		if dst != nil {
			cleanupErr = errors.Join(cleanupErr, dst.Close())
		}
		return nil, errors.Join(errors.New("history clone platform helper returned no clone"), cleanupErr)
	}

	keep := false
	defer func() {
		if keep {
			return
		}
		cleanupErr := removeHistoryClone(dir, leaf, dst)
		closeErr := dst.Close()
		err = errors.Join(err, cleanupErr, closeErr)
	}()

	dstBefore, err := dst.Stat()
	if err != nil {
		return nil, err
	}
	if !dstBefore.Mode().IsRegular() || dstBefore.Size() != before.Size || os.SameFile(sourceBefore, dstBefore) {
		return nil, errCloneChanged
	}
	if platformHistoryClonePreservesMode() && (dstBefore.Mode().Perm()&0o111 != 0) != before.Exec {
		return nil, errCloneChanged
	}
	if err = verifyHistoryLeaf(dir, leaf, dst); err != nil {
		return nil, err
	}

	cloneHash, err := hashHistoryDescriptor(dst, before.Size)
	if err != nil {
		return nil, err
	}
	dstAfter, err := dst.Stat()
	if err != nil {
		return nil, err
	}
	if scanStatFromInfo(dstBefore) != scanStatFromInfo(dstAfter) {
		return nil, errCloneChanged
	}
	if !strings.EqualFold(cloneHash, before.Hash) {
		return nil, errors.New("history clone hash mismatch")
	}
	if err = verifyHistorySourceAfter(src, sourceBefore, sourceState, before); err != nil {
		return nil, err
	}
	if err = verifyHistoryLeaf(dir, leaf, dst); err != nil {
		return nil, err
	}

	if err = dst.Chmod(0o600); err != nil {
		return nil, err
	}
	dstFinal, err := dst.Stat()
	if err != nil {
		return nil, err
	}
	if dstFinal.Mode().Perm() != 0o600 || dstFinal.Mode().Perm()&0o111 != 0 {
		return nil, errors.New("history clone is not private")
	}
	if err = verifyHistoryLeaf(dir, leaf, dst); err != nil {
		return nil, err
	}
	if err = verifyHistorySourceAfter(src, sourceBefore, sourceState, before); err != nil {
		return nil, err
	}

	keep = true
	return dst, nil
}

func verifyHistorySource(info os.FileInfo, state scanStat, before FileInfo) error {
	if !info.Mode().IsRegular() || info.Size() != before.Size || info.ModTime().UnixNano() != before.ModTime ||
		(info.Mode().Perm()&0o111 != 0) != before.Exec {
		return errCloneChanged
	}
	if scanStatFromInfo(info) != state {
		return errCloneChanged
	}
	return nil
}

func verifyHistorySourceAfter(src *os.File, expected os.FileInfo, state scanStat, before FileInfo) error {
	current, err := src.Stat()
	if err != nil {
		return err
	}
	if !os.SameFile(expected, current) {
		return errCloneChanged
	}
	return verifyHistorySource(current, state, before)
}

func verifyHistorySourceHash(src *os.File, expected os.FileInfo, state scanStat, before FileInfo) error {
	if err := verifyHistorySourceAfter(src, expected, state, before); err != nil {
		return err
	}
	hash, err := hashHistoryDescriptor(src, before.Size)
	if err != nil {
		return err
	}
	if !strings.EqualFold(hash, before.Hash) {
		return errors.New("history clone source hash mismatch")
	}
	return verifyHistorySourceAfter(src, expected, state, before)
}

func hashHistoryDescriptor(file *os.File, size int64) (string, error) {
	h := sha256.New()
	n, err := io.CopyN(h, io.NewSectionReader(file, 0, size), size)
	if err != nil {
		return "", err
	}
	if n != size {
		return "", io.ErrUnexpectedEOF
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func historyCloneLeafAbsent(dir *os.File, leaf string) error {
	var st unix.Stat_t
	err := unix.Fstatat(int(dir.Fd()), leaf, &st, unix.AT_SYMLINK_NOFOLLOW)
	if errors.Is(err, unix.ENOENT) {
		return nil
	}
	if err != nil {
		return err
	}
	return unix.EEXIST
}

func verifyHistoryLeaf(dir *os.File, leaf string, expected *os.File) error {
	want, err := expected.Stat()
	if err != nil {
		return err
	}
	if !want.Mode().IsRegular() {
		return errCloneChanged
	}
	var actual unix.Stat_t
	if err := unix.Fstatat(int(dir.Fd()), leaf, &actual, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return err
	}
	wantState := scanStatFromInfo(want)
	if actual.Mode&unix.S_IFMT != unix.S_IFREG ||
		uint64(actual.Dev) != wantState.dev ||
		uint64(actual.Ino) != wantState.ino {
		return errCloneChanged
	}
	return nil
}

// removeHistoryClone only unlinks the inode created by this operation. When
// clonefileat succeeded but opening its result failed, it uses two no-follow
// identity observations before unlinking the leaf.
func removeHistoryClone(dir *os.File, leaf string, expected *os.File) error {
	var want scanStat
	if expected != nil {
		info, err := expected.Stat()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return errCloneChanged
		}
		want = scanStatFromInfo(info)
	} else {
		var st unix.Stat_t
		if err := unix.Fstatat(int(dir.Fd()), leaf, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			if errors.Is(err, unix.ENOENT) {
				return nil
			}
			return err
		}
		want = scanStatFromSys(&st, st.Size, uint32(st.Mode))
		if st.Mode&unix.S_IFMT != unix.S_IFREG {
			return errCloneChanged
		}
	}

	var current unix.Stat_t
	if err := unix.Fstatat(int(dir.Fd()), leaf, &current, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		if errors.Is(err, unix.ENOENT) {
			return nil
		}
		return err
	}
	currentState := scanStatFromSys(&current, current.Size, uint32(current.Mode))
	if current.Mode&unix.S_IFMT != unix.S_IFREG || currentState.dev != want.dev || currentState.ino != want.ino {
		return errCloneChanged
	}
	if err := unix.Unlinkat(int(dir.Fd()), leaf, 0); err != nil {
		return err
	}
	return historyCloneLeafAbsent(dir, leaf)
}
