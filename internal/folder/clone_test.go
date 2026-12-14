package folder

import (
	"errors"
	"golang.org/x/sys/unix"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestCloneIndependentRooted(t *testing.T) {
	dir := t.TempDir()
	r, e := openRootFS(dir)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	if e = os.WriteFile(filepath.Join(dir, "source"), []byte("hello"), 0600); e != nil {
		t.Fatal(e)
	}
	src, e := r.openRead("source")
	if e != nil {
		t.Fatal(e)
	}
	defer src.Close()
	if e = os.Chmod(filepath.Join(dir, "source"), 0400); e != nil {
		t.Fatal(e)
	}
	dst, e := r.cloneFile(src, "copy", 5)
	if e != nil {
		t.Fatal(e)
	}
	a, _ := src.Stat()
	b, _ := dst.Stat()
	if os.SameFile(a, b) {
		t.Fatal("hardlink")
	}
	if _, e = dst.WriteAt([]byte("X"), 0); e != nil {
		t.Fatal(e)
	}
	dst.Close()
	body, _ := os.ReadFile(filepath.Join(dir, "source"))
	if string(body) != "hello" {
		t.Fatal("source mutated")
	}
	if _, e = r.cloneFile(src, "copy", 5); e == nil {
		t.Fatal("replaced existing target")
	}
	os.Symlink(dir, filepath.Join(dir, "link"))
	if _, e = r.cloneFile(src, "link/escape", 5); e == nil {
		t.Fatal("followed symlink parent")
	}
	if _, e = r.cloneFile(src, "wrong-size", 4); e == nil {
		t.Fatal("accepted wrong size")
	}
}

func TestCloneFallbackAndIOErrors(t *testing.T) {
	src, e := os.CreateTemp(t.TempDir(), "src")
	if e != nil {
		t.Fatal(e)
	}
	defer src.Close()
	src.WriteString("hello")
	for _, code := range []error{unix.EXDEV, unix.ENOTSUP, unix.EIO} {
		dst, e := os.CreateTemp(t.TempDir(), "dst")
		if e != nil {
			t.Fatal(e)
		}
		e = cloneIntoWith(src, dst, 5, func(*os.File, *os.File) error { return code })
		if code == unix.EIO {
			if !errors.Is(e, code) {
				t.Fatal(e)
			}
		} else {
			if e != nil {
				t.Fatal(e)
			}
			dst.Seek(0, 0)
			b, _ := io.ReadAll(dst)
			if string(b) != "hello" {
				t.Fatal(string(b))
			}
		}
		dst.Close()
	}
}

func TestCloneCopyRejectsLengthMismatch(t *testing.T) {
	for _, size := range []int64{4, 6} {
		src, _ := os.CreateTemp(t.TempDir(), "src")
		src.WriteString("hello")
		dst, _ := os.CreateTemp(t.TempDir(), "dst")
		e := cloneIntoWith(src, dst, size, func(*os.File, *os.File) error { return unix.EXDEV })
		src.Close()
		dst.Close()
		if e == nil {
			t.Fatalf("accepted length %d", size)
		}
	}
}

func TestCloneCleanupPreservesSubstitutedLeaves(t *testing.T) {
	dir := t.TempDir()
	r, err := openRootFS(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if err := os.WriteFile(filepath.Join(dir, "source"), []byte("hello"), 0600); err != nil {
		t.Fatal(err)
	}
	src, err := r.openRead("source")
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	createClone := func(_ *os.File, parent *os.File, leaf string) (bool, error) {
		fd, err := unix.Openat(int(parent.Fd()), leaf, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC, 0600)
		if err != nil {
			return false, err
		}
		if _, err := unix.Write(fd, []byte("clone")); err != nil {
			_ = unix.Close(fd)
			return false, err
		}
		if err := unix.Close(fd); err != nil {
			return false, err
		}
		return true, nil
	}
	defaultOps := func(open func(*os.File, string, int, uint32) (*os.File, error)) cloneFileOps {
		return cloneFileOps{cloneAt: createClone, clone: platformClone, openRegularAt: open}
	}

	t.Run("replacement after pin", func(t *testing.T) {
		path := filepath.Join(dir, "pinned-substitution")
		openCalls := 0
		ops := defaultOps(func(parent *os.File, leaf string, flags int, mode uint32) (*os.File, error) {
			openCalls++
			if openCalls == 2 {
				if err := os.Remove(path); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte("replacement"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			return openRegularAt(parent, leaf, flags, mode)
		})
		_, err := r.cloneFileWithOps(src, "pinned-substitution", 5, ops, nil)
		if !errors.Is(err, errCloneChanged) {
			t.Fatalf("clone error=%v, want changed destination", err)
		}
		got, err := os.ReadFile(path)
		if err != nil || string(got) != "replacement" {
			t.Fatalf("replacement=%q err=%v", got, err)
		}
	})

	t.Run("un-pinned open failure", func(t *testing.T) {
		path := filepath.Join(dir, "unpinned-substitution")
		openErr := errors.New("injected open failure")
		ops := defaultOps(func(_ *os.File, _ string, _ int, _ uint32) (*os.File, error) {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte("replacement"), 0600); err != nil {
				t.Fatal(err)
			}
			return nil, openErr
		})
		_, err := r.cloneFileWithOps(src, "unpinned-substitution", 5, ops, nil)
		if !errors.Is(err, openErr) {
			t.Fatalf("clone error=%v, want injected open failure", err)
		}
		got, err := os.ReadFile(path)
		if err != nil || string(got) != "replacement" {
			t.Fatalf("replacement=%q err=%v", got, err)
		}
	})

	t.Run("owned failed stage is removed", func(t *testing.T) {
		path := filepath.Join(dir, "owned-failure")
		openErr := errors.New("injected destination open failure")
		openCalls := 0
		ops := defaultOps(func(parent *os.File, leaf string, flags int, mode uint32) (*os.File, error) {
			openCalls++
			if openCalls == 2 {
				return nil, openErr
			}
			return openRegularAt(parent, leaf, flags, mode)
		})
		_, err := r.cloneFileWithOps(src, "owned-failure", 5, ops, nil)
		if !errors.Is(err, openErr) {
			t.Fatalf("clone error=%v, want injected open failure", err)
		}
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("failed owned stage still exists: %v", err)
		}
	})
}

func TestPlatformCloneWhenSupported(t *testing.T) {
	dir := t.TempDir()
	r, e := openRootFS(dir)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	if e = os.WriteFile(filepath.Join(dir, "source"), []byte("hello"), 0600); e != nil {
		t.Fatal(e)
	}
	src, e := r.openRead("source")
	if e != nil {
		t.Fatal(e)
	}
	defer src.Close()
	parent, leaf, e := r.parent("clone", false)
	if e != nil {
		t.Fatal(e)
	}
	defer parent.Close()
	created, e := platformCloneAt(src, parent, leaf)
	if !created {
		if !cloneUnsupported(e) {
			t.Fatal(e)
		}
		dst, e := openRegularAt(parent, leaf, unix.O_RDWR|unix.O_CREAT|unix.O_EXCL, 0600)
		if e != nil {
			t.Fatal(e)
		}
		defer dst.Close()
		if e = platformClone(src, dst); cloneUnsupported(e) {
			t.Skip("filesystem lacks native CoW cloning")
		} else if e != nil {
			t.Fatal(e)
		}
	} else if e != nil {
		t.Fatal(e)
	}
	body, e := os.ReadFile(filepath.Join(dir, "clone"))
	if e != nil || string(body) != "hello" {
		t.Fatalf("native clone=%q err=%v", body, e)
	}
}
