package folder

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"golang.org/x/sys/unix"
)

func TestHistorySnapshotClone(t *testing.T) {
	dir := t.TempDir()
	parent, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()

	original := []byte("old history bytes")
	src, err := os.OpenFile(filepath.Join(dir, "source"), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o751)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	if _, err := src.Write(original); err != nil {
		t.Fatal(err)
	}
	if err := src.Chmod(0o751); err != nil {
		t.Fatal(err)
	}
	before, err := historyCloneTestInfo(src, original, true)
	if err != nil {
		t.Fatal(err)
	}

	dst, err := cloneHistorySnapshot(src, parent, "snapshot", before)
	if err != nil {
		t.Fatal(err)
	}
	if dst == nil {
		historyCloneTestAbsent(t, filepath.Join(dir, "snapshot"))
		return
	}
	defer dst.Close()

	sourceInfo, err := src.Stat()
	if err != nil {
		t.Fatal(err)
	}
	cloneInfo, err := dst.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if sourceInfo.Mode().Perm() != 0o751 || cloneInfo.Mode().Perm() != 0o600 {
		t.Fatalf("source mode=%#o clone mode=%#o", sourceInfo.Mode().Perm(), cloneInfo.Mode().Perm())
	}
	if os.SameFile(sourceInfo, cloneInfo) {
		t.Fatal("history snapshot shares the source inode")
	}

	if _, err := src.WriteAt([]byte("new"), 0); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(original))
	if _, err := dst.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if string(got) != string(original) {
		t.Fatalf("snapshot after source write=%q, want %q", got, original)
	}
	sourceInfo, err = src.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if sourceInfo.Mode().Perm() != 0o751 {
		t.Fatalf("source permissions changed to %#o", sourceInfo.Mode().Perm())
	}
}

func TestHistorySnapshotGroupExecuteOnly(t *testing.T) {
	dir := t.TempDir()
	parent, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()

	body := []byte("group-only execute")
	src, err := os.OpenFile(filepath.Join(dir, "source"), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o610)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	if _, err := src.Write(body); err != nil {
		t.Fatal(err)
	}
	if err := src.Chmod(0o610); err != nil {
		t.Fatal(err)
	}
	before, err := historyCloneTestInfo(src, body, false)
	if err != nil {
		t.Fatal(err)
	}

	dst, err := cloneHistorySnapshot(src, parent, "snapshot", before)
	if err != nil {
		t.Fatal(err)
	}
	if dst == nil {
		historyCloneTestAbsent(t, filepath.Join(dir, "snapshot"))
		return
	}
	defer dst.Close()

	sourceInfo, err := src.Stat()
	if err != nil {
		t.Fatal(err)
	}
	cloneInfo, err := dst.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if sourceInfo.Mode().Perm() != 0o610 || cloneInfo.Mode().Perm() != 0o600 {
		t.Fatalf("source mode=%#o clone mode=%#o", sourceInfo.Mode().Perm(), cloneInfo.Mode().Perm())
	}
	got := make([]byte, len(body))
	if _, err := dst.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if string(got) != string(body) {
		t.Fatalf("snapshot=%q, want %q", got, body)
	}
}

func TestHistoryCloneCleanupRequiresPinnedIdentity(t *testing.T) {
	dir := t.TempDir()
	parent, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()

	path := filepath.Join(dir, "replacement")
	if err := os.WriteFile(path, []byte("unrelated replacement"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := removeHistoryClone(parent, "replacement", nil); err == nil {
		t.Fatal("cleanup removed a leaf without a pinned identity")
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "unrelated replacement" {
		t.Fatalf("replacement=%q err=%v", got, err)
	}
}

func TestHistorySnapshotSafety(t *testing.T) {
	dir := t.TempDir()
	parent, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()

	body := []byte("known source")
	src, err := os.OpenFile(filepath.Join(dir, "source"), os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	if _, err := src.Write(body); err != nil {
		t.Fatal(err)
	}
	before, err := historyCloneTestInfo(src, body, false)
	if err != nil {
		t.Fatal(err)
	}

	for _, leaf := range []string{"", ".", "..", "../escape", "nested/leaf", `bad\leaf`} {
		if dst, err := cloneHistorySnapshot(src, parent, leaf, before); err == nil || dst != nil {
			t.Fatalf("invalid leaf %q returned (%v, %v)", leaf, dst, err)
		}
	}

	occupied := filepath.Join(dir, "occupied")
	if err := os.WriteFile(occupied, []byte("keep me"), 0o640); err != nil {
		t.Fatal(err)
	}
	if dst, err := cloneHistorySnapshot(src, parent, "occupied", before); err == nil || dst != nil {
		t.Fatalf("collision returned (%v, %v)", dst, err)
	}
	if got, err := os.ReadFile(occupied); err != nil || string(got) != "keep me" {
		t.Fatalf("collision data=%q err=%v", got, err)
	}

	target := filepath.Join(dir, "target")
	if err := os.WriteFile(target, []byte("link target"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	if dst, err := cloneHistorySnapshot(src, parent, "link", before); err == nil || dst != nil {
		t.Fatalf("symlink collision returned (%v, %v)", dst, err)
	}
	if got, err := os.ReadFile(target); err != nil || string(got) != "link target" {
		t.Fatalf("symlink target=%q err=%v", got, err)
	}
	if info, err := os.Lstat(link); err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("symlink was changed: info=%v err=%v", info, err)
	}

	wrongHash := before
	wrongHash.Hash = hex.EncodeToString(make([]byte, sha256.Size))
	if dst, err := cloneHistorySnapshot(src, parent, "wrong-hash", wrongHash); dst != nil {
		if err == nil {
			_ = dst.Close()
			t.Fatal("hash mismatch returned a clone")
		}
		_ = dst.Close()
	}
	historyCloneTestAbsent(t, filepath.Join(dir, "wrong-hash"))

	stale := before
	if _, err := src.WriteAt([]byte("X"), 0); err != nil {
		t.Fatal(err)
	}
	if dst, err := cloneHistorySnapshot(src, parent, "stale", stale); err == nil || dst != nil {
		t.Fatalf("stale source returned (%v, %v)", dst, err)
	}
	historyCloneTestAbsent(t, filepath.Join(dir, "stale"))

	directory, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer directory.Close()
	if dst, err := cloneHistorySnapshot(directory, parent, "nonregular", before); err == nil || dst != nil {
		t.Fatalf("nonregular source returned (%v, %v)", dst, err)
	}
	historyCloneTestAbsent(t, filepath.Join(dir, "nonregular"))
}

func TestHistoryCloneUnsupportedClassification(t *testing.T) {
	unsupported := []error{unix.EOPNOTSUPP, unix.ENOTSUP, unix.ENOSYS}
	if runtime.GOOS == "linux" {
		unsupported = append(unsupported, unix.ENOTTY)
	}
	for _, err := range unsupported {
		if !historyCloneUnsupported(err) {
			t.Errorf("%v was not classified as unsupported", err)
		}
	}
	for _, err := range []error{unix.EXDEV, unix.EIO, unix.EPERM, unix.EINVAL} {
		if historyCloneUnsupported(err) {
			t.Errorf("%v was incorrectly classified as unsupported", err)
		}
	}
}

func historyCloneTestInfo(src *os.File, body []byte, exec bool) (FileInfo, error) {
	info, err := src.Stat()
	if err != nil {
		return FileInfo{}, err
	}
	sum := sha256.Sum256(body)
	return FileInfo{
		Size:    int64(len(body)),
		ModTime: info.ModTime().UnixNano(),
		Exec:    exec,
		Hash:    hex.EncodeToString(sum[:]),
	}, nil
}

func historyCloneTestAbsent(t *testing.T, name string) {
	t.Helper()
	if _, err := os.Lstat(name); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no destination at %q, got err=%v", name, err)
	}
}
