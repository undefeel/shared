package folder

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestHistoryRootCollisionsBlockWithoutMutatingData(t *testing.T) {
	for _, kind := range []string{"directory", "file", "symlink", "partial-owner"} {
		t.Run(kind, func(t *testing.T) {
			root := t.TempDir()
			reserved := filepath.Join(root, historyDir)
			var content []byte
			switch kind {
			case "directory":
				if err := os.Mkdir(reserved, 0o750); err != nil {
					t.Fatal(err)
				}
				content = []byte("user directory data")
				if err := os.WriteFile(filepath.Join(reserved, "keep"), content, 0o640); err != nil {
					t.Fatal(err)
				}
			case "file":
				content = []byte("user file data")
				if err := os.WriteFile(reserved, content, 0o640); err != nil {
					t.Fatal(err)
				}
			case "symlink":
				content = []byte("target")
				if err := os.Symlink(string(content), reserved); err != nil {
					t.Fatal(err)
				}
			case "partial-owner":
				if err := os.Mkdir(reserved, 0o700); err != nil {
					t.Fatal(err)
				}
				content = []byte("{")
				if err := os.WriteFile(filepath.Join(reserved, historyOwnerFile), content, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			before, err := os.Lstat(reserved)
			if err != nil {
				t.Fatal(err)
			}
			f, err := Open(root, filepath.Join(t.TempDir(), "index.json"), "me", nil)
			if err != nil {
				t.Fatal(err)
			}
			blocked := f.Blocked()
			if blocked == nil || blocked.Code != "history_collision" {
				t.Fatalf("blocked=%+v, want history_collision", blocked)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			after, err := os.Lstat(reserved)
			if err != nil {
				t.Fatal(err)
			}
			if before.Mode() != after.Mode() {
				t.Fatalf("collision mode changed: %v -> %v", before.Mode(), after.Mode())
			}
			switch kind {
			case "directory":
				got, err := os.ReadFile(filepath.Join(reserved, "keep"))
				if err != nil || !reflect.DeepEqual(got, content) {
					t.Fatalf("user directory contents changed: %q, %v", got, err)
				}
			case "file":
				got, err := os.ReadFile(reserved)
				if err != nil || !reflect.DeepEqual(got, content) {
					t.Fatalf("user file changed: %q, %v", got, err)
				}
			case "symlink":
				got, err := os.Readlink(reserved)
				if err != nil || got != string(content) {
					t.Fatalf("symlink changed: %q, %v", got, err)
				}
			case "partial-owner":
				got, err := os.ReadFile(filepath.Join(reserved, historyOwnerFile))
				if err != nil || !reflect.DeepEqual(got, content) {
					t.Fatalf("partial marker changed: %q, %v", got, err)
				}
			}
		})
	}

	t.Run("unsafe-permissions", func(t *testing.T) {
		root := t.TempDir()
		prepared, err := Open(root, filepath.Join(t.TempDir(), "prepare-index.json"), "me", nil)
		if err != nil {
			t.Fatal(err)
		}
		dir, err := prepared.openHistoryDir(true)
		if err != nil {
			t.Fatal(err)
		}
		if err := dir.Close(); err != nil {
			t.Fatal(err)
		}
		if err := prepared.Close(); err != nil {
			t.Fatal(err)
		}
		reserved := filepath.Join(root, historyDir)
		ownerPath := filepath.Join(reserved, historyOwnerFile)
		ownerBefore, err := os.ReadFile(ownerPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(reserved, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(ownerPath, 0o644); err != nil {
			t.Fatal(err)
		}
		f, err := Open(root, filepath.Join(t.TempDir(), "index.json"), "me", nil)
		if err != nil {
			t.Fatal(err)
		}
		blocked := f.Blocked()
		if blocked == nil || blocked.Code != "history_collision" {
			t.Fatalf("blocked=%+v, want history_collision", blocked)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		dirInfo, err := os.Stat(reserved)
		if err != nil || dirInfo.Mode().Perm() != 0o755 {
			t.Fatalf("unsafe directory permissions were changed: %+v, %v", dirInfo, err)
		}
		ownerAfter, err := os.ReadFile(ownerPath)
		if err != nil || !reflect.DeepEqual(ownerBefore, ownerAfter) {
			t.Fatalf("unsafe owner marker changed: %v", err)
		}
		ownerInfo, err := os.Stat(ownerPath)
		if err != nil || ownerInfo.Mode().Perm() != 0o644 {
			t.Fatalf("unsafe owner permissions were changed: %+v, %v", ownerInfo, err)
		}
	})

	root := t.TempDir()
	f, err := Open(root, filepath.Join(t.TempDir(), "index.json"), "me", nil)
	if err != nil {
		t.Fatal(err)
	}
	fastFolder(f)
	keep := filepath.Join(root, "keep")
	if err := os.WriteFile(keep, []byte("indexed data"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	before, seq := f.Snapshot()
	reserved := filepath.Join(root, historyDir)
	if err := os.Mkdir(reserved, 0o750); err != nil {
		t.Fatal(err)
	}
	userPath := filepath.Join(reserved, "keep")
	userBytes := []byte("later user data")
	if err := os.WriteFile(userPath, userBytes, 0o640); err != nil {
		t.Fatal(err)
	}
	userInfo, err := os.Stat(userPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Scan(); err == nil {
		t.Fatal("scan accepted a newly introduced unowned history directory")
	}
	blocked := f.Blocked()
	if blocked == nil || blocked.Code != "history_collision" {
		t.Fatalf("blocked=%+v, want history_collision", blocked)
	}
	after, afterSeq := f.Snapshot()
	if !reflect.DeepEqual(before, after) || seq != afterSeq {
		t.Fatalf("collision scan changed published index: before=%+v after=%+v", before, after)
	}
	got, err := os.ReadFile(userPath)
	if err != nil || !reflect.DeepEqual(got, userBytes) {
		t.Fatalf("later collision contents changed: %q, %v", got, err)
	}
	gotInfo, err := os.Stat(userPath)
	if err != nil || userInfo.Mode() != gotInfo.Mode() {
		t.Fatalf("later collision mode changed: %v -> %v, %v", userInfo.Mode(), gotInfo, err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestHistoryIsolationFromScansWatchRemoteAndCleanup(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "root")
	state := filepath.Join(base, "index.json")
	f, err := Open(root, state, "me", nil)
	if err != nil {
		t.Fatal(err)
	}
	fastFolder(f)
	if _, err := os.Lstat(filepath.Join(root, historyDir)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Open eagerly created history directory: %v", err)
	}
	history, err := f.openHistoryDir(true)
	if err != nil {
		t.Fatal(err)
	}
	if err := history.Close(); err != nil {
		t.Fatal(err)
	}
	secret := filepath.Join(root, historyDir, "snapshot-secret")
	tmpInside := filepath.Join(root, historyDir, tmpPrefix+"preserve")
	nested := filepath.Join(root, "nested", historyDir)
	if err := os.MkdirAll(nested, 0o755); err != nil {
		t.Fatal(err)
	}
	files := map[string][]byte{
		secret:                                  []byte("private history"),
		tmpInside:                               []byte("private temp"),
		filepath.Join(nested, "keep"):           []byte("nested user data"),
		filepath.Join(nested, "later"):          []byte("incremental user data"),
		filepath.Join(root, "ordinary"):         []byte("ordinary data"),
		filepath.Join(root, tmpPrefix+"remove"): []byte("orphan temp"),
	}
	for p, data := range files {
		if err := os.WriteFile(p, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	if err := f.ScanPaths(context.Background(), []string{historyDir + "/snapshot-secret", "nested/" + historyDir + "/later"}); err != nil {
		t.Fatal(err)
	}
	snapshot, _ := f.Snapshot()
	durable, _, _ := f.DurableState()
	for _, list := range [][]FileInfo{snapshot, durable} {
		foundNested := false
		for _, fi := range list {
			if historyRootPath(fi.Name) {
				t.Fatalf("reserved history path published: %q", fi.Name)
			}
			if fi.Name == "nested/"+historyDir+"/keep" {
				foundNested = true
			}
		}
		if !foundNested {
			t.Fatalf("nested same-name user content was hidden: %+v", list)
		}
	}
	if _, ok := f.normalizeWatchPath(filepath.Join(root, historyDir, "snapshot-secret")); ok {
		t.Fatal("watch event inside reserved history subtree was accepted")
	}
	if _, ok := f.normalizeWatchPath(filepath.Join(nested, "keep")); !ok {
		t.Fatal("nested same-name user watch event was rejected")
	}
	var watched []string
	if err := f.addWatchTree(root, root, func(p string) error {
		watched = append(watched, filepath.Clean(p))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, p := range watched {
		if p == filepath.Join(root, historyDir) {
			t.Fatal("watch tree registered the reserved history directory")
		}
	}
	foundNestedWatch := false
	for _, p := range watched {
		if p == nested {
			foundNestedWatch = true
		}
	}
	if !foundNestedWatch {
		t.Fatal("watch tree omitted nested user directory with the same name")
	}
	var fetchCalled bool
	alias := strings.ToUpper(historyDir) + "/remote"
	applied, failed := f.ApplyRemote(context.Background(), "peer", []FileInfo{{Name: alias, Size: 1, Hash: testIgnoreHash(), Version: Vector{"peer": 1}}}, func(_ context.Context, _ FileInfo, _ io.Writer) error {
		fetchCalled = true
		return errors.New("unexpected fetch")
	}, nil)
	if applied != 0 || failed != 0 || fetchCalled {
		t.Fatalf("remote alias was not excluded: applied=%d failed=%d fetched=%v", applied, failed, fetchCalled)
	}
	if _, _, err := f.OpenVersion(historyDir+"/snapshot-secret", "unused"); !errors.Is(err, ErrVersionUnavailable) {
		t.Fatalf("history read returned %v, want unavailable", err)
	}
	nestedInfo, _, ok := f.Lookup("nested/" + historyDir + "/keep")
	if !ok {
		t.Fatal("nested user file is absent from index")
	}
	_, file, err := f.OpenVersion(nestedInfo.Name, nestedInfo.Hash)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	f.removeOrphanTmp()
	if _, err := os.Stat(tmpInside); err != nil {
		t.Fatalf("orphan cleanup entered owned history directory: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(root, tmpPrefix+"remove")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ordinary orphan temp was not cleaned: %v", err)
	}
	if _, err := os.Stat(secret); err != nil {
		t.Fatalf("history content was removed: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestHistoryRootReopenAndConfirmBinding(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "root")
	state := filepath.Join(base, "index.json")
	f, err := Open(root, state, "me", nil)
	if err != nil {
		t.Fatal(err)
	}
	fastFolder(f)
	if err := os.WriteFile(filepath.Join(root, "keep"), []byte("local data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	if _, err := f.openHistoryDir(false); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("absent history directory returned %v, want os.ErrNotExist", err)
	}
	dir, err := f.openHistoryDir(true)
	if err != nil {
		t.Fatal(err)
	}
	if err := dir.Close(); err != nil {
		t.Fatal(err)
	}
	historyInfo, err := os.Stat(filepath.Join(root, historyDir))
	if err != nil || historyInfo.Mode().Perm() != 0o700 {
		t.Fatalf("history directory mode=%v, err=%v; want 0700", historyInfo, err)
	}
	ownerInfo, err := os.Stat(filepath.Join(root, historyDir, historyOwnerFile))
	if err != nil || ownerInfo.Mode().Perm() != 0o600 {
		t.Fatalf("owner marker mode=%v, err=%v; want 0600", ownerInfo, err)
	}
	ownerData, err := os.ReadFile(filepath.Join(root, historyDir, historyOwnerFile))
	if err != nil {
		t.Fatal(err)
	}
	oldStoreID := f.store.state.StoreID
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	f, err = Open(root, state, "me", nil)
	if err != nil {
		t.Fatal(err)
	}
	fastFolder(f)
	dir, err = f.openHistoryDir(false)
	if err != nil {
		t.Fatalf("valid owner did not survive reopen: %v", err)
	}
	_ = dir.Close()
	setErr := f.SetConfiguredRoot(filepath.Join(base, "temporarily-unavailable"))
	var setRootErr *RootError
	if !errors.As(setErr, &setRootErr) || setRootErr.Code != "root_changed" {
		t.Fatalf("SetConfiguredRoot error=%v, want root_changed", setErr)
	}
	token := f.Blocked().Token
	if err := f.Confirm(token, "reset", root); err != nil {
		t.Fatalf("same-root reset rejected root-owned history: %v", err)
	}
	if f.store.state.StoreID == oldStoreID {
		t.Fatal("reset did not replace the store identity")
	}
	dir, err = f.openHistoryDir(false)
	if err != nil {
		t.Fatalf("same-root reset invalidated root ownership: %v", err)
	}
	_ = dir.Close()
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	before, _ := f.Snapshot()
	storeIDAfterReset := f.store.state.StoreID

	candidate := filepath.Join(base, "candidate")
	candidateHistory := filepath.Join(candidate, historyDir)
	if err := os.MkdirAll(candidateHistory, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(candidateHistory, historyOwnerFile), ownerData, 0o600); err != nil {
		t.Fatal(err)
	}
	candidateMarkerBefore, err := os.ReadFile(filepath.Join(candidateHistory, historyOwnerFile))
	if err != nil {
		t.Fatal(err)
	}
	setErr = f.SetConfiguredRoot(candidate)
	if !errors.As(setErr, &setRootErr) || setRootErr.Code != "root_changed" {
		t.Fatalf("SetConfiguredRoot error=%v, want root_changed", setErr)
	}
	token = f.Blocked().Token
	err = f.Confirm(token, "rebind", candidate)
	var rootErr *RootError
	if !errors.As(err, &rootErr) || rootErr.Code != "history_collision" {
		t.Fatalf("rebind error=%v, want history_collision", err)
	}
	after, _ := f.Snapshot()
	if !reflect.DeepEqual(before, after) || f.store.state.StoreID != storeIDAfterReset {
		t.Fatal("failed candidate confirmation migrated indexed data or reset the store")
	}
	candidateMarkerAfter, err := os.ReadFile(filepath.Join(candidateHistory, historyOwnerFile))
	if err != nil || !reflect.DeepEqual(candidateMarkerBefore, candidateMarkerAfter) {
		t.Fatalf("candidate owner marker was changed: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}
