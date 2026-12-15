package folder

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func reuseSeed(t *testing.T) *node {
	t.Helper()
	n := newNode(t, "A")
	t.Cleanup(func() { n.f.Close() })
	n.write(t, "donor", "body", time.Unix(100, 0))
	if err := n.f.Scan(); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestReuseApplyAndChangedDonor(t *testing.T) {
	for _, changed := range []bool{false, true} {
		t.Run(map[bool]string{false: "reuse", true: "changed"}[changed], func(t *testing.T) {
			n := newNode(t, "A")
			defer n.f.Close()
			n.write(t, "donor", "body", time.Unix(100, 0))
			if e := n.f.Scan(); e != nil {
				t.Fatal(e)
			}
			if changed {
				n.write(t, "donor", "edit", time.Unix(101, 0))
			}
			r := incoming("body", Vector{"B": 2}, 200e9)
			r.Exec = true
			calls := 0
			beforeWrites := n.f.WriteStats()
			a, b := n.f.ApplyRemote(context.Background(), "B", []FileInfo{r}, func(_ context.Context, _ FileInfo, w io.Writer) error {
				calls++
				_, e := io.WriteString(w, "body")
				return e
			}, nil)
			if a != 1 || b != 0 {
				t.Fatalf("apply=%d failed=%d", a, b)
			}
			want := 0
			if changed {
				want = 1
			}
			if calls != want {
				t.Fatalf("fetch=%d want=%d", calls, want)
			}
			afterWrites := n.f.WriteStats()
			cloneBytes := afterWrites.CloneFallbackBytes - beforeWrites.CloneFallbackBytes +
				afterWrites.CoWCloneBytes - beforeWrites.CoWCloneBytes
			wantClones := uint64(0)
			if !changed {
				wantClones = uint64(len("body")) // the private donor reuse copy only
			}
			if cloneBytes != wantClones {
				t.Fatalf("clone bytes=%d want=%d stats before=%+v after=%+v", cloneBytes, wantClones, beforeWrites, afterWrites)
			}
			stagingBytes := afterWrites.FullBodyStagingBytes - beforeWrites.FullBodyStagingBytes
			wantStaging := uint64(0)
			if changed {
				wantStaging = uint64(len("body"))
			}
			if stagingBytes != wantStaging {
				t.Fatalf("full-body staging bytes=%d want=%d", stagingBytes, wantStaging)
			}
			body, _ := os.ReadFile(filepath.Join(n.f.Root, "x"))
			if string(body) != "body" {
				t.Fatal(string(body))
			}
			st, _ := os.Stat(filepath.Join(n.f.Root, "x"))
			if st.Mode().Perm() != 0755 {
				t.Fatalf("mode=%o", st.Mode().Perm())
			}
			r.Version = Vector{"B": 3}
			r.Exec = false
			if e := os.Chmod(filepath.Join(n.f.Root, "x"), 0700); e != nil {
				t.Fatal(e)
			}
			if e := n.f.Scan(); e != nil {
				t.Fatal(e)
			}
			// A dominating remote vector keeps rw permissions while changing Exec.
			idx, _ := n.f.Snapshot()
			for _, fi := range idx {
				if fi.Name == "x" {
					r.Version = fi.Version.Copy()
					r.Version["B"] += 10
				}
			}
			a, b = n.f.ApplyRemote(context.Background(), "B", []FileInfo{r}, func(context.Context, FileInfo, io.Writer) error { t.Fatal("equal target fetched"); return nil }, nil)
			if a != 1 || b != 0 {
				t.Fatalf("exec apply=%d failed=%d", a, b)
			}
			st, _ = os.Stat(filepath.Join(n.f.Root, "x"))
			if st.Mode().Perm() != 0600 {
				t.Fatalf("permissions=%o", st.Mode().Perm())
			}
		})
	}
}

func TestReuseValidationPreservesSubstitutedLeaf(t *testing.T) {
	n := reuseSeed(t)
	r := incoming("body", Vector{"B": 1}, 200e9)
	fetchCalls := 0
	var replacedPath string
	root := n.f.root
	tmp, err := n.f.downloadOrReuseWith(context.Background(), root, r, func(_ context.Context, _ FileInfo, w io.Writer) error {
		fetchCalls++
		_, err := io.WriteString(w, "body")
		return err
	}, func(src *os.File, name string, size int64) (*os.File, error) {
		dst, err := root.cloneFile(src, name, size)
		if err != nil {
			return dst, err
		}
		replacedPath = filepath.Join(n.f.Root, name)
		if err := os.Remove(replacedPath); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(replacedPath, []byte("replacement"), 0600); err != nil {
			t.Fatal(err)
		}
		return dst, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer tmp.close()
	if fetchCalls != 1 {
		t.Fatalf("fetch calls=%d, want fallback once", fetchCalls)
	}
	if tmp.name == filepath.Base(replacedPath) {
		t.Fatal("returned substituted staging leaf")
	}
	got, err := os.ReadFile(filepath.Join(n.f.Root, tmp.name))
	if err != nil || string(got) != "body" {
		t.Fatalf("returned body=%q err=%v", got, err)
	}
	got, err = os.ReadFile(replacedPath)
	if err != nil || string(got) != "replacement" {
		t.Fatalf("replacement=%q err=%v", got, err)
	}
	if stats := n.f.WriteStats(); stats.DeltaNetworkBytesAvoided != 0 {
		t.Fatalf("rejected reuse reported delta savings: %+v", stats)
	}
}

func TestReuseChangedDuringCloneFallsBack(t *testing.T) {
	n := reuseSeed(t)
	r := incoming("body", Vector{"B": 1}, 200e9)
	calls := 0
	root := n.f.root
	tmp, e := n.f.downloadOrReuseWith(context.Background(), root, r, func(_ context.Context, _ FileInfo, w io.Writer) error {
		calls++
		_, e := io.WriteString(w, "body")
		return e
	}, func(src *os.File, name string, size int64) (*os.File, error) {
		dst, e := root.cloneFile(src, name, size)
		if e == nil {
			n.write(t, "donor", "edit", time.Unix(101, 0))
		}
		return dst, e
	})
	if e != nil {
		t.Fatal(e)
	}
	defer tmp.close()
	if calls != 1 {
		t.Fatalf("network calls=%d", calls)
	}
	body, e := os.ReadFile(filepath.Join(n.f.Root, tmp.name))
	if e != nil || string(body) != "body" {
		t.Fatalf("body=%q err=%v", body, e)
	}
}

func TestReuseSymlinkDonorFallsBack(t *testing.T) {
	n := reuseSeed(t)
	outside := filepath.Join(t.TempDir(), "outside")
	os.WriteFile(outside, []byte("body"), 0600)
	os.Remove(filepath.Join(n.f.Root, "donor"))
	os.Symlink(outside, filepath.Join(n.f.Root, "donor"))
	calls := 0
	r := incoming("body", Vector{"B": 1}, 200e9)
	root := n.f.root
	tmp, e := n.f.downloadOrReuse(context.Background(), root, r, func(_ context.Context, _ FileInfo, w io.Writer) error {
		calls++
		_, e := io.WriteString(w, "body")
		return e
	})
	if e != nil {
		t.Fatal(e)
	}
	defer tmp.close()
	if calls != 1 {
		t.Fatal("followed donor symlink")
	}
}

func TestReuseDurableVectorAndRestartIndex(t *testing.T) {
	n := newNode(t, "A")
	defer func() { n.f.Close() }()
	n.write(t, "donor", "body", time.Unix(100, 0))
	if e := n.f.Scan(); e != nil {
		t.Fatal(e)
	}
	root, state, logger := n.f.Root, n.f.statePath, n.f.log
	r := incoming("body", Vector{"B": 1}, 200e9)
	a, b := n.f.ApplyRemote(context.Background(), "B", []FileInfo{r}, func(context.Context, FileInfo, io.Writer) error { t.Fatal("fetched"); return nil }, nil)
	if a != 1 || b != 0 {
		t.Fatalf("apply=%d/%d", a, b)
	}
	if e := n.f.Close(); e != nil {
		t.Fatal(e)
	}
	reopened, e := Open(root, state, "A", logger)
	if e != nil {
		t.Fatal(e)
	}
	n.f = reopened
	idx, _ := n.f.Snapshot()
	found := false
	for _, fi := range idx {
		if fi.Name == "x" {
			found = true
			if fi.Version.Compare(r.Version) != Equal {
				t.Fatal("vector lost")
			}
		}
	}
	if !found {
		t.Fatal("target lost")
	}
	r.Name = "next"
	if !n.f.hasReusableContent(r) {
		t.Fatal("restart index unavailable")
	}
}

func TestReuseDeleteUpdatesIndex(t *testing.T) {
	n := newNode(t, "A")
	defer n.f.Close()
	n.write(t, "donor", "body", time.Unix(100, 0))
	n.write(t, "keep", "other", time.Unix(100, 0))
	if e := n.f.Scan(); e != nil {
		t.Fatal(e)
	}
	r := incoming("body", Vector{"B": 1}, 200e9)
	if !n.f.hasReusableContent(r) {
		t.Fatal("missing donor")
	}
	if e := os.Remove(filepath.Join(n.f.Root, "donor")); e != nil {
		t.Fatal(e)
	}
	if e := n.f.Scan(); e != nil {
		t.Fatal(e)
	}
	if candidates := n.f.reuseCandidates(r); len(candidates) != 0 {
		t.Fatalf("deleted donor indexed: %+v", candidates)
	}
}
