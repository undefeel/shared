package folder

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type applyEvents struct{ events []Event }

func (*applyEvents) Plan(int, int64)                     {}
func (p *applyEvents) Done(_ FileInfo, e Event, _ int64) { p.events = append(p.events, e) }
func incoming(body string, v Vector, mt int64) FileInfo {
	return FileInfo{Name: "x", Hash: fmt.Sprintf("%x", sha256.Sum256([]byte(body))), Size: int64(len(body)), ModTime: mt, Version: v}
}
func bodyFetch(body string) Fetcher {
	return func(_ context.Context, _ FileInfo, w io.Writer) error { _, e := io.WriteString(w, body); return e }
}
func applySeed(t *testing.T) *node {
	t.Helper()
	n := newNode(t, "A")
	t.Cleanup(func() { n.f.Close() })
	n.write(t, "x", "old", time.Unix(100, 0))
	if e := n.f.Scan(); e != nil {
		t.Fatal(e)
	}
	return n
}
func assertBody(t *testing.T, n *node, want string) {
	t.Helper()
	got, ok := n.read("x")
	if !ok || got != want {
		t.Fatalf("body=%q want=%q", got, want)
	}
}

func TestApplyTwoPeersSameStatDifferentHash(t *testing.T) {
	n := applySeed(t)
	started, release := make(chan struct{}), make(chan struct{})
	old := incoming("one", Vector{"B": 1}, 200e9)
	newer := incoming("two", Vector{"A": 1, "B": 1, "C": 1}, 200e9)
	ev := &applyEvents{}
	done := make(chan [2]int, 1)
	go func() {
		a, b := n.f.ApplyRemote(context.Background(), "B", []FileInfo{old}, func(c context.Context, f FileInfo, w io.Writer) error {
			close(started)
			<-release
			return bodyFetch("one")(c, f, w)
		}, ev)
		done <- [2]int{a, b}
	}()
	<-started
	if _, b := n.f.ApplyRemote(context.Background(), "C", []FileInfo{newer}, bodyFetch("two"), nil); b != 0 {
		t.Fatal(b)
	}
	close(release)
	result := <-done
	if result[1] != 0 {
		t.Fatal(result)
	}
	assertBody(t, n, "two")
	if len(ev.events) != 0 {
		t.Fatal("stale forecast emitted event", ev.events)
	}
}

func TestApplyEditAgainstTombstone(t *testing.T) {
	n := applySeed(t)
	before, _ := n.f.Snapshot()
	r := FileInfo{Name: "x", Deleted: true, Version: Vector{"B": 1}}
	ev := &applyEvents{}
	if _, b := n.f.ApplyRemote(context.Background(), "B", []FileInfo{r}, nil, ev); b != 0 {
		t.Fatal(b)
	}
	assertBody(t, n, "old")
	after, _ := n.f.Snapshot()
	if after[0].Version.Compare(before[0].Version) != Greater || after[0].Version["B"] != 1 {
		t.Fatal(after)
	}
	if len(ev.events) != 0 {
		t.Fatal(ev.events)
	}
}

func TestApplyLocalWriteBeforeCapture(t *testing.T) {
	n := applySeed(t)
	r := incoming("new", Vector{"A": 1, "B": 1}, 200e9)
	ev := &applyEvents{}
	fetch := func(c context.Context, f FileInfo, w io.Writer) error {
		n.write(t, "x", "edit", time.Unix(300, 0))
		return bodyFetch("new")(c, f, w)
	}
	if _, b := n.f.ApplyRemote(context.Background(), "B", []FileInfo{r}, fetch, ev); b != 0 {
		t.Fatal(b)
	}
	assertBody(t, n, "edit")
	if len(ev.events) != 0 {
		t.Fatal("event for rejected incoming", ev.events)
	}
}

func TestApplyLocalWriteAfterCapture(t *testing.T) {
	n := applySeed(t)
	r := incoming("new", Vector{"A": 1, "B": 1}, 200e9)
	edited := false
	n.f.SetPersistenceProbe(PersistenceProbe{Fault: func(_, phase string, _, _ uint64) error {
		if !edited && phase == "G3a" {
			captures, e := filepath.Glob(filepath.Join(n.f.Root, tmpPrefix+"capture-*"))
			if e != nil {
				return e
			}
			if len(captures) != 1 {
				t.Fatalf("captures: %v", captures)
			}
			edited = true
			return os.WriteFile(captures[0], []byte("late"), 0600)
		}
		return nil
	}})
	ev := &applyEvents{}
	_, failed := n.f.ApplyRemote(context.Background(), "B", []FileInfo{r}, bodyFetch("new"), ev)
	if !edited || failed != 1 {
		t.Fatalf("edited=%v failed=%d", edited, failed)
	}
	// Группа откатывается на месте: папка не блокируется до перезапуска.
	if n.f.Blocked() != nil {
		t.Fatalf("локальная правка заблокировала папку: %v", n.f.Blocked())
	}
	if _, err := os.Stat(n.f.intentPath()); !os.IsNotExist(err) {
		t.Fatalf("откат оставил интент: %v", err)
	}
	// Захваченные «late»-байты возвращены на целевое имя без рестарта.
	assertBody(t, n, "late")
	// Скан публикует локальную правку, конфликт разрешится векторами версий.
	if err := n.f.Scan(); err != nil {
		t.Fatal(err)
	}
	fi, _, ok := n.f.Lookup("x")
	if !ok || fi.Hash != incoming("late", fi.Version, 0).Hash {
		t.Fatalf("скан не опубликовал локальную правку: %+v", fi)
	}
	if len(ev.events) != 0 {
		t.Fatal(ev.events)
	}
	// Повторное применение той же записи проходит без восстановления
	// (после скана локальная правка получила тик A:2 — запись пира
	// параллельна и новее по времени, побеждает она).
	newer := incoming("new", Vector{"A": 1, "B": 1}, 1<<62)
	if a, failed := n.f.ApplyRemote(context.Background(), "B", []FileInfo{newer}, bodyFetch("new"), nil); a != 1 || failed != 0 {
		t.Fatalf("повтор: %d %d", a, failed)
	}
	assertBody(t, n, "new")
	reopened, err := Open(n.f.Root, n.f.statePath, "A", n.f.log)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	body, err := os.ReadFile(filepath.Join(reopened.Root, "x"))
	if err != nil || string(body) != "new" {
		t.Fatalf("local bytes lost: %s %v", body, err)
	}
	if _, err = os.Stat(reopened.intentPath()); !os.IsNotExist(err) {
		t.Fatalf("rollback retained marker: %v", err)
	}
}

func TestApplyLocalCreateDuringGroup(t *testing.T) {
	n := newNode(t, "A")
	if err := n.f.Scan(); err != nil {
		t.Fatal(err)
	}
	r := incoming("new", Vector{"B": 1}, 200e9)
	created := false
	n.f.SetPersistenceProbe(PersistenceProbe{Phase: func(_, phase string) {
		// Целевое имя занимается локально до установки входящего файла
		// (окно между интентом и mutate).
		if !created && phase == "G2" {
			created = true
			if err := os.WriteFile(filepath.Join(n.f.Root, "x"), []byte("user"), 0600); err != nil {
				t.Error(err)
			}
		}
	}})
	ev := &applyEvents{}
	_, failed := n.f.ApplyRemote(context.Background(), "B", []FileInfo{r}, bodyFetch("new"), ev)
	if !created || failed != 1 {
		t.Fatalf("created=%v failed=%d", created, failed)
	}
	// Группа откатывается, папка не блокируется, интент убран.
	if n.f.Blocked() != nil {
		t.Fatalf("локальное создание заблокировало папку: %v", n.f.Blocked())
	}
	if _, err := os.Stat(n.f.intentPath()); !os.IsNotExist(err) {
		t.Fatalf("откат оставил интент: %v", err)
	}
	// Локальный файл цел, staged-входящий убран.
	assertBody(t, n, "user")
	if left, err := filepath.Glob(filepath.Join(n.f.Root, tmpPrefix+"*")); err != nil || len(left) != 0 {
		t.Fatalf("staged-файлы остались: %v %v", left, err)
	}
	// Скан публикует локальный файл, повторное применение сходится
	// (удалённая правка новее по времени — она побеждает, локальная
	// остаётся конфликтной копией).
	if err := n.f.Scan(); err != nil {
		t.Fatal(err)
	}
	newer := incoming("new", Vector{"B": 1}, 1<<62)
	if a, failed := n.f.ApplyRemote(context.Background(), "B", []FileInfo{newer}, bodyFetch("new"), nil); a != 1 || failed != 0 {
		t.Fatalf("повтор: %d %d", a, failed)
	}
	assertBody(t, n, "new")
	if len(ev.events) != 0 {
		t.Fatal(ev.events)
	}
}

func TestApplyCancelAfterDownload(t *testing.T) {
	n := applySeed(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := incoming("new", Vector{"A": 1, "B": 1}, 200e9)
	ev := &applyEvents{}
	fetch := func(c context.Context, f FileInfo, w io.Writer) error {
		e := bodyFetch("new")(c, f, w)
		cancel()
		return e
	}
	if a, b := n.f.ApplyRemote(ctx, "B", []FileInfo{r}, fetch, ev); a != 0 || b == 0 {
		t.Fatalf("%d %d", a, b)
	}
	assertBody(t, n, "old")
	if len(ev.events) != 0 {
		t.Fatal(ev.events)
	}
}

func TestApplyMergeOnlyAgainstSave(t *testing.T) {
	n := applySeed(t)
	r := incoming("old", Vector{"B": 1}, 100e9)
	before, _ := n.f.Snapshot()
	ev := &applyEvents{}
	var wg sync.WaitGroup
	errs := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			if e := n.f.save(); e != nil {
				errs <- e
				return
			}
		}
	}()
	if a, b := n.f.ApplyRemote(context.Background(), "B", []FileInfo{r}, nil, ev); a != 1 || b != 0 {
		t.Fatalf("%d %d", a, b)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
	after, _ := n.f.Snapshot()
	if after[0].Version["B"] != 1 || before[0].Version["B"] != 0 {
		t.Fatal(after, before)
	}
	if len(ev.events) != 0 {
		t.Fatal(ev.events)
	}
	reopened, e := Open(n.f.Root, n.f.statePath, "A", n.f.log)
	if e != nil {
		t.Fatal(e)
	}
	defer reopened.Close()
	disk, _ := reopened.Snapshot()
	if disk[0].Version["B"] != 1 {
		t.Fatal(disk)
	}
}
