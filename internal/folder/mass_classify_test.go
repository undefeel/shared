package folder

import (
	"fmt"
	"reflect"
	"testing"
)

func TestMassChangeThresholdAdmission(t *testing.T) {
	thresholdCases := []struct {
		name   string
		counts massCounts
		want   bool
	}{
		{name: "exact twenty percent", counts: massCounts{BaselineFiles: 5, DeleteCount: 1}},
		{name: "over twenty percent", counts: massCounts{BaselineFiles: 5, ReplaceCount: 2}, want: true},
		{name: "exact thousand and twenty percent", counts: massCounts{BaselineFiles: 5000, DeleteCount: 1000}},
		{name: "one over thousand in one category", counts: massCounts{BaselineFiles: 10000, ReplaceCount: 1001}, want: true},
		{name: "categories are independent", counts: massCounts{BaselineFiles: 10000, DeleteCount: 600, ReplaceCount: 600}},
		{name: "zero baseline", counts: massCounts{DeleteCount: 1, ReplaceCount: 1}},
	}
	for _, tc := range thresholdCases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.counts.exceeded(); got != tc.want {
				t.Fatalf("exceeded() = %v, want %v", got, tc.want)
			}
		})
	}

	live := map[string]*FileInfo{
		"a":       massTestFile("a", "old-a"),
		"b":       massTestFile("b", "old-b"),
		"c":       massTestFile("c", "same"),
		"d":       massTestFile("d", "old-d"),
		"e":       massTestFile("e", "old-e"),
		"retired": {Name: "retired", Deleted: true, Version: Vector{"local": 1}},
	}
	selected := []FileInfo{
		{Name: "a", Deleted: true, Version: Vector{"local": 2}},
		{Name: "b", Hash: "new-b", Version: Vector{"local": 2}},
		{Name: "c", Hash: "same", Size: 99, ModTime: 123, Exec: true, Version: Vector{"local": 2}},
		{Name: "d", Deleted: true, Version: Vector{"local": 2}},
		*massTestFile("new-path", "new"), // Addition does not enter either count.
		{Name: "retired", Deleted: true, Version: Vector{"local": 2}},
	}
	before := append([]FileInfo(nil), selected...)
	// Identical duplicate records count once. Missing e is not a deletion.
	selected = append(selected, selected[2])
	counts, err := classifyMassChanges(live, selected)
	if err != nil {
		t.Fatal(err)
	}
	if counts.BaselineFiles != 5 || counts.DeleteCount != 2 || counts.ReplaceCount != 1 {
		t.Fatalf("unexpected classification: %+v", counts)
	}
	if !reflect.DeepEqual(counts.DeleteExamples, []string{"a", "d"}) ||
		!reflect.DeepEqual(counts.ReplaceExamples, []string{"b"}) {
		t.Fatalf("examples are not canonical: %+v", counts)
	}
	if !reflect.DeepEqual(selected[:len(before)], before) {
		t.Fatal("classifier mutated the caller's selected slice")
	}

	const baselineSize = 5000
	largeLive := make(map[string]*FileInfo, baselineSize)
	for i := range baselineSize {
		name := fmt.Sprintf("file-%04d", i)
		largeLive[name] = massTestFile(name, "old")
	}
	for _, deleteCount := range []int{1000, 1001} {
		candidate := make([]FileInfo, deleteCount)
		for i := range candidate {
			name := fmt.Sprintf("file-%04d", i)
			candidate[i] = FileInfo{Name: name, Deleted: true, Version: Vector{"local": 2}}
		}
		got, err := classifyMassChanges(largeLive, candidate)
		if err != nil {
			t.Fatal(err)
		}
		if got.BaselineFiles != baselineSize || got.DeleteCount != deleteCount || got.exceeded() != (deleteCount == 1001) {
			t.Fatalf("delete count %d classified as %+v", deleteCount, got)
		}
	}

	additions, err := classifyMassChanges(nil, []FileInfo{*massTestFile("only-addition", "new")})
	if err != nil {
		t.Fatal(err)
	}
	if additions.BaselineFiles != 0 || additions.DeleteCount != 0 || additions.ReplaceCount != 0 || additions.exceeded() {
		t.Fatalf("zero-baseline additions were destructive: %+v", additions)
	}
	if _, err := classifyMassChanges(nil, []FileInfo{{Name: "../unsafe", Deleted: true}}); err == nil {
		t.Fatal("unsafe candidate path was accepted")
	}
}

func TestMassDigestCanonicalIdentity(t *testing.T) {
	a := FileInfo{Name: "a", Hash: "hash-a", Size: 4, ModTime: 10, Exec: true, Version: Vector{"peer-b": 2, "peer-a": 1}}
	b := FileInfo{Name: "b", Hash: "hash-b", Size: 7, Version: Vector{"peer-c": 3}}
	ordered, err := massDigest([]FileInfo{a, b})
	if err != nil {
		t.Fatal(err)
	}
	reorderedA := a
	reorderedA.Version = Vector{}
	reorderedA.Version["peer-a"] = 1
	reorderedA.Version["peer-b"] = 2
	reorderedB := b
	reorderedB.Disk = "local-only-name"
	reorderedB.StoreDeletedAt = 123456
	reordered, err := massDigest([]FileInfo{reorderedB, reorderedA, a})
	if err != nil {
		t.Fatal(err)
	}
	if ordered != reordered {
		t.Fatal("digest changed with record order, duplicate, vector order, or local-only metadata")
	}

	mutations := []struct {
		name string
		edit func(*FileInfo)
	}{
		{name: "name", edit: func(fi *FileInfo) { fi.Name = "changed" }},
		{name: "hash", edit: func(fi *FileInfo) { fi.Hash = "changed" }},
		{name: "tombstone", edit: func(fi *FileInfo) { fi.Deleted = true }},
		{name: "size", edit: func(fi *FileInfo) { fi.Size++ }},
		{name: "exec", edit: func(fi *FileInfo) { fi.Exec = !fi.Exec }},
		{name: "mtime", edit: func(fi *FileInfo) { fi.ModTime++ }},
		{name: "version", edit: func(fi *FileInfo) { fi.Version["peer-a"]++ }},
	}
	for _, tc := range mutations {
		t.Run(tc.name, func(t *testing.T) {
			changed := a
			changed.Version = a.Version.Copy()
			tc.edit(&changed)
			got, err := massDigest([]FileInfo{changed, b})
			if err != nil {
				t.Fatal(err)
			}
			if got == ordered {
				t.Fatal("identity-changing edit retained the digest")
			}
		})
	}

	conflict := a
	conflict.Hash = "contradictory"
	if _, err := massDigest([]FileInfo{a, conflict}); err == nil {
		t.Fatal("contradictory duplicate name was accepted")
	}
	if _, err := massDigest([]FileInfo{{Name: "a/../unsafe"}}); err == nil {
		t.Fatal("unsafe digest path was accepted")
	}
}

func massTestFile(name, hash string) *FileInfo {
	return &FileInfo{Name: name, Hash: hash, Size: 1, Version: Vector{"local": 1}}
}
