//go:build darwin

package folder

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The volume UUID must come from the pinned descriptor alone: the same
// filesystem seen through two independent descriptors, an unrelated directory
// on that volumes, and the same descriptors after the root directory was
// renamed all have to agree.
func TestRootVolumeUUIDStableAcrossDescriptorsAndRename(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "root")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	first, err := openRootFS(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := openRootFS(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()

	uuid, err := rootVolumeUUID(first.root)
	if err != nil {
		t.Fatalf("rootVolumeUUID(first): %v", err)
	}
	if len(uuid) != 32 {
		t.Fatalf("uuid = %q, want 32 hex digits", uuid)
	}
	if uuid != strings.ToLower(uuid) || strings.Trim(uuid, "0123456789abcdef") != "" {
		t.Fatalf("uuid = %q, want lowercase hex without dashes", uuid)
	}
	if uuid == strings.Repeat("0", 32) {
		t.Fatalf("uuid = %q, want a nonzero volume UUID", uuid)
	}
	// One-off evidence: compare this value with
	// diskutil info <temporary directory volume> while reviewing.
	t.Logf("temporary volume uuid %s", uuid)

	duplicate, err := rootVolumeUUID(second.root)
	if err != nil {
		t.Fatalf("rootVolumeUUID(second): %v", err)
	}
	if duplicate != uuid {
		t.Fatalf("second descriptor uuid = %q, want %q", duplicate, uuid)
	}

	other := filepath.Join(base, "other")
	if err := os.Mkdir(other, 0o755); err != nil {
		t.Fatal(err)
	}
	otherRoot, err := openRootFS(other)
	if err != nil {
		t.Fatal(err)
	}
	defer otherRoot.Close()
	otherUUID, err := rootVolumeUUID(otherRoot.root)
	if err != nil {
		t.Fatalf("rootVolumeUUID(other): %v", err)
	}
	if otherUUID != uuid {
		t.Fatalf("unrelated directory on the same volume uuid = %q, want %q", otherUUID, uuid)
	}

	renamed := filepath.Join(base, "root-renamed")
	if err := os.Rename(dir, renamed); err != nil {
		t.Fatal(err)
	}
	afterRename, err := rootVolumeUUID(first.root)
	if err != nil {
		t.Fatalf("rootVolumeUUID after rename: %v", err)
	}
	if afterRename != uuid {
		t.Fatalf("uuid after rename = %q, want %q", afterRename, uuid)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("old path still exists or wrong error: %v", err)
	}
	if _, err := os.Stat(renamed); err != nil {
		t.Fatalf("renamed directory missing: %v", err)
	}
}

func TestRootVolumeUUIDClosedDescriptor(t *testing.T) {
	dir := t.TempDir()
	file, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rootVolumeUUID(file); err != nil {
		t.Fatalf("rootVolumeUUID(open): %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	uuid, err := rootVolumeUUID(file)
	if err == nil {
		t.Fatalf("rootVolumeUUID(closed) = %q, want an error", uuid)
	}
	if uuid != "" {
		t.Fatalf("rootVolumeUUID(closed) uuid = %q, want empty", uuid)
	}
}
