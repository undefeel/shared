package folder

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// A control append after the root latch means the pre-latch generation can no
// longer be proven exactly. Confirmation must fail closed, keep the latch and
// preserve the pending intent instead of reconstructing a state by guesswork.
func TestConfirmRefusesFramesAfterLatch(t *testing.T) {
	f := rootStateFixture(t)
	if err := f.blockRoot("root_empty", "awaiting confirmation"); err == nil {
		t.Fatal("expected empty-root latch")
	}
	token := f.Blocked().Token
	if err := f.SetPeers([]string{"peer"}); err != nil {
		t.Fatal(err)
	}
	intentPath := filepath.Join(filepath.Dir(f.statePath), "intent.json")
	intent := []byte(`{"schema":3}`)
	if err := os.WriteFile(intentPath, intent, 0600); err != nil {
		t.Fatal(err)
	}
	err := f.Confirm(token, "rebind", f.Root)
	if !errors.Is(err, ErrPendingRootRecovery) {
		t.Fatalf("confirm error = %v, want %v", err, ErrPendingRootRecovery)
	}
	if blocked := f.Blocked(); blocked == nil || blocked.Token != token {
		t.Fatalf("confirm changed the latch: %+v", blocked)
	}
	if got, readErr := os.ReadFile(intentPath); readErr != nil || !bytes.Equal(got, intent) {
		t.Fatalf("confirm changed the pending intent: %q, err=%v", got, readErr)
	}
}

// A private recovery view may latch transiently, but that latch was never made
// durable by this confirmation. The live folder must keep its persisted token
// so the user can retry or restore the original root.
func TestConfirmKeepsPersistedLatchOnTransientRecovery(t *testing.T) {
	f := rootStateFixture(t)
	f.files["item"] = &FileInfo{Name: "item", Version: Vector{}}
	if err := f.save(); err != nil {
		t.Fatal(err)
	}
	if err := f.blockRoot("root_empty", "awaiting confirmation"); err == nil {
		t.Fatal("expected empty-root latch")
	}
	token := f.Blocked().Token
	intent, err := json.Marshal(journalIntent{
		TxID: "legacy-open-intent", Target: "item", Generation: 1,
		Binding: rootBinding{Path: f.Root, Device: f.binding.Device, Inode: f.binding.Inode + 1},
		After:   &FileInfo{Name: "item"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(f.intentPath(), intent, 0600); err != nil {
		t.Fatal(err)
	}
	if err = f.Confirm(token, "rebind", f.Root); err == nil {
		t.Fatal("confirmation accepted a mismatched legacy intent")
	}
	if blocked := f.Blocked(); blocked == nil || blocked.Token != token {
		t.Fatalf("transient recovery latch replaced the persisted token: %+v", blocked)
	}
	if got, err := os.ReadFile(f.intentPath()); err != nil || !bytes.Equal(got, intent) {
		t.Fatalf("confirmation changed the refused intent: %q, err=%v", got, err)
	}
}
