package folder

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

// renumberVolume implements the contract rootVolumeUUID promises: "" with nil
// for a filesystem that reports no stable volume identity.
func renumberVolume(t *testing.T, f *Folder) string {
	t.Helper()
	if f.volume == "" {
		t.Skip("the test filesystem reports no volume UUID")
	}
	return f.volume
}

// simulateRenumber records the device number this volume had on a previous boot
// and keeps it as the logical unit of every observation, exactly the projection
// a renumbering restart installs. Only the recorded number changes here, because
// a fixture cannot renumber a live kernel device.
func simulateRenumber(t *testing.T, f *Folder) uint64 {
	t.Helper()
	previous := f.binding.Device + 4096
	f.mu.Lock()
	f.binding.Device = previous
	f.mu.Unlock()
	f.root.devices.pin(f.root.devices.kernel, previous)
	if err := f.save(); err != nil {
		t.Fatal(err)
	}
	return previous
}

// addRenumberHistoryRecord writes one fully owned history entry that predates a
// renumbering restart, through the same validation production uses.
func addRenumberHistoryRecord(t *testing.T, f *Folder) historyManifest {
	t.Helper()
	dir, err := f.openHistoryDir(true)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	body := []byte("report from before the restart")
	id := historyID{0x11}
	leaf := id.carrierLeaf()
	carrier, err := openRegularAt(dir, leaf, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = carrier.Write(body); err != nil {
		_ = carrier.Close()
		t.Fatal(err)
	}
	if err = carrier.Sync(); err != nil {
		_ = carrier.Close()
		t.Fatal(err)
	}
	if err = carrier.Close(); err != nil {
		t.Fatal(err)
	}
	identity, exists, err := historyLeafIdentity(dir, leaf, f.deviceMap())
	if err != nil || !exists {
		t.Fatalf("carrier identity: exists=%v err=%v", exists, err)
	}
	sum := sha256.Sum256(body)
	name := "docs/report.txt"
	m := historyManifest{
		Schema: historyManifestSchema, ID: id, StoreID: f.store.state.StoreID, TxID: [16]byte{0x22},
		Ordinal: 0, Binding: f.binding, ConfirmedGeneration: f.confirmedGeneration,
		Before: FileInfo{Name: name, Disk: name, Size: int64(len(body)), Hash: hex.EncodeToString(sum[:]), Version: Vector{"me": 2}},
		Event:  "deleted", CreatedAt: f.persistHooks.clockNow().UnixNano(), Carrier: identity, State: "retained",
	}
	if err = f.writeHistoryManifest(dir, m); err != nil {
		t.Fatal(err)
	}
	return m
}

func listRenumberHistory(t *testing.T, f *Folder) HistoryPage {
	t.Helper()
	page, err := f.ListHistory(context.Background(), f.ConfirmedGeneration(), "", "", 10)
	if err != nil {
		t.Fatalf("history listing after renumbering: %v", err)
	}
	return page
}

func openRenumbered(t *testing.T, f *Folder) *Folder {
	t.Helper()
	g, err := Open(f.Root, f.statePath, "me", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = g.Close() })
	return fastFolder(g)
}

// A renumbered mount device is the same volume: the recorded path, inode and
// volume UUID still match, so the root stays trusted, a real scan and the
// history written before the restart stay usable, and repeated restarts agree.
func TestRenumberVolumeKeepsRootIdentityAndHistory(t *testing.T) {
	f := rootStateFixture(t)
	volume := renumberVolume(t, f)
	if err := os.MkdirAll(filepath.Join(f.Root, "docs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(f.Root, "docs", "report.txt"), []byte("local body"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := f.Scan(); err != nil {
		t.Fatal(err)
	}
	previous := simulateRenumber(t, f)
	m := addRenumberHistoryRecord(t, f)
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	g := openRenumbered(t, f)
	if blocked := g.Blocked(); blocked != nil {
		t.Fatalf("renumbering latched the root: %+v", blocked)
	}
	if g.binding.Device != previous {
		t.Fatalf("binding device %d, want the recorded %d", g.binding.Device, previous)
	}
	if g.volume != volume {
		t.Fatalf("recorded volume %q changed to %q", volume, g.volume)
	}
	if err := g.Scan(); err != nil {
		t.Fatalf("scan after renumbering: %v", err)
	}
	page := listRenumberHistory(t, g)
	if len(page.Entries) != 1 || page.Entries[0].ID != m.ID.String() {
		t.Fatalf("history from before the renumbering: %+v", page.Entries)
	}
	if _, _, ok := g.Lookup("docs/report.txt"); !ok {
		t.Fatal("indexed file lost after renumbering")
	}

	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	h := openRenumbered(t, f)
	if blocked := h.Blocked(); blocked != nil || h.binding.Device != previous {
		t.Fatalf("second restart: latch=%+v device=%d", blocked, h.binding.Device)
	}
	if page = listRenumberHistory(t, h); len(page.Entries) != 1 {
		t.Fatalf("history after the second restart: %+v", page.Entries)
	}
}

// A different volume behind the same path, an unreadable volume identity, a
// replaced root inode and an already latched legacy binding must all fail
// closed without adopting the new volume or touching the indexed data.
func TestRenumberVolumeRejectsForeignOrUnreadableVolume(t *testing.T) {
	setup := func(t *testing.T) (*Folder, string) {
		t.Helper()
		f := rootStateFixture(t)
		volume := f.volume
		if err := os.WriteFile(filepath.Join(f.Root, "keep.txt"), []byte("kept"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := f.Scan(); err != nil {
			t.Fatal(err)
		}
		simulateRenumber(t, f)
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		return f, volume
	}

	t.Run("foreign volume", func(t *testing.T) {
		f, volume := setup(t)
		if volume == "" {
			t.Skip("the test filesystem reports no volume UUID")
		}
		g := openRenumbered(t, f)
		if g.Blocked() != nil {
			t.Fatalf("renumbered volume did not verify: %+v", g.Blocked())
		}
		g.mu.Lock()
		g.volume = "00112233445566778899aabbccddeeff"
		g.mu.Unlock()
		if err := g.save(); err != nil {
			t.Fatal(err)
		}
		if err := g.Close(); err != nil {
			t.Fatal(err)
		}
		h := openRenumbered(t, f)
		blocked := h.Blocked()
		if blocked == nil || blocked.Code != "root_changed" {
			t.Fatalf("foreign volume accepted: %+v", blocked)
		}
		if got, err := os.ReadFile(filepath.Join(h.Root, "keep.txt")); err != nil || string(got) != "kept" {
			t.Fatalf("rejected volume changed data: %q err=%v", got, err)
		}
	})

	t.Run("unreadable volume", func(t *testing.T) {
		f, volume := setup(t)
		if volume == "" {
			t.Skip("the test filesystem reports no volume UUID")
		}
		volumeUUIDReader = func(*os.File) (string, error) {
			return "", errors.New("volume identity unavailable")
		}
		t.Cleanup(func() { volumeUUIDReader = rootVolumeUUID })
		g, err := Open(f.Root, f.statePath, "me", nil)
		if err != nil {
			t.Fatal(err)
		}
		defer g.Close()
		fastFolder(g)
		if blocked := g.Blocked(); blocked == nil {
			t.Fatal("an unreadable volume identity was accepted")
		}
		if got, err := os.ReadFile(filepath.Join(f.Root, "keep.txt")); err != nil || string(got) != "kept" {
			t.Fatalf("unreadable volume changed data: %q err=%v", got, err)
		}
	})

	t.Run("replaced root", func(t *testing.T) {
		f, volume := setup(t)
		if volume == "" {
			t.Skip("the test filesystem reports no volume UUID")
		}
		if err := os.Rename(f.Root, f.Root+"-old"); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(f.Root, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(f.Root, "keep.txt"), []byte("other"), 0o644); err != nil {
			t.Fatal(err)
		}
		g := openRenumbered(t, f)
		blocked := g.Blocked()
		if blocked == nil || blocked.Code != "root_changed" {
			t.Fatalf("replaced root inode accepted: %+v", blocked)
		}
		if got, err := os.ReadFile(filepath.Join(f.Root, "keep.txt")); err != nil || string(got) != "other" {
			t.Fatalf("rejected root was modified: %q err=%v", got, err)
		}
	})

	t.Run("recycled identity", func(t *testing.T) {
		f := rootStateFixture(t)
		renumberVolume(t, f)
		if err := f.Scan(); err != nil {
			t.Fatal(err)
		}
		previous := simulateRenumber(t, f)
		addRenumberHistoryRecord(t, f)
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		g := openRenumbered(t, f)
		if blocked := g.Blocked(); blocked != nil {
			t.Fatalf("renumbered volume latched: %+v", blocked)
		}
		// Another volume that reuses the recorded device number and the root
		// inode satisfies every comparable field of the binding.
		g.mu.Lock()
		g.volume = "00112233445566778899aabbccddeeff"
		g.mu.Unlock()
		if err := g.validateHistoryRoot(); err == nil {
			t.Fatal("history was inherited by a different volume with a recycled identity")
		}
		if g.binding.Device != previous {
			t.Fatalf("binding device rewritten to %d", g.binding.Device)
		}
	})

	t.Run("latched legacy binding", func(t *testing.T) {
		f, _ := setup(t)
		previous := f.binding.Device
		// Drop the UUID evidence and keep the latch this state produces.
		latched := openRenumbered(t, f)
		latched.mu.Lock()
		latched.volume = ""
		latched.mu.Unlock()
		if err := latched.save(); err != nil {
			t.Fatal(err)
		}
		if err := latched.Close(); err != nil {
			t.Fatal(err)
		}
		g := openRenumbered(t, f)
		blocked := g.Blocked()
		if blocked == nil || blocked.Code != "root_changed" {
			t.Fatalf("legacy mismatch without a latch: %+v", blocked)
		}
		if g.volume != "" {
			t.Fatalf("latched legacy binding silently adopted volume %q", g.volume)
		}
		token := g.Blocked().Token
		if err := g.Close(); err != nil {
			t.Fatal(err)
		}
		h := openRenumbered(t, f)
		if again := h.Blocked(); again == nil || again.Token != token || h.volume != "" {
			t.Fatalf("latch did not survive a restart: %+v volume=%q", again, h.volume)
		}
		if got, err := os.ReadFile(filepath.Join(h.Root, "keep.txt")); err != nil || string(got) != "kept" {
			t.Fatalf("latched legacy binding changed user data: %q err=%v", got, err)
		}
		// Only an explicit confirmation rebinds a legacy binding.
		if err := h.Confirm(token, "rebind", h.Root); err != nil {
			t.Fatalf("explicit confirmation after a legacy mismatch: %v", err)
		}
		if h.Blocked() != nil || h.volume == "" || h.binding.Device == previous {
			t.Fatalf("confirmation left latch=%+v device=%d volume=%q", h.Blocked(), h.binding.Device, h.volume)
		}
	})
}

// A pending intent recorded before the renumbering must replay on the same
// volume, and a foreign carrier identity must still be refused.
func TestRenumberVolumePendingRecovery(t *testing.T) {
	prepare := func(t *testing.T) (*Folder, uint64) {
		t.Helper()
		f := rootStateFixture(t)
		renumberVolume(t, f)
		hash := func(body string) string {
			sum := sha256.Sum256([]byte(body))
			return hex.EncodeToString(sum[:])
		}
		before := &FileInfo{Name: "a", Hash: hash("old"), Size: 3, Version: Vector{"local": 1}}
		after := &FileInfo{Name: "a", Hash: hash("new"), Size: 3, Version: Vector{"peer": 1}}
		if err := os.WriteFile(filepath.Join(f.Root, "a"), []byte("old"), 0o600); err != nil {
			t.Fatal(err)
		}
		f.files["a"] = before
		if err := f.save(); err != nil {
			t.Fatal(err)
		}
		previous := f.binding.Device + 4096
		f.mu.Lock()
		f.binding.Device = previous
		f.mu.Unlock()
		f.root.devices.pin(f.root.devices.kernel, previous)
		if err := f.save(); err != nil {
			t.Fatal(err)
		}
		// The intent, the capture and the committed index all belong to the boot
		// whose device number was previous; only the kernel number differs now.
		c, err := f.root.prepareCapture("a")
		if err != nil {
			t.Fatal(err)
		}
		if err := c.take(); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(f.Root, "a"), []byte("new"), 0o600); err != nil {
			t.Fatal(err)
		}
		f.files["a"] = after
		if err := f.save(); err != nil {
			t.Fatal(err)
		}
		captured, err := f.root.openRead(c.Recovery)
		if err != nil {
			t.Fatal(err)
		}
		var st unix.Stat_t
		if err := unix.Fstat(int(captured.Fd()), &st); err != nil {
			t.Fatal(err)
		}
		if err := captured.Close(); err != nil {
			t.Fatal(err)
		}
		j := journalIntent{TxID: "renumber", Generation: f.durableGeneration, Binding: f.binding,
			Before: before, After: after, Target: "a", Capture: c.Recovery,
			Identity: captureIdentity{f.deviceMap().device(uint64(st.Dev)), uint64(st.Ino)}}
		if err := f.writeIntent(j); err != nil {
			t.Fatal(err)
		}
		if err := f.blockRoot("root_changed", "simulated renumbering restart"); err == nil {
			t.Fatal("expected the renumbering latch")
		}
		if err := c.Close(); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		return f, previous
	}

	t.Run("same volume", func(t *testing.T) {
		f, previous := prepare(t)
		g := openRenumbered(t, f)
		blocked := g.Blocked()
		if blocked == nil {
			t.Fatal("pending recovery ran without confirmation")
		}
		if err := g.Confirm(blocked.Token, "rebind", g.Root); err != nil {
			t.Fatalf("confirmation after renumbering: %v", err)
		}
		if g.Blocked() != nil || g.binding.Device != previous {
			t.Fatalf("confirmation changed latch=%+v device=%d", g.Blocked(), g.binding.Device)
		}
		body, err := os.ReadFile(filepath.Join(g.Root, "a"))
		if err != nil || string(body) != "new" {
			t.Fatalf("committed target changed during recovery: %q err=%v", body, err)
		}
		entries, err := os.ReadDir(g.Root)
		if err != nil {
			t.Fatal(err)
		}
		preserved := false
		for _, entry := range entries {
			if entry.Name() == "a" {
				continue
			}
			if body, readErr := os.ReadFile(filepath.Join(g.Root, entry.Name())); readErr == nil && string(body) == "old" {
				preserved = true
			}
		}
		if !preserved {
			t.Fatalf("captured original was not preserved: %+v", entries)
		}
		if _, err := os.Lstat(g.intentPath()); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("pending intent survived recovery: %v", err)
		}
	})

	t.Run("foreign carrier", func(t *testing.T) {
		f, previous := prepare(t)
		g := openRenumbered(t, f)
		blocked := g.Blocked()
		if blocked == nil {
			t.Fatal("pending recovery ran without confirmation")
		}
		intent, err := os.ReadFile(g.intentPath())
		if err != nil {
			t.Fatal(err)
		}
		var j journalIntent
		if err := json.Unmarshal(intent, &j); err != nil {
			t.Fatal(err)
		}
		j.Identity.Device = previous + 1
		if err := g.writeIntent(j); err != nil {
			t.Fatal(err)
		}
		if err := g.Confirm(blocked.Token, "rebind", g.Root); err == nil {
			t.Fatal("recovery accepted a foreign carrier device")
		}
		if again := g.Blocked(); again == nil || again.Token != blocked.Token {
			t.Fatalf("refused recovery changed the latch: %+v", again)
		}
		if _, err := os.Lstat(g.intentPath()); err != nil {
			t.Fatalf("refused recovery removed the pending intent: %v", err)
		}
	})
}

// The kernel-to-logical projection must stay injective: a number that belongs to
// another volume can never be reported as this root's recorded device.
func TestRenumberVolumeDeviceProjection(t *testing.T) {
	m := deviceMap{kernel: 5, logical: 9}
	if got := m.device(5); got != 9 {
		t.Fatalf("this volume projected to %d, want 9", got)
	}
	if got := m.device(9); got != foreignDevice {
		t.Fatalf("foreign volume reusing the recorded number projected to %d", got)
	}
	if got := m.device(7); got != 7 {
		t.Fatalf("unrelated device %d changed", got)
	}
	if got := (deviceMap{kernel: 5}).device(9); got != 9 {
		t.Fatalf("kernel units changed: %d", got)
	}
	if validVolumeUUID(zeroVolumeUUID) {
		t.Fatal("the all-zero volume UUID was accepted as evidence")
	}
	if !validVolumeUUID("00112233445566778899aabbccddeeff") {
		t.Fatal("a well-formed volume UUID was rejected")
	}
}
