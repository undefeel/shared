package app

import (
	"os"
	"reflect"
	"testing"

	"sharedir/internal/config"
)

// TestSetPausedPreservesExternalConfigUntilReload проверяет, что пауза и
// возобновление меняют на диске только Paused, сохраняют внешние правки
// (папка, relay, параллельность, состав пиров) и не переносят их в работу
// до штатного Reload.
func TestSetPausedPreservesExternalConfigUntilReload(t *testing.T) {
	d := folderDaemon(t)
	id := membershipTestID(7)
	if err := d.Pair(id, "paired", "peer.example:22100"); err != nil {
		t.Fatalf("Pair: %v", err)
	}
	liveBefore := d.Config()
	if len(liveBefore.Peers) != 1 {
		t.Fatalf("paired peer is missing from live config: %+v", liveBefore.Peers)
	}

	newRoot := t.TempDir()
	external := liveBefore
	external.Folder = newRoot
	external.Paused = true
	external.Relay = "relay://external.example:443"
	external.DownloadConcurrency = 2
	external.Peers = nil
	requireNoError(t, external.Save(d.Home))

	requireNoError(t, d.SetPaused(true))
	wantLive := liveBefore
	wantLive.Paused = true
	if live := d.Config(); !reflect.DeepEqual(live, wantLive) {
		t.Fatalf("pause adopted unrelated external settings: live=%+v want=%+v", live, wantLive)
	}
	onDisk, err := config.Load(d.Home)
	requireNoError(t, err)
	wantDisk := external
	wantDisk.Paused = true
	if !reflect.DeepEqual(*onDisk, wantDisk) {
		t.Fatalf("pause overwrote external disk edits: got=%+v want=%+v", *onDisk, wantDisk)
	}

	requireNoError(t, d.SetPaused(false))
	if live := d.Config(); !reflect.DeepEqual(live, liveBefore) {
		t.Fatalf("resume adopted unrelated external settings: live=%+v want=%+v", live, liveBefore)
	}
	onDisk, err = config.Load(d.Home)
	requireNoError(t, err)
	wantDisk.Paused = false
	if !reflect.DeepEqual(*onDisk, wantDisk) {
		t.Fatalf("resume overwrote external disk edits: got=%+v want=%+v", *onDisk, wantDisk)
	}

	// Внешние правки вступают в силу только при штатной перезагрузке.
	requireNoError(t, d.Reload())
	live := d.Config()
	if live.Folder != newRoot || live.Relay != external.Relay || len(live.Peers) != 0 {
		t.Fatalf("Reload did not apply preserved disk edits: live=%+v", live)
	}
	if d.folder.Root != newRoot {
		t.Fatalf("folder root after Reload = %q, want %q", d.folder.Root, newRoot)
	}
}

func TestSetPausedLoadFailureKeepsLiveState(t *testing.T) {
	t.Run("MissingConfig", func(t *testing.T) {
		d := folderDaemon(t)
		requireNoError(t, d.SetPaused(true))
		liveBefore := d.Config()
		requireNoError(t, os.Remove(config.Path(d.Home)))

		if err := d.SetPaused(false); err == nil {
			t.Fatal("resume ignored the missing config")
		}
		if live := d.Config(); !reflect.DeepEqual(live, liveBefore) {
			t.Fatalf("failed resume changed live config: got=%+v want=%+v", live, liveBefore)
		}
		if _, err := os.Stat(config.Path(d.Home)); !os.IsNotExist(err) {
			t.Fatalf("failed resume recreated the config: %v", err)
		}
	})

	t.Run("MalformedConfig", func(t *testing.T) {
		d := folderDaemon(t)
		requireNoError(t, d.SetPaused(true))
		liveBefore := d.Config()
		broken := []byte(`{"folder":`)
		requireNoError(t, os.WriteFile(config.Path(d.Home), broken, 0o600))

		if err := d.SetPaused(false); err == nil {
			t.Fatal("resume ignored the malformed config")
		}
		if live := d.Config(); !reflect.DeepEqual(live, liveBefore) {
			t.Fatalf("failed resume changed live config: got=%+v want=%+v", live, liveBefore)
		}
		after, err := os.ReadFile(config.Path(d.Home))
		requireNoError(t, err)
		if !reflect.DeepEqual(after, broken) {
			t.Fatalf("failed resume rewrote the malformed config: %q", after)
		}
	})
}

func TestSetPausedSaveFailureKeepsLiveState(t *testing.T) {
	d := folderDaemon(t)
	liveBefore := d.Config()

	external := liveBefore
	external.Relay = "relay://external.example:443"
	external.DownloadConcurrency = 2
	requireNoError(t, external.Save(d.Home))
	before, err := os.ReadFile(config.Path(d.Home))
	requireNoError(t, err)

	// Каталог на месте временного файла делает атомарную запись невозможной
	// независимо от прав пользователя.
	requireNoError(t, os.Mkdir(config.Path(d.Home)+".tmp", 0o700))

	if err := d.SetPaused(true); err == nil {
		t.Fatal("pause reported success despite a failed save")
	}
	if live := d.Config(); !reflect.DeepEqual(live, liveBefore) {
		t.Fatalf("failed pause changed live config: got=%+v want=%+v", live, liveBefore)
	}
	after, err := os.ReadFile(config.Path(d.Home))
	requireNoError(t, err)
	if !reflect.DeepEqual(after, before) {
		t.Fatalf("failed pause rewrote the config: %q", after)
	}
}
