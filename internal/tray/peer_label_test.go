package tray

import (
	"strings"
	"testing"

	"sharedir/internal/app"
)

func TestPeerLabelInvalidIndexAndRetry(t *testing.T) {
	t.Setenv("LC_ALL", "C")
	t.Setenv("LC_MESSAGES", "")
	t.Setenv("LANG", "C")

	invalid := app.PeerStatus{
		Name: "Linux", Connected: true, State: app.StateRetry,
		ErrorCode: "invalid_peer_index", ErrorMessage: "raw peer detail",
	}
	if got := peerTitle(invalid); got != "● Linux — invalid peer index; retrying automatically" {
		t.Fatalf("invalid index label: %q", got)
	}
	retry := app.PeerStatus{Name: "Linux", Connected: true, State: app.StateRetry, Failed: 3}
	if got := peerTitle(retry); got != "● Linux — failed: 3, retrying" {
		t.Fatalf("ordinary retry label: %q", got)
	}
	incompatible := app.PeerStatus{Name: "Linux", State: app.StateIncompatible, ErrorCode: "protocol_incompatible"}
	if got := peerTitle(incompatible); got != "○ Linux — incompatible" {
		t.Fatalf("incompatible label: %q", got)
	}
	recovered := app.PeerStatus{Name: "Linux", Connected: true, State: app.StateSynced}
	if got := peerTitle(recovered); got != "● Linux — synced" {
		t.Fatalf("recovered label kept a warning: %q", got)
	}

	t.Setenv("LC_ALL", "")
	t.Setenv("LANG", "ru_RU.UTF-8")
	ru := peerTitle(invalid)
	if !strings.Contains(ru, "некорректный индекс пира; повтор автоматически") {
		t.Fatalf("Russian invalid index label: %q", ru)
	}
	if strings.Contains(ru, "raw peer detail") {
		t.Fatalf("Russian label echoed the daemon error message: %q", ru)
	}
}
