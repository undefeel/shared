package main

import (
	"strings"
	"testing"

	"sharedir/internal/app"
)

func peerFixture(state, code string, failed int) app.PeerStatus {
	return app.PeerStatus{
		ID:           "0123456789abcdef0123456789abcdef",
		Name:         "Linux",
		Addr:         "192.168.0.17:22100",
		Connected:    state == app.StateRetry,
		State:        state,
		Failed:       failed,
		ErrorCode:    code,
		ErrorMessage: "raw peer detail 0123456789abcdef",
	}
}

func TestStatusInvalidPeerIndexExplanation(t *testing.T) {
	mock := &mockControlServer{
		status: app.Status{
			Running: true,
			Name:    "test-node",
			Folder:  "/tmp/sharedir-test",
			Peers: []app.PeerStatus{
				peerFixture(app.StateRetry, "invalid_peer_index", 0),
				peerFixture(app.StateRetry, "", 3),
				peerFixture(app.StateIncompatible, "protocol_incompatible", 0),
			},
		},
	}
	home, cleanup := startMockDaemon(t, mock)
	defer cleanup()

	t.Setenv("LC_ALL", "C")
	t.Setenv("LC_MESSAGES", "")
	t.Setenv("LANG", "C")
	output, err := captureCommandStdout(t, func() error { return cmdStatus(home, nil) })
	if err != nil {
		t.Fatalf("cmdStatus failed: %v", err)
	}
	if !strings.Contains(output, "invalid peer index; retrying automatically") {
		t.Fatalf("status omitted the invalid peer index reason: %s", output)
	}
	if !strings.Contains(output, "failed: 3, retrying") {
		t.Fatalf("ordinary retry lost its failed count: %s", output)
	}
	if !strings.Contains(output, "incompatible") {
		t.Fatalf("status lost the incompatible version: %s", output)
	}
	if strings.Contains(output, "raw peer detail") {
		t.Fatalf("status echoed the daemon error message: %s", output)
	}

	t.Setenv("LC_ALL", "")
	t.Setenv("LANG", "ru_RU.UTF-8")
	output, err = captureCommandStdout(t, func() error { return cmdStatus(home, nil) })
	if err != nil {
		t.Fatalf("cmdStatus in Russian failed: %v", err)
	}
	if !strings.Contains(output, "некорректный индекс пира; повтор автоматически") {
		t.Fatalf("Russian status omitted the invalid peer index reason: %s", output)
	}

	mock.mu.Lock()
	mock.status.Peers = []app.PeerStatus{peerFixture(app.StateSynced, "", 0)}
	mock.mu.Unlock()
	output, err = captureCommandStdout(t, func() error { return cmdStatus(home, nil) })
	if err != nil {
		t.Fatalf("cmdStatus after recovery failed: %v", err)
	}
	if strings.Contains(output, "некорректный индекс пира") || !strings.Contains(output, "синхронизировано") {
		t.Fatalf("recovered status kept the invalid index warning: %s", output)
	}
}
