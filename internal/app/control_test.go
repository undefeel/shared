package app

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"sharedir/internal/config"
)

// ctlForPath — Ctl с заданным таймаутом, соединяющийся с указанным unix-сокетом.
func ctlForPath(p string, timeout time.Duration) *Ctl {
	return &Ctl{http: &http.Client{
		Timeout: timeout,
		Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			var d net.Dialer
			return d.DialContext(ctx, "unix", p)
		}},
	}}
}

func TestCtlSlowDaemonIsNotReportedNotRunning(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "sharedir-ctl")
	requireNoError(t, err)
	t.Cleanup(func() { os.RemoveAll(dir) })
	p := filepath.Join(dir, "ctl.sock")
	ln, err := net.Listen("unix", p)
	requireNoError(t, err)
	defer ln.Close()

	// Заглушка: принимает соединение, но отвечает дольше таймаута клиента —
	// «медленный, но живой» демон.
	go func() {
		var held []net.Conn
		for {
			c, err := ln.Accept()
			if err != nil {
				for _, h := range held {
					h.Close()
				}
				return
			}
			held = append(held, c)
		}
	}()

	err = ctlForPath(p, 100*time.Millisecond).do("GET", "/status", nil, nil)
	if errors.Is(err, ErrNotRunning) {
		t.Fatalf("живой, но медленный демон ошибочно признан незапущенным: %v", err)
	}
	if !errors.Is(err, ErrUnresponsive) {
		t.Fatalf("ожидалась ErrUnresponsive, получено: %v", err)
	}

	// Обратный случай: сокета нет — соединение не устанавливается.
	err = ctlForPath(filepath.Join(dir, "missing.sock"), 100*time.Millisecond).do("GET", "/status", nil, nil)
	if !errors.Is(err, ErrNotRunning) {
		t.Fatalf("ожидалась ErrNotRunning для отсутствующего сокета, получено: %v", err)
	}
}

func TestListenControlDoesNotTrustSilentSocket(t *testing.T) {
	t.Setenv("TMPDIR", "/tmp")
	home := filepath.Join("/tmp", strings.Repeat("h", 110), "home")
	mustMkdirAll(t, home, 0o700)
	p, err := config.SocketPath(home)
	requireNoError(t, err)
	fake, err := net.Listen("unix", p)
	requireNoError(t, err)
	defer fake.Close()

	ln, err := listenControl(home)
	if err != nil {
		t.Fatalf("silent socket was mistaken for daemon: %v", err)
	}
	defer ln.Close()
}
