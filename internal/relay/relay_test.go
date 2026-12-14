package relay

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"testing"
	"time"

	"sharedir/internal/identity"
)

func newID(t *testing.T) *identity.Identity {
	id, err := identity.LoadOrCreate(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func startRelay(t *testing.T) Endpoint {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	s := &Server{ID: newID(t), Token: NewToken(), Log: log.New(io.Discard, "", 0)}
	go s.Serve(ln)
	return Endpoint{Addr: ln.Addr().String(), RelayID: s.ID.ID, Token: s.Token}
}

func TestRelayPipesBothWays(t *testing.T) {
	ep := startRelay(t)
	a := &Client{Endpoint: ep, ID: newID(t)}
	b := &Client{Endpoint: ep, ID: newID(t)}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ready := make(chan struct{})
	go b.Listen(ctx, func() { close(ready) }, func(c net.Conn) {
		defer c.Close()
		io.Copy(c, c) // эхо
	})
	<-ready

	conn, err := a.Connect(ctx, b.ID.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	msg := strings.Repeat("sharedir ", 50000) // больше одной TLS-записи
	go conn.Write([]byte(msg))
	got := make([]byte, len(msg))
	if _, err := io.ReadFull(conn, got); err != nil {
		t.Fatal(err)
	}
	if string(got) != msg {
		t.Fatal("эхо не совпало")
	}
}

func TestRelayRejects(t *testing.T) {
	ep := startRelay(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	bad := ep
	bad.Token = "wrong"
	if _, err := (&Client{Endpoint: bad, ID: newID(t)}).Connect(ctx, newID(t).ID); err == nil || !strings.Contains(err.Error(), "bad token") {
		t.Errorf("неверный токен: %v", err)
	}

	impostor := ep
	impostor.RelayID = newID(t).ID
	if _, err := (&Client{Endpoint: impostor, ID: newID(t)}).Connect(ctx, newID(t).ID); err == nil || !strings.Contains(err.Error(), "does not match") {
		t.Errorf("чужой relay: %v", err)
	}

	if _, err := (&Client{Endpoint: ep, ID: newID(t)}).Connect(ctx, newID(t).ID); err == nil || !strings.Contains(err.Error(), "offline") {
		t.Errorf("пир не в сети: %v", err)
	}
}

func TestParseURL(t *testing.T) {
	id := newID(t).ID
	ep, err := ParseURL(Scheme + "://" + identity.Pretty(id) + ":tok@202.148.53.107")
	if err != nil {
		t.Fatal(err)
	}
	if ep.Addr != "202.148.53.107:"+DefaultPort || ep.RelayID != id || ep.Token != "tok" {
		t.Errorf("%+v", ep)
	}
	if _, err := ParseURL("https://x@y"); err == nil {
		t.Error("чужая схема принята")
	}
}

// Сервер с пустым токеном отказывается обслуживать: иначе ConstantTimeCompare
// пропустил бы клиента с пустым токеном и relay стал бы общедоступным.
func TestRelayEmptyTokenRefusesServe(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	s := &Server{ID: newID(t), Token: "", Log: log.New(io.Discard, "", 0)}
	errCh := make(chan error, 1)
	go func() { errCh <- s.Serve(ln) }()
	select {
	case err := <-errCh:
		if err == nil || !strings.Contains(err.Error(), "relay token is empty") {
			t.Fatalf("пустой токен: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("relay с пустым токеном не отказался обслуживать")
	}
}

// Финальные подтверждения туннеля идут с write-deadline: пир, который не
// читает, не подвешивает connect навсегда, и слот туннеля освобождается.
func TestServeConnectStuckPeerReleasesTunnel(t *testing.T) {
	old := tunnelAckTimeout
	tunnelAckTimeout = 100 * time.Millisecond
	t.Cleanup(func() { tunnelAckTimeout = old })

	a, b := newID(t), newID(t)
	s := &Server{
		ID:          newID(t),
		Log:         log.New(io.Discard, "", 0),
		listeners:   map[string]*control{},
		pending:     map[string]*pendingConn{},
		tunnelsByID: map[string]int{},
	}

	// Управляющий канал цели: читаем «incoming», чтобы достать сессию.
	target, targetSide := net.Pipe()
	defer target.Close()
	s.listeners[b.ID] = &control{conn: target, ip: "127.0.0.1"}

	// Сторона connect: её финальное OK читается без блокировки.
	client, clientSide := net.Pipe()
	defer client.Close()
	go io.Copy(io.Discard, clientSide)

	done := make(chan bool, 1)
	go func() { done <- s.serveConnect(client, a.ID, b.ID) }()

	targetSide.SetReadDeadline(time.Now().Add(2 * time.Second))
	var incoming Message
	if err := readJSON(targetSide, &incoming); err != nil {
		t.Fatal(err)
	}
	targetSide.SetReadDeadline(time.Time{})
	if incoming.Op != "incoming" || incoming.From != a.ID {
		t.Fatalf("incoming: %+v", incoming)
	}

	// Пир-акцептор, который никогда не читает: запись OK зависает.
	stuck, stuckFar := net.Pipe()
	defer stuckFar.Close()
	if !s.acceptPending(incoming.Session, b.ID, stuck) {
		t.Fatal("accept не прошёл")
	}

	select {
	case keep := <-done:
		if keep {
			t.Fatal("connect с зависшим пиром вернул успех")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("connect завис на финальном подтверждении")
	}
	s.mu.Lock()
	tunnels := s.tunnels
	s.mu.Unlock()
	if tunnels != 0 {
		t.Fatalf("слот туннеля не освобождён: %d", tunnels)
	}
}

func TestRelayPreAuthLimit(t *testing.T) {
	ep := startRelay(t)
	// Молчащие соединения сверх лимита relay закрывает сразу.
	var conns []net.Conn
	defer func() {
		for _, c := range conns {
			c.Close()
		}
	}()
	for range maxPreAuthPerIP {
		c, err := net.Dial("tcp", ep.Addr)
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
	}
	time.Sleep(200 * time.Millisecond) // дать relay принять их
	extra, err := net.Dial("tcp", ep.Addr)
	if err != nil {
		t.Fatal(err)
	}
	defer extra.Close()
	extra.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := extra.Read(make([]byte, 1)); err == nil || strings.Contains(err.Error(), "timeout") {
		t.Fatalf("лишнее соединение не закрыто: %v", err)
	}

	// Авторизованный клиент лимит не занимает: после закрытия молчащих
	// соединений обычное подключение проходит.
	for _, c := range conns {
		c.Close()
	}
	conns = nil
	time.Sleep(200 * time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := (&Client{Endpoint: ep, ID: newID(t)}).Connect(ctx, newID(t).ID); err == nil || !strings.Contains(err.Error(), "offline") {
		t.Fatalf("после освобождения лимита: %v", err)
	}
}

func TestTunnelLimitsAndReleaseAfterPipeCloses(t *testing.T) {
	s := &Server{tunnelsByID: map[string]int{}}
	for range maxTunnelsPerID {
		if !s.reserveTunnel("sender") {
			t.Fatal("ID tunnel limit rejected an available slot")
		}
	}
	if s.reserveTunnel("sender") {
		t.Fatal("per-ID tunnel limit was not enforced")
	}
	if !s.reserveTunnel("another-sender") {
		t.Fatal("per-ID limit incorrectly blocked another sender")
	}
	s.releaseTunnel("another-sender")

	// Keep all but one sender slot occupied. The final slot belongs to a real
	// pipe and is released only after pipe has closed both relay sockets.
	s.releaseTunnel("sender")
	if !s.reserveTunnel("sender") {
		t.Fatal("could not reserve pipe's sender slot")
	}
	left, leftPeer := net.Pipe()
	right, rightPeer := net.Pipe()
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		defer s.releaseTunnel("sender")
		pipe(left, right)
	}()
	leftPeer.Close()
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("pipe did not close")
	}
	rightPeer.Close()
	if !s.reserveTunnel("sender") {
		t.Fatal("closed tunnel did not release its slot")
	}

	for i := 0; s.tunnels < maxTunnels; i++ {
		if !s.reserveTunnel(fmt.Sprintf("filler-%d", i)) {
			t.Fatal("global tunnel limit filled unexpectedly")
		}
	}
	if s.reserveTunnel("overflow") {
		t.Fatal("global tunnel limit was not enforced")
	}
}

func TestAcceptTimeoutRaceOwnership(t *testing.T) {
	t.Run("timeout wins before accept", func(t *testing.T) {
		s := &Server{pending: map[string]*pendingConn{}}
		p := &pendingConn{from: "sender", to: "target", ch: make(chan net.Conn, 1)}
		s.pending["session"] = p
		s.expirePending("session", p)
		accepted, relaySide := net.Pipe()
		defer relaySide.Close()
		if s.acceptPending("session", "target", accepted) {
			t.Fatal("late accept won after timeout")
		}
		accepted.Close()
	})

	t.Run("timeout drains a socket already accepted", func(t *testing.T) {
		s := &Server{pending: map[string]*pendingConn{}}
		p := &pendingConn{from: "sender", to: "target", ch: make(chan net.Conn, 1)}
		s.pending["session"] = p
		accepted, relaySide := net.Pipe()
		defer relaySide.Close()
		if !s.acceptPending("session", "target", accepted) {
			t.Fatal("accept did not win")
		}
		// This explicit barrier establishes the same interleaving as connect's
		// timeout branch after select picked the timer over a ready channel.
		s.expirePending("session", p)
		if len(p.ch) != 0 {
			t.Fatal("timeout left accepted socket queued")
		}
		if _, err := relaySide.Write([]byte("x")); err == nil {
			t.Fatal("timeout did not close accepted socket")
		}
	})
}
