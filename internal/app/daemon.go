// Package app собирает демон: папку, сервер, клиентов пиров, обнаружение и
// управляющий сокет.
package app

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"time"

	"sharedir/internal/config"
	"sharedir/internal/discovery"
	"sharedir/internal/folder"
	"sharedir/internal/identity"
	"sharedir/internal/transport"
)

const rescanInterval = time.Minute // legacy status retry interval

// Состояния пира. Это коды для UI: текст на нужном языке подставляет клиент.
const (
	StateSearching    = "searching"   // ищем адрес
	StateNotFound     = "not_found"   // ни одного адреса: нет в LAN и не прописан
	StateOffline      = "offline"     // адрес есть, но пир не отвечает
	StateSyncing      = "syncing"     // применяем изменения пира
	StateSynced       = "synced"      // всё сошлось
	StateRetry        = "retry"       // часть файлов не применилась, скоро повтор
	StatePaused       = "paused"      // пауза у нас
	StatePeerPaused   = "peer_paused" // пауза у пира
	StateIncompatible = "incompatible"
)

type PeerStatus struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Connected bool      `json:"connected"`
	Syncing   bool      `json:"syncing"`
	Addr      string    `json:"addr,omitempty"`
	State     string    `json:"state"`
	Failed    int       `json:"failed,omitempty"` // для StateRetry
	LastSync  time.Time `json:"last_sync,omitzero"`
	Progress  *Progress `json:"progress,omitempty"`
	// Wire names reserved for 04-61: error_code, error_message, expected_protocol, received_protocol.
	ErrorCode        string `json:"error_code,omitempty"`
	ErrorMessage     string `json:"error_message,omitempty"`
	ExpectedProtocol int    `json:"expected_protocol,omitempty"`
	ReceivedProtocol string `json:"received_protocol,omitempty"`
}

// Progress — ход текущего приёма изменений от пира.
type Progress struct {
	Files     int   `json:"files"`
	DoneFiles int   `json:"done_files"`
	Bytes     int64 `json:"bytes"`
	DoneBytes int64 `json:"done_bytes"`
}

type Candidate struct {
	ID     string `json:"id"`
	Name   string `json:"name,omitempty"`
	Addr   string `json:"addr,omitempty"`
	Source string `json:"source"` // "lan" — анонс в сети, "incoming" — пытался подключиться
}

type WriteAccountingStatus struct {
	// LogicalWriteBytes sums actual accepted content, persistence, and activity writes.
	// It excludes received payloads, CoW logical extents, and estimated network savings.
	LogicalWriteBytes uint64             `json:"logical_write_bytes"`
	Folder            folder.WriteStats  `json:"folder"`
	Activity          ActivityWriteStats `json:"activity"`
}

type Status struct {
	ScanError       *folder.ScanError        `json:"scan_error,omitempty"`
	FolderError     *folder.RootError        `json:"folder_error,omitempty"`
	History         *HistoryStatus           `json:"history,omitempty"`
	WriteAccounting *WriteAccountingStatus   `json:"write_accounting,omitempty"`
	MassChange      *folder.MassChangeStatus `json:"mass_change,omitempty"`
	Running         bool                     `json:"running"`
	ID              string                   `json:"id"`
	Name            string                   `json:"name"`
	Folder          string                   `json:"folder"`
	Files           int                      `json:"files"`
	Bytes           int64                    `json:"bytes"`
	LastScan        time.Time                `json:"last_scan,omitzero"`
	Paused          bool                     `json:"paused"`
	Syncing         bool                     `json:"syncing"`
	Relay           *RelayStatus             `json:"relay,omitempty"`
	Peers           []PeerStatus             `json:"peers"`
	Candidates      []Candidate              `json:"candidates"`
	Kinds           []folder.Kind            `json:"kinds"`
	Days            []Day                    `json:"days"`   // последние 7 дней, старые первыми
	Recent          []Event                  `json:"recent"` // новые первыми
}

type peerRunner struct {
	cancel             context.CancelFunc // nil, пока синхронизация на паузе
	lan                chan struct{}      // пир появился в LAN: пора уходить с relay
	massWake           chan struct{}      // локальный wake для revalidation конкретного полного peer ID
	runnerGeneration   uint64             // under Daemon.mu; changes at each runner lifetime boundary
	massWakeRequestID  string             // last durable inbound request routed to this runner generation
	massWakeGeneration uint64             // runner generation recorded in massWakeRequestID
	mu                 sync.Mutex
	done               chan struct{}
	st                 PeerStatus
}

func (p *peerRunner) name() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.st.Name
}

func (p *peerRunner) set(fn func(*PeerStatus)) {
	p.mu.Lock()
	fn(&p.st)
	p.mu.Unlock()
}

type Daemon struct {
	Home string
	ID   *identity.Identity
	Log  *log.Logger

	ctx           context.Context
	folder        *folder.Folder
	folderFactory folderFactory
	disc          *discovery.Discovery
	act           *activity

	lifecycle         sync.Mutex
	workers           sync.WaitGroup
	watchCancel       context.CancelFunc
	watchDone         chan struct{}
	historyStarting   bool
	historyScheduleMu sync.Mutex
	historyRunMu      sync.Mutex
	historyCancel     context.CancelFunc
	historyDone       chan struct{}
	massMu            sync.Mutex
	massCancel        context.CancelFunc
	massDone          chan struct{}
	massFolder        *folder.Folder
	mu                sync.Mutex
	cfg               *config.Config
	peers             map[string]*peerRunner
	connections       transport.Connections
	incomingSeen      map[string]time.Time
	incoming          map[string]Candidate // отклонённые незнакомые устройства
	learned           map[string]string    // обратные адреса пиров, подключавшихся к нам
	relaySt           *RelayStatus
	relayKick         chan struct{} // смена адреса relay в конфиге
	// onChange вызывается при смене статуса (для трея). Устанавливается
	// только через SetOnChange и читается под d.mu.
	onChange func()

	// watchScanObserver is a narrow integration-test hook for scheduled batches.
	watchScanObserver func(folder.WatchBatch)

	// watchPathsHook is a narrow integration-test hook for watcher recreation.
	watchPathsHook func(ctx context.Context, emit func(folder.WatchBatch)) (func(), <-chan struct{}, error)

	// Membership hooks make lifecycle failure and ordering tests deterministic.
	peerMembershipHook        func([]string) error
	peerMembershipAttemptHook func()
	reloadLoadedHook          func()

	// History hooks keep lifecycle scheduling tests deterministic.
	historyMaintenanceHook func(context.Context, *folder.Folder) error
	historyWaitHook        func(context.Context, time.Duration) bool
}

func New(home string, logger *log.Logger) (*Daemon, error) {
	cfg, err := config.Load(home)
	if err != nil {
		return nil, err
	}
	id, err := identity.LoadOrCreate(home)
	if err != nil {
		return nil, err
	}
	return &Daemon{Home: home, ID: id, Log: logger, cfg: cfg, act: loadActivity(filepath.Join(home, "activity.json")), peers: map[string]*peerRunner{}, incoming: map[string]Candidate{}, learned: map[string]string{}, relayKick: make(chan struct{}, 1)}, nil
}

func cloneConfig(c *config.Config) config.Config {
	cp := *c
	cp.Peers = append([]config.Peer(nil), c.Peers...)
	for i := range cp.Peers {
		cp.Peers[i].Addrs = append([]string(nil), c.Peers[i].Addrs...)
	}
	return cp
}

func (d *Daemon) Config() config.Config {
	d.mu.Lock()
	defer d.mu.Unlock()
	return cloneConfig(d.cfg)
}

// SetOnChange устанавливает обработчик смены статуса (для трея). Вызовы
// обработчика синхронизованы с установкой, поэтому менять его можно и после
// старта демона.
func (d *Daemon) SetOnChange(fn func()) {
	d.mu.Lock()
	d.onChange = fn
	d.mu.Unlock()
}

func (d *Daemon) changed() {
	d.mu.Lock()
	fn := d.onChange
	d.mu.Unlock()
	if fn != nil {
		fn()
	}
}

// Run запускает демон и блокируется до отмены ctx.
func (d *Daemon) Run(ctx context.Context) error {
	d.ctx = ctx
	stopActivityWriter := d.startActivityWriter(ctx)
	defer stopActivityWriter()
	cfg := d.Config()

	ctl, err := listenControl(d.Home)
	if err != nil {
		return err
	}
	defer ctl.Close()

	d.folder, err = d.openFolder(cfg.Folder, filepath.Join(d.Home, "index.json"))
	if err != nil {
		return err
	}
	d.mu.Lock()
	d.historyStarting = true
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		d.historyStarting = false
		d.mu.Unlock()
	}()
	defer func() {
		d.stopHistoryMaintenance()
		d.stopMassDispatcher(d.folder)
		d.lifecycle.Lock()
		d.stopFolder()
		_ = d.folder.Close()
		d.lifecycle.Unlock()
	}()
	if err := d.folder.EnableMassProtection(); err != nil {
		return err
	}
	if err := d.folder.ReconcilePeerMembership(peerIDs(cfg.Peers)); err != nil {
		rootErr, deferred := err.(*folder.RootError)
		blocked := d.folder.Blocked()
		if !deferred || blocked == nil || blocked.Token != rootErr.Token {
			return err
		}
		// The intent stays bound to the missing root. Control stays live so the
		// user can restore and confirm; no data is served while latched.
		d.Log.Printf("отложено восстановление интента: корень заблокирован; локальное управление остаётся доступным")
	}
	d.folder.SetDownloadConcurrency(cfg.DownloadConcurrency)
	d.startMassDispatcher(ctx, d.folder)
	d.Log.Printf("устройство %q, ID %s", cfg.Name, identity.Pretty(d.ID.ID))
	d.Log.Printf("папка %s", cfg.Folder)

	// Control-сокет отвечает до начального скана: пока большой каталог
	// обходится впервые, status и pair не должны ждать и таймаутиться.
	// Папка к этому моменту уже открыта, так что обработчики работают.
	ctlSrv := &http.Server{
		Handler:           d.controlHandler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       90 * time.Second,
	}
	go ctlSrv.Serve(ctl)
	defer ctlSrv.Close()

	// History recovery and inventory must precede the first publication and
	// peer admission. The control server is already live; cached status reads
	// stay independent of this potentially large inventory.
	historyErr := d.maintainHistory(ctx, d.folder, false, true)
	if ctx.Err() != nil {
		return nil
	}
	d.startHistoryMaintenance(ctx, d.folder, historyErr != nil)

	if err := d.folder.Scan(); err != nil && !errors.Is(err, folder.ErrScanHeld) {
		d.Log.Printf("скан папки: %v", err)
	}
	d.changed()

	ln, err := net.Listen("tcp", ":"+strconv.Itoa(cfg.Port))
	if err != nil {
		return err
	}
	srv := &http.Server{
		Handler:           (&transport.Server{Folder: d.folder, State: folderPeerState{d.folder}, Log: d.Log, OnPeer: d.learn, Paused: d.Paused, OnServed: d.served, Allowed: d.isPeer}).Handler(),
		TLSConfig:         transport.ServerTLS(d.ID, d.isPeer, d.rejected),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       90 * time.Second,
		ConnState: func(c net.Conn, state http.ConnState) {
			d.connections.State(c, state)
			if state == http.StateActive || state == http.StateIdle {
				d.connections.Revoke(d.isPeer)
			}
		},
		ErrorLog: log.New(discardTLSNoise{d.Log}, "", 0),
	}
	go srv.Serve(tls.NewListener(d.connections.Limit(ln), srv.TLSConfig))
	// Тот же сервер принимает и каналы, пришедшие через relay.
	relayLn := newConnListener()
	go srv.Serve(tls.NewListener(d.connections.LimitRelay(relayLn, 0), srv.TLSConfig))
	go d.relayLoop(ctx, relayLn)
	defer srv.Close()
	d.Log.Printf("слушаю TCP :%d", cfg.Port)

	if cfg.Discovery {
		disc, err := discovery.StartWithKeep(ctx, cfg.DiscoveryPort, discovery.Announcement{ID: d.ID.ID, Name: cfg.Name, Port: cfg.Port}, d.Log, d.peerOnLAN, d.isPeer)
		if err != nil {
			d.Log.Printf("обнаружение в LAN отключено: %v", err)
		} else {
			// Control-сокет уже отвечает: запись d.disc читается под d.mu.
			d.mu.Lock()
			d.disc = disc
			d.mu.Unlock()
		}
	}

	d.mu.Lock()
	d.historyStarting = false
	d.mu.Unlock()
	d.startWatch()

	d.syncPeers()
	<-ctx.Done()
	return nil
}

func (d *Daemon) startActivityWriter(ctx context.Context) func() {
	writerCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		d.activityFlushLoop(writerCtx)
	}()
	return func() {
		cancel()
		<-done
		d.act.flush()
	}
}

func (d *Daemon) activityFlushLoop(ctx context.Context) {
	periodic := time.NewTicker(activityFlushInterval)
	defer periodic.Stop()

	var retry *time.Timer
	var retryC <-chan time.Time
	stopRetry := func() {
		if retry == nil {
			return
		}
		if !retry.Stop() {
			select {
			case <-retry.C:
			default:
			}
		}
		retry = nil
		retryC = nil
	}
	resetRetry := func() {
		if retry == nil {
			retry = time.NewTimer(activityRetryInterval)
		} else {
			if !retry.Stop() {
				select {
				case <-retry.C:
				default:
				}
			}
			retry.Reset(activityRetryInterval)
		}
		retryC = retry.C
	}
	flush := func() {
		if d.act.flush() {
			stopRetry()
		} else {
			resetRetry()
		}
	}
	defer stopRetry()

	for {
		select {
		case <-ctx.Done():
			return
		case <-periodic.C:
			flush()
		case <-retryC:
			flush()
		}
	}
}

// watcherHandle — текущий наблюдатель папки: stop останавливает его,
// done закрывается, когда его горутина вышла.
type watcherHandle struct {
	stop     func()
	done     <-chan struct{}
	recovery bool
}

// watchPaths создаёт наблюдателя папки; в тестах подменяется hook'ом.
func (d *Daemon) watchPaths(ctx context.Context, emit func(folder.WatchBatch)) (func(), <-chan struct{}, error) {
	if d.watchPathsHook != nil {
		return d.watchPathsHook(ctx, emit)
	}
	return d.folder.WatchPaths(ctx, emit)
}

// restartWatcher owns the active watcher and the single retry chain. The loop
// keeps scanning while registration is unavailable and receives handles only
// after a subscription is live.
func (d *Daemon) restartWatcher(ctx context.Context, out chan<- watcherHandle, emit func(folder.WatchBatch)) {
	delay := watchRestartMinDelay
	recovery := false
	for ctx.Err() == nil {
		stop, done, err := d.watchPaths(ctx, emit)
		if err != nil {
			stopWatcher(watcherHandle{stop: stop, done: done})
			if ctx.Err() != nil {
				return
			}
			d.Log.Printf("watcher unavailable, retry in %s: %v", delay, err)
			sleepCtx(ctx, delay)
			if ctx.Err() != nil {
				return
			}
			delay = min(delay*2, watchRestartMaxDelay)
			recovery = true
			continue
		}

		w := watcherHandle{stop: stop, done: done, recovery: recovery}
		select {
		case out <- w:
		case <-ctx.Done():
			stopWatcher(w)
			return
		}

		// A live subscription starts a fresh backoff window. Every later loss
		// still goes through this same retry chain.
		delay = watchRestartMinDelay
		select {
		case <-done:
			stopWatcher(w)
			if ctx.Err() != nil {
				return
			}
			recovery = true
			d.Log.Printf("watcher stopped, retry in %s", delay)
			sleepCtx(ctx, delay)
			if ctx.Err() != nil {
				return
			}
			delay = min(delay*2, watchRestartMaxDelay)
		case <-ctx.Done():
			stopWatcher(w)
			return
		}
	}
}

// stopWatcher releases a subscription and waits for its goroutine when available.
func stopWatcher(w watcherHandle) {
	if w.stop != nil {
		w.stop()
	}
	if w.done != nil {
		<-w.done
	}
}

// watchLoop serializes incremental and periodic scans while retaining events received during a scan.
func (d *Daemon) watchLoop(ctx context.Context) {
	generation := d.folder.ConfirmedGeneration()
	wake := make(chan struct{}, 1)
	var q scanQueue
	var qmu sync.Mutex
	emit := func(b folder.WatchBatch) {
		qmu.Lock()
		q.merge(b)
		qmu.Unlock()
		select {
		case wake <- struct{}{}:
		default:
		}
	}

	restarted := make(chan watcherHandle)
	retryCtx, cancelRetry := context.WithCancel(ctx)
	retryDone := make(chan struct{})
	go func() {
		defer close(retryDone)
		d.restartWatcher(retryCtx, restarted, emit)
	}()

	healthy := false
	var watcherDone <-chan struct{}
	var deadline scanDeadline
	deadline.set(time.Now(), healthy)
	defer func() {
		cancelRetry()
		<-retryDone
	}()
	var retryAt time.Time
	for {
		delay := time.Until(deadline.at)
		if !retryAt.IsZero() && time.Until(retryAt) < delay {
			delay = time.Until(retryAt)
		}
		if delay < 0 {
			delay = 0
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return

		case <-wake:
			timer.Stop()
		case <-watcherDone:
			timer.Stop()
			healthy = false
			watcherDone = nil
			// A lost subscription requires a full scan while retries continue.
			qmu.Lock()
			q.merge(folder.WatchBatch{FullRequired: true, Generation: generation})
			qmu.Unlock()
			deadline.set(time.Now(), false)
		case w := <-restarted:
			timer.Stop()
			watcherDone = w.done
			healthy = true
			generation = d.folder.ConfirmedGeneration()
			deadline.set(time.Now(), true)
			if w.recovery {
				// Reconcile changes made while registration was unavailable, even
				// when the preceding loss scan already succeeded.
				qmu.Lock()
				q.merge(folder.WatchBatch{FullRequired: true, Generation: generation})
				qmu.Unlock()
			}
		case <-timer.C:
		}
		if ctx.Err() != nil {
			return
		}
		now := time.Now()
		qmu.Lock()
		b := q.drain()
		qmu.Unlock()
		if deadline.due(now) {
			b.FullRequired = true
			b.RenameFull = false
			b.Generation = generation
			deadline.advance(now)
		}
		if !retryAt.IsZero() && !now.Before(retryAt) {
			b.FullRequired = true
			b.RenameFull = false
			b.Generation = generation
			retryAt = time.Time{}
		}
		if !retryAt.IsZero() && now.Before(retryAt) && !b.FullRequired && !b.RootChanged {
			qmu.Lock()
			q.merge(b)
			qmu.Unlock()
			continue
		}
		if len(b.Paths) == 0 && !b.FullRequired && !b.RootChanged {
			continue
		}
		b = d.folder.FilterWatchBatch(ctx, b)
		if len(b.Paths) == 0 && !b.FullRequired && !b.RootChanged {
			continue
		}
		if err := d.folder.ScanWatchBatch(ctx, b); err != nil {
			if errors.Is(err, folder.ErrScanHeld) {
				// The folder retained the complete candidate. Preserve a bounded
				// full-reconcile marker for the next watcher event; the independent
				// mass dispatcher revalidates at its deadline or after a decision.
				qmu.Lock()
				q.merge(folder.WatchBatch{FullRequired: true, Generation: generation})
				qmu.Unlock()
				retryAt = time.Time{}
				d.changed()
				continue
			}
			if errors.Is(err, folder.ErrStaleWatchGeneration) || ctx.Err() != nil {
				// Rebind invalidates the old watch stream's generation. Do not
				// requeue that immutable batch forever; the new watcher or periodic
				// full scan will establish the current baseline.
				continue
			}
			// Preserve the failed scopes for a delayed retry; the timer still forces periodic full work.
			qmu.Lock()
			q.merge(b)
			qmu.Unlock()
			retryAt = time.Now().Add(watchFallbackInterval)
			if d.folder.Blocked() != nil {
				d.mu.Lock()
				for _, p := range d.peers {
					if p.cancel != nil {
						p.cancel()
						// Раннеры остановлены здесь, а не в syncPeers: пометим их
						// сами, чтобы /status не показывал «connected/synced»
						// мёртвых пиров.
						p.set(func(s *PeerStatus) { s.Connected, s.Syncing, s.Progress, s.State = false, false, nil, StatePaused })
					}
				}
				d.mu.Unlock()
				d.changed()
			}
		} else {
			retryAt = time.Time{}
			if d.watchScanObserver != nil {
				d.watchScanObserver(b)
			}
		}
		d.changed()
	}
}

func (d *Daemon) isPeer(id string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.cfg.FindPeer(id) != nil
}

func (d *Daemon) peerName(id string) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	if p := d.cfg.FindPeer(id); p != nil {
		return p.Name
	}
	return identity.ShortID(id)
}

func (d *Daemon) served(id string, fi folder.FileInfo) {
	d.act.add(Event{Time: time.Now(), Kind: "out", Name: fi.Name, Peer: d.peerName(id), Size: fi.Size})
	d.changed()
}

func (d *Daemon) Paused() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.cfg.Paused
}

// SetPaused ставит синхронизацию на паузу или снимает с неё. Пока пауза,
// мы не тянем изменения и не отдаём их пирам; локальный скан продолжается,
// так что после возобновления всё накопленное уйдёт.
func (d *Daemon) SetPaused(paused bool) error {
	d.lifecycle.Lock()
	defer d.lifecycle.Unlock()
	// Диск — источник истины: берём сохранённый конфиг, меняем только Paused
	// и не переносим в память чужие правки (папку, пиров, relay, параллельность),
	// сохранённые Pair/Unpair или неудачным Reload: они вступят в силу только
	// после штатной перезагрузки. При ошибке загрузки или сохранения память
	// демона и набор запущенных раннеров остаются в прежнем состоянии, а не в
	// «полупаузе», и файл с неполным или испорченным конфигом не перезаписывается.
	cfg, err := config.Load(d.Home)
	if err != nil {
		return err
	}
	cfg.Paused = paused
	if err := cfg.Save(d.Home); err != nil {
		return err
	}
	d.mu.Lock()
	d.cfg.Paused = paused
	d.mu.Unlock()
	if paused {
		d.stopFolder()
		d.startWatch()
		d.folder.Kick() // висящие long-poll пиров сразу получат «пауза»
		d.Log.Printf("синхронизация на паузе")
	} else {
		d.Log.Printf("синхронизация возобновлена")
	}
	d.syncPeersLocked()
	d.changed()
	return nil
}

func (d *Daemon) learn(id, addr string) {
	d.mu.Lock()
	d.learned[id] = addr
	d.mu.Unlock()
}

func (d *Daemon) rejected(id string) {
	d.mu.Lock()
	d.pruneIncoming(time.Now())
	if d.incomingSeen == nil {
		d.incomingSeen = make(map[string]time.Time)
	}
	_, seen := d.incoming[id]
	if !seen && len(d.incoming) >= 256 {
		d.mu.Unlock()
		return
	}
	d.incomingSeen[id] = time.Now()
	d.incoming[id] = Candidate{ID: id, Source: "incoming"}
	d.mu.Unlock()
	if !seen {
		d.Log.Printf("отклонено подключение несопряжённого устройства %s", identity.Pretty(id))
		d.changed()
	}
}

// syncPeers приводит набор запущенных клиентов в соответствие с конфигом.
func (d *Daemon) syncPeers() {
	d.lifecycle.Lock()
	defer d.lifecycle.Unlock()
	d.syncPeersLocked()
}

func (d *Daemon) syncPeersLocked() {
	d.connections.Revoke(d.isPeer)
	blocked := d.folder.Blocked() != nil ||
		d.folder.MassProtectionEnabled() && !d.folder.MassProtectionHealthy()
	d.mu.Lock()
	want := map[string]config.Peer{}
	for _, p := range d.cfg.Peers {
		want[p.ID] = p
	}
	var draining []<-chan struct{}
	for id, pr := range d.peers {
		if _, ok := want[id]; !ok {
			if pr.cancel != nil {
				pr.cancel()
			}
			if pr.done != nil {
				draining = append(draining, pr.done)
			}
			delete(d.peers, id)
		}
	}
	d.mu.Unlock()
	for _, done := range draining {
		<-done
	}
	d.mu.Lock()
	for id, p := range want {
		pr, ok := d.peers[id]
		if !ok {
			pr = &peerRunner{lan: make(chan struct{}, 1), massWake: make(chan struct{}, 1), st: PeerStatus{ID: id, Name: p.Name, State: StateSearching}}
			d.peers[id] = pr
			delete(d.incoming, id)
		}
		pr.set(func(s *PeerStatus) { s.Name = p.Name })
		switch {
		case (d.cfg.Paused || blocked) && pr.cancel != nil:
			pr.cancel()
			pr.cancel = nil
			pr.runnerGeneration++
			pr.set(func(s *PeerStatus) { s.Connected, s.Syncing, s.Progress, s.State = false, false, nil, StatePaused })
		case d.cfg.Paused || blocked:
			pr.set(func(s *PeerStatus) { s.State = StatePaused })
		case d.historyStarting:
			pr.set(func(s *PeerStatus) { s.State = StateSearching })
		case pr.cancel == nil:
			ctx, cancel := context.WithCancel(d.ctx)
			pr.cancel = cancel
			pr.runnerGeneration++
			pr.done = make(chan struct{})
			pr.set(func(s *PeerStatus) { s.State = StateSearching })
			runDone := pr.done
			d.workers.Add(1)
			go func() { defer d.workers.Done(); defer close(runDone); d.runPeer(ctx, pr) }()
		}
	}
	d.mu.Unlock()
	d.reconcileMassDecisionRequest()
}

// peerProgress переводит ход ApplyRemote в статус пира и ленту событий.
type peerProgress struct {
	d  *Daemon
	pr *peerRunner
}

func (p peerProgress) Plan(files int, bytes int64) {
	p.pr.set(func(s *PeerStatus) { s.Progress = &Progress{Files: files, Bytes: bytes} })
	p.d.changed()
}

func (p peerProgress) Done(fi folder.FileInfo, ev folder.Event, bytes int64) {
	p.pr.set(func(s *PeerStatus) {
		if s.Progress != nil {
			s.Progress.DoneFiles++
			s.Progress.DoneBytes += bytes
		}
	})
	p.d.act.add(Event{Time: time.Now(), Kind: string(ev), Name: fi.Name, Peer: p.pr.name(), Size: bytes})
	p.d.changed()
}

// addrs — адреса, по которым стоит искать пира: свежий из анонса, затем
// тот, с которого пир сам подключался к нам, затем прописанные вручную,
// и в самом конце — через relay.
func (d *Daemon) addrs(id string) []string {
	var out []string
	d.mu.Lock()
	disc := d.disc // читаем под d.mu: Run может включать обнаружение параллельно
	if disc != nil {
		if a, ok := disc.Lookup(id); ok {
			out = append(out, a)
		}
	}
	if a, ok := d.learned[id]; ok {
		out = append(out, a)
	}
	if p := d.cfg.FindPeer(id); p != nil {
		for _, a := range p.Addrs {
			if _, _, err := net.SplitHostPort(a); err != nil {
				a = net.JoinHostPort(a, strconv.Itoa(config.DefaultPort))
			}
			out = append(out, a)
		}
	}
	if d.cfg.Relay != "" {
		out = append(out, transport.RelayHost) // последним: напрямую быстрее
	}
	d.mu.Unlock()
	return out
}

// peerOnLAN — discovery увидел устройство в сети. Если с ним сейчас висит
// long-poll через relay, runPeer прервёт его и сразу перейдёт на прямую связь,
// не дожидаясь ответа пира (до pollTimeout).
func (d *Daemon) peerOnLAN(dev discovery.Device) {
	d.mu.Lock()
	pr := d.peers[dev.ID]
	d.mu.Unlock()
	if pr == nil {
		return
	}
	select {
	case pr.lan <- struct{}{}:
	default:
	}
}

func sleepCtx(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}

func (d *Daemon) runPeer(ctx context.Context, pr *peerRunner) {
	id := pr.st.ID
	client := transport.NewClient(d.ID, id, d.Config().Port, d.relayDial(id))
	client.LocalHello = func() transport.Hello { return folderPeerState{d.folder}.Hello() }
	defer client.Close()
	short := identity.ShortID(id)
	queue := newPeerQueue()
	protection := d.folder != nil && d.folder.MassProtectionEnabled()
	addr := ""
	attempt := 0
	reconnect := newReconnectLog(d.Log, id)
	var ackIndex *transport.IndexResponse
	var ackEvidence *folder.InboundSnapshotEvidence
	var refreshBaseline bool
	var lastCollect time.Time
	var pinned *peerMassSnapshot
	var held bool
	var observedEpoch string
	var observedCursor uint64
	var heldReassess bool
	var heldReassessDelay time.Duration
	var invalidIndexDelay time.Duration
	lastMassRequestID := ""
	defer func() {
		if pinned != nil {
			if permit := pinned.evidence.Permit(); permit != nil {
				_ = d.folder.AbortMassChange(permit, "interrupted_apply")
			}
		}
	}()
	for ctx.Err() == nil {
		if protection && pinned == nil {
			if requestID := d.pendingInboundMassRequest(pr); requestID != "" && requestID != lastMassRequestID {
				lastMassRequestID = requestID
				refreshBaseline = true
			}
		}
		if addr == "" {
			cands := d.addrs(id)
			if len(cands) == 0 {
				reconnect.failure(time.Now(), "offline")
				invalidIndexDelay = 0
				pr.set(func(s *PeerStatus) {
					s.Connected, s.Addr, s.State = false, "", StateNotFound
					clearInvalidPeerIndex(s)
				})
				d.changed()
				sleepCtx(ctx, 3*time.Second)
				continue
			}
			addr = cands[attempt%len(cands)]
			attempt++
		}

		// A cursor exists only once every queued item, including delayed retries,
		// has completed. Do not authorize a baseline before that boundary.
		if ackIndex != nil {
			if protection && (ackEvidence == nil || d.folder.ValidateInboundSnapshotMembership(ackEvidence) != nil) {
				queue.abandonPinned(id, ackIndex.StoreEpoch, ackIndex.Cursor)
				observedEpoch, observedCursor = ackIndex.StoreEpoch, ackIndex.Cursor
				ackIndex = nil
				ackEvidence = nil
				refreshBaseline = true
				held = false
				heldReassess = false
				pr.set(func(s *PeerStatus) { s.State, s.Syncing = StateRetry, false })
				d.changed()
				continue
			}
			completedEpoch, completedCursor, completed := queue.cursor(id)
			if completed && completedEpoch == ackIndex.StoreEpoch && completedCursor == ackIndex.Cursor {
				challenge := ackIndex.BaselineChallenge
				sendDeletions := true
				if challenge != "" {
					for _, fi := range ackIndex.Files {
						if fi.Deleted && !d.folder.CanAcknowledgeDeletion(fi) {
							sendDeletions = false
							challenge = ""
							break
						}
					}
				}
				failed := false
				staleMembership := false
				sendChunk := func(deletions []transport.AckDeletion) bool {
					if protection && (ackEvidence == nil || d.folder.ValidateInboundSnapshotMembership(ackEvidence) != nil) {
						failed = true
						staleMembership = true
						return false
					}
					msg := transport.AckMessage{
						StoreEpoch: ackIndex.StoreEpoch, MembershipEpoch: ackIndex.MembershipEpoch,
						BaselineChallenge: challenge, Deletions: deletions,
					}
					if err := client.Ack(ctx, addr, id, msg); err != nil {
						failed = true
						if errors.Is(err, transport.ErrStaleACK) {
							ackIndex = nil
							ackEvidence = nil
							refreshBaseline = true
						}
						return false
					}
					challenge = ""
					return true
				}
				if sendDeletions {
					covered := make([]transport.AckDeletion, 0, 256)
					for _, fi := range ackIndex.Files {
						if !fi.Deleted || !d.folder.CanAcknowledgeDeletion(fi) {
							continue
						}
						covered = append(covered, transport.AckDeletion{Name: fi.Name, Version: fi.Version})
						if len(covered) == cap(covered) {
							if !sendChunk(covered) {
								break
							}
							covered = covered[:0]
						}
					}
					if !failed && (len(covered) > 0 || challenge != "") {
						sendChunk(covered)
					}
				}
				if staleMembership {
					queue.abandonPinned(id, ackIndex.StoreEpoch, ackIndex.Cursor)
					observedEpoch, observedCursor = ackIndex.StoreEpoch, ackIndex.Cursor
					ackIndex = nil
					ackEvidence = nil
					refreshBaseline = true
					held = false
					heldReassess = false
					pr.set(func(s *PeerStatus) { s.State, s.Syncing = StateRetry, false })
					d.changed()
					continue
				}
				if failed {
					addr = ""
					sleepCtx(ctx, peerRetryMin)
					continue
				}
				ackIndex = nil
				ackEvidence = nil
				if !d.massChangeBlocksCollection() {
					if _, err := d.folder.CollectTombstones(time.Now()); err != nil {
						d.Log.Printf("tombstone collection: %v", err)
					}
				}
				lastCollect = time.Now()
			}
		}

		epoch, since, haveCursor := queue.cursor(id)
		if protection && held && !refreshBaseline {
			epoch, since, haveCursor = observedEpoch, observedCursor, true
		}
		if !haveCursor || refreshBaseline {
			epoch, since = "", 0
		}
		var idx *transport.IndexResponse
		var err error
		polling := queue.canPoll(id)
		if protection && pinned != nil {
			polling = false
		}
		if protection && held {
			polling = true
		}
		if polling && protection {
			var interrupt peerPollInterrupt
			reassessAfter := time.Duration(0)
			if held && heldReassess {
				reassessAfter = heldReassessDelay
				if reassessAfter <= 0 {
					reassessAfter = time.Second
				}
			}
			idx, err, interrupt = pollPeerIndex(ctx, pr, client, addr, epoch, since, addr == transport.RelayHost, reassessAfter)
			switch interrupt {
			case peerPollLAN:
				d.Log.Printf("%s: пир в локальной сети, переключаюсь с relay напрямую", reconnect.peer)
				addr, attempt = "", 0
				lastMassRequestID = ""
				continue
			case peerPollMassDecision:
				refreshBaseline = true
				continue
			case peerPollReassess:
				heldReassessDelay *= 2
				if heldReassessDelay > 30*time.Second {
					heldReassessDelay = 30 * time.Second
				}
				refreshBaseline = true
				continue
			}
			if err == nil && idx != nil && idx.Protocol == transport.ProtocolVersion && idx.StoreEpoch != "" && !idx.Reset {
				changedPosition := idx.StoreEpoch != epoch || idx.Cursor != since || len(idx.Files) != 0
				if changedPosition {
					idx, err = client.IndexSince(ctx, addr, "", 0, "")
				}
			}
		} else if polling {
			pollCtx, stopPoll := ctx, func() {}
			if addr == transport.RelayHost {
				var cancel context.CancelFunc
				pollCtx, cancel = context.WithCancel(ctx)
				done := make(chan struct{})
				go func() {
					select {
					case <-pr.lan:
						cancel()
					case <-done:
					}
				}()
				stopPoll = func() { close(done); cancel() }
			}
			idx, err = client.IndexSince(pollCtx, addr, epoch, since, "")
			toLAN := err != nil && pollCtx.Err() != nil && ctx.Err() == nil
			stopPoll()
			if toLAN {
				d.Log.Printf("%s: пир в локальной сети, переключаюсь с relay напрямую", reconnect.peer)
				addr, attempt = "", 0
				continue
			}
		}
		if errors.Is(err, transport.ErrPeerPaused) {
			reconnect.recovered(time.Now())
			pr.set(func(s *PeerStatus) {
				s.Connected, s.Addr, s.State = true, addr, StatePeerPaused
				clearInvalidPeerIndex(s)
			})
			d.changed()
			if protection {
				lastMassRequestID = ""
				addr = ""
			}
			sleepCtx(ctx, 5*time.Second)
			continue
		}
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			var protocolErr *transport.ProtocolError
			if errors.As(err, &protocolErr) {
				pr.mu.Lock()
				pr.st.Connected, pr.st.Syncing, pr.st.Progress, pr.st.State = false, false, nil, StateIncompatible
				pr.st.ErrorCode, pr.st.ErrorMessage = "protocol_incompatible", protocolErr.Error()
				pr.st.ExpectedProtocol, pr.st.ReceivedProtocol = protocolErr.Expected, protocolErr.Received
				pr.mu.Unlock()
				reconnect.failure(time.Now(), "protocol_incompatible")
				d.changed()
				if protection {
					lastMassRequestID = ""
					addr = ""
				}
				sleepCtx(ctx, 60*time.Second)
				continue
			}
			// A malformed or oversized index is the peer's content, not a
			// timeout or a lost connection: report it and back off within bounds.
			if invalidPeerIndex(err) {
				invalidIndexDelay = nextInvalidPeerIndexWait(invalidIndexDelay)
				pr.mu.Lock()
				pr.st.Connected = false
				markInvalidPeerIndex(&pr.st)
				pr.mu.Unlock()
				// The observed cursor came from an earlier snapshot; a rejected
				// response never justifies polling it again for a heartbeat.
				refreshBaseline = true
				d.changed()
				if !protection {
					sleepCtx(ctx, invalidIndexDelay)
					continue
				}
				lastMassRequestID = ""
				switch waitPeerMassOrLAN(ctx, pr, addr == transport.RelayHost, invalidIndexDelay) {
				case peerPollLAN:
					addr, attempt = "", 0
				case peerPollMassDecision:
					refreshBaseline = true
				}
				continue
			}
			pr.mu.Lock()
			pr.st.Connected, pr.st.Syncing, pr.st.Progress, pr.st.State = false, false, nil, StateOffline
			clearInvalidPeerIndex(&pr.st)
			pr.mu.Unlock()
			invalidIndexDelay = 0
			reconnect.failure(time.Now(), "network")
			d.changed()
			if protection {
				lastMassRequestID = ""
			}
			addr = ""
			sleepCtx(ctx, 3*time.Second)
			continue
		}

		pr.mu.Lock()
		pr.st.Connected, pr.st.Addr = true, addr
		// A successful fetch is not yet a valid snapshot: keep a rejected-index
		// reason until the decoded response passes validation.
		if pr.st.ErrorCode != invalidPeerIndexCode {
			pr.st.ErrorCode, pr.st.ErrorMessage, pr.st.ReceivedProtocol = "", "", ""
			pr.st.ExpectedProtocol = 0
		}
		pr.mu.Unlock()
		if polling {
			reconnect.recovered(time.Now())
		}

		if polling && idx != nil {
			if !protection {
				refreshBaseline = false
				invalidIndexDelay = 0
				pr.set(clearInvalidPeerIndex)
				if !haveCursor || idx.StoreEpoch != epoch || idx.Cursor != since || idx.Reset || len(idx.Files) != 0 {
					ackIndex = idx
					queue.accept(id, idx.StoreEpoch, idx.Cursor, idx.Reset, idx.Files)
				}
			} else if !idx.Reset && idx.StoreEpoch == epoch && idx.Cursor == since && len(idx.Files) == 0 {
				if held {
					pr.set(func(s *PeerStatus) { s.State, s.Syncing = StateRetry, false })
					d.changed()
					delay := time.Second
					if heldReassess && heldReassessDelay > 0 {
						delay = heldReassessDelay
					}
					switch waitPeerMassOrLAN(ctx, pr, addr == transport.RelayHost, delay) {
					case peerPollLAN:
						addr, attempt = "", 0
					case peerPollMassDecision:
						refreshBaseline = true
					default:
						if heldReassess {
							heldReassessDelay *= 2
							if heldReassessDelay > 30*time.Second {
								heldReassessDelay = 30 * time.Second
							}
							refreshBaseline = true
						}
					}
					continue
				}
			} else if completeInboundIndex(idx) {
				refreshBaseline = false
				observedEpoch, observedCursor = idx.StoreEpoch, idx.Cursor
				admission, evidence, assessErr := d.folder.AssessInboundSnapshot(
					id, pr.name(), short, idx.StoreEpoch, idx.Cursor, idx.Reset, true, false, idx.Files,
				)
				// Records the peer sent but the protocol forbids are never
				// queued, applied, or acknowledged; only held approval is.
				if invalidPeerIndex(assessErr) {
					invalidIndexDelay = nextInvalidPeerIndexWait(invalidIndexDelay)
					pr.set(markInvalidPeerIndex)
					// A held baseline would otherwise poll the cursor the
					// rejected snapshot left behind and receive a heartbeat.
					refreshBaseline = true
					d.changed()
					switch waitPeerMassOrLAN(ctx, pr, addr == transport.RelayHost, invalidIndexDelay) {
					case peerPollLAN:
						addr, attempt = "", 0
					case peerPollMassDecision:
						refreshBaseline = true
					}
					continue
				}
				// The snapshot itself was structurally valid; a gate hold below
				// replaces any earlier rejected-index reason.
				invalidIndexDelay = 0
				pr.set(clearInvalidPeerIndex)
				if assessErr != nil || (admission.State != folder.MassChangeAllowed && admission.State != folder.MassChangePermitGranted) {
					held = true
					exactDecisionWait := admission.State == folder.MassChangeDecisionRequired ||
						admission.State == folder.MassChangeDeclinedState
					heldReassess = !exactDecisionWait
					if heldReassess && heldReassessDelay == 0 {
						heldReassessDelay = time.Second
					}
					if exactDecisionWait {
						heldReassessDelay = 0
					}
					pr.set(func(s *PeerStatus) { s.State, s.Syncing = StateRetry, false })
					d.changed()
					continue
				}
				heldReassess = false
				heldReassessDelay = 0
				sort.Slice(idx.Files, func(i, j int) bool { return idx.Files[i].Name < idx.Files[j].Name })
				pinned = &peerMassSnapshot{index: idx, evidence: evidence}
				held = false
				heldReassess = false
				heldReassessDelay = 0
				queue.acceptPinned(id, idx.StoreEpoch, idx.Cursor, idx.Files, func(fi folder.FileInfo) bool {
					return evidence.Allows(id, short, idx.StoreEpoch, idx.Cursor, fi)
				})
			} else {
				if idx.StoreEpoch != "" {
					observedEpoch, observedCursor = idx.StoreEpoch, idx.Cursor
				}
				refreshBaseline = false
				held = true
				heldReassess = true
				if heldReassessDelay == 0 {
					heldReassessDelay = time.Second
				}
				pr.set(func(s *PeerStatus) { s.State, s.Syncing = StateRetry, false })
				d.changed()
				if idx.StoreEpoch == "" {
					switch waitPeerMassOrLAN(ctx, pr, addr == transport.RelayHost, time.Minute) {
					case peerPollLAN:
						addr, attempt = "", 0
					case peerPollMassDecision:
						refreshBaseline = true
					default:
						refreshBaseline = true
					}
				}
				continue
			}
		}
		if protection && held && polling && idx == nil {
			pr.set(func(s *PeerStatus) { s.State, s.Syncing = StateRetry, false })
			d.changed()
			delay := time.Second
			if observedEpoch == "" {
				delay = time.Minute
			}
			switch waitPeerMassOrLAN(ctx, pr, addr == transport.RelayHost, delay) {
			case peerPollLAN:
				addr, attempt = "", 0
			case peerPollMassDecision:
				refreshBaseline = true
			default:
				if observedEpoch == "" {
					refreshBaseline = true
				}
			}
			continue
		}
		if protection && pinned != nil {
			if pinned.evidence.Permit() == nil && d.massChangeBlocksCollection() {
				pr.set(func(s *PeerStatus) { s.State, s.Syncing = StateRetry, false })
				d.changed()
				sleepCtx(ctx, time.Second)
				continue
			}
			if queue.pinnedInvalidated(id, pinned.index.StoreEpoch, pinned.index.Cursor) {
				if permit := pinned.evidence.Permit(); permit != nil {
					_ = d.folder.AbortMassChange(permit, "interrupted_apply")
				}
				queue.abandonPinned(id, pinned.index.StoreEpoch, pinned.index.Cursor)
				pinned = nil
				ackIndex = nil
				ackEvidence = nil
				held = false
				refreshBaseline = true
				pr.set(func(s *PeerStatus) { s.State, s.Syncing = StateRetry, false })
				d.changed()
				continue
			}
			if queue.pinnedNeedsWindow(id, pinned.index.StoreEpoch, pinned.index.Cursor) {
				queue.acceptPinned(id, pinned.index.StoreEpoch, pinned.index.Cursor, pinned.index.Files, func(fi folder.FileInfo) bool {
					return pinned.evidence.Allows(id, short, pinned.index.StoreEpoch, pinned.index.Cursor, fi)
				})
			}
			if queue.pinnedComplete(id, pinned.index.StoreEpoch, pinned.index.Cursor) {
				completed, completeErr := d.folder.CompleteInboundSnapshot(
					pinned.evidence, true, true, false, pinned.index.Files,
				)
				if completeErr != nil || !completed ||
					!queue.publishPinned(id, pinned.index.StoreEpoch, pinned.index.Cursor) {
					if permit := pinned.evidence.Permit(); permit != nil {
						_ = d.folder.AbortMassChange(permit, "interrupted_apply")
					}
					queue.abandonPinned(id, pinned.index.StoreEpoch, pinned.index.Cursor)
					pinned = nil
					ackIndex = nil
					ackEvidence = nil
					held = false
					refreshBaseline = true
					pr.set(func(s *PeerStatus) { s.State, s.Syncing = StateRetry, false })
					d.changed()
					continue
				}
				ackIndex = pinned.index
				ackEvidence = pinned.evidence
				pinned = nil
				held = false
			}
		}
		due := queue.due(id, time.Now(), 64)
		if len(due) > 0 {
			pr.set(func(s *PeerStatus) { s.State, s.Syncing = StateSyncing, true })
			d.changed()
			var applied, failed int
			var invalidated, historyBlocked bool
			if protection && pinned != nil {
				applied, failed, invalidated, historyBlocked = d.applyPeerDueWithEvidence(
					ctx, client, addr, id, short, pinned.index.StoreEpoch, pinned.index.Cursor,
					due, queue, peerProgress{d, pr}, pinned.evidence,
				)
			} else {
				applied, failed = d.applyPeerDue(ctx, client, addr, id, short, queue.activeEpoch(id), queue.activeCursor(id), due, queue, peerProgress{d, pr})
			}
			pr.set(func(s *PeerStatus) { s.Syncing, s.Progress = false, nil })
			if ctx.Err() != nil {
				return // пауза или удаление пира: статус уже выставил syncPeers
			}
			if invalidated && pinned != nil {
				if !historyBlocked {
					if permit := pinned.evidence.Permit(); permit != nil {
						_ = d.folder.AbortMassChange(permit, "interrupted_apply")
					}
				}
				queue.abandonPinned(id, pinned.index.StoreEpoch, pinned.index.Cursor)
				observedEpoch, observedCursor = pinned.index.StoreEpoch, pinned.index.Cursor
				pinned = nil
				ackIndex = nil
				ackEvidence = nil
				held = true
				heldReassess = true
				if heldReassessDelay == 0 {
					heldReassessDelay = time.Second
				}
				refreshBaseline = false
				if historyBlocked {
					failed = 0
				}
				pr.set(func(s *PeerStatus) { s.State, s.Failed = StateRetry, failed })
				d.changed()
				continue
			}
			if applied > 0 {
				d.Log.Printf("%s: применено изменений: %d", pr.name(), applied)
			}
			if failed > 0 {
				pr.set(func(s *PeerStatus) { s.State, s.Failed = StateRetry, failed })
				d.changed()
				// A failed body may have come from a dead candidate while the
				// index endpoint still responds. Rotate addresses without dropping
				// the queue's accepted work or durable cursor.
				addr = ""
				sleepCtx(ctx, peerRetryMin)
				continue
			}
			if queue.canPoll(id) {
				pr.set(func(s *PeerStatus) { s.State, s.LastSync, s.Failed = StateSynced, time.Now(), 0 })
				d.changed()
			}
			continue
		}
		if !queue.canPoll(id) {
			pr.set(func(s *PeerStatus) { s.State, s.Syncing = StateRetry, false })
			d.changed()
			sleepCtx(ctx, 250*time.Millisecond)
			continue
		}
		pr.set(func(s *PeerStatus) { s.State, s.LastSync, s.Failed = StateSynced, time.Now(), 0 })
		d.changed()

		if now := time.Now(); (lastCollect.IsZero() || now.Sub(lastCollect) >= time.Hour) && !d.massChangeBlocksCollection() {
			if _, err := d.folder.CollectTombstones(now); err != nil {
				d.Log.Printf("tombstone collection: %v", err)
			}
			lastCollect = now
		}

		// Вернулись домой: пир снова виден в LAN — уходим с relay на прямую связь.
		if addr == transport.RelayHost {
			d.mu.Lock()
			disc := d.disc // читаем под d.mu: Run может включать обнаружение параллельно
			d.mu.Unlock()
			if disc != nil {
				if _, ok := disc.Lookup(id); ok {
					d.Log.Printf("%s: пир в локальной сети, переключаюсь с relay напрямую", reconnect.peer)
					addr, attempt = "", 0
				}
			}
		}
	}
}

func logicalWriteBytes(folderStats folder.WriteStats, activityStats ActivityWriteStats) uint64 {
	return folderStats.IndexBytes + folderStats.JournalBytes + folderStats.IntentBytes +
		folderStats.HistoryMetadataBytes + folderStats.HistoryContentBytes + folderStats.MassDecisionBytes +
		folderStats.CloneFallbackBytes + folderStats.DeltaPatchBytes + folderStats.FullBodyStagingBytes +
		activityStats.Bytes
}

func (d *Daemon) Status() Status {
	cfg := d.Config()
	st := Status{Running: true, ID: d.ID.ID, Name: cfg.Name, Folder: cfg.Folder, Paused: cfg.Paused, Peers: []PeerStatus{}, Candidates: []Candidate{}, Kinds: []folder.Kind{}}
	folderRef := d.folder
	if folderRef != nil {
		fs := folderRef.Stats()
		st.Files, st.Bytes, st.LastScan = fs.Files, fs.Bytes, fs.LastScan
		st.FolderError = folderRef.Blocked()
		st.ScanError = folderRef.LastScanError()
		if fs.Kinds != nil {
			st.Kinds = fs.Kinds
		}
		history := folderRef.HistoryStatus()
		st.History = &HistoryStatus{
			Generation: history.Generation, Versions: history.Versions,
			LogicalBytes: history.LogicalBytes, LimitBytes: int64(history.LimitBytes),
			FreeBytes: int64(history.FreeBytes), ReserveBytes: int64(history.ReserveBytes),
			Blocked: history.Blocked, ReasonCode: history.ReasonCode, Reason: safeHistoryStatusReason(history),
		}
		writeAccounting := WriteAccountingStatus{
			Folder: folderRef.WriteStats(), Activity: d.act.WriteStats(),
		}
		writeAccounting.LogicalWriteBytes = logicalWriteBytes(writeAccounting.Folder, writeAccounting.Activity)
		st.WriteAccounting = &writeAccounting
		if mass := folderRef.MassChangeStatus(); mass != nil {
			if mass.State == "awaiting_decision" && mass.Token == "" {
				mass.State = "stale"
				mass.ReasonCode = folder.MassChangeCodePersistence
				mass.Reason = "Mass-change persistence is uncertain; refresh status before deciding."
			}
			st.MassChange = mass
		}
	}
	st.Days, st.Recent = d.act.snapshot(7, 20)
	d.mu.Lock()
	if d.relaySt != nil {
		rs := *d.relaySt
		st.Relay = &rs
	}
	d.mu.Unlock()
	if st.Recent == nil {
		st.Recent = []Event{}
	}
	d.mu.Lock()
	for _, pr := range d.peers {
		pr.mu.Lock()
		ps := pr.st
		if ps.Progress != nil {
			cp := *ps.Progress
			ps.Progress = &cp
		}
		st.Syncing = st.Syncing || ps.Syncing
		st.Peers = append(st.Peers, ps)
		pr.mu.Unlock()
	}
	seen := map[string]bool{}
	if d.disc != nil {
		for _, dev := range d.disc.Devices() {
			if d.cfg.FindPeer(dev.ID) == nil {
				st.Candidates = append(st.Candidates, Candidate{ID: dev.ID, Name: dev.Name, Addr: dev.Addr, Source: "lan"})
				seen[dev.ID] = true
			}
		}
	}
	d.pruneIncoming(time.Now())
	for id, c := range d.incoming {
		if !seen[id] && d.cfg.FindPeer(id) == nil {
			st.Candidates = append(st.Candidates, c)
		}
	}
	d.mu.Unlock()
	if mass := st.MassChange; mass != nil && massChangeStatusBlocksSync(mass.State) {
		for i := range st.Peers {
			if mass.Direction == string(folder.MassChangeInbound) && st.Peers[i].ID != mass.PeerID {
				continue
			}
			if st.Peers[i].State == StateSynced {
				st.Peers[i].State = StateRetry
			}
		}
	}
	sort.Slice(st.Peers, func(i, j int) bool { return st.Peers[i].Name < st.Peers[j].Name })
	// Кандидаты идут из map'ов в случайном порядке; сортируем по ID, чтобы
	// список в UI не прыгал и слоты трея мапились на одно устройство.
	sort.SliceStable(st.Candidates, func(i, j int) bool { return st.Candidates[i].ID < st.Candidates[j].ID })
	return st
}

// Pair добавляет устройство в доверенные. Имя и адрес можно не указывать:
// они подставятся из обнаружения.
func peerIDs(peers []config.Peer) []string {
	ids := make([]string, 0, len(peers))
	for _, p := range peers {
		ids = append(ids, p.ID)
	}
	return ids
}

func (d *Daemon) setPeerMembership(ids []string) error {
	if d.peerMembershipHook != nil {
		return d.peerMembershipHook(ids)
	}
	return d.folder.SetPeers(ids)
}

func peerIDSet(ids ...[]string) []string {
	seen := make(map[string]struct{})
	var union []string
	for _, group := range ids {
		for _, id := range group {
			if _, ok := seen[id]; !ok {
				seen[id] = struct{}{}
				union = append(union, id)
			}
		}
	}
	sort.Strings(union)
	return union
}
func peerConfigSubset(preferred []config.Peer, allowedIDs, durableIDs []string) []config.Peer {
	allowed := make(map[string]struct{}, len(allowedIDs))
	for _, id := range allowedIDs {
		allowed[id] = struct{}{}
	}
	durable := make(map[string]struct{}, len(durableIDs))
	for _, id := range durableIDs {
		durable[id] = struct{}{}
	}
	peers := make([]config.Peer, 0, len(preferred))
	for _, peer := range preferred {
		if _, ok := allowed[peer.ID]; !ok {
			continue
		}
		if _, ok := durable[peer.ID]; !ok {
			continue
		}
		peer.Addrs = append([]string(nil), peer.Addrs...)
		peers = append(peers, peer)
	}
	return peers
}

// peerMembershipSupersetLocked adds current durable and configured members
// before any target configuration can become authorized.
func (d *Daemon) peerMembershipSupersetLocked(target []config.Peer) error {
	_, _, durable := d.folder.PeerACKState()
	current := peerIDs(d.Config().Peers)
	return d.setPeerMembership(peerIDSet(durable, current, peerIDs(target)))
}

func (d *Daemon) reconcilePeerMembershipLocked() error {
	return d.reconcilePeerMembershipIDsLocked(peerIDs(d.Config().Peers))
}

func (d *Daemon) reconcilePeerMembershipIDsLocked(ids []string) error {
	if err := d.folder.PreparePeerMembershipReconciliation(ids); err != nil {
		reconcileErr := d.folder.ReconcilePeerMembership(ids)
		if reconcileErr != nil {
			return errors.Join(err, reconcileErr)
		}
		d.reconcileMassDecisionRequest()
		return nil
	}
	if d.peerMembershipHook != nil {
		if err := d.peerMembershipHook(ids); err != nil {
			return err
		}
	}
	if err := d.folder.ReconcilePeerMembership(ids); err != nil {
		return err
	}
	d.reconcileMassDecisionRequest()
	return nil
}

func (d *Daemon) reconcileAfterSaveFailure(saveErr error) error {
	if err := d.reconcilePeerMembershipLocked(); err != nil {
		return errors.Join(saveErr, fmt.Errorf("peer membership rollback failed: %w", err))
	}
	return saveErr
}

func (d *Daemon) Pair(id, name, addr string) error {
	id, err := identity.Normalize(id)
	if err != nil {
		return err
	}
	if id == d.ID.ID {
		return errors.New("that is this device's own ID")
	}
	if name == "" {
		d.mu.Lock()
		disc := d.disc
		d.mu.Unlock()
		if disc != nil {
			for _, dev := range disc.Devices() {
				if dev.ID == id {
					name = dev.Name
				}
			}
		}
	}
	if d.peerMembershipAttemptHook != nil {
		d.peerMembershipAttemptHook()
	}
	d.lifecycle.Lock()
	defer d.lifecycle.Unlock()
	livePeers := d.Config().Peers
	candidate, err := config.Load(d.Home)
	if err != nil {
		return err
	}
	if err := pairInConfig(candidate, id, name, addr); err != nil {
		return err
	}
	if err := d.peerMembershipSupersetLocked(candidate.Peers); err != nil {
		d.syncPeersLocked()
		return err
	}
	if err := candidate.Save(d.Home); err != nil {
		restoreErr := d.reconcileAfterSaveFailure(err)
		d.syncPeersLocked()
		return restoreErr
	}
	authorizedIDs := peerIDSet(peerIDs(livePeers), []string{id})
	_, _, durable := d.folder.PeerACKState()
	d.mu.Lock()
	d.cfg.Peers = peerConfigSubset(candidate.Peers, authorizedIDs, durable)
	d.mu.Unlock()

	// The durable superset contains every peer authorized for the new config.
	d.syncPeersLocked()
	d.Log.Printf("сопряжено устройство %s", identity.Pretty(id))
	membershipErr := d.reconcilePeerMembershipIDsLocked(peerIDs(candidate.Peers))
	d.syncPeersLocked()
	d.changed()
	if membershipErr != nil {
		return fmt.Errorf("peer was saved but membership reconciliation failed: %w", membershipErr)
	}
	return nil
}

func (d *Daemon) Unpair(id string) error {
	d.lifecycle.Lock()
	defer d.lifecycle.Unlock()
	id, err := identity.Normalize(id)
	if err != nil {
		return err
	}
	livePeers := d.Config().Peers
	candidate, err := config.Load(d.Home)
	if err != nil {
		return err
	}
	if !candidate.RemovePeer(id) {
		_, _, durable := d.folder.PeerACKState()
		liveHasID := contains(peerIDs(livePeers), id)
		if !contains(durable, id) && !d.folder.PeerRemovalPending(id) && !liveHasID {
			return errors.New("no such paired device")
		}
		ids := peerIDs(candidate.Peers)
		prepareErr := d.folder.PreparePeerMembershipReconciliation(ids)
		_, _, durable = d.folder.PeerACKState()
		d.mu.Lock()
		d.cfg.Peers = peerConfigSubset(candidate.Peers, peerIDs(livePeers), durable)
		d.mu.Unlock()
		d.syncPeersLocked()
		membershipErr := d.reconcilePeerMembershipIDsLocked(ids)
		_, _, durable = d.folder.PeerACKState()
		d.mu.Lock()
		d.cfg.Peers = peerConfigSubset(candidate.Peers, peerIDs(livePeers), durable)
		d.mu.Unlock()
		d.syncPeersLocked()
		d.changed()
		if membershipErr != nil {
			return fmt.Errorf("peer removal retry remains fail-closed: %w", errors.Join(prepareErr, membershipErr))
		}
		return nil
	}
	barrierErr := d.folder.BeginPeerRemoval(id)
	if barrierErr != nil {
		// If the barrier cannot be persisted, the folder's sticky failure latch
		// stops all runners while config removal and exact recovery proceed.
		d.syncPeersLocked()
	} else if err := d.peerMembershipSupersetLocked(candidate.Peers); err != nil {
		cancelErr := d.folder.CancelPeerRemoval(id)
		restoreErr := d.reconcileAfterSaveFailure(err)
		d.syncPeersLocked()
		return errors.Join(err, cancelErr, restoreErr)
	}
	if err := candidate.Save(d.Home); err != nil {
		cancelErr := d.folder.CancelPeerRemoval(id)
		restoreErr := d.reconcileAfterSaveFailure(err)
		d.syncPeersLocked()
		return errors.Join(err, barrierErr, cancelErr, restoreErr)
	}
	_, _, durable := d.folder.PeerACKState()
	d.mu.Lock()
	d.cfg.Peers = peerConfigSubset(candidate.Peers, peerIDs(livePeers), durable)
	d.mu.Unlock()

	// Drain revoked runners before exact membership removal.
	d.syncPeersLocked()
	membershipErr := d.reconcilePeerMembershipIDsLocked(peerIDs(candidate.Peers))
	// Keep runners aligned even when durable reconciliation must be retried on restart.
	d.syncPeersLocked()
	d.changed()
	if membershipErr != nil {
		return fmt.Errorf("peer removal was saved but membership reconciliation failed: %w", membershipErr)
	}
	return nil
}

// Reload перечитывает конфиг; смена папки требует явного подтверждения.
func (d *Daemon) Reload() error {
	d.lifecycle.Lock()
	defer d.lifecycle.Unlock()
	cfg, err := config.Load(d.Home)
	if err != nil {
		return err
	}
	if d.reloadLoadedHook != nil {
		d.reloadLoadedHook()
	}
	switched, rootErr := d.reloadConfiguredRoot(cfg)
	targetPeers := cloneConfig(cfg).Peers
	targetIDs := peerIDs(targetPeers)
	if !switched {
		// Отклонённая смена корня не должна приносить в прежний контекст
		// новые адреса, новых пиров и relay: конфиг на диске остаётся для
		// повтора, живой набор сохраняет только то, что было авторизовано.
		return d.revokeExcludedPeers(targetIDs, rootErr)
	}
	supersetErr := d.peerMembershipSupersetLocked(targetPeers)
	prepareErr := d.folder.PreparePeerMembershipReconciliation(targetIDs)
	_, _, durable := d.folder.PeerACKState()
	authorized := peerConfigSubset(targetPeers, targetIDs, durable)
	d.mu.Lock()
	d.cfg.Peers = authorized
	relayChanged := d.cfg.Relay != cfg.Relay
	d.cfg.Relay = cfg.Relay
	d.mu.Unlock()

	// Revoke removed peers and drain their runners before exact durable removal.
	d.syncPeersLocked()
	membershipErr := d.reconcilePeerMembershipIDsLocked(targetIDs)
	_, _, durable = d.folder.PeerACKState()
	authorized = peerConfigSubset(targetPeers, targetIDs, durable)
	d.mu.Lock()
	d.cfg.Peers = authorized
	d.mu.Unlock()
	d.syncPeersLocked()
	if relayChanged {
		select {
		case d.relayKick <- struct{}{}:
		default:
		}
	}
	d.changed()
	if membershipErr != nil {
		membershipErr = errors.Join(supersetErr, prepareErr, membershipErr)
		return errors.Join(rootErr, fmt.Errorf("reloaded config was applied but membership reconciliation failed: %w", membershipErr))
	}
	return rootErr
}

// reloadConfiguredRoot applies the configured folder and reports whether the
// folder accepted it. A rejected switch keeps the previous root untouched; an
// accepted one latches the new root until an explicit confirmation. Only an
// accepted switch assigns the path, so only then may peers and relay follow.
func (d *Daemon) reloadConfiguredRoot(cfg *config.Config) (bool, error) {
	if cfg.Folder == d.Config().Folder {
		return true, nil
	}
	d.stopFolder()
	// Snapshot after the drain: stopping the folder cancels runners and the
	// watcher, and either may latch the old root on its way out. Such a latch
	// is not proof that the configured path was adopted.
	before := d.folder.Blocked()
	err := d.folder.SetConfiguredRoot(cfg.Folder)
	after := d.folder.Blocked()
	switched := rootSwitchAccepted(err, before, after)
	if switched {
		d.mu.Lock()
		d.cfg.Folder = cfg.Folder
		d.mu.Unlock()
		if _, typed := err.(*folder.RootError); typed {
			// The accepted switch latched the new root on purpose; the typed
			// block is reported through Status.FolderError and must not hide
			// any other failure.
			err = nil
		}
	}
	// Наблюдение и пиры перезапускаются при любом исходе: демон не должен
	// оставаться «зомби» без watchLoop. Текстуально другой, но Abs-равный
	// путь тоже проходит через эту ветку и получает свежий watcher.
	d.startWatch()
	return switched, err
}

// rootSwitchAccepted requires positive proof that SetConfiguredRoot adopted the
// configured path. The folder returns nil for an Abs-equal path and, for an
// accepted change, exactly one typed root_changed latch that is the block
// observed after the call (rootstate.go: SetConfiguredRoot adopts the path,
// clears the previous block, then raises that latch). A latch raised by a
// runner or watcher, a wrapped refusal such as ErrPendingRootRecovery, an
// unrelated persistence error and any stale or joined error are not proof.
func rootSwitchAccepted(err error, before, after *folder.RootError) bool {
	if err == nil {
		return true
	}
	latch, ok := err.(*folder.RootError)
	if !ok || latch == nil || latch.Code != "root_changed" {
		return false
	}
	if after == nil || latch.Token != after.Token {
		return false
	}
	// A latch that was already closed before the call was not raised by it.
	return before == nil || before.Token != after.Token
}

// revokeExcludedPeers keeps a rejected reload inside the previous sharing
// context: the peers it excludes are revoked and drained, while additions, new
// addresses and the relay wait for a retry that the folder accepts.
func (d *Daemon) revokeExcludedPeers(targetIDs []string, rootErr error) error {
	_, _, durable := d.folder.PeerACKState()
	keep := peerConfigSubset(d.Config().Peers, targetIDs, durable)
	keepIDs := peerIDs(keep)
	d.mu.Lock()
	d.cfg.Peers = keep
	d.mu.Unlock()

	// Revoke removed peers and drain their runners before exact durable removal.
	d.syncPeersLocked()
	membershipErr := d.reconcilePeerMembershipIDsLocked(keepIDs)
	d.syncPeersLocked()
	d.changed()
	if membershipErr != nil {
		return errors.Join(rootErr, fmt.Errorf("rejected root change kept the previous folder but revoking excluded peers failed: %w", membershipErr))
	}
	return rootErr
}

// pairInConfig добавляет или обновляет пира в cfg.
func pairInConfig(cfg *config.Config, id, name, addr string) error {
	if p := cfg.FindPeer(id); p != nil {
		if name != "" {
			p.Name = name
		}
		if addr != "" && !contains(p.Addrs, addr) {
			p.Addrs = append(p.Addrs, addr)
		}
		return nil
	}
	if name == "" {
		name = identity.ShortID(id)
	}
	p := config.Peer{ID: id, Name: name}
	if addr != "" {
		p.Addrs = []string{addr}
	}
	cfg.Peers = append(cfg.Peers, p)
	return nil
}

func contains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

// discardTLSNoise глушит ожидаемые ошибки рукопожатия от несопряжённых
// устройств и сканеров портов — о них и так сообщает rejected.
type discardTLSNoise struct{ l *log.Logger }

func (w discardTLSNoise) Write(p []byte) (int, error) {
	if os.Getenv("SHAREDIR_DEBUG") != "" {
		w.l.Print(string(p))
	}
	return len(p), nil
}

// Called with d.mu held; bounded candidates expire after three discovery intervals.
func (d *Daemon) pruneIncoming(now time.Time) {
	for id, t := range d.incomingSeen {
		if now.Sub(t) > 90*time.Second {
			delete(d.incoming, id)
			delete(d.incomingSeen, id)
		}
	}
}

// stopFolder is called with lifecycle held, without mu while draining runners.
func (d *Daemon) stopFolder() {
	d.mu.Lock()
	for _, p := range d.peers {
		if p.cancel != nil {
			p.cancel()
			p.cancel = nil
			p.runnerGeneration++
		}
	}
	d.mu.Unlock()
	d.workers.Wait()
	d.folder.DrainApply()
	// Поля watcher'а читаются и пишутся под d.mu: control-сокет отвечает
	// до того, как Run запустит наблюдение, и SetPaused может опередить его.
	d.mu.Lock()
	cancel, done := d.watchCancel, d.watchDone
	d.watchCancel, d.watchDone = nil, nil
	d.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}
func (d *Daemon) startWatch() {
	d.mu.Lock()
	if d.watchCancel != nil {
		// Наблюдение уже запущено (например, ранним pause/resume через
		// control-сокет) — второй watchLoop не нужен.
		d.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(d.ctx)
	done := make(chan struct{})
	d.watchCancel = cancel
	d.watchDone = done
	d.mu.Unlock()
	go func() { defer close(done); d.watchLoop(ctx) }()
}
func (d *Daemon) ConfirmFolder(token, action string) error {
	d.lifecycle.Lock()
	defer d.lifecycle.Unlock()
	d.stopFolder()
	err := d.folder.Confirm(token, action, d.Config().Folder)
	confirmed := err == nil
	if confirmed {
		if err = d.folder.ReconcilePeerMembership(peerIDs(d.Config().Peers)); err == nil {
			if maintenanceErr := d.maintainHistory(d.ctx, d.folder, false, false); maintenanceErr != nil {
				code := historyMaintenanceErrorCode(maintenanceErr, d.folder.HistoryStatus())
				err = errors.Join(err, fmt.Errorf("folder was confirmed but history maintenance failed (%s)", code))
			}
		}
	}
	d.startWatch()
	d.syncPeersLocked()
	d.changed()
	return err
}
