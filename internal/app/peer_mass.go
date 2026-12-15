package app

import (
	"context"
	"errors"
	"time"

	"sharedir/internal/folder"
	"sharedir/internal/transport"
)

type peerPollInterrupt uint8

const (
	peerPollNoInterrupt peerPollInterrupt = iota
	peerPollLAN
	peerPollMassDecision
	peerPollReassess
)

type peerMassSnapshot struct {
	index    *transport.IndexResponse
	evidence *folder.InboundSnapshotEvidence
}

func (p *peerRunner) massWakeChannel() chan struct{} {
	p.mu.Lock()
	if p.massWake == nil {
		p.massWake = make(chan struct{}, 1)
	}
	wake := p.massWake
	p.mu.Unlock()
	return wake
}

func (p *peerRunner) wakeMassDecision() {
	select {
	case p.massWakeChannel() <- struct{}{}:
	default:
	}
}

// wakeInboundMassChange routes the folder-wide decision notification to the
// runner with the matching authenticated full peer ID. It succeeds for an
// offline or paused runner too; its buffered wake survives until reconnect.
func (d *Daemon) wakeInboundMassChange(peerID string) bool {
	if d == nil || peerID == "" {
		return false
	}
	d.mu.Lock()
	pr := d.peers[peerID]
	d.mu.Unlock()
	if pr == nil {
		return false
	}
	pr.wakeMassDecision()
	return true
}
func (d *Daemon) wakeInboundMassChangeRequest(peerID, requestID string) bool {
	if d == nil || peerID == "" || requestID == "" {
		return false
	}
	d.mu.Lock()
	pr := d.peers[peerID]
	if pr == nil {
		d.mu.Unlock()
		return false
	}
	if pr.massWakeRequestID == requestID && pr.massWakeGeneration == pr.runnerGeneration {
		d.mu.Unlock()
		return true
	}
	pr.massWakeRequestID = requestID
	pr.massWakeGeneration = pr.runnerGeneration
	d.mu.Unlock()
	pr.wakeMassDecision()
	return true
}

func (d *Daemon) pendingInboundMassRequest(pr *peerRunner) string {
	if d == nil || d.folder == nil || pr == nil {
		return ""
	}
	request, ok := d.folder.PendingMassChangeRequest()
	if !ok || request.Direction != folder.MassChangeInbound || request.PeerID != pr.st.ID {
		return ""
	}
	return request.RequestID
}

func pollPeerIndex(ctx context.Context, pr *peerRunner, client *transport.Client, addr, epoch string, since uint64, watchLAN bool, reassessAfter time.Duration) (*transport.IndexResponse, error, peerPollInterrupt) {
	pollCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	watchDone := make(chan struct{})
	interrupted := make(chan peerPollInterrupt, 1)
	var lan <-chan struct{}
	if watchLAN {
		lan = pr.lan
	}
	massWake := (<-chan struct{})(pr.massWakeChannel())
	var timer *time.Timer
	var reassess <-chan time.Time
	if reassessAfter > 0 {
		timer = time.NewTimer(reassessAfter)
		reassess = timer.C
		defer timer.Stop()
	}
	go func() {
		defer close(watchDone)
		var reason peerPollInterrupt
		select {
		case <-lan:
			reason = peerPollLAN
		case <-massWake:
			reason = peerPollMassDecision
		case <-reassess:
			reason = peerPollReassess
		case <-ctx.Done():
			return
		case <-done:
			return
		}
		select {
		case interrupted <- reason:
		default:
		}
		cancel()
	}()
	idx, err := client.IndexSince(pollCtx, addr, epoch, since, "")
	close(done)
	cancel()
	<-watchDone
	select {
	case reason := <-interrupted:
		return idx, err, reason
	default:
		return idx, err, peerPollNoInterrupt
	}
}

func waitPeerMassOrLAN(ctx context.Context, pr *peerRunner, watchLAN bool, delay time.Duration) peerPollInterrupt {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	var lan <-chan struct{}
	if watchLAN {
		lan = pr.lan
	}
	select {
	case <-ctx.Done():
		return peerPollNoInterrupt
	case <-lan:
		return peerPollLAN
	case <-pr.massWakeChannel():
		return peerPollMassDecision
	case <-timer.C:
		return peerPollNoInterrupt
	}
}

func completeInboundIndex(idx *transport.IndexResponse) bool {
	return idx != nil && idx.Protocol == transport.ProtocolVersion && idx.StoreEpoch != "" && idx.Reset && idx.Files != nil
}
func isMassGateError(err error) bool {
	var gateErr *folder.MassChangeError
	return errors.As(err, &gateErr)
}

// invalidPeerIndexCode marks a complete snapshot the local side rejected as
// malformed. It is never shown with peer-supplied text or a file name.
const (
	invalidPeerIndexCode    = "invalid_peer_index"
	invalidPeerIndexMessage = "Peer sent an invalid file index. Retrying."
	invalidPeerIndexMaxWait = 30 * time.Second
)

// invalidPeerIndex reports a decoded index or assessment that the peer's own
// content invalidated: bad record identity, duplicates, an incomplete reset
// envelope, or an empty deletion vector. Pending approval, stale evidence, and
// local persistence failures are separate outcomes and must not match.
func invalidPeerIndex(err error) bool {
	if errors.Is(err, transport.ErrInvalidIndex) {
		return true
	}
	var gateErr *folder.MassChangeError
	return errors.As(err, &gateErr) && gateErr.Code == folder.MassChangeCodeInvalid
}

// markInvalidPeerIndex is the single status transition for both rejection
// paths. It reports the reason instead of an older retry counter: a stale
// file-failure count would otherwise hide the index reason in clients.
func markInvalidPeerIndex(s *PeerStatus) {
	s.State, s.Syncing, s.Progress = StateRetry, false, nil
	s.Failed = 0
	s.ErrorCode, s.ErrorMessage = invalidPeerIndexCode, invalidPeerIndexMessage
	s.ExpectedProtocol, s.ReceivedProtocol = 0, ""
}

// clearInvalidPeerIndex drops a stale rejected-index reason once a valid
// response or a replacing state has been observed.
func clearInvalidPeerIndex(s *PeerStatus) {
	if s.ErrorCode == invalidPeerIndexCode {
		s.ErrorCode, s.ErrorMessage = "", ""
	}
}

// nextInvalidPeerIndexWait grows the retry delay for repeated rejected
// snapshots within a bounded range instead of spinning on the same response.
func nextInvalidPeerIndexWait(previous time.Duration) time.Duration {
	if previous < peerRetryMin {
		return peerRetryMin
	}
	delay := previous * 2
	if delay > invalidPeerIndexMaxWait {
		delay = invalidPeerIndexMaxWait
	}
	return delay
}

func (d *Daemon) massChangeBlocksCollection() bool {
	if d == nil || d.folder == nil {
		return false
	}
	status := d.folder.MassChangeStatus()
	return status != nil && massChangeStatusBlocksSync(status.State)
}
