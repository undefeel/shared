package app

import (
	"context"
	"time"

	"sharedir/internal/folder"
)

const (
	massDispatchRetryMin = 250 * time.Millisecond
	massDispatchRetryMax = 30 * time.Second
)

// startMassDispatcher owns one independent admission scheduler for this open
// folder lifetime. It does not depend on watcher or peer-runner availability.
func (d *Daemon) startMassDispatcher(ctx context.Context, f *folder.Folder) {
	if d == nil || f == nil || !f.MassProtectionEnabled() {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	massCtx, cancel := context.WithCancel(ctx)
	d.massMu.Lock()
	if d.massDone != nil {
		d.massMu.Unlock()
		cancel()
		return
	}
	done := make(chan struct{})
	d.massCancel, d.massDone, d.massFolder = cancel, done, f
	d.massMu.Unlock()
	go func() {
		defer close(done)
		d.massDispatcherLoop(massCtx, f)
	}()
}

// stopMassDispatcher cancels and joins without holding daemon, lifecycle, or
// peer locks. Run calls it before closing the folder.
func (d *Daemon) stopMassDispatcher(f *folder.Folder) {
	if d == nil {
		return
	}
	d.massMu.Lock()
	if d.massDone == nil || d.massFolder != f {
		d.massMu.Unlock()
		return
	}
	cancel, done := d.massCancel, d.massDone
	if cancel != nil {
		cancel()
	}
	d.massMu.Unlock()
	if done != nil {
		<-done
	}
	d.massMu.Lock()
	if d.massDone == done && d.massFolder == f {
		d.massCancel, d.massDone, d.massFolder = nil, nil, nil
	}
	d.massMu.Unlock()
}

// reconcileMassDecisionRequest is called after peer membership or runner
// changes. An inbound wake is keyed only by the durable full authenticated ID.
func (d *Daemon) reconcileMassDecisionRequest() {
	if d == nil || d.folder == nil || !d.folder.MassProtectionEnabled() {
		return
	}
	request, ok := d.folder.PendingMassChangeRequest()
	if !ok || request.Direction != folder.MassChangeInbound || request.PeerID == "" {
		return
	}
	d.wakeInboundMassChange(request.PeerID)
}

func (d *Daemon) massDispatcherLoop(ctx context.Context, f *folder.Folder) {
	requestWake := f.MassChangeRequestWake()
	if requestWake == nil {
		return
	}

	// One reusable timer serves both the outbound deadline and bounded retry.
	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		<-timer.C
	}
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()
	var timerWake <-chan time.Time
	arm := func(at time.Time) {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timerWake = nil
		if at.IsZero() {
			return
		}
		delay := time.Until(at)
		if delay < 0 {
			delay = 0
		}
		timer.Reset(delay)
		timerWake = timer.C
	}

	var attemptedRequestID string
	var retryRequestID string
	var retryAt time.Time
	retryDelay := massDispatchRetryMin

	inspectRequest := func() (folder.MassChangeDecisionRequest, bool) {
		request, ok := f.PendingMassChangeRequest()
		if ok && request.Direction == folder.MassChangeInbound && request.PeerID != "" {
			d.wakeInboundMassChange(request.PeerID)
		}
		return request, ok
	}

	attemptRevalidation := func(requestID string) {
		err := f.RevalidateOutbound(ctx)
		// Re-read both authoritative states after scan/decision work. Folder
		// signals may have coalesced with the scan's own deadline transition.
		pending, hasPending := inspectRequest()
		deadline := f.NextOutboundDeadline()
		d.changed()
		if ctx.Err() != nil {
			return
		}

		requestStillPending := requestID != "" && hasPending &&
			pending.Direction == folder.MassChangeOutbound && pending.RequestID == requestID
		if requestStillPending {
			result, resultErr := f.MassChangeDecisionResult(requestID)
			if resultErr == nil && result.State == "pending" {
				retryRequestID = requestID
				retryAt = time.Now().Add(retryDelay)
				retryDelay = min(retryDelay*2, massDispatchRetryMax)
				return
			}
		}
		if requestID != "" && retryRequestID == requestID {
			retryRequestID = ""
			retryAt = time.Time{}
		}
		if err != nil && !deadline.IsZero() && !deadline.After(time.Now()) {
			retryRequestID = ""
			retryAt = time.Now().Add(retryDelay)
			retryDelay = min(retryDelay*2, massDispatchRetryMax)
			return
		}
		retryRequestID = ""
		retryAt = time.Time{}
		retryDelay = massDispatchRetryMin
	}

	for ctx.Err() == nil {
		request, hasRequest := inspectRequest()
		if hasRequest && request.Direction == folder.MassChangeOutbound && request.RequestID != "" &&
			request.RequestID != attemptedRequestID {
			attemptedRequestID = request.RequestID
			retryRequestID = ""
			retryAt = time.Time{}
			retryDelay = massDispatchRetryMin
			attemptRevalidation(request.RequestID)
			continue
		}

		now := time.Now()
		deadline := f.NextOutboundDeadline()
		if !retryAt.IsZero() && !now.Before(retryAt) {
			if hasRequest && request.Direction == folder.MassChangeOutbound &&
				request.RequestID == retryRequestID {
				attemptRevalidation(request.RequestID)
				continue
			}
			retryRequestID = ""
			retryAt = time.Time{}
			retryDelay = massDispatchRetryMin
		}
		if !deadline.IsZero() && !now.Before(deadline) &&
			(retryAt.IsZero() || !now.Before(retryAt)) {
			attemptRevalidation("")
			continue
		}

		wakeAt := deadline
		if !retryAt.IsZero() && (wakeAt.IsZero() || retryAt.Before(wakeAt) || !now.Before(wakeAt)) {
			wakeAt = retryAt
		}
		arm(wakeAt)
		select {
		case <-ctx.Done():
			return
		case <-requestWake:
			d.changed()
		case <-timerWake:
			timerWake = nil
		}
	}
}
