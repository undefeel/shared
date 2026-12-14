package app

import (
	"context"
	"errors"
	"time"

	"sharedir/internal/folder"
)

const (
	historyMaintenanceInterval = 24 * time.Hour
	historyMaintenanceRetryMin = 5 * time.Minute
	historyMaintenanceRetryMax = 6 * time.Hour
)

// maintainHistory serializes startup, confirmation, and scheduled work without
// holding the daemon state lock while the folder performs disk I/O. A healthy
// cache for the current generation already satisfies an explicit rebind's
// refresh, which also coalesces an early confirmation with startup work.
func (d *Daemon) maintainHistory(ctx context.Context, f *folder.Folder, force, notify bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if f == nil {
		return nil
	}
	d.historyRunMu.Lock()
	if f.Blocked() != nil {
		d.historyRunMu.Unlock()
		return nil
	}
	generation := f.ConfirmedGeneration()
	before := f.HistoryStatus()
	if !force && !before.Blocked && before.Generation == generation {
		d.historyRunMu.Unlock()
		return nil
	}
	var err error
	if d.historyMaintenanceHook != nil {
		err = d.historyMaintenanceHook(ctx, f)
	} else {
		err = f.MaintainHistory(ctx)
	}
	after := f.HistoryStatus()
	d.historyRunMu.Unlock()

	if notify && before != after {
		d.changed()
	}
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		code := historyMaintenanceErrorCode(err, after)
		if d.Log != nil {
			d.Log.Printf("history maintenance failed (%s)", code)
		}
	}
	return err
}

func historyMaintenanceErrorCode(err error, status folder.HistoryStatus) string {
	var operation *folder.HistoryOperationError
	if errors.As(err, &operation) && operation.Code != "" {
		return string(operation.Code)
	}
	if status.ReasonCode != "" {
		return status.ReasonCode
	}
	return string(folder.HistoryUnavailable)
}

func (d *Daemon) startHistoryMaintenance(ctx context.Context, f *folder.Folder, retrySoon bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	d.historyScheduleMu.Lock()
	if d.historyDone != nil {
		d.historyScheduleMu.Unlock()
		return
	}
	scheduleCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	d.historyCancel, d.historyDone = cancel, done
	d.historyScheduleMu.Unlock()
	go func() {
		defer close(done)
		d.historyMaintenanceLoop(scheduleCtx, f, retrySoon)
	}()
}

func (d *Daemon) stopHistoryMaintenance() {
	d.historyScheduleMu.Lock()
	cancel, done := d.historyCancel, d.historyDone
	d.historyScheduleMu.Unlock()
	if cancel == nil {
		return
	}
	cancel()
	<-done
	d.historyScheduleMu.Lock()
	if d.historyDone == done {
		d.historyCancel, d.historyDone = nil, nil
	}
	d.historyScheduleMu.Unlock()
}

func (d *Daemon) historyMaintenanceLoop(ctx context.Context, f *folder.Folder, retrySoon bool) {
	delay := historyMaintenanceInterval
	retry := historyMaintenanceRetryMin
	if retrySoon {
		delay = retry
		retry = min(retry*2, historyMaintenanceRetryMax)
	}
	for {
		if !d.waitHistoryMaintenance(ctx, delay) {
			return
		}
		if ctx.Err() != nil {
			return
		}
		err := d.maintainHistory(ctx, f, true, true)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			delay = retry
			retry = min(retry*2, historyMaintenanceRetryMax)
			continue
		}
		delay = historyMaintenanceInterval
		retry = historyMaintenanceRetryMin
	}
}

func (d *Daemon) waitHistoryMaintenance(ctx context.Context, delay time.Duration) bool {
	if d.historyWaitHook != nil {
		return d.historyWaitHook(ctx, delay)
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
