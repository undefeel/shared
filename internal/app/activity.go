package app

import (
	"encoding/json"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

const (
	keepDays              = 30
	keepEvents            = 50
	activityFlushInterval = time.Minute
	activityRetryInterval = 2 * time.Second
)

// Event — запись в ленте недавних изменений.
type Event struct {
	Time time.Time `json:"time"`
	Kind string    `json:"kind"` // in, out, deleted, conflict
	Name string    `json:"name"`
	Peer string    `json:"peer"`
	Size int64     `json:"size,omitempty"`
}

// Day — сколько байт пришло и ушло за день (локальная дата).
type Day struct {
	Date string `json:"date"` // 2006-01-02
	In   int64  `json:"in"`
	Out  int64  `json:"out"`
}

// activity копит статистику передачи и ленту событий и переживает рестарт.
type activity struct {
	path string

	mu     sync.Mutex
	days   map[string]*Day
	recent []Event
	dirty  bool
	writes activityWriteCounters
}

type activityFile struct {
	Days   []*Day  `json:"days"`
	Recent []Event `json:"recent"`
}

func loadActivity(path string) *activity {
	a := &activity{path: path, days: map[string]*Day{}}
	if data, err := os.ReadFile(path); err == nil {
		var f activityFile
		if json.Unmarshal(data, &f) == nil {
			for _, d := range f.Days {
				// Битный activity.json может содержать null в "days" —
				// пропускаем, чтобы не уронить демон при flush.
				if d != nil {
					a.days[d.Date] = d
				}
			}
			a.recent = f.Recent
		}
	}
	return a
}

func (a *activity) add(ev Event) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if ev.Kind == "in" || ev.Kind == "out" {
		date := ev.Time.Format(time.DateOnly)
		d := a.days[date]
		if d == nil {
			d = &Day{Date: date}
			a.days[date] = d
		}
		if ev.Kind == "in" {
			d.In += ev.Size
		} else {
			d.Out += ev.Size
		}
	}
	a.recent = append([]Event{ev}, a.recent...)
	if len(a.recent) > keepEvents {
		a.recent = a.recent[:keepEvents]
	}
	a.dirty = true
}

// snapshot возвращает последние n дней (включая пустые) и до limit событий.
func (a *activity) snapshot(n, limit int) ([]Day, []Event) {
	a.mu.Lock()
	defer a.mu.Unlock()
	days := make([]Day, 0, n)
	now := time.Now()
	for i := n - 1; i >= 0; i-- {
		date := now.AddDate(0, 0, -i).Format(time.DateOnly)
		if d := a.days[date]; d != nil {
			days = append(days, *d)
		} else {
			days = append(days, Day{Date: date})
		}
	}
	events := append([]Event(nil), a.recent[:min(limit, len(a.recent))]...)
	return days, events
}

// flush сохраняет изменённый журнал, чистит дни старше keepDays и сообщает об ошибке записи.
func (a *activity) flush() bool {
	a.mu.Lock()
	if !a.dirty {
		a.mu.Unlock()
		return true
	}
	cutoff := time.Now().AddDate(0, 0, -keepDays).Format(time.DateOnly)
	f := activityFile{
		Recent: append([]Event(nil), a.recent...),
	}
	for date, d := range a.days {
		if date < cutoff {
			delete(a.days, date)
			continue
		}
		if d == nil {
			continue // битая запись не должна ронять демон
		}
		dayCopy := *d
		f.Days = append(f.Days, &dayCopy)
	}
	a.dirty = false
	a.mu.Unlock()

	data, err := json.Marshal(f)
	if err != nil {
		a.mu.Lock()
		a.dirty = true
		a.mu.Unlock()
		return false
	}

	tmp := a.path + ".tmp"
	if err := writeActivityTemp(tmp, data, &a.writes); err != nil {
		a.mu.Lock()
		a.dirty = true
		a.mu.Unlock()
		return false
	}

	if err := os.Rename(tmp, a.path); err != nil {
		a.mu.Lock()
		a.dirty = true
		a.mu.Unlock()
		return false
	}
	return true
}

type ActivityWriteStats struct {
	Bytes         uint64 `json:"bytes"`
	WriteAttempts uint64 `json:"write_attempts"`
	WriteFailures uint64 `json:"write_failures"`
}

type activityWriteCounters struct {
	bytes         atomic.Uint64
	writeAttempts atomic.Uint64
	writeFailures atomic.Uint64
}

func (a *activity) WriteStats() ActivityWriteStats {
	if a == nil {
		return ActivityWriteStats{}
	}
	return ActivityWriteStats{
		Bytes:         a.writes.bytes.Load(),
		WriteAttempts: a.writes.writeAttempts.Load(),
		WriteFailures: a.writes.writeFailures.Load(),
	}
}

type activityCountedWriter struct {
	writer io.Writer
	stats  *activityWriteCounters
}

func (w activityCountedWriter) Write(data []byte) (int, error) {
	n, err := w.writer.Write(data)
	if n > 0 {
		w.stats.bytes.Add(uint64(n))
	}
	return n, err
}

// writeActivityTemp mirrors os.WriteFile's open/write/close behavior. Bytes are
// counted only from the actual Write result, including positive partial writes.
func writeActivityTemp(path string, data []byte, stats *activityWriteCounters) error {
	stats.writeAttempts.Add(1)
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		stats.writeFailures.Add(1)
		return err
	}
	n, writeErr := (activityCountedWriter{writer: file, stats: stats}).Write(data)
	if writeErr == nil && n != len(data) {
		writeErr = io.ErrShortWrite
	}
	closeErr := file.Close()
	if writeErr == nil {
		writeErr = closeErr
	}
	if writeErr != nil {
		stats.writeFailures.Add(1)
	}
	return writeErr
}
