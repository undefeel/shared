package app

import (
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestActivityRace(t *testing.T) {
	dir := t.TempDir()
	actPath := filepath.Join(dir, "activity.json")
	act := loadActivity(actPath)
	now := time.Now()
	eventTime := time.Date(now.Year(), now.Month(), now.Day(), 12, 0, 0, 0, time.Local)

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			for cnt := 0; cnt < 100; cnt++ {
				kind := "in"
				if cnt%2 == 1 {
					kind = "out"
				}
				act.add(Event{Time: eventTime, Kind: kind, Name: fmt.Sprintf("file_%d_%d.txt", id, cnt), Peer: fmt.Sprintf("peer_%d", id), Size: int64(cnt * 100)})
			}
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 100; i++ {
			act.flush()
		}
	}()
	close(start)
	wg.Wait()
	act.flush()

	persisted := loadActivity(actPath)
	days, events := persisted.snapshot(1, keepEvents)
	if len(days) != 1 || days[0].In != 2_450_000 || days[0].Out != 2_500_000 {
		t.Fatalf("concurrent activity totals=%+v, want in=2450000 out=2500000", days)
	}
	if len(events) != keepEvents {
		t.Fatalf("persisted recent events=%d, want capped history of %d", len(events), keepEvents)
	}
}
