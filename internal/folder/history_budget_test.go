package folder

import (
	"errors"
	"math"
	"sync"
	"testing"
	"time"
)

func TestHistoryBudgetAdmissionBoundaries(t *testing.T) {
	t.Run("duplicate paths count as separate versions", func(t *testing.T) {
		b := &historyBudget{}
		used := historyUsage{Counts: map[string]int{"file.txt": 3}}
		tooMany := []historyDemand{
			{Name: "file.txt"}, {Name: "file.txt"}, {Name: "file.txt"},
		}
		if _, err := b.reserve(used, tooMany, 0, 100, 1000); !errors.Is(err, errHistoryPathLimit) {
			t.Fatalf("sixth path version error = %v, want errHistoryPathLimit", err)
		}
		atLimit := []historyDemand{{Name: "file.txt"}, {Name: "file.txt"}}
		r, err := b.reserve(used, atLimit, 0, 100, 1000)
		if err != nil {
			t.Fatalf("five path versions rejected: %v", err)
		}
		r.release()
	})

	t.Run("logical quota exact and one over", func(t *testing.T) {
		b := &historyBudget{}
		used := historyUsage{Bytes: int64(historyMaxLogicalBytes - 10)}
		r, err := b.reserve(used, []historyDemand{{Name: "file.txt", Bytes: 10}}, 0, 100, 1000)
		if err != nil {
			t.Fatalf("exact 10 GiB rejected: %v", err)
		}
		r.release()
		if _, err := b.reserve(used, []historyDemand{{Name: "file.txt", Bytes: 11}}, 0, 100, 1000); !errors.Is(err, errHistoryTotalLimit) {
			t.Fatalf("one byte over quota error = %v, want errHistoryTotalLimit", err)
		}
	})

	t.Run("free floor exact and one byte short", func(t *testing.T) {
		b := &historyBudget{}
		demand := []historyDemand{{Name: "file.txt", Bytes: 1}}
		r, err := b.reserve(historyUsage{}, demand, 10, 110, 1000)
		if err != nil {
			t.Fatalf("reservation leaving exact 10%% free rejected: %v", err)
		}
		r.release()
		if _, err := b.reserve(historyUsage{}, demand, 0, 99, 1000); !errors.Is(err, errHistoryFreeFloor) {
			t.Fatalf("sample below free floor error = %v, want errHistoryFreeFloor", err)
		}
		if _, err := b.reserve(historyUsage{}, demand, 10, 109, 1000); !errors.Is(err, errHistoryFreeFloor) {
			t.Fatalf("reservation one byte below free floor error = %v, want errHistoryFreeFloor", err)
		}
	})

	t.Run("invalid and overflowing inputs", func(t *testing.T) {
		cases := []struct {
			name      string
			used      historyUsage
			demand    []historyDemand
			download  int64
			available uint64
			total     uint64
			want      error
		}{
			{name: "negative usage", used: historyUsage{Bytes: -1}, available: 100, total: 100, want: errInvalidHistoryBudget},
			{name: "negative count", used: historyUsage{Counts: map[string]int{"file.txt": -1}}, available: 100, total: 100, want: errInvalidHistoryBudget},
			{name: "invalid path", demand: []historyDemand{{Name: "../file"}}, available: 100, total: 100, want: errInvalidHistoryBudget},
			{name: "negative history bytes", demand: []historyDemand{{Name: "file.txt", Bytes: -1}}, available: 100, total: 100, want: errInvalidHistoryBudget},
			{name: "negative download bytes", download: -1, available: 100, total: 100, want: errInvalidHistoryBudget},
			{name: "zero volume", available: 0, total: 0, want: errInvalidHistoryBudget},
			{name: "available exceeds total", available: 101, total: 100, want: errInvalidHistoryBudget},
			{name: "logical usage above quota", used: historyUsage{Bytes: math.MaxInt64}, available: 100, total: 100, want: errHistoryTotalLimit},
			{name: "demand above quota", demand: []historyDemand{{Name: "file.txt", Bytes: math.MaxInt64}}, available: 100, total: 100, want: errHistoryTotalLimit},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := (&historyBudget{}).reserve(tc.used, tc.demand, tc.download, tc.available, tc.total)
				if !errors.Is(err, tc.want) {
					t.Fatalf("reserve error = %v, want errors.Is(_, %v)", err, tc.want)
				}
			})
		}
	})
}

func TestHistoryReservationConcurrentAndRelease(t *testing.T) {
	b := &historyBudget{}
	used := historyUsage{Bytes: int64(historyMaxLogicalBytes - 10)}
	demands := [2][]historyDemand{
		{{Name: "first.txt", Bytes: 10}},
		{{Name: "second.txt", Bytes: 10}},
	}
	type result struct {
		reservation *historyReservation
		err         error
	}
	results := [2]result{}
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range results {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i].reservation, results[i].err = b.reserve(used, demands[i], 10, 110, 1000)
		}(i)
	}
	close(start)
	wg.Wait()

	admitted := -1
	for i, result := range results {
		if result.err == nil {
			if admitted != -1 {
				t.Fatal("both competing reservations were admitted")
			}
			admitted = i
		} else if !errors.Is(result.err, errHistoryTotalLimit) && !errors.Is(result.err, errHistoryFreeFloor) {
			t.Fatalf("competing reservation error = %v, want total or free-floor limit", result.err)
		}
	}
	if admitted == -1 {
		t.Fatal("neither competing reservation was admitted")
	}
	reservation := results[admitted].reservation
	reservation.release()
	reservation.release()

	retry, err := b.reserve(used, demands[admitted], 10, 110, 1000)
	if err != nil {
		t.Fatalf("reservation after idempotent release failed: %v", err)
	}
	retry.release()
}

func TestHistoryReservationRevalidationChecksAllOutstandingObligations(t *testing.T) {
	t.Run("exact floor after full materialization", func(t *testing.T) {
		budget := &historyBudget{}
		receipt, err := budget.reserve(historyUsage{}, []historyDemand{{Name: "file.txt"}}, 10, 110, 1000)
		if err != nil {
			t.Fatal(err)
		}
		if err := budget.revalidate(receipt, 10, historyUsage{}, 100, 1000); err != nil {
			t.Fatalf("exact 10%% floor rejected: %v", err)
		}
		receipt.release()
	})

	t.Run("one byte below floor after full materialization", func(t *testing.T) {
		budget := &historyBudget{}
		receipt, err := budget.reserve(historyUsage{}, []historyDemand{{Name: "file.txt"}}, 10, 110, 1000)
		if err != nil {
			t.Fatal(err)
		}
		if err := budget.revalidate(receipt, 10, historyUsage{}, 99, 1000); !errors.Is(err, errHistoryFreeFloor) {
			t.Fatalf("revalidation at 99 bytes free = %v, want errHistoryFreeFloor", err)
		}
		receipt.release()
	})

	t.Run("shrinking materialized size leaves an obligation", func(t *testing.T) {
		budget := &historyBudget{}
		receipt, err := budget.reserve(historyUsage{}, []historyDemand{{Name: "file.txt"}}, 10, 110, 1000)
		if err != nil {
			t.Fatal(err)
		}
		if err := budget.revalidate(receipt, 5, historyUsage{}, 104, 1000); !errors.Is(err, errHistoryFreeFloor) {
			t.Fatalf("five unmaterialized bytes at 104 bytes free = %v, want errHistoryFreeFloor", err)
		}
		if err := budget.revalidate(receipt, 5, historyUsage{}, 105, 1000); err != nil {
			t.Fatalf("exact floor plus remaining obligation rejected: %v", err)
		}
		receipt.release()
	})

	t.Run("concurrent receipts include other obligations", func(t *testing.T) {
		budget := &historyBudget{}
		first, err := budget.reserve(historyUsage{}, []historyDemand{{Name: "first.txt"}}, 10, 120, 1000)
		if err != nil {
			t.Fatal(err)
		}
		second, err := budget.reserve(historyUsage{}, []historyDemand{{Name: "second.txt"}}, 10, 120, 1000)
		if err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		results := make(chan error, 2)
		var wg sync.WaitGroup
		for _, receipt := range []*historyReservation{first, second} {
			wg.Add(1)
			go func(receipt *historyReservation) {
				defer wg.Done()
				<-start
				results <- budget.revalidate(receipt, 10, historyUsage{}, 100, 1000)
			}(receipt)
		}
		close(start)
		wg.Wait()
		close(results)
		succeeded, failed := 0, 0
		for err := range results {
			if err == nil {
				succeeded++
			} else if errors.Is(err, errHistoryFreeFloor) {
				failed++
			} else {
				t.Fatalf("concurrent revalidation error = %v", err)
			}
		}
		if succeeded != 0 || failed != 2 {
			t.Fatalf("concurrent outcomes success=%d failure=%d, want both denied while the sibling obligation remains", succeeded, failed)
		}
		first.release()
		second.release()
	})

	t.Run("coherent group materialization releases every staged obligation", func(t *testing.T) {
		budget := &historyBudget{}
		first, err := budget.reserve(historyUsage{}, []historyDemand{{Name: "first.txt"}}, 10, 120, 1000)
		if err != nil {
			t.Fatal(err)
		}
		second, err := budget.reserve(historyUsage{}, []historyDemand{{Name: "second.txt"}}, 10, 120, 1000)
		if err != nil {
			t.Fatal(err)
		}
		if err := budget.revalidateMany([]*historyReservation{first, second}, []uint64{10, 10}, historyUsage{}, 100, 1000); err != nil {
			t.Fatalf("coherent staged group at exact floor rejected: %v", err)
		}
		first.release()
		second.release()
	})

	t.Run("zero-byte revalidation checks other receipts", func(t *testing.T) {
		budget := &historyBudget{}
		download, err := budget.reserve(historyUsage{}, []historyDemand{{Name: "download.txt"}}, 10, 110, 1000)
		if err != nil {
			t.Fatal(err)
		}
		zero, err := budget.reserve(historyUsage{}, []historyDemand{{Name: "zero.txt"}}, 0, 110, 1000)
		if err != nil {
			t.Fatal(err)
		}
		if err := budget.revalidate(zero, 0, historyUsage{}, 109, 1000); !errors.Is(err, errHistoryFreeFloor) {
			t.Fatalf("zero-byte revalidation ignored other obligation: %v", err)
		}
		zero.release()
		download.release()
	})

	t.Run("CoW free space is not artificially discounted", func(t *testing.T) {
		budget := &historyBudget{}
		receipt, err := budget.reserve(historyUsage{}, []historyDemand{{Name: "cow.txt"}}, 10, 110, 1000)
		if err != nil {
			t.Fatal(err)
		}
		if err := budget.revalidate(receipt, 10, historyUsage{}, 110, 1000); err != nil {
			t.Fatalf("high actual free space was falsely rejected: %v", err)
		}
		receipt.release()
	})
}

func TestHistoryLogicalBytes(t *testing.T) {
	cases := []struct {
		name        string
		original    int64
		snapshot    int64
		hasSnapshot bool
		identical   bool
		want        int64
		wantErr     error
	}{
		{name: "original only", original: 8, want: 8},
		{name: "identical CoW snapshot counts once", original: 8, snapshot: 8, hasSnapshot: true, identical: true, want: 8},
		{name: "divergent variants sum", original: 8, snapshot: 5, hasSnapshot: true, want: 13},
		{name: "negative original", original: -1, wantErr: errInvalidHistoryBudget},
		{name: "negative snapshot", original: 8, snapshot: -1, hasSnapshot: true, wantErr: errInvalidHistoryBudget},
		{name: "identical size mismatch", original: 8, snapshot: 7, hasSnapshot: true, identical: true, wantErr: errInvalidHistoryBudget},
		{name: "identical without snapshot", original: 8, identical: true, wantErr: errInvalidHistoryBudget},
		{name: "divergent overflow", original: math.MaxInt64, snapshot: 1, hasSnapshot: true, wantErr: errInvalidHistoryBudget},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := historyLogicalBytes(tc.original, tc.snapshot, tc.hasSnapshot, tc.identical)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("historyLogicalBytes error = %v, want errors.Is(_, %v)", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("historyLogicalBytes error = %v, want nil", err)
			}
			if got != tc.want {
				t.Fatalf("historyLogicalBytes = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestHistoryExpired(t *testing.T) {
	created := time.Date(2026, time.January, 1, 0, 0, 0, 123, time.UTC)
	cases := []struct {
		name      string
		event     string
		createdAt int64
		now       time.Time
		want      bool
	}{
		{name: "replacement before boundary", event: "replaced", createdAt: created.UnixNano(), now: created.Add(7*24*time.Hour - time.Nanosecond), want: false},
		{name: "replacement at boundary", event: "replaced", createdAt: created.UnixNano(), now: created.Add(7 * 24 * time.Hour), want: true},
		{name: "deletion before boundary", event: "deleted", createdAt: created.UnixNano(), now: created.Add(30*24*time.Hour - time.Nanosecond), want: false},
		{name: "deletion at boundary", event: "deleted", createdAt: created.UnixNano(), now: created.Add(30 * 24 * time.Hour), want: true},
		{name: "clock rollback", event: "deleted", createdAt: created.UnixNano(), now: created.Add(-time.Hour), want: false},
		{name: "future event", event: "replaced", createdAt: created.Add(time.Hour).UnixNano(), now: created, want: false},
		{name: "invalid timestamp", event: "deleted", createdAt: 0, now: created.Add(365 * 24 * time.Hour), want: false},
		{name: "unknown event", event: "created", createdAt: created.UnixNano(), now: created.Add(365 * 24 * time.Hour), want: false},
		{name: "zero clock", event: "replaced", createdAt: created.UnixNano(), now: time.Time{}, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := historyExpired(tc.event, tc.createdAt, tc.now); got != tc.want {
				t.Fatalf("historyExpired(%q, %d, %s) = %t, want %t", tc.event, tc.createdAt, tc.now, got, tc.want)
			}
		})
	}
}
