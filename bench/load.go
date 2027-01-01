// Package bench drives a raftkv cluster with closed-loop or open-loop load
// and records latency in HDR histograms.
//
// Closed loop: each client sends its next request when the previous one
// returns. It measures capacity, but a slow server also slows the load, so
// its percentiles understate what independent users would see.
//
// Open loop: requests arrive at a fixed average rate (Poisson), whether or
// not earlier ones have finished. Latency is measured from the time a
// request was DUE, so time spent waiting for a free client counts
// (no coordinated omission).
package bench

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"

	"github.com/themaheshrm/RaftForge/client"
)

// Workload describes one load run.
type Workload struct {
	Clients   int           `json:"clients"`
	ReadRatio float64       `json:"read_ratio"` // fraction of operations that are Gets
	ValueSize int           `json:"value_size"`
	Keys      int           `json:"keys"`
	Warmup    time.Duration `json:"warmup"`   // run, but do not record
	Duration  time.Duration `json:"duration"` // recorded
	// Rate is the arrival rate in operations/s; 0 means closed loop.
	Rate float64 `json:"rate,omitempty"`
}

// Result is what one run measured. Latencies are in milliseconds.
type Result struct {
	Ops       int64   `json:"ops"`
	Errors    int64   `json:"errors"`
	OpsPerSec float64 `json:"ops_per_sec"`
	P50       float64 `json:"p50_ms"`
	P95       float64 `json:"p95_ms"`
	P99       float64 `json:"p99_ms"`
	P999      float64 `json:"p999_ms"`
	Max       float64 `json:"max_ms"`
	// Unfinished counts open-loop arrivals still queued or running when
	// the run was cut off: the cluster could not keep up with Rate.
	Unfinished int64 `json:"unfinished,omitempty"`
}

const maxLatency = 5 * time.Minute

func newHist() *hdr.Histogram { return hdr.New(1, maxLatency.Microseconds(), 3) }

// Load registers w.Clients sessions, preloads every key and applies the load.
func Load(ctx context.Context, servers map[string]string, w Workload) (Result, error) {
	if w.Clients <= 0 || w.Keys <= 0 || w.Duration <= 0 {
		return Result{}, errors.New("bench: clients, keys and duration must be positive")
	}
	clients := make([]*client.Client, w.Clients)
	defer func() {
		for _, c := range clients {
			if c != nil {
				_ = c.Close()
			}
		}
	}()
	setup, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for i := range clients {
		c, err := client.New(setup, client.Config{Servers: servers, AttemptTimeout: 10 * time.Second})
		if err != nil {
			return Result{}, fmt.Errorf("bench: client %d: %w", i, err)
		}
		clients[i] = c
	}
	value := make([]byte, w.ValueSize)
	for i := range value {
		value[i] = 'x'
	}
	key := func(i int) string { return fmt.Sprintf("bench-%06d", i) }
	var wg sync.WaitGroup
	var next atomic.Int64
	var preload atomic.Pointer[error]
	for _, c := range clients {
		wg.Go(func() {
			for i := int(next.Add(1) - 1); i < w.Keys; i = int(next.Add(1) - 1) {
				if err := c.Put(setup, key(i), value); err != nil {
					preload.Store(&err)
					return
				}
			}
		})
	}
	wg.Wait()
	if err := preload.Load(); err != nil {
		return Result{}, fmt.Errorf("bench: preload: %w", *err)
	}

	start := time.Now()
	measure := start.Add(w.Warmup)
	end := measure.Add(w.Duration)
	// Operations may finish after end; give them this long.
	runCtx, stop := context.WithDeadline(ctx, end.Add(5*time.Second))
	defer stop()

	var arrivals chan time.Time
	var offered atomic.Int64
	if w.Rate > 0 {
		arrivals = make(chan time.Time, int(w.Rate*(w.Warmup+w.Duration).Seconds()*1.2)+1000)
		go func() {
			defer close(arrivals)
			for due := start; due.Before(end); due = due.Add(time.Duration(rand.ExpFloat64() / w.Rate * float64(time.Second))) {
				time.Sleep(time.Until(due))
				if !due.Before(measure) {
					offered.Add(1)
				}
				arrivals <- due
			}
		}()
	}

	hists := make([]*hdr.Histogram, w.Clients)
	var done, failed atomic.Int64
	for i, c := range clients {
		h := newHist()
		hists[i] = h
		wg.Go(func() {
			for {
				var due time.Time
				if arrivals != nil {
					var ok bool
					if due, ok = <-arrivals; !ok || runCtx.Err() != nil {
						return
					}
				} else if due = time.Now(); !due.Before(end) {
					return
				}
				var err error
				k := key(rand.IntN(w.Keys))
				if rand.Float64() < w.ReadRatio {
					_, _, err = c.Get(runCtx, k)
				} else {
					err = c.Put(runCtx, k, value)
				}
				now := time.Now()
				// Closed loop: count what completed inside the window.
				// Open loop: count what was due inside it, however late.
				counted := !due.Before(measure) && (arrivals != nil || now.Before(end))
				switch {
				case err != nil:
					if runCtx.Err() != nil {
						return
					}
					failed.Add(1)
				case counted:
					done.Add(1)
					_ = h.RecordValue(min(now.Sub(due), maxLatency).Microseconds())
				}
			}
		})
	}
	wg.Wait()
	elapsed := w.Duration
	if arrivals != nil {
		elapsed = max(time.Since(measure), w.Duration) // include the drain
	}
	total := newHist()
	for _, h := range hists {
		total.Merge(h)
	}
	ms := func(q float64) float64 { return float64(total.ValueAtQuantile(q)) / 1000 }
	r := Result{
		Ops: done.Load(), Errors: failed.Load(), OpsPerSec: float64(done.Load()) / elapsed.Seconds(),
		P50: ms(50), P95: ms(95), P99: ms(99), P999: ms(99.9), Max: float64(total.Max()) / 1000,
	}
	if arrivals != nil {
		r.Unfinished = max(offered.Load()-r.Ops-r.Errors, 0)
	}
	return r, ctx.Err()
}
