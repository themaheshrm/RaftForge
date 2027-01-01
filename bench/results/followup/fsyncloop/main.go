//go:build ignore

// fsyncloop appends 4 KB and fsyncs in a loop, without raftkv, and records the
// latency of every write+fsync. One writer, growing file, no preallocation.
//
//	go run main.go -file <path on the disk under test> -out <directory> [-for 5m]
//
// It keeps the samples in memory until the end, so that saving them does not
// add disk traffic, and removes the test file afterwards.
package main

import (
	"bufio"
	"compress/gzip"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

type op struct {
	start time.Time
	d     time.Duration
}

// disk is the flush counters of the device holding the test file.
type disk struct {
	t                time.Time
	flushes, flushMS int
}

func diskStats(dev uint64) (d disk) {
	d.t = time.Now()
	b, err := os.ReadFile("/proc/diskstats")
	if err != nil {
		log.Fatal(err)
	}
	major, minor := (dev>>8)&0xfff, dev&0xff|(dev>>12)&0xfff00
	for _, line := range strings.Split(string(b), "\n") {
		f := strings.Fields(line)
		if len(f) > 19 && f[0] == strconv.FormatUint(major, 10) && f[1] == strconv.FormatUint(minor, 10) {
			d.flushes, _ = strconv.Atoi(f[18])
			d.flushMS, _ = strconv.Atoi(f[19])
		}
	}
	return d
}

func main() {
	file := flag.String("file", "", "test file; must not exist")
	out := flag.String("out", "", "directory for the results")
	length := flag.Duration("for", 5*time.Minute, "how long to run")
	flag.Parse()

	f, err := os.OpenFile(*file, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = os.Remove(*file) }()
	var st syscall.Stat_t
	if err := syscall.Stat(*file, &st); err != nil {
		log.Fatal(err)
	}

	buf := make([]byte, 4096)
	for i := range buf {
		buf[i] = 'x'
	}
	ops := make([]op, 0, 1<<20)
	disks := []disk{diskStats(st.Dev)}
	start := time.Now()
	for time.Since(start) < *length {
		t := time.Now()
		if _, err := f.Write(buf); err != nil {
			log.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			log.Fatal(err)
		}
		ops = append(ops, op{t, time.Since(t)})
		if time.Since(disks[len(disks)-1].t) >= time.Second {
			disks = append(disks, diskStats(st.Dev))
		}
	}
	if err := f.Close(); err != nil {
		log.Fatal(err)
	}

	save(filepath.Join(*out, "ops.csv.gz"), "start_unix_us,latency_us", len(ops), func(i int) string {
		return fmt.Sprintf("%d,%d", ops[i].start.UnixMicro(), ops[i].d.Microseconds())
	})
	save(filepath.Join(*out, "disk.csv.gz"), "unix_ms,flushes,flush_ms", len(disks), func(i int) string {
		return fmt.Sprintf("%d,%d,%d", disks[i].t.UnixMilli(), disks[i].flushes, disks[i].flushMS)
	})
	report(ops)
}

func save(path, header string, n int, row func(int) string) {
	f, err := os.Create(path)
	if err != nil {
		log.Fatal(err)
	}
	z := gzip.NewWriter(f)
	w := bufio.NewWriter(z)
	fmt.Fprintln(w, header)
	for i := range n {
		fmt.Fprintln(w, row(i))
	}
	for _, err := range []error{w.Flush(), z.Close(), f.Close()} {
		if err != nil {
			log.Fatal(err)
		}
	}
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

const stamp = "15:04:05.000"

func report(ops []op) {
	sorted := make([]time.Duration, len(ops))
	for i, o := range ops {
		sorted[i] = o.d
	}
	slices.Sort(sorted)
	q := func(p float64) time.Duration { return sorted[int(p*float64(len(sorted)-1))] }
	median := q(0.5)
	fmt.Printf("ops=%d p50=%.3f p99=%.3f p99.9=%.3f max=%.3f ms\n",
		len(ops), ms(median), ms(q(0.99)), ms(q(0.999)), ms(sorted[len(sorted)-1]))

	fmt.Println("single operations over 1 s (start, UTC):")
	found := 0
	for _, o := range ops {
		if o.d > time.Second {
			fmt.Printf("  %s %.0f ms\n", o.start.UTC().Format(stamp), ms(o.d))
			found++
		}
	}
	fmt.Println("  count:", found)

	// A raftkv pause is seconds of slow fsyncs rather than one very slow one:
	// report runs of 2+ seconds whose mean latency is 10x the median or more.
	first := ops[0].start
	n := int(ops[len(ops)-1].start.Sub(first)/time.Second) + 1
	sum := make([]time.Duration, n)
	count := make([]int, n)
	for _, o := range ops {
		i := int(o.start.Sub(first) / time.Second)
		sum[i] += o.d
		count[i]++
	}
	slow := func(i int) bool { return count[i] == 0 || sum[i]/time.Duration(count[i]) >= 10*median }
	fmt.Println("slow episodes (2+ s with mean latency >= 10x median):")
	episodes := 0
	for i := 0; i < n; {
		if !slow(i) {
			i++
			continue
		}
		j, total, done := i, time.Duration(0), 0
		for ; j < n && slow(j); j++ {
			total += sum[j]
			done += count[j]
		}
		if j-i >= 2 {
			mean := 0.0
			if done > 0 {
				mean = ms(total / time.Duration(done))
			}
			fmt.Printf("  %s for %d s, %d ops, mean %.1f ms\n",
				first.Add(time.Duration(i)*time.Second).UTC().Format(stamp), j-i, done, mean)
			episodes++
		}
		i = j
	}
	fmt.Println("  count:", episodes)
}
