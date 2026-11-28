package main

import (
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"
)

func runBench(args []string) {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	nodes := fs.Int("nodes", 3, "cluster size")
	clients := fs.Int("clients", 64, "concurrent clients, each with one outstanding write")
	duration := fs.Duration("duration", 10*time.Second, "measurement time")
	maxBatch := fs.Int("max-batch", 256, "server -max-batch; 1 means one fsync per request")
	fs.Parse(args)

	c, err := startCluster(*nodes, *maxBatch)
	if err != nil {
		log.Fatal(err)
	}
	defer c.close()
	if _, err := c.waitLeader(10 * time.Second); err != nil {
		c.close()
		log.Fatal(err)
	}
	hc := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: *clients}, Timeout: 2 * time.Second}

	writeLoad(c, hc, *clients, time.Second) // warm up connections and the leader
	start := time.Now()
	lat, errs := writeLoad(c, hc, *clients, *duration)
	elapsed := time.Since(start)
	slices.Sort(lat)
	fmt.Printf("nodes=%d max-batch=%d clients=%d: %d writes in %.1fs = %.0f writes/s, p50 %s, p99 %s, %d errors\n",
		*nodes, *maxBatch, *clients, len(lat), elapsed.Seconds(), float64(len(lat))/elapsed.Seconds(),
		ms(percentile(lat, 0.50)), ms(percentile(lat, 0.99)), errs)
}

// writeLoad runs clients that each issue 100-byte puts to random keys back
// to back for d, and returns the latency of every successful put.
func writeLoad(c *cluster, hc *http.Client, clients int, d time.Duration) ([]time.Duration, int) {
	var (
		mu   sync.Mutex
		lat  []time.Duration
		errs int
		wg   sync.WaitGroup
	)
	value := strings.Repeat("x", 100)
	end := time.Now().Add(d)
	for range clients {
		wg.Go(func() {
			cl := c.client(hc)
			var mine []time.Duration
			failed := 0
			for time.Now().Before(end) {
				ctx, cancel := withTimeout(5 * time.Second)
				start := time.Now()
				err := cl.Put(ctx, fmt.Sprintf("k%d", rand.IntN(1000)), value)
				cancel()
				if err != nil {
					failed++
					continue
				}
				mine = append(mine, time.Since(start))
			}
			mu.Lock()
			lat = append(lat, mine...)
			errs += failed
			mu.Unlock()
		})
	}
	wg.Wait()
	return lat, errs
}

// percentile returns the q-quantile of sorted durations.
func percentile(sorted []time.Duration, q float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	return sorted[int(q*float64(len(sorted)-1))]
}

func ms(d time.Duration) string {
	return fmt.Sprintf("%.1fms", float64(d.Microseconds())/1000)
}
