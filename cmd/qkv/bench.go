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

	"github.com/QuangNg14/quorum-kv/server"
)

func runBench(args []string) {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	nodes := fs.Int("nodes", 3, "cluster size")
	clients := fs.Int("clients", 64, "concurrent clients, each with one outstanding request")
	reads := fs.Int("reads", 0, "percentage of requests that are reads")
	duration := fs.Duration("duration", 10*time.Second, "measurement time")
	maxBatch := fs.Int("max-batch", 256, "server -max-batch; 1 means one fsync per request")
	urls := fs.String("urls", "", "load a running cluster at these comma-separated URLs instead of starting one; it overwrites the keys k0 to k999")
	fs.Parse(args)

	newClient := func(hc *http.Client) *server.Client { return server.NewClient(strings.Split(*urls, ","), hc) }
	target := *urls
	if *urls == "" {
		c, err := startCluster(*nodes, *maxBatch)
		if err != nil {
			log.Fatal(err)
		}
		defer c.close()
		if _, err := c.waitLeader(10 * time.Second); err != nil {
			c.close()
			log.Fatal(err)
		}
		newClient = c.client
		target = fmt.Sprintf("nodes=%d max-batch=%d", *nodes, *maxBatch)
	}
	hc := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: *clients}, Timeout: 2 * time.Second}

	load(newClient, hc, *clients, 0, time.Second) // warm up connections and the leader, and fill the keys
	start := time.Now()
	lat, errs := load(newClient, hc, *clients, *reads, *duration)
	elapsed := time.Since(start)
	slices.Sort(lat)
	fmt.Printf("%s clients=%d reads=%d%%: %d requests in %.1fs = %.0f/s, p50 %s, p99 %s, %d errors\n",
		target, *clients, *reads, len(lat), elapsed.Seconds(), float64(len(lat))/elapsed.Seconds(),
		ms(percentile(lat, 0.50)), ms(percentile(lat, 0.99)), errs)
}

// load runs clients that each issue requests for random keys back to back for
// d, and returns the latency of every one that succeeded. Writes put 100 bytes.
func load(newClient func(*http.Client) *server.Client, hc *http.Client, clients, reads int, d time.Duration) ([]time.Duration, int) {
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
			cl := newClient(hc)
			var mine []time.Duration
			failed := 0
			for time.Now().Before(end) {
				ctx, cancel := withTimeout(5 * time.Second)
				start := time.Now()
				key := fmt.Sprintf("k%d", rand.IntN(1000))
				var err error
				if rand.IntN(100) < reads {
					_, err = cl.Get(ctx, key)
				} else {
					err = cl.Put(ctx, key, value)
				}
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
