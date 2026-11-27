package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"slices"
	"sync"
	"time"
)

func runFaults(args []string) {
	fs := flag.NewFlagSet("faults", flag.ExitOnError)
	nodes := fs.Int("nodes", 5, "cluster size")
	clients := fs.Int("clients", 16, "concurrent writers")
	trials := fs.Int("trials", 20, "leader failover trials")
	fs.Parse(args)

	c, err := startCluster(*nodes, 256)
	if err != nil {
		log.Fatal(err)
	}
	defer c.close()
	if _, err := c.waitLeader(10 * time.Second); err != nil {
		log.Fatal(err)
	}
	hc := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: *clients}, Timeout: 500 * time.Millisecond}
	w := &writeLog{acked: map[string]string{}, unknown: map[string]string{}}

	minorityPartition(c, hc, *clients, w)
	noMajority(c, hc, *clients, w)
	verify(c, hc, w)
	failover(c, hc, *trials)
}

// writeLog records every write the fault scenarios issue. Each write goes
// to a fresh key, so a later read shows whether it took effect.
type writeLog struct {
	mu      sync.Mutex
	acked   map[string]string
	unknown map[string]string // the client got an error: the write may or may not have taken effect
	done    []time.Time       // completion time of each acknowledged write
}

// writeFor runs clients that write unique keys back to back for d, each
// write with a 2s deadline. It returns the number of acknowledged and
// failed writes.
func writeFor(c *cluster, hc *http.Client, clients int, d time.Duration, prefix string, w *writeLog) (int, int) {
	var wg sync.WaitGroup
	var acked, failed int
	end := time.Now().Add(d)
	for i := range clients {
		wg.Go(func() {
			cl := c.client(hc)
			for n := 0; time.Now().Before(end); n++ {
				key, value := fmt.Sprintf("%s-%d-%d", prefix, i, n), fmt.Sprint(n)
				ctx, cancel := withTimeout(2 * time.Second)
				err := cl.Put(ctx, key, value)
				cancel()
				w.mu.Lock()
				if err == nil {
					w.acked[key] = value
					w.done = append(w.done, time.Now())
					acked++
				} else {
					w.unknown[key] = value
					failed++
				}
				w.mu.Unlock()
			}
		})
	}
	wg.Wait()
	return acked, failed
}

// minorityPartition cuts the leader and as many followers as still leave a
// majority off from the other nodes while clients keep writing.
func minorityPartition(c *cluster, hc *http.Client, clients int, w *writeLog) {
	leader, err := c.waitLeader(10 * time.Second)
	if err != nil {
		log.Fatal(err)
	}
	minority := []int{leader}
	for len(minority) < (c.n-1)/2 {
		minority = append(minority, minority[len(minority)-1]%c.n+1)
	}
	var majority []int
	for _, id := range c.all() {
		if !slices.Contains(minority, id) {
			majority = append(majority, id)
		}
	}
	var cut, healed time.Time
	schedule := make(chan struct{})
	go func() {
		defer close(schedule)
		time.Sleep(3 * time.Second)
		cut = time.Now()
		c.partition(minority, majority)
		time.Sleep(6 * time.Second)
		healed = time.Now()
		c.partition(c.all())
	}()
	start := time.Now()
	acked, failed := writeFor(c, hc, clients, 12*time.Second, "minority", w)
	<-schedule

	var before, during, after int
	var gap time.Duration // longest time without an acknowledged write while partitioned
	var gapStart time.Time
	w.mu.Lock()
	done := slices.SortedFunc(slices.Values(w.done), time.Time.Compare)
	w.mu.Unlock()
	for i, t := range done {
		switch {
		case t.Before(start):
		case t.Before(cut):
			before++
		case t.Before(healed):
			during++
		default:
			after++
		}
		if i > 0 && t.After(cut) && done[i-1].Before(healed) && t.Sub(done[i-1]) > gap {
			gap, gapStart = t.Sub(done[i-1]), done[i-1]
		}
	}
	fmt.Printf("minority partition: nodes %v (leader %d) cut off from %v for %.1fs\n",
		minority, leader, majority, healed.Sub(cut).Seconds())
	fmt.Printf("  writes acknowledged: %.0f/s before, %.0f/s during, %.0f/s after; %d acknowledged, %d failed\n",
		float64(before)/cut.Sub(start).Seconds(), float64(during)/healed.Sub(cut).Seconds(),
		float64(after)/time.Since(healed).Seconds(), acked, failed)
	fmt.Printf("  longest pause in acknowledged writes: %s, starting %s after the cut\n", ms(gap), ms(gapStart.Sub(cut)))
}

// noMajority splits the cluster so that no group holds a majority, then
// keeps writing. No write may be acknowledged.
func noMajority(c *cluster, hc *http.Client, clients int, w *writeLog) {
	if _, err := c.waitLeader(10 * time.Second); err != nil {
		log.Fatal(err)
	}
	groups := [][]int{}
	for id := 1; id <= c.n; id++ {
		groups = append(groups, []int{id})
	}
	if c.n > 3 {
		groups = append([][]int{{1, 2}}, groups[2:]...)
	}
	c.partition(groups...)
	acked, failed := writeFor(c, hc, clients, 5*time.Second, "nomajority", w)
	c.partition(c.all())
	fmt.Printf("no majority: groups %v for 5s\n  %d writes acknowledged, %d rejected or timed out\n", groups, acked, failed)
}

// verify reads back every write after the network heals: each acknowledged
// write must be present; writes that failed may or may not be.
func verify(c *cluster, hc *http.Client, w *writeLog) {
	if _, err := c.waitLeader(10 * time.Second); err != nil {
		log.Fatal(err)
	}
	cl := c.client(hc)
	read := func(key string) string {
		ctx, cancel := withTimeout(10 * time.Second)
		defer cancel()
		v, err := cl.Get(ctx, key)
		if err != nil {
			log.Fatalf("read %s: %v", key, err)
		}
		return v
	}
	lost := 0
	for k, v := range w.acked {
		if read(k) != v {
			lost++
		}
	}
	applied := 0
	for k, v := range w.unknown {
		if read(k) == v {
			applied++
		}
	}
	fmt.Printf("after healing: %d of %d acknowledged writes missing; %d of %d failed writes had taken effect\n",
		lost, len(w.acked), applied, len(w.unknown))
}

// failover kills the leader process and measures how long until a write
// succeeds again, then restarts the killed node.
func failover(c *cluster, hc *http.Client, trials int) {
	var times []time.Duration
	for i := range trials {
		leader, err := c.waitLeader(10 * time.Second)
		if err != nil {
			log.Fatal(err)
		}
		time.Sleep(500 * time.Millisecond)
		cl := c.client(hc)
		start := time.Now()
		c.kill(leader)
		ctx, cancel := withTimeout(10 * time.Second)
		err = cl.Put(ctx, "failover", fmt.Sprint(i))
		cancel()
		if err != nil {
			log.Fatalf("trial %d: no write succeeded within 10s of killing leader %d", i, leader)
		}
		times = append(times, time.Since(start))
		if err := c.start(leader); err != nil {
			log.Fatal(err)
		}
		time.Sleep(time.Second)
	}
	slices.Sort(times)
	fmt.Printf("leader failover over %d kills: time from kill to next acknowledged write p50 %s, p95 %s, max %s\n",
		trials, ms(percentile(times, 0.50)), ms(percentile(times, 0.95)), ms(times[len(times)-1]))
}
