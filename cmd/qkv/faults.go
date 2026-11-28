package main

import (
	"errors"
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
	err = faults(c, *clients, *trials)
	c.close()
	if err != nil {
		log.Fatal(err)
	}
}

// faults runs every scenario and returns an error if a scenario could not
// run, a write was acknowledged without a majority, or an acknowledged write
// was lost.
func faults(c *cluster, clients, trials int) error {
	if _, err := c.waitLeader(10 * time.Second); err != nil {
		return err
	}
	hc := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: clients}, Timeout: 500 * time.Millisecond}
	w := &writeLog{acked: map[string]string{}, unknown: map[string]string{}}
	if err := minorityPartition(c, hc, clients, w); err != nil {
		return err
	}
	if err := noMajority(c, hc, clients, w); err != nil {
		return err
	}
	if err := verify(c, hc, w); err != nil {
		return err
	}
	return failover(c, hc, trials)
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
func minorityPartition(c *cluster, hc *http.Client, clients int, w *writeLog) error {
	leader, err := c.waitLeader(10 * time.Second)
	if err != nil {
		return err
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
	var partitionErr error
	schedule := make(chan struct{})
	go func() {
		defer close(schedule)
		time.Sleep(3 * time.Second)
		cut = time.Now()
		err := c.partition(minority, majority)
		time.Sleep(6 * time.Second)
		healed = time.Now()
		partitionErr = errors.Join(err, c.partition(c.all()))
	}()
	start := time.Now()
	acked, failed := writeFor(c, hc, clients, 12*time.Second, "minority", w)
	<-schedule
	if partitionErr != nil {
		return partitionErr
	}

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
	return nil
}

// noMajority splits the cluster so that no group holds a majority, then
// keeps writing. No write may be acknowledged.
func noMajority(c *cluster, hc *http.Client, clients int, w *writeLog) error {
	if _, err := c.waitLeader(10 * time.Second); err != nil {
		return err
	}
	groups := [][]int{}
	for id := 1; id <= c.n; id++ {
		groups = append(groups, []int{id})
	}
	if c.n > 3 {
		groups = append([][]int{{1, 2}}, groups[2:]...)
	}
	if err := c.partition(groups...); err != nil {
		return err
	}
	acked, failed := writeFor(c, hc, clients, 5*time.Second, "nomajority", w)
	if err := c.partition(c.all()); err != nil {
		return err
	}
	fmt.Printf("no majority: groups %v for 5s\n  %d writes acknowledged, %d rejected or timed out\n", groups, acked, failed)
	if acked > 0 {
		return fmt.Errorf("%d writes were acknowledged while no group held a majority", acked)
	}
	return nil
}

// verify reads back every write after the network heals: each acknowledged
// write must be present; writes that failed may or may not be.
func verify(c *cluster, hc *http.Client, w *writeLog) error {
	if _, err := c.waitLeader(10 * time.Second); err != nil {
		return err
	}
	cl := c.client(hc)
	read := func(key string) (string, error) {
		ctx, cancel := withTimeout(10 * time.Second)
		defer cancel()
		v, err := cl.Get(ctx, key)
		if err != nil {
			return "", fmt.Errorf("read %s: %w", key, err)
		}
		return v, nil
	}
	lost := 0
	for k, v := range w.acked {
		got, err := read(k)
		if err != nil {
			return err
		}
		if got != v {
			lost++
		}
	}
	applied := 0
	for k, v := range w.unknown {
		got, err := read(k)
		if err != nil {
			return err
		}
		if got == v {
			applied++
		}
	}
	fmt.Printf("after healing: %d of %d acknowledged writes missing; %d of %d failed writes had taken effect\n",
		lost, len(w.acked), applied, len(w.unknown))
	if lost > 0 {
		return fmt.Errorf("%d acknowledged writes were lost", lost)
	}
	return nil
}

// failover kills the leader process and measures how long until a write
// succeeds again, then restarts the killed node.
func failover(c *cluster, hc *http.Client, trials int) error {
	var times []time.Duration
	for i := range trials {
		leader, err := c.waitLeader(10 * time.Second)
		if err != nil {
			return err
		}
		time.Sleep(500 * time.Millisecond)
		cl := c.client(hc)
		start := time.Now()
		c.kill(leader)
		ctx, cancel := withTimeout(10 * time.Second)
		err = cl.Put(ctx, "failover", fmt.Sprint(i))
		cancel()
		if err != nil {
			return fmt.Errorf("trial %d: no write succeeded within 10s of killing leader %d", i, leader)
		}
		times = append(times, time.Since(start))
		if err := c.start(leader); err != nil {
			return err
		}
		time.Sleep(time.Second)
	}
	slices.Sort(times)
	fmt.Printf("leader failover over %d process kills: time from kill to next acknowledged write p50 %s, p95 %s, max %s\n",
		trials, ms(percentile(times, 0.50)), ms(percentile(times, 0.95)), ms(times[len(times)-1]))
	return nil
}
