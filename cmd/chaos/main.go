// Command chaos runs many seeded fault-injection simulations in parallel and
// checks each history for linearizability.
package main

import (
	"flag"
	"fmt"
	"os"
	"runtime"
	"sync"
	"time"

	"github.com/ChiranshuDoshi/raft-kvs/linearize"
	"github.com/ChiranshuDoshi/raft-kvs/sim"
)

func main() {
	runs := flag.Int("runs", 10_000, "number of seeds")
	first := flag.Int64("seed", 0, "first seed")
	workers := flag.Int("workers", runtime.NumCPU(), "parallel runs")
	reads := flag.String("reads", "mixed", "mixed, log, or lease")
	lease := flag.Int64("lease", 0, "override the lease in virtual ms (election timeout is 100)")
	drift := flag.Float64("drift", 0, "override the maximum clock drift (default 0.09)")
	flag.Parse()
	mode, ok := map[string]sim.ReadMode{"mixed": sim.ReadsBySeed, "log": sim.LogReads, "lease": sim.LeaseReads}[*reads]
	if !ok {
		fmt.Fprintln(os.Stderr, "bad -reads")
		os.Exit(2)
	}

	seeds := make(chan int64)
	reports := make(chan sim.Report)
	var wg sync.WaitGroup
	for range *workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for s := range seeds {
				r := sim.Run(sim.Options{Seed: s, Reads: mode, Lease: *lease, MaxDrift: *drift})
				r.History = nil
				reports <- r
			}
		}()
	}
	go func() {
		for i := range *runs {
			seeds <- *first + int64(i)
		}
		close(seeds)
		wg.Wait()
		close(reports)
	}()

	start := time.Now()
	var total sim.Stats
	failed, unknown, done := 0, 0, 0
	for r := range reports {
		done++
		if r.Err != nil {
			failed++
			fmt.Printf("FAIL seed %d: %v\n", r.Seed, r.Err)
		}
		if r.Verdict == linearize.Unknown {
			unknown++
		}
		s := r.Stats
		total.Ops += s.Ops
		total.Pending += s.Pending
		total.Elections += s.Elections
		total.Crashes += s.Crashes
		total.Partitions += s.Partitions
		total.Pauses += s.Pauses
		total.Snapshots += s.Snapshots
		total.Dropped += s.Dropped
		total.LeaseReads += s.LeaseReads
		if done%1000 == 0 {
			fmt.Printf("%d/%d runs, %d failed\n", done, *runs, failed)
		}
	}
	fmt.Printf("\nruns %d  failed %d  undecided %d  in %s\n", done, failed, unknown, time.Since(start).Round(time.Second))
	fmt.Printf("ops %d  unanswered %d  elections %d\n", total.Ops, total.Pending, total.Elections)
	fmt.Printf("lease reads %d\n", total.LeaseReads)
	fmt.Printf("crashes %d  partitions %d  pauses %d  snapshots %d  dropped messages %d\n",
		total.Crashes, total.Partitions, total.Pauses, total.Snapshots, total.Dropped)
	if failed > 0 || unknown > 0 {
		os.Exit(1)
	}
}
