package sim

import (
	"fmt"
	"testing"

	"github.com/ChiranshuDoshi/raft-kvs/linearize"
)

func TestRandomizedRuns(t *testing.T) {
	runs := 200
	if testing.Short() {
		runs = 20
	}
	for seed := 0; seed < runs; seed++ {
		if r := Run(Options{Seed: int64(seed)}); r.Err != nil {
			t.Fatalf("seed %d: %v", seed, r.Err)
		}
	}
}

func TestRunsAreReproducible(t *testing.T) {
	a, b := Run(Options{Seed: 42}), Run(Options{Seed: 42})
	if a.Stats != b.Stats || fmt.Sprint(a.History) != fmt.Sprint(b.History) {
		t.Fatalf("same seed, different runs: %+v vs %+v", a.Stats, b.Stats)
	}
}

// The checks are only worth something if they fail on a broken system. A lease
// that outlives the election timeout lets a deposed leader serve stale reads.
func TestCheckerCatchesUnsafeLease(t *testing.T) {
	for seed := 0; seed < 500; seed++ {
		r := Run(Options{Seed: int64(seed), Reads: LeaseReads, Lease: 5 * electionTimeout})
		if r.Verdict == linearize.Illegal {
			t.Logf("caught at seed %d: %v", seed, r.Err)
			return
		}
	}
	t.Fatal("no stale read detected in 500 runs with an unsafe lease")
}
