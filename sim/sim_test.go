package sim

import (
	"fmt"
	"testing"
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
