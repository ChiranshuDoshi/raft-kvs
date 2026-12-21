// Command bench measures read throughput of a three-node cluster on loopback,
// with reads served through the log and under a leader lease. Every node is a
// real server with its own gRPC port and fsynced data directory, all inside
// this process.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ChiranshuDoshi/raft-kvs/client"
	"github.com/ChiranshuDoshi/raft-kvs/server"
)

type result struct {
	throughput float64
	p50, p99   time.Duration
}

var (
	duration  = flag.Duration("duration", 5*time.Second, "measured time per trial")
	trials    = flag.Int("trials", 3, "trials per cell; the median is reported")
	keys      = flag.Int("keys", 1000, "number of keys")
	valueSize = flag.Int("value", 128, "value size in bytes")
	noSync    = flag.Bool("nosync", false, "skip fsync, to separate protocol cost from disk cost")
)

func main() {
	clients := flag.String("clients", "1,16,64,256", "client counts to try")
	flag.Parse()

	fmt.Printf("%-8s %14s %10s %10s %14s %10s %10s %8s\n",
		"clients", "log reads/s", "p50", "p99", "lease reads/s", "p50", "p99", "speedup")
	for _, field := range strings.Split(*clients, ",") {
		n, err := strconv.Atoi(field)
		if err != nil || n < 1 {
			log.Fatalf("bad client count %q", field)
		}
		a, b := median(false, n), median(true, n)
		fmt.Printf("%-8d %14.0f %10s %10s %14.0f %10s %10s %7.1fx\n", n,
			a.throughput, a.p50, a.p99, b.throughput, b.p50, b.p99, b.throughput/a.throughput)
	}
}

func median(lease bool, clients int) result {
	rs := make([]result, *trials)
	for i := range rs {
		rs[i] = trial(lease, clients)
	}
	slices.SortFunc(rs, func(a, b result) int { return int(a.throughput - b.throughput) })
	return rs[len(rs)/2]
}

// trial starts a fresh cluster, loads it, and reads as fast as the clients can.
func trial(lease bool, clients int) result {
	root, err := os.MkdirTemp("", "raftkv-bench")
	check(err)
	defer os.RemoveAll(root)

	addrs := map[uint64]string{}
	listeners := map[uint64]net.Listener{}
	for id := uint64(1); id <= 3; id++ {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		check(err)
		listeners[id], addrs[id] = lis, lis.Addr().String()
	}
	for id, lis := range listeners {
		s, err := server.Start(server.Config{ID: id, Cluster: addrs, LeaseReads: lease, NoSync: *noSync,
			DataDir: fmt.Sprintf("%s/%d", root, id)}, lis)
		check(err)
		defer s.Stop()
	}

	ctx, cancel := context.WithTimeout(context.Background(), *duration+time.Minute)
	defer cancel()
	clerks := make([]*client.Clerk, clients)
	for i := range clerks {
		clerks[i], err = client.New(addrs)
		check(err)
		defer clerks[i].Close()
	}
	value := make([]byte, *valueSize)
	for i := range *keys {
		check(clerks[0].Put(ctx, strconv.Itoa(i), value))
	}
	for _, c := range clerks { // connect and find the leader before timing
		_, _, err := c.Get(ctx, "0")
		check(err)
	}

	var wg sync.WaitGroup
	latencies := make([][]time.Duration, clients)
	start := time.Now()
	for i, c := range clerks {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Since(start) < *duration {
				began := time.Now()
				v, _, err := c.Get(ctx, strconv.Itoa(rand.IntN(*keys)))
				check(err)
				if len(v) != *valueSize {
					log.Fatalf("read %d bytes", len(v))
				}
				latencies[i] = append(latencies[i], time.Since(began))
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)

	all := slices.Concat(latencies...)
	slices.Sort(all)
	return result{
		throughput: float64(len(all)) / elapsed.Seconds(),
		p50:        all[len(all)/2].Round(time.Microsecond),
		p99:        all[len(all)*99/100].Round(time.Microsecond),
	}
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
