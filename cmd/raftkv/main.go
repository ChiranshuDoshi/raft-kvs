// Command raftkv runs one server of a cluster.
package main

import (
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ChiranshuDoshi/raft-kvs/client"
	"github.com/ChiranshuDoshi/raft-kvs/server"
)

func main() {
	var cfg server.Config
	id := flag.Uint64("id", 0, "this server's id")
	cluster := flag.String("cluster", "1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003", "all members")
	flag.StringVar(&cfg.DataDir, "data", "", "data directory (default data/<id>)")
	flag.DurationVar(&cfg.ElectionTimeout, "election", 300*time.Millisecond, "election timeout")
	flag.Uint64Var(&cfg.SnapshotEntries, "snapshot-entries", 100_000, "compact the log this often")
	flag.BoolVar(&cfg.LeaseReads, "lease-reads", false, "serve gets under a leader lease (assumes bounded clock drift)")
	flag.Parse()

	members, err := client.ParseCluster(*cluster)
	if err != nil {
		log.Fatal(err)
	}
	addr, ok := members[*id]
	if !ok {
		log.Fatalf("-id %d is not in -cluster", *id)
	}
	cfg.ID, cfg.Cluster = *id, members
	if cfg.DataDir == "" {
		cfg.DataDir = "data/" + flag.Lookup("id").Value.String()
	}
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatal(err)
	}
	s, err := server.Start(cfg, lis)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("server %d listening on %s", *id, addr)
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	s.Stop()
}
