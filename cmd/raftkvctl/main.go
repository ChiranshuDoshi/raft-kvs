// Command raftkvctl is a command-line client.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"maps"
	"os"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/ChiranshuDoshi/raft-kvs/client"
	"github.com/ChiranshuDoshi/raft-kvs/proto/kvpb"
)

const usage = "usage: raftkvctl [-cluster ...] get K | put K V | append K V | cas K OLD NEW | del K | status"

func main() {
	cluster := flag.String("cluster", "1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003", "all members")
	timeout := flag.Duration("timeout", 5*time.Second, "give up after this long")
	flag.Parse()
	members, err := client.ParseCluster(*cluster)
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	args := flag.Args()
	if len(args) == 1 && args[0] == "status" {
		status(ctx, members)
		return
	}
	c, err := client.New(members)
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	want := map[string]int{"get": 2, "put": 3, "append": 3, "cas": 4, "del": 2}
	if len(args) == 0 || want[args[0]] != len(args) {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	switch args[0] {
	case "get":
		v, found, e := c.Get(ctx, args[1])
		if err = e; e == nil && found {
			fmt.Println(string(v))
		} else if e == nil {
			fmt.Fprintln(os.Stderr, "(not found)")
			os.Exit(1)
		}
	case "put":
		err = c.Put(ctx, args[1], []byte(args[2]))
	case "append":
		err = c.Append(ctx, args[1], []byte(args[2]))
	case "cas":
		ok, e := c.CompareAndSwap(ctx, args[1], []byte(args[2]), []byte(args[3]))
		if err = e; e == nil {
			fmt.Println(ok)
		}
	case "del":
		err = c.Delete(ctx, args[1])
	}
	if err != nil {
		log.Fatal(err)
	}
}

func status(ctx context.Context, members map[uint64]string) {
	for _, id := range slices.Sorted(maps.Keys(members)) {
		conn, err := grpc.NewClient(members[id], grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			log.Fatal(err)
		}
		rpc, cancel := context.WithTimeout(ctx, time.Second)
		s, err := kvpb.NewKVClient(conn).Status(rpc, &kvpb.StatusRequest{})
		cancel()
		conn.Close()
		if err != nil {
			fmt.Printf("%d  %s  unreachable\n", id, members[id])
			continue
		}
		fmt.Printf("%d  %s  %-13s term=%d commit=%d leader=%d\n", id, members[id], s.Role, s.Term, s.Commit, s.Leader)
	}
}
