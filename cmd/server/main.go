package main

/*

package main

import "distributed-kv-store/internal/app"

func main() {
    app.Run()
}

*/

import (
	"flag"
	"fmt"
	"log"
	"net"

	"distributed-kv-store/internal/cluster"
	"distributed-kv-store/internal/config"

	// "distributed-kv-store/internal/raft"
	"distributed-kv-store/internal/storage"
	kv "distributed-kv-store/proto"
	"distributed-kv-store/rpc"

	"google.golang.org/grpc"
)

func main() {
	configPath := flag.String(
		"config",
		"configs/node1.json",
		"Path to node configuration file",
	)

	flag.Parse()

	cfg, err := config.Load(*configPath)
	if err != nil {
		log.Fatal(err)
	}

	store := storage.NewStore()
	defer store.Close()

	clusterManager := cluster.NewManager(
		cfg.ID,
		cfg.Peers,
	)

	kvServer := rpc.NewKVServer(
		store,
		cfg.ID,
		clusterManager.State,
		clusterManager,
	)
	// if cfg.ID == "node1" {
	// 	clusterManager.State.SetRole(raft.Leader)
	// }
	address := fmt.Sprintf("%s:%d", cfg.Host, cfg.Port)

	lis, err := net.Listen("tcp", address)
	if err != nil {
		log.Fatal(err)
	}

	grpcServer := grpc.NewServer()

	kv.RegisterKVStoreServer(grpcServer, kvServer)

	log.Printf("Node %s listening on %s\n", cfg.ID, address)

	go clusterManager.StartHeartbeat()
	go clusterManager.RunElectionLoop()
	log.Printf("Role : %s\n", clusterManager.State.GetRole())

	if err := grpcServer.Serve(lis); err != nil {
		log.Fatal(err)
	}
}
