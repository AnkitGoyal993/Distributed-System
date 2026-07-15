package main

import (
	"log"
	"net"

	"distributed-kv-store/internal/storage"
	"distributed-kv-store/rpc"

	kv "distributed-kv-store/proto"

	"google.golang.org/grpc"
)

func main() {

	store := storage.NewStore()

	server := rpc.NewKVServer(store)

	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatal(err)
	}

	grpcServer := grpc.NewServer()

	kv.RegisterKVStoreServer(grpcServer, server)

	log.Println("gRPC Server running on :50051")

	if err := grpcServer.Serve(lis); err != nil {
		log.Fatal(err)
	}
}
