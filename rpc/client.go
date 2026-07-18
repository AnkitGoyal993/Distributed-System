package rpc

import (
	"context"
	"time"

	kv "distributed-kv-store/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func Ping(address string) (*kv.PingResponse, error) {

	conn, err := grpc.NewClient(
		address,
		grpc.WithTransportCredentials(
			insecure.NewCredentials(),
		),
	)

	if err != nil {
		return nil, err
	}

	defer conn.Close()

	client := kv.NewKVStoreClient(conn)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		2*time.Second,
	)

	defer cancel()

	return client.Ping(
		ctx,
		&kv.PingRequest{},
	)
}

func RequestVote(
	address string,
	term int32,
	candidateID string,
) (*kv.RequestVoteResponse, error) {

	conn, err := grpc.NewClient(
		address,
		grpc.WithTransportCredentials(
			insecure.NewCredentials(),
		),
	)

	if err != nil {
		return nil, err
	}

	defer conn.Close()

	client := kv.NewKVStoreClient(conn)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		2*time.Second,
	)

	defer cancel()

	return client.RequestVote(
		ctx,
		&kv.RequestVoteRequest{
			Term:        term,
			CandidateId: candidateID,
		},
	)
}

func AppendEntries(
	address string,
	term int32,
	leaderID string,
	prevLogIndex int32,
	prevLogTerm int32,
	entries []*kv.LogEntry,
	leaderCommit int32,
) (*kv.AppendEntriesResponse, error) {

	conn, err := grpc.NewClient(
		address,
		grpc.WithTransportCredentials(
			insecure.NewCredentials(),
		),
	)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	client := kv.NewKVStoreClient(conn)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		2*time.Second,
	)
	defer cancel()

	return client.AppendEntries(
		ctx,
		&kv.AppendEntriesRequest{
			Term:         term,
			LeaderId:     leaderID,
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  prevLogTerm,
			Entries:      entries,
			LeaderCommit: leaderCommit,
		},
	)
}
