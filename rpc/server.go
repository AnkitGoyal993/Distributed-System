package rpc

import (
	"context"
	"log"

	kv "distributed-kv-store/proto"

	"distributed-kv-store/internal/raft"
	"distributed-kv-store/internal/storage"
)

type KVServer struct {
	kv.UnimplementedKVStoreServer

	store  *storage.Store
	nodeID string

	state *raft.State
}

func NewKVServer(
	store *storage.Store,
	nodeID string,
	state *raft.State,
) *KVServer {

	return &KVServer{
		store:  store,
		nodeID: nodeID,
		state:  state,
	}
}

// PUT
func (s *KVServer) Put(ctx context.Context, req *kv.PutRequest) (*kv.PutResponse, error) {

	s.store.Put(req.Key, req.Value)

	return &kv.PutResponse{
		Success: true,
	}, nil
}

// GET
func (s *KVServer) Get(ctx context.Context, req *kv.GetRequest) (*kv.GetResponse, error) {

	value, found := s.store.Get(req.Key)

	return &kv.GetResponse{
		Found: found,
		Value: value,
	}, nil
}

// DELETE
func (s *KVServer) Delete(ctx context.Context, req *kv.DeleteRequest) (*kv.DeleteResponse, error) {

	s.store.Delete(req.Key)

	return &kv.DeleteResponse{
		Success: true,
	}, nil
}

// PING

func (s *KVServer) Ping(
	ctx context.Context,
	req *kv.PingRequest,
) (*kv.PingResponse, error) {

	return &kv.PingResponse{
		NodeId:  s.nodeID,
		Message: "PONG",
	}, nil
}

func (s *KVServer) RequestVote(
	ctx context.Context,
	req *kv.RequestVoteRequest,
) (*kv.RequestVoteResponse, error) {

	currentTerm := s.state.GetCurrentTerm()

	if int(req.Term) < currentTerm {
		return &kv.RequestVoteResponse{
			Term:        int32(currentTerm),
			VoteGranted: false,
		}, nil
	}

	if s.state.GetVotedFor() != "" &&
		s.state.GetVotedFor() != req.CandidateId {

		return &kv.RequestVoteResponse{
			Term:        int32(currentTerm),
			VoteGranted: false,
		}, nil
	}

	s.state.SetCurrentTerm(int(req.Term))
	s.state.VoteFor(req.CandidateId)
	s.state.ResetHeartbeat()

	log.Printf(
		"Voted for %s in term %d",
		req.CandidateId,
		req.Term,
	)

	return &kv.RequestVoteResponse{
		Term:        req.Term,
		VoteGranted: true,
	}, nil
}

func (s *KVServer) AppendEntries(
	ctx context.Context,
	req *kv.AppendEntriesRequest,
) (*kv.AppendEntriesResponse, error) {

	if int(req.Term) >= s.state.GetCurrentTerm() {

		s.state.SetCurrentTerm(int(req.Term))
		s.state.SetRole(raft.Follower)
		s.state.ResetHeartbeat()
	}

	return &kv.AppendEntriesResponse{
		Term:    int32(s.state.GetCurrentTerm()),
		Success: true,
	}, nil
}
