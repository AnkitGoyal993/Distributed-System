package rpc

import (
	"context"
	"log"

	kv "distributed-kv-store/proto"

	"distributed-kv-store/internal/raft"
	"distributed-kv-store/internal/storage"
)

type Replicator interface {
	ReplicateEntry(entry raft.LogEntry) bool
}

type KVServer struct {
	kv.UnimplementedKVStoreServer

	store  *storage.Store
	nodeID string

	state      *raft.State
	replicator Replicator
}

func NewKVServer(
	store *storage.Store,
	nodeID string,
	state *raft.State,
	replicator Replicator,
) *KVServer {

	return &KVServer{
		store:      store,
		nodeID:     nodeID,
		state:      state,
		replicator: replicator,
	}
}

// PUT
func (s *KVServer) Put(ctx context.Context, req *kv.PutRequest) (*kv.PutResponse, error) {

	// Only leader accepts writes
	if !s.state.IsLeader() {
		return &kv.PutResponse{
			Success:  false,
			Message:  "Not Leader",
			LeaderId: s.state.GetLeader(),
		}, nil
	}

	entry := raft.LogEntry{
		Term:    s.state.GetCurrentTerm(),
		Command: raft.PutCommand,
		Key:     req.Key,
		Value:   req.Value,
	}

	// Append to leader log
	s.state.AppendLog(entry)

	// Replicate to followers
	ok := s.replicator.ReplicateEntry(entry)

	if !ok {
		return &kv.PutResponse{
			Success: false,
		}, nil
	}

	// Majority achieved
	index := len(s.state.GetLog()) - 1
	s.state.SetCommitIndex(index)

	// Apply to leader's state machine
	s.store.Put(req.Key, req.Value)

	return &kv.PutResponse{
		Success: true,
	}, nil
}

// GET
func (s *KVServer) Get(ctx context.Context, req *kv.GetRequest) (*kv.GetResponse, error) {

	if !s.state.IsLeader() {
		return &kv.GetResponse{
			Found:    false,
			LeaderId: s.state.GetLeader(),
		}, nil
	}

	value, found := s.store.Get(req.Key)

	return &kv.GetResponse{
		Found: found,
		Value: value,
	}, nil
}

// DELETE
func (s *KVServer) Delete(ctx context.Context, req *kv.DeleteRequest) (*kv.DeleteResponse, error) {

	if !s.state.IsLeader() {
		return &kv.DeleteResponse{
			Success:  false,
			LeaderId: s.state.GetLeader(),
		}, nil
	}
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

	log.Printf(
		"[%s] Vote request from %s term=%d currentTerm=%d votedFor=%s",
		s.nodeID,
		req.CandidateId,
		req.Term,
		s.state.GetCurrentTerm(),
		s.state.GetVotedFor(),
	)
	currentTerm := s.state.GetCurrentTerm()

	if int(req.Term) < currentTerm {
		return &kv.RequestVoteResponse{
			Term:        int32(currentTerm),
			VoteGranted: false,
		}, nil
	}

	// Update term FIRST
	if int(req.Term) > currentTerm {
		s.state.SetCurrentTerm(int(req.Term))
		currentTerm = s.state.GetCurrentTerm()
	}

	// NOW check votedFor
	if s.state.GetVotedFor() != "" &&
		s.state.GetVotedFor() != req.CandidateId {

		return &kv.RequestVoteResponse{
			Term:        int32(currentTerm),
			VoteGranted: false,
		}, nil
	}

	s.state.VoteFor(req.CandidateId)
	s.state.ResetHeartbeat()

	return &kv.RequestVoteResponse{
		Term:        int32(currentTerm),
		VoteGranted: true,
	}, nil
}

func (s *KVServer) AppendEntries(
	ctx context.Context,
	req *kv.AppendEntriesRequest,
) (*kv.AppendEntriesResponse, error) {

	currentTerm := s.state.GetCurrentTerm()

	// Reject stale leader
	if int(req.Term) < currentTerm {
		return &kv.AppendEntriesResponse{
			Term:    int32(currentTerm),
			Success: false,
		}, nil
	}

	// Step down only if the sender has a newer term
	if int(req.Term) > currentTerm {
		s.state.SetCurrentTerm(int(req.Term))
		s.state.SetRole(raft.Follower)
	}

	// Valid heartbeat from current/new leader
	s.state.ResetHeartbeat()
	logs := s.state.GetLog()

	// Verify that the previous log entry matches.
	if req.PrevLogIndex >= 0 {

		if int(req.PrevLogIndex) >= len(logs) {
			return &kv.AppendEntriesResponse{
				Term:    int32(s.state.GetCurrentTerm()),
				Success: false,
			}, nil
		}

		if logs[req.PrevLogIndex].Term != int(req.PrevLogTerm) {
			return &kv.AppendEntriesResponse{
				Term:    int32(s.state.GetCurrentTerm()),
				Success: false,
			}, nil
		}
	}

	if len(req.Entries) > 0 {

		newEntries := make([]raft.LogEntry, 0, len(req.Entries))

		for _, entry := range req.Entries {

			var cmd raft.CommandType
			if entry.Command == "DELETE" {
				cmd = raft.DeleteCommand
			} else {
				cmd = raft.PutCommand
			}

			newEntries = append(newEntries, raft.LogEntry{
				Term:    int(entry.Term),
				Command: cmd,
				Key:     entry.Key,
				Value:   entry.Value,
			})
		}

		s.state.ReplaceLogFrom(
			int(req.PrevLogIndex)+1,
			newEntries,
		)

		// Temporary: apply immediately (we'll replace this with commitIndex later)
		for _, entry := range newEntries {

			switch entry.Command {

			case raft.PutCommand:
				s.store.Put(entry.Key, entry.Value)

			case raft.DeleteCommand:
				s.store.Delete(entry.Key)
			}
		}
	}

	log.Printf(
		"[%s] Received %d log entries from %s",
		s.nodeID,
		len(req.Entries),
		req.LeaderId,
	)
	s.state.SetLeader(req.LeaderId)
	return &kv.AppendEntriesResponse{
		Term:    int32(s.state.GetCurrentTerm()),
		Success: true,
	}, nil
}
