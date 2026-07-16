package raft

import (
	"sync"
	"time"
)

type State struct {
	mu sync.RWMutex

	Role          Role
	CurrentTerm   int
	VotedFor      string
	LastHeartbeat time.Time
}

func (s *State) ElectionTimedOut(timeout time.Duration) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.Role == Leader {
		return false
	}

	return time.Since(s.LastHeartbeat) >= timeout
}

func NewState() *State {
	return &State{
		Role:          Follower,
		LastHeartbeat: time.Now(),
	}
}

func (s *State) SetRole(role Role) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.Role = role
}

func (s *State) GetRole() Role {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.Role
}

func (s *State) IsLeader() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.Role == Leader
}

func (s *State) GetCurrentTerm() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.CurrentTerm
}

func (s *State) SetCurrentTerm(term int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.CurrentTerm = term
}

func (s *State) GetVotedFor() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.VotedFor
}

func (s *State) VoteFor(candidate string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.VotedFor = candidate
}

func (s *State) IncrementTerm() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.CurrentTerm++
	return s.CurrentTerm
}

func (s *State) ResetHeartbeat() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.LastHeartbeat = time.Now()
}
