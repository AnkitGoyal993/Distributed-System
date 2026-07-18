package raft

import (
	"log"
	"sync"
	"time"
)

type State struct {
	mu sync.RWMutex

	Role          Role
	CurrentTerm   int
	VotedFor      string
	LastHeartbeat time.Time

	Log         []LogEntry
	CommitIndex int
	LastApplied int
	LeaderID    string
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
		Log:           []LogEntry{},
		CommitIndex:   -1,
		LastApplied:   -1,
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

	if term > s.CurrentTerm {
		s.CurrentTerm = term
		s.VotedFor = ""
		s.Role = Follower
	}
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
	s.VotedFor = "" // Reset vote for the new term

	return s.CurrentTerm
}
func (s *State) ResetHeartbeat() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.LastHeartbeat = time.Now()
}

func (s *State) AppendLog(entry LogEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.Log = append(s.Log, entry)
}

func (s *State) GetLog() []LogEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make([]LogEntry, len(s.Log))
	copy(result, s.Log)

	return result
}

func (s *State) PrintLog() {
	s.mu.RLock()
	defer s.mu.RUnlock()

	log.Println("----- Raft Log -----")

	for i, entry := range s.Log {
		log.Printf(
			"[%d] Term=%d Command=%v Key=%s Value=%s",
			i,
			entry.Term,
			entry.Command,
			entry.Key,
			entry.Value,
		)
	}

	log.Println("--------------------")
}

func (s *State) SetLeader(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.LeaderID = id
}

func (s *State) GetLeader() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.LeaderID
}
