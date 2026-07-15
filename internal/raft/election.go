package raft

import (
	"log"
	"time"
)

func (s *State) StartElectionTimer() {

	timeout := RandomElectionTimeout()

	for {

		time.Sleep(100 * time.Millisecond)

		s.mu.Lock()

		if s.Role == Leader {
			s.mu.Unlock()
			continue
		}

		if time.Since(s.LastHeartbeat) >= timeout {

			log.Println("Election timeout")

			s.Role = Candidate

			s.CurrentTerm++

			log.Printf("Starting election for term %d", s.CurrentTerm)

			s.LastHeartbeat = time.Now()

			// Generate a new timeout for the next election
			timeout = RandomElectionTimeout()
		}

		s.mu.Unlock()
	}
}
