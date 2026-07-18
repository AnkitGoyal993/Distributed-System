package cluster

import (
	"distributed-kv-store/internal/raft"
	"time"
)

func (m *Manager) RunElectionLoop() {

	timeout := raft.RandomElectionTimeout()

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for range ticker.C {

		if !m.State.ElectionTimedOut(timeout) {
			continue
		}

		m.StartElection()

		m.State.ResetHeartbeat()
		timeout = raft.RandomElectionTimeout()
	}
}
