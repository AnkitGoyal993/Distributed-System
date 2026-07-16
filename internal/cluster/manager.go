package cluster

import (
	"fmt"
	"log"
	"time"

	"distributed-kv-store/internal/config"
	"distributed-kv-store/internal/raft"
	"distributed-kv-store/rpc"
)

type Manager struct {
	SelfID string

	Peers []config.Peer

	State *raft.State
}

func NewManager(
	selfID string,
	peers []config.Peer,
) *Manager {

	return &Manager{
		SelfID: selfID,
		Peers:  peers,
		State:  raft.NewState(),
	}
}

func (m *Manager) BroadcastHeartbeat() {

	for _, peer := range m.Peers {

		address := fmt.Sprintf("%s:%d", peer.Host, peer.Port)

		resp, err := rpc.AppendEntries(
			address,
			int32(m.State.GetCurrentTerm()),
			m.SelfID,
		)

		if err != nil {

			log.Printf("❌ %s (%s) Offline",
				peer.ID,
				address,
			)

			continue
		}

		log.Printf(
			"✅ Heartbeat acknowledged by %s (success=%v)",
			peer.ID,
			resp.Success,
		)
	}
}

func (m *Manager) StartHeartbeat() {

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for range ticker.C {

		if !m.State.IsLeader() {
			continue
		}

		log.Println("Leader sending heartbeats...")

		m.BroadcastHeartbeat()
	}
}

func (m *Manager) RequestVotes() {

	log.Println("Requesting votes...")

	for _, peer := range m.Peers {

		address := fmt.Sprintf("%s:%d", peer.Host, peer.Port)

		resp, err := rpc.RequestVote(
			address,
			1,
			m.SelfID,
		)

		if err != nil {

			log.Printf("❌ %s unreachable", peer.ID)

			continue
		}

		log.Printf(
			"✅ %s voted: %v",
			peer.ID,
			resp.VoteGranted,
		)
	}
}

func (m *Manager) StartElection() {

	if m.State.GetRole() == raft.Leader {
		return
	}

	if m.State.GetRole() == raft.Candidate {
		return
	}

	m.State.SetRole(raft.Candidate)

	term := m.State.IncrementTerm()

	m.State.VoteFor(m.SelfID)

	votes := 1

	log.Printf("[%s] Starting election (term %d)", m.SelfID, term)

	for _, peer := range m.Peers {

		address := fmt.Sprintf("%s:%d", peer.Host, peer.Port)

		resp, err := rpc.RequestVote(
			address,
			int32(term),
			m.SelfID,
		)

		if err != nil {
			continue
		}

		if resp.VoteGranted {
			votes++
		}
	}

	majority := (len(m.Peers)+1)/2 + 1

	if votes >= majority {

		m.State.SetRole(raft.Leader)

		log.Printf("[%s] Won election (%d votes)", m.SelfID, votes)
	}
}
