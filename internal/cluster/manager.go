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

		prevIndex := m.State.LastLogIndex()
		prevTerm := 0

		if prevIndex >= 0 {
			prevTerm = m.State.GetLog()[prevIndex].Term
		}

		resp, err := rpc.AppendEntries(
			address,
			int32(m.State.GetCurrentTerm()),
			m.SelfID,
			int32(prevIndex),
			int32(prevTerm),
			nil, // heartbeat
			int32(m.State.GetCommitIndex()),
		)

		if err != nil {

			log.Printf(
				"❌ %s (%s) Offline",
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
func (m *Manager) RequestVotes() int {

	votes := 1

	for _, peer := range m.Peers {

		address := fmt.Sprintf("%s:%d", peer.Host, peer.Port)

		resp, err := rpc.RequestVote(
			address,
			int32(m.State.GetCurrentTerm()),
			m.SelfID,
		)

		if err != nil {
			continue
		}

		if resp.VoteGranted {
			votes++
		}
	}

	return votes
}
func (m *Manager) StartElection() {

	if m.State.IsLeader() {
		return
	}

	m.State.SetRole(raft.Candidate)

	term := m.State.IncrementTerm()

	m.State.VoteFor(m.SelfID)

	votes := 1

	log.Printf("[%s] Starting election (term %d)", m.SelfID, term)

	for _, peer := range m.Peers {

		address := fmt.Sprintf("%s:%d", peer.Host, peer.Port)

		resp, err := rpc.RequestVote(address, int32(term), m.SelfID)

		if err != nil {
			log.Printf("[%s] RequestVote to %s failed: %v",
				m.SelfID,
				peer.ID,
				err,
			)
			continue
		}

		log.Printf("[%s] Response from %s -> granted=%v term=%d",
			m.SelfID,
			peer.ID,
			resp.VoteGranted,
			resp.Term,
		)

		if resp.VoteGranted {
			votes++
		}
	}

	majority := (len(m.Peers)+1)/2 + 1

	if votes >= majority {

		m.State.SetRole(raft.Leader)
		m.State.SetLeader(m.SelfID)
		log.Printf("[%s] Won election (%d votes)", m.SelfID, votes)

	} else {

		log.Printf("[%s] Lost election (%d votes)", m.SelfID, votes)

		m.State.SetRole(raft.Follower)
		m.State.ResetHeartbeat()
	}
}
