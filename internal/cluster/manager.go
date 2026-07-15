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

func (m *Manager) PingAll() {

	for _, peer := range m.Peers {

		address := fmt.Sprintf("%s:%d", peer.Host, peer.Port)

		resp, err := rpc.Ping(address)

		if err != nil {

			log.Printf("❌ %s (%s) Offline",
				peer.ID,
				address,
			)

			continue
		}

		log.Printf("✅ %s -> %s",
			resp.NodeId,
			resp.Message,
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

		m.PingAll()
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
