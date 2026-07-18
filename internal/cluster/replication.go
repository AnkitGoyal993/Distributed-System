package cluster

import (
	"fmt"
	"log"

	"distributed-kv-store/internal/raft"
	"distributed-kv-store/rpc"
)

func (m *Manager) ReplicateEntry(entry raft.LogEntry) bool {

	success := 1 // Leader already has the entry

	for _, peer := range m.Peers {

		address := fmt.Sprintf("%s:%d", peer.Host, peer.Port)
		prevIndex := m.State.LastLogIndex() - 1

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
			ToProtoLog([]raft.LogEntry{entry}),
			int32(m.State.GetCommitIndex()),
		)

		if err != nil {
			log.Printf("❌ %s unreachable", peer.ID)
			continue
		}

		if resp.Success {
			success++
		}
	}

	majority := (len(m.Peers)+1)/2 + 1

	return success >= majority
}
