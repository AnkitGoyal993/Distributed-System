package cluster

import (
	"distributed-kv-store/internal/raft"
	kv "distributed-kv-store/proto"
)

func ToProtoLog(entries []raft.LogEntry) []*kv.LogEntry {

	result := make([]*kv.LogEntry, 0, len(entries))

	for _, e := range entries {

		cmd := "PUT"
		if e.Command == raft.DeleteCommand {
			cmd = "DELETE"
		}

		result = append(result, &kv.LogEntry{
			Term:    int32(e.Term),
			Key:     e.Key,
			Value:   e.Value,
			Command: cmd,
		})
	}

	return result
}
