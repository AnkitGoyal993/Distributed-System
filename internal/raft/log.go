package raft

// Operation types
type CommandType int

const (
	PutCommand CommandType = iota
	DeleteCommand
)

// One replicated log entry
type LogEntry struct {
	Term    int
	Command CommandType
	Key     string
	Value   string
}
