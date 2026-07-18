package raft

func (s *State) LastLogIndex() int {

	s.mu.RLock()
	defer s.mu.RUnlock()

	return len(s.Log) - 1
}

func (s *State) LastLogTerm() int {

	s.mu.RLock()
	defer s.mu.RUnlock()

	if len(s.Log) == 0 {
		return 0
	}

	return s.Log[len(s.Log)-1].Term
}

func (s *State) ReplaceLogFrom(index int, entries []LogEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if index < len(s.Log) {
		s.Log = s.Log[:index]
	}

	s.Log = append(s.Log, entries...)
}
