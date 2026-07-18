package raft

func (s *State) GetCommitIndex() int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.CommitIndex
}

func (s *State) SetCommitIndex(index int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if index > s.CommitIndex {
		s.CommitIndex = index
	}
}

func (s *State) GetLastApplied() int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.LastApplied
}

func (s *State) SetLastApplied(index int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.LastApplied = index
}
