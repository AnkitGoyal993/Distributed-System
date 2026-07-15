package storage

import (
	"fmt"
	"strings"
	"sync"

	"distributed-kv-store/internal/wal"
)

// Store represents our in-memory key-value database.
type Store struct {
	data map[string]string
	mu   sync.RWMutex

	wal *wal.WAL
}

// NewStore creates and initializes a new Store.
func NewStore() *Store {

	log, err := wal.Open("wal.log")
	if err != nil {
		panic(err)
	}

	store := &Store{
		data: make(map[string]string),
		wal:  log,
	}

	operations, err := log.Replay()
	if err != nil {
		panic(err)
	}

	for _, op := range operations {

		parts := strings.Fields(op)

		if len(parts) == 0 {
			continue
		}

		switch parts[0] {

		case "PUT":

			if len(parts) == 3 {
				store.data[parts[1]] = parts[2]
			}

		case "DELETE":

			if len(parts) == 2 {
				delete(store.data, parts[1])
			}
		}
	}

	return store
}

// Put inserts or updates a key-value pair.
func (s *Store) Put(key, value string) {

	s.mu.Lock()
	defer s.mu.Unlock()

	err := s.wal.Append(
		fmt.Sprintf("PUT %s %s", key, value),
	)

	if err != nil {
		panic(err)
	}

	s.data[key] = value
}

// Get retrieves the value for a given key.
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	value, exists := s.data[key]
	return value, exists
}

// Delete removes a key from the store.
func (s *Store) Delete(key string) {

	s.mu.Lock()
	defer s.mu.Unlock()

	err := s.wal.Append(
		fmt.Sprintf("DELETE %s", key),
	)

	if err != nil {
		panic(err)
	}

	delete(s.data, key)
}

func (s *Store) Close() error {

	return s.wal.Close()
}
