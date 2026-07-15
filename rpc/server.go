package rpc

import (
	"context"

	kv "distributed-kv-store/proto"

	"distributed-kv-store/internal/storage"
)

type KVServer struct {
	kv.UnimplementedKVStoreServer

	store *storage.Store
}

func NewKVServer(store *storage.Store) *KVServer {
	return &KVServer{
		store: store,
	}
}

// PUT
func (s *KVServer) Put(ctx context.Context, req *kv.PutRequest) (*kv.PutResponse, error) {

	s.store.Put(req.Key, req.Value)

	return &kv.PutResponse{
		Success: true,
	}, nil
}

// GET
func (s *KVServer) Get(ctx context.Context, req *kv.GetRequest) (*kv.GetResponse, error) {

	value, found := s.store.Get(req.Key)

	return &kv.GetResponse{
		Found: found,
		Value: value,
	}, nil
}

// DELETE
func (s *KVServer) Delete(ctx context.Context, req *kv.DeleteRequest) (*kv.DeleteResponse, error) {

	s.store.Delete(req.Key)

	return &kv.DeleteResponse{
		Success: true,
	}, nil
}
