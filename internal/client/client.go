package client

import (
	"context"

	kv "distributed-kv-store/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type KVClient struct {
	Nodes         map[string]string
	CurrentLeader string

	Client kv.KVStoreClient
	Conn   *grpc.ClientConn
}

func New(nodes map[string]string, leader string) (*KVClient, error) {

	conn, err := grpc.NewClient(
		nodes[leader],
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, err
	}

	return &KVClient{
		Nodes:         nodes,
		CurrentLeader: leader,
		Client:        kv.NewKVStoreClient(conn),
		Conn:          conn,
	}, nil
}

func (c *KVClient) reconnect(id string) error {

	if c.Conn != nil {
		c.Conn.Close()
	}

	conn, err := grpc.NewClient(
		c.Nodes[id],
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return err
	}

	c.Conn = conn
	c.Client = kv.NewKVStoreClient(conn)
	c.CurrentLeader = id

	return nil
}

func (c *KVClient) Put(key, value string) error {

	for {

		resp, err := c.Client.Put(
			context.Background(),
			&kv.PutRequest{
				Key:   key,
				Value: value,
			},
		)

		if err != nil {

			// Current leader unreachable.
			// Try every other node.
			for id := range c.Nodes {

				if id == c.CurrentLeader {
					continue
				}

				if c.reconnect(id) == nil {
					break
				}
			}

			continue
		}

		if !resp.Success && resp.LeaderId != "" {

			// Connected to a follower.
			// Reconnect to the reported leader.
			c.reconnect(resp.LeaderId)

			continue
		}

		return nil
	}
}
