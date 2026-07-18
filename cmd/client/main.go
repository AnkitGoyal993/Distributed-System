package main

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	kv "distributed-kv-store/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
)

func connect(address string) (kv.KVStoreClient, *grpc.ClientConn, error) {
	conn, err := grpc.NewClient(
		address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, nil, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	conn.Connect()

	// Wait until the connection is actually established.
	for conn.GetState() != connectivity.Ready {
		if !conn.WaitForStateChange(ctx, conn.GetState()) {
			conn.Close()
			return nil, nil, fmt.Errorf("failed to connect to %s", address)
		}
	}

	return kv.NewKVStoreClient(conn), conn, nil
}
func reconnect(
	leaderID string,
	nodes map[string]string,
	client *kv.KVStoreClient,
	conn **grpc.ClientConn,
) error {

	address, ok := nodes[leaderID]
	if !ok {
		return fmt.Errorf("unknown leader %s", leaderID)
	}

	(*conn).Close()

	newClient, newConn, err := connect(address)
	if err != nil {
		return err
	}

	*client = newClient
	*conn = newConn

	return nil
}
func switchLeader(
	nodes map[string]string,
	currentLeader *string,
	client *kv.KVStoreClient,
	conn **grpc.ClientConn,
) bool {
	fmt.Println("switchLeader() called")

	for id, address := range nodes {
		fmt.Println("Trying", id, address)

		if id == *currentLeader {
			continue
		}

		if *conn != nil {
			(*conn).Close()
		}

		newClient, newConn, err := connect(address)
		if err != nil {
			continue
		}

		*client = newClient
		*conn = newConn
		*currentLeader = id

		fmt.Println("Switched to", id)

		return true
	}
	return false
}
func main() {
	var nodes = map[string]string{
		"node1": "localhost:50051",
		"node2": "localhost:50052",
		"node3": "localhost:50053",
	}

	currentLeader := "node1"

	client, conn, err := connect(nodes[currentLeader])
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	// client := kv.NewKVStoreClient(conn)

	fmt.Println("Connected to KV Server")
	fmt.Println("Commands:")
	fmt.Println("PUT key value")
	fmt.Println("GET key")
	fmt.Println("DELETE key")
	fmt.Println("EXIT")

	scanner := bufio.NewScanner(os.Stdin)

	for {

		fmt.Print("> ")

		scanner.Scan()

		input := scanner.Text()

		parts := strings.Fields(input)

		if len(parts) == 0 {
			continue
		}

		command := strings.ToUpper(parts[0])

		switch command {

		case "PUT":

			if len(parts) != 3 {
				fmt.Println("Usage: PUT key value")
				continue
			}

			resp, err := client.Put(
				context.Background(),
				&kv.PutRequest{
					Key:   parts[1],
					Value: parts[2],
				},
			)

			if err != nil {

				fmt.Println("Leader unreachable")

				ok := switchLeader(
					nodes,
					&currentLeader,
					&client,
					&conn,
				)

				if !ok {
					fmt.Println("No node available")
					continue
				}

				resp, err = client.Put(
					context.Background(),
					&kv.PutRequest{
						Key:   parts[1],
						Value: parts[2],
					},
				)

				if err != nil {
					fmt.Println(err)
					continue
				}
			}

			if !resp.Success && resp.LeaderId != "" {

				fmt.Println("Redirecting to leader:", resp.LeaderId)

				currentLeader = resp.LeaderId

				err = reconnect(
					currentLeader,
					nodes,
					&client,
					&conn,
				)

				if err != nil {
					fmt.Println(err)
					continue
				}

				// Retry the PUT request
				resp, err = client.Put(
					context.Background(),
					&kv.PutRequest{
						Key:   parts[1],
						Value: parts[2],
					},
				)

				if err != nil {
					fmt.Println(err)
					continue
				}
			}

			fmt.Println(resp.Success)

		case "GET":
			fmt.Println("GET handler called")
			if len(parts) != 2 {
				fmt.Println("Usage: GET key")
				continue
			}

			resp, err := client.Get(
				context.Background(),
				&kv.GetRequest{
					Key: parts[1],
				},
			)

			if err != nil {

				fmt.Println("Current leader unreachable.")

				ok := switchLeader(
					nodes,
					&currentLeader,
					&client,
					&conn,
				)

				if !ok {
					fmt.Println("No server available")
					continue
				}

				// Retry the GET
				resp, err = client.Get(
					context.Background(),
					&kv.GetRequest{
						Key: parts[1],
					},
				)

				if err != nil {
					fmt.Println(err)
					continue
				}
			}

			// Connected to a follower
			if !resp.Found && resp.LeaderId != "" {

				currentLeader = resp.LeaderId

				client, conn, err = connect(nodes[currentLeader])
				if err != nil {
					fmt.Println(err)
					continue
				}

				// Retry the GET
				resp, err = client.Get(
					context.Background(),
					&kv.GetRequest{
						Key: parts[1],
					},
				)

				if err != nil {
					fmt.Println(err)
					continue
				}
			}

			if resp.Found {
				fmt.Println(resp.Value)
			} else {
				fmt.Println("Key not found")
			}

		case "DELETE":

			if len(parts) != 2 {
				fmt.Println("Usage: DELETE key")
				continue
			}

			resp, err := client.Delete(
				context.Background(),
				&kv.DeleteRequest{
					Key: parts[1],
				},
			)

			if err != nil {
				fmt.Println(err)
				continue
			}

			fmt.Println(resp.Success)

		case "EXIT":

			return

		default:

			fmt.Println("Unknown command")
		}
	}
}
