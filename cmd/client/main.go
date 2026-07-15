package main

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"os"
	"strings"

	kv "distributed-kv-store/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {

	conn, err := grpc.NewClient(
		"localhost:50051",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)

	if err != nil {
		log.Fatal(err)
	}

	defer conn.Close()

	client := kv.NewKVStoreClient(conn)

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
				fmt.Println(err)
				continue
			}

			fmt.Println(resp.Success)

		case "GET":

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
				fmt.Println(err)
				continue
			}

			if !resp.Found {
				fmt.Println("Key not found")
			} else {
				fmt.Println(resp.Value)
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
