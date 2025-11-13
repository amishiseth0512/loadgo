package main

import (
	"bytes"
	"context"
	
	"fmt"
	"log"
	"net/http"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func main() {
	nc, err := nats.Connect(nats.DefaultURL)
	if err != nil {
		log.Fatal(err)
	}
	defer nc.Close()

	js, err := jetstream.New(nc)
	if err != nil {
		log.Fatal(err)
	}
	consumerName := "OPENAI_CONSUMER"
	consumer, err := js.CreateOrUpdateConsumer(context.Background(), "etl", jetstream.ConsumerConfig{
		Name:          consumerName,
		Durable:       consumerName,
		DeliverPolicy: jetstream.DeliverAllPolicy,
	})
	if err != nil {
		log.Fatal(err)
	}
	msgs, err := consumer.Fetch(50)
	if err != nil {
		log.Fatal(err)
	}
	for msg := range msgs.Messages() {
		postURL := "https://sunny-dragon-84.webhook.cool" 

		jsonBody := msg.Data()
		req, err := http.NewRequest("POST", postURL, bytes.NewBuffer(jsonBody))
		if err != nil {
			panic(err)
		}
		req.Header.Set("Content-Type", "application/json")
		client := &http.Client{}
		resp, err := client.Do(req)
		if err != nil {
			panic(err)
		}
		defer resp.Body.Close() 

		if resp.StatusCode != http.StatusOK {
			fmt.Printf("Error: Received status code %d\n", resp.StatusCode)
			return
		}

		msg.Ack()
	}

}

/*
1. Get the data from queue
2. load the data onto webhook
*/
