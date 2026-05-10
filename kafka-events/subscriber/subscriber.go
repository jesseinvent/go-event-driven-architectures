package main

import (
	"fmt"
	"log"

	"github.com/confluentinc/confluent-kafka-go/kafka"
)

var kafkaTopic string = "invent-topic"

func main() {
	// Create Kafka Subscriber
	subscriber, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers": "localhost:9092",
		"group.id": "my-group",
		"auto.offset.reset": "earliest",
	})

	if err != nil {
		log.Fatalf("Failed to create subscriber: %s", err)
	}

	defer subscriber.Close()

	// Subscribe to topic
	err = subscriber.SubscribeTopics([]string{kafkaTopic}, nil)

	if err != nil {
		log.Fatalf("Failed to subscribe to topic: %s", err)
	}

	fmt.Println("Subscriber started, waiting for messages")

	for {
		msg, err := subscriber.ReadMessage(-1)

		if err != nil {
			fmt.Println("Subscriber error: % v", err)
		}

		fmt.Printf("Consumed message: %s: %s \n", &msg.TopicPartition.Topic, string(msg.Value))
	}
}