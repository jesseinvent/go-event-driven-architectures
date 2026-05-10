package main

import (
	"fmt"
	"log"

	"github.com/confluentinc/confluent-kafka-go/kafka"
)

var kafkaTopic string = "invent-topic"

func main() {

	// Create a Kakfa producer
	publisher, err := kafka.NewProducer(&kafka.ConfigMap{"bootstrap.servers": "localhost:9092"})

	if err != nil {
		log.Fatalf("Failed to create producer: %s", err)
	}

	defer publisher.Close()

	// Delivery report handler - Checks if delivery is being handled properly
	go func() {
		for e := range publisher.Events() {
			switch ev := e.(type) {
			case *kafka.Message:
				if ev.TopicPartition.Error != nil {
					fmt.Printf("Failed to deliver message: %v\n", ev.TopicPartition)
				} else {
					fmt.Printf(
						"Successfully produced record to topic %s partition [%d] @ offset %v\n", 
						*ev.TopicPartition.Topic, 
						ev.TopicPartition.Partition, 
						ev.TopicPartition.Offset,
					)
				}
				
			}
		}
	}()

	messageTexts := []string{
		`{"orderId": "12345", "item": "Laptop", "quantity": 1, "status": "pending"}`,
		`{"orderId": "12346", "item": "Smartphone", "quantity": 2, "status": "success"}`,
		`{"orderId": "12347", "item": "Headphones", "quantity": 3, "status": "pending"}`,
		`{"orderId": "12348", "item": "Monitor", "quantity": 1, "status": "failed"}`,
	}

	// Publish each message body sequentially
	for i := 0; i < len(messageTexts); i++ {
		messageValue := messageTexts[i]

		err := publisher.Produce(&kafka.Message{
			TopicPartition: kafka.TopicPartition{Topic: &kafkaTopic, Partition: kafka.PartitionAny },
			Value: []byte(messageValue),
		}, nil)

		if err != nil {
			log.Printf("Failed to publish message - %v", err)
		}
	}

	// Flush and wait for outstanding messages
	publisher.Flush(15 * 1000)

}