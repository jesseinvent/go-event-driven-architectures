package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/confluentinc/confluent-kafka-go/kafka"
	handlers "github.com/jesseinvent/go-event-driven-architecture/event-sourcing/handler"
)

func main() {
	kafkaTopic := "order-events"

	consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers": "localhost:9092",
		"group.id": "order-service",
		"auto.offset.reset": "earliest",
	})

	if err != nil {
		log.Fatalf("Failed to create subscriber: %s", err)
	}

	defer consumer.Close()

	// Subscribe to topic
	err = consumer.SubscribeTopics([]string{kafkaTopic}, nil)

	if err != nil {
		log.Fatalf("Failed to subscribe to topic: %s", err)
	}

	log.Printf("started consumer. Listening on '%s' topic for messages......\n", kafkaTopic)

	run := true
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	for run {
		select {
		case sig := <-sigChan:
			log.Printf("Caught signal %v: terminating\n", sig)
			run = false
			
		default:
			ev := consumer.Poll(100)

			if ev == nil {
				continue
			}

			switch e := ev.(type) {
				case *kafka.Message:
					switch string(e.Headers[0].Value) {
					case "OrderCreated":
						handlers.OrderCreatedHandler(e)
					case "OrderApproved":
						handlers.OrderApprovedHandler(e)
					case "OrderCancelled":
						handlers.OrderCancelledHandler(e)
					}
				case kafka.Error:
					log.Printf("Error: %v\n", e)

				default:
					log.Printf("Ignored: %v\n", e)	
			}
			
		}
	}

	err = consumer.Close()

	if err != nil {
		log.Fatalf("Failed to close consumer:m %s", err)
	}
}