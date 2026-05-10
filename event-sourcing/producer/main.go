package main

import (
	"log"
	"time"

	"github.com/google/uuid"
	"github.com/jesseinvent/go-event-driven-architecture/event-sourcing/events"
	"github.com/jesseinvent/go-event-driven-architecture/event-sourcing/eventstore"
)

func main() {
	kakfaBroker := "localhost:9092"
	topic := "order-events"

	kafkaEventStore, err := eventstore.NewKafkaEventStore(kakfaBroker, topic)

	if err != nil {
		log.Fatalf("Failed to create event store: %s", err)
	}

	defer kafkaEventStore.Close()

	// Create a simple 	OrderCreated event
	orderID := uuid.New().String()

	orderCreatedEvent := events.OrderCreated{
		BaseEvent:	events.BaseEvent{
			EventID: uuid.New().String(),
			EventType: "orderCreated",
			Timestamp: time.Now(),
		},
		OrderID: orderID,
		CustomerID: "cust-1234",
		Amount: 200.00,
	}

	serializedEvent, err := events.SerializeEvent(orderCreatedEvent)

	if err != nil {
		log.Fatalf("Failed to serialize: %s", err)
	}

	// Publish the OrderCreated event
	err = kafkaEventStore.PublishEvent("OrderCreated", orderID,serializedEvent)

	if err != nil {
		log.Fatalf("Failed to serialize OrderCreated event: %s", err)
	}

	log.Printf("Published OrderCreated event for orderID: %s\n", orderID)

	// Simulate publishing OrderApproved and OrderCancelled events
	time.Sleep(2 * time.Second) // Wait for 2 seconds

	orderApprovedEvent := events.OrderApproved{
		BaseEvent:	events.BaseEvent{
			EventID: uuid.New().String(),
			EventType: "orderCreated",
			Timestamp: time.Now(),
		},
		OrderID: orderID,
	}


	serializedEvent, err = events.SerializeEvent(orderApprovedEvent)

	if err != nil {
		log.Fatalf("Failed to serialize: %s", err)
	}

	// Publish the OrderApproved event
	err = kafkaEventStore.PublishEvent("OrderApproved", orderID,serializedEvent)

	if err != nil {
		log.Fatalf("Failed to serialize OrderApproved event: %s", err)
	}

	log.Printf("Published OrderApproved event for orderID: %s\n", orderID)

	// Simulate publishing OrderApproved and OrderCancelled events
	time.Sleep(2 * time.Second) // Wait for 2 seconds
	
	orderCancelledEvent := events.OrderCancelled{
		BaseEvent:	events.BaseEvent{
			EventID: uuid.New().String(),
			EventType: "orderCreated",
			Timestamp: time.Now(),
		},
		OrderID: orderID,
		Reason: "Customer requested cancellation",
	}


	serializedEvent, err = events.SerializeEvent(orderCancelledEvent)

	if err != nil {
		log.Fatalf("Failed to serialize: %s", err)
	}

	// Publish the OrderCancelled event
	err = kafkaEventStore.PublishEvent("OrderCancelled", orderID,serializedEvent)

	if err != nil {
		log.Fatalf("Failed to serialize OrderCancelled event: %s", err)
	}

	log.Printf("Published OrderCancelled event for orderID: %s\n", orderID)

}