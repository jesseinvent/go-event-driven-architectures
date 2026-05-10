package handlers

import (
	"fmt"

	"github.com/confluentinc/confluent-kafka-go/kafka"
	"github.com/jesseinvent/go-event-driven-architecture/event-sourcing/events"
)

// Handles OrderCreated event
func OrderCreatedHandler(msg *kafka.Message) {
	var event events.OrderCreated

	err := events.DeserializeEvent(msg.Value, &event)

	if err != nil {
		fmt.Printf("Error deserializing OrderCreated event: %v", err)
		return
	}

	fmt.Printf("Processing OrderCreated Event: OrderID: %s, CustomerID: %s, Amount: %d \n",event.OrderID, event.CustomerID, event.Amount)

}

// Handles OrderApproved event
func OrderApprovedHandler(msg *kafka.Message) {
	var event events.OrderApproved

	err := events.DeserializeEvent(msg.Value, &event)

	if err != nil {
		fmt.Printf("Error deserializing OrderApproved event: %v", err)
		return
	}

	fmt.Printf("Processing OrderApproved Event: OrderID: %s \n", event.OrderID)
	
}

// Handles OrderCancelled event
func OrderCancelledHandler(msg *kafka.Message) {
	var event events.OrderCancelled

	err := events.DeserializeEvent(msg.Value, &event)

	if err != nil {
		fmt.Printf("Error deserializing OrderCancelled event: %v", err)
		return
	}

	fmt.Printf("Processing OrderCancelled Event: OrderID: %s \n", event.OrderID)
	
}