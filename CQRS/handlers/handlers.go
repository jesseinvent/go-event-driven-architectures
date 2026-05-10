package handlers

import (
	"encoding/json"
	"log"

	"github.com/confluentinc/confluent-kafka-go/kafka"
	"github.com/jesseinvent/go-event-driven-architecture/CQRS/events"
)

type KafkaProducer struct {
	producer *kafka.Producer
	topic string
}

func NewKafkaProducer(broker, topic string) (*KafkaProducer, error) {
	p, err := kafka.NewProducer(&kafka.ConfigMap{"bootstrap.servers": broker})

	if err != nil {
		return nil, err
	}

	return &KafkaProducer{producer: p, topic: topic}, nil
}

func (kp *KafkaProducer) ProducerMessage(eventType string, event interface{}) error {
	message, err := json.Marshal(event)

	if err != nil {
		return err
	}

	err = kp.producer.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &kp.topic, Partition: kafka.PartitionAny },
		Value: 			message,
		Key: 			[]byte(eventType),
		Headers: 		[]kafka.Header{{Key: "eventType", Value: []byte(eventType)}},
	}, nil)

	if err != nil {
		return err
	}

	kp.producer.Flush(1000)

	return nil
}

// CommandHandler handles commands and publishes events to kafka
type CommandHandler struct {
	producer *KafkaProducer
}

func NewCommandHandler(producer *KafkaProducer) *CommandHandler {
	return &CommandHandler{producer: producer}
}

func (ch *CommandHandler) CreateOrder(orderID, description string) {
	eventType := "OrderCreated"

	event := events.OrderCreatedEvent{OrderID: orderID, Description: description, EventType: eventType}

	err := ch.producer.ProducerMessage(eventType, event)

	if err != nil {
		log.Printf("Failed to produce message: %v", err)
	} else {
		log.Println("OrderCreatedEvent published")
	}
}

func (ch *CommandHandler) UpdateOrder(orderID, description string) {
	eventType := "OrderUpdated"

	event := events.OrderUpdatedEvent{OrderID: orderID, Description: description, EventType: eventType}

	err := ch.producer.ProducerMessage(eventType, event)

	if err != nil {
		log.Printf("Failed to produce message: %v", err)
	} else {
		log.Println("OrderUpdatedEvent published")
	}
}

func (ch *CommandHandler) DeleteOrder(orderID string) {
	eventType := "OrderUpdated"

	event := events.OrderDeletedEvent{OrderID: orderID, EventType: eventType}

	err := ch.producer.ProducerMessage(eventType, event)

	if err != nil {
		log.Printf("Failed to produce message: %v", err)
	} else {
		log.Println("OrderDeletedEvent published")
	}
}