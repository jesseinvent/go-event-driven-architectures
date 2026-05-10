package eventstore

import (
	"fmt"
	"log"

	"github.com/confluentinc/confluent-kafka-go/kafka"
)

type KafkaEventStore struct {
	Producer 	*kafka.Producer
	Topic 		string
}

func NewKafkaEventStore(broker string, topic string) (*KafkaEventStore, error) {
	publisher, err := kafka.NewProducer(&kafka.ConfigMap{"bootstrap.servers": "localhost:9092"})

	if err != nil {
		log.Fatalf("Failed to create producer: %s", err)
	}

	return &KafkaEventStore{
		Producer: publisher,
		Topic: topic,
	}, nil
}

func (store *KafkaEventStore) PublishEvent(eventType string, key string, value []byte) error {
	deliveryChan := make(chan kafka.Event)

	err := store.Producer.Produce(&kafka.Message{
			TopicPartition: kafka.TopicPartition{Topic: &store.Topic, Partition: kafka.PartitionAny },
			Value: value,
			Headers: []kafka.Header{{Key: "eventType", Value: []byte(eventType)}},
		}, deliveryChan)

	if err != nil {
		return err
	}	

	e := <-deliveryChan

	m := e.(*kafka.Message)

	if m.TopicPartition.Error != nil {
		return m.TopicPartition.Error
	}

	fmt.Printf("Delivered message to %v\n", m.TopicPartition)

	close(deliveryChan)

	return nil
}

func (store *KafkaEventStore) Close() {
	store.Producer.Close()
}