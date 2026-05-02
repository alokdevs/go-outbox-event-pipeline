package main

import (
	"encoding/json"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

type Order struct {
	OrderID    string `json:"order_id"`
	Amount     int    `json:"amount"`
	RetryCount int    `json:"retry_count"`
}

func main() {
	consumer, _ := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers": "localhost:9092",
		"group.id":          "retry-group",
		"auto.offset.reset": "earliest",
	})

	producer, _ := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": "localhost:9092",
	})

	consumer.Subscribe("orders-retry", nil)

	for {
		msg, err := consumer.ReadMessage(-1)
		if err != nil {
			continue
		}

		var order Order
		json.Unmarshal(msg.Value, &order)

		if order.RetryCount >= 3 {
			send(producer, "orders-dlq", order)
			continue
		}

		order.RetryCount++
		send(producer, "orders", order)
	}
}

func send(p *kafka.Producer, topic string, order Order) {
	data, _ := json.Marshal(order)

	p.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{
			Topic:     &topic,
			Partition: kafka.PartitionAny,
		},
		Value: data,
	}, nil)
}
