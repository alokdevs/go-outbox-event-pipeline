package main

import (
	"database/sql"
	"fmt"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	_ "github.com/lib/pq"
)

func main() {
	db := mustDB()
	defer db.Close()

	producer := mustProducer()
	defer producer.Flush(5000)

	fmt.Println("Outbox worker started...")

	for {
		processBatch(db, producer)
		time.Sleep(500 * time.Millisecond)
	}
}

func processBatch(db *sql.DB, p *kafka.Producer) {
	tx, err := db.Begin()
	if err != nil {
		return
	}
	defer tx.Rollback()

	// 🔥 Lock rows so multiple workers don’t pick same rows
	rows, err := tx.Query(`
		SELECT id, topic, payload
		FROM outbox
		WHERE status = 'pending'
		ORDER BY id
		LIMIT 10
		FOR UPDATE SKIP LOCKED
	`)
	if err != nil {
		return
	}

	type record struct {
		id      int
		topic   string
		payload []byte
	}

	var batch []record

	for rows.Next() {
		var r record
		rows.Scan(&r.id, &r.topic, &r.payload)
		batch = append(batch, r)
	}
	rows.Close()

	for _, r := range batch {
		err := p.Produce(&kafka.Message{
			TopicPartition: kafka.TopicPartition{
				Topic:     &r.topic,
				Partition: kafka.PartitionAny,
			},
			Value: r.payload,
		}, nil)

		if err != nil {
			continue
		}

		_, err = tx.Exec("UPDATE outbox SET status='sent' WHERE id=$1", r.id)
		if err != nil {
			fmt.Println("Failed to update:", err)
		}
	}

	tx.Commit()
}

func mustProducer() *kafka.Producer {
	p, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers":  "localhost:9092",
		"acks":               "all",
		"enable.idempotence": true,
	})
	if err != nil {
		panic(err)
	}

	// 🔹 async delivery handling
	go func() {
		for e := range p.Events() {
			if msg, ok := e.(*kafka.Message); ok {
				if msg.TopicPartition.Error != nil {
					fmt.Println("Delivery failed:", msg.TopicPartition.Error)
				}
			}
		}
	}()

	return p
}

func mustDB() *sql.DB {
	db, err := sql.Open("postgres", "postgres://user:pass@localhost:5432/orders?sslmode=disable")
	if err != nil {
		panic(err)
	}
	return db
}
