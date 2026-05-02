package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/lib/pq"
	_ "github.com/lib/pq"
)

type Order struct {
	OrderID string `json:"order_id"`
	Amount  int    `json:"amount"`
}

const workers = 5

func main() {
	db := mustDB()
	defer db.Close()

	consumer := mustConsumer()
	defer consumer.Close()

	jobs := make(chan *kafka.Message, 100)
	wg := sync.WaitGroup{}

	// 🔹 Worker pool
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go worker(i, db, consumer, jobs, &wg)
	}

	fmt.Println("Consumer started...")

	for {
		msg, err := consumer.ReadMessage(1000)
		if err != nil {
			continue
		}
		jobs <- msg
	}
}

func worker(id int, db *sql.DB, consumer *kafka.Consumer, jobs chan *kafka.Message, wg *sync.WaitGroup) {
	defer wg.Done()

	for msg := range jobs {
		var order Order
		json.Unmarshal(msg.Value, &order)

		fmt.Printf(
			"Worker=%d | Partition=%d | Offset=%d | OrderID=%s\n",
			id,
			msg.TopicPartition.Partition,
			msg.TopicPartition.Offset,
			order.OrderID,
		)

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := process(ctx, db, order)
		cancel()

		if err != nil {
			fmt.Println("Failed:", err)
			continue
		}

		// 🔥 commit only after success
		consumer.CommitMessage(msg)
		// _, err := consumer.CommitMessage(msg)
		// if err != nil {
		// 	fmt.Println("Commit failed:", err)
		// }
		fmt.Println("Processed:", order.OrderID)
	}
}

func process(ctx context.Context, db *sql.DB, order Order) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// 🔹 idempotency check
	_, err = tx.ExecContext(ctx,
		"INSERT INTO processed_events (event_id) VALUES ($1)",
		order.OrderID,
	)

	if err != nil {
		if pqErr, ok := err.(*pq.Error); ok && pqErr.Code == "23505" {
			return nil // already processed
		}
		return err
	}

	// 🔹 business logic
	_, err = tx.ExecContext(ctx,
		"INSERT INTO processed_orders (order_id, amount) VALUES ($1, $2)",
		order.OrderID, order.Amount,
	)
	if err != nil {
		return err
	}

	return tx.Commit()
}

func mustConsumer() *kafka.Consumer {
	c, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers":  "localhost:9092",
		"group.id":           "order-group",
		"auto.offset.reset":  "earliest",
		"enable.auto.commit": false,
	})
	if err != nil {
		panic(err)
	}

	c.Subscribe("orders", nil)
	return c
}

func mustDB() *sql.DB {
	db, err := sql.Open("postgres", "postgres://user:pass@localhost:5432/orders?sslmode=disable")
	if err != nil {
		panic(err)
	}
	return db
}
