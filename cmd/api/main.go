package main

import (
	"database/sql"
	"encoding/json"
	"net/http"
	"time"

	_ "github.com/lib/pq"
)

type Order struct {
	OrderID string `json:"order_id"`
	Amount  int    `json:"amount"`
}

var orderQueue = make(chan Order, 10000)

func handler(w http.ResponseWriter, r *http.Request) {
	var order Order
	err := json.NewDecoder(r.Body).Decode(&order)
	if err != nil {
		http.Error(w, "invalid request", 400)
		return
	}

	select {
	case orderQueue <- order:
		w.Write([]byte("accepted"))
	default:
		http.Error(w, "queue full", 503)
	}
}

func startBatchWorker(db *sql.DB) {
	go func() {
		for {
			batch := collectBatch(100, 50*time.Millisecond)
			if len(batch) == 0 {
				continue
			}
			insertBatch(db, batch)
		}
	}()
}

func collectBatch(max int, timeout time.Duration) []Order {
	batch := make([]Order, 0, max)
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case o := <-orderQueue:
			batch = append(batch, o)
			if len(batch) >= max {
				return batch
			}
		case <-timer.C:
			return batch
		}
	}
}

func insertBatch(db *sql.DB, orders []Order) {
	tx, err := db.Begin()
	if err != nil {
		return
	}
	defer tx.Rollback()

	for _, order := range orders {
		payload, _ := json.Marshal(order)

		_, err = tx.Exec(
			"INSERT INTO orders (order_id, amount) VALUES ($1, $2)",
			order.OrderID, order.Amount,
		)
		if err != nil {
			continue
		}

		_, err = tx.Exec(
			`INSERT INTO outbox (event_id, topic, payload)
			 VALUES ($1, $2, $3)`,
			order.OrderID, "orders", payload,
		)
		if err != nil {
			continue
		}
	}

	tx.Commit()
}

func main() {
	db := mustDB()
	defer db.Close()

	startBatchWorker(db)

	http.HandleFunc("/orders", handler)
	http.ListenAndServe(":8080", nil)
}

func mustDB() *sql.DB {
	db, err := sql.Open("postgres", "postgres://user:pass@localhost:5432/orders?sslmode=disable")
	if err != nil {
		panic(err)
	}
	return db
}
