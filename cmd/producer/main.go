package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	_ "github.com/lib/pq"
)

type Order struct {
	OrderID string `json:"order_id"`
	Amount  int    `json:"amount"`
}

func main() {
	db := mustDB()
	db.SetMaxOpenConns(100)
	db.SetMaxIdleConns(50)
	defer db.Close()

	for i := 1; i <= 5; i++ {
		order := Order{
			OrderID: fmt.Sprintf("%d", i),
			Amount:  i * 100,
		}

		err := createOrder(context.Background(), db, order)
		if err != nil {
			fmt.Println("Failed:", err)
		}
	}

	fmt.Println("Orders inserted into DB (outbox pending)...")
}

func createOrder(ctx context.Context, db *sql.DB, order Order) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// 🔹 Step 1: Insert business data
	_, err = tx.ExecContext(ctx,
		"INSERT INTO orders (order_id, amount) VALUES ($1, $2)",
		order.OrderID, order.Amount,
	)
	if err != nil {
		return err
	}

	// 🔹 Step 2: Insert event into outbox
	payload, _ := json.Marshal(order)

	_, err = tx.ExecContext(ctx,
		`INSERT INTO outbox (event_id, topic, payload)
		 VALUES ($1, $2, $3)`,
		order.OrderID, "orders", payload,
	)
	if err != nil {
		return err
	}

	// 🔹 Atomic commit (VERY IMPORTANT)
	return tx.Commit()
}

func mustDB() *sql.DB {
	db, err := sql.Open("postgres", "postgres://user:pass@localhost:5432/orders?sslmode=disable")
	if err != nil {
		panic(err)
	}
	return db
}
