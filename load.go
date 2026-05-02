package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

type Order struct {
	OrderID string `json:"order_id"`
	Amount  int    `json:"amount"`
}

func main() {
	totalRequests := 1000
	concurrency := 100

	var success int64
	var failed int64

	var wg sync.WaitGroup
	start := time.Now()

	jobs := make(chan int, totalRequests)

	client := &http.Client{
		Timeout: 5 * time.Second,
	}

	// workers
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()

			for id := range jobs {
				reqStart := time.Now()

				order := Order{
					OrderID: fmt.Sprintf("%d", id),
					Amount:  id * 10,
				}

				data, _ := json.Marshal(order)

				req, _ := http.NewRequest("POST", "http://localhost:8080/orders", bytes.NewBuffer(data))
				req.Header.Set("Content-Type", "application/json")

				resp, err := client.Do(req)

				latency := time.Since(reqStart)

				if err != nil {
					atomic.AddInt64(&failed, 1)
					fmt.Println("❌ failed:", err)
					continue
				}

				resp.Body.Close()
				atomic.AddInt64(&success, 1)

				// print some latency samples
				if id%100 == 0 {
					fmt.Printf("Req %d latency: %v\n", id, latency)
				}
			}
		}(i)
	}

	// enqueue jobs
	for i := 1; i <= totalRequests; i++ {
		jobs <- i
	}
	close(jobs)

	wg.Wait()

	totalTime := time.Since(start)

	fmt.Println("\n========= RESULTS =========")
	fmt.Println("Total Requests:", totalRequests)
	fmt.Println("Success:", success)
	fmt.Println("Failed:", failed)
	fmt.Println("Total Time:", totalTime)
	fmt.Println("Throughput (req/sec):", float64(totalRequests)/totalTime.Seconds())
}
