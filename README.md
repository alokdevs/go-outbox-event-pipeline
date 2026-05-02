# Go Outbox Event Pipeline

A Go-based demo for the transactional outbox pattern using Postgres and Kafka/Redpanda.

## What it does

- Accepts incoming orders via HTTP
- Writes orders and outbox events in a single Postgres transaction
- Publishes pending outbox events to Kafka
- Consumes order events from Kafka with idempotent processing
- Supports retry handling and dead-letter routing

## Components

- `cmd/api/main.go`: HTTP order ingestion service with batched outbox persistence
- `cmd/producer/main.go`: Inserts orders and writes outbox events transactionally
- `cmd/outbox_worker/main.go`: Reads pending outbox rows and publishes them to Kafka
- `cmd/consumer/main.go`: Kafka consumer that processes orders safely and idempotently
- `cmd/retry/main.go`: Retry worker that forwards failed messages to retry or DLQ topics
- `load.go`: Load tester for the API endpoint
- `docker-compose.yaml`: Local Redpanda and Postgres environment

## Local setup

1. Start services:
   ```bash
   docker-compose up -d
   ```

2. Run the API service:
   ```bash
   go run cmd/api/main.go
   ```

3. Run the outbox worker:
   ```bash
   go run cmd/outbox_worker/main.go
   ```

4. Run the consumer:
   ```bash
   go run cmd/consumer/main.go
   ```

5. Optionally run the producer or load tester:
   ```bash
   go run cmd/producer/main.go
   go run load.go
   ```
