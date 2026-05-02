🚀 Excited to share my latest project: **Go Outbox Event Pipeline**

This demo showcases a robust event-driven architecture built with Go, Postgres, and Kafka/Redpanda.

### What it solves
- Ensures transactional consistency with the **outbox pattern**
- Decouples database writes from event publishing
- Enables safe, idempotent Kafka consumption
- Adds retry logic and dead-letter routing for resilient processing

### Key components
- **API order ingestion service** with batched outbox persistence
- **Transactional producer** that inserts business data + outbox event atomically
- **Outbox worker** that publishes pending events to Kafka
- **Kafka consumer** with idempotent event processing
- **Retry worker** to handle retries and dead-letter flows

### Why this matters
The transactional outbox pattern is ideal for microservices that need strong consistency between database state and event streams. This demo is a great reference for building reliable event-driven systems in Go.

### Try it locally
- `docker-compose up -d`
- `go run cmd/api/main.go`
- `go run cmd/outbox_worker/main.go`
- `go run cmd/consumer/main.go`

Would love your feedback on improving the architecture or adding more observability features! #GoLang #EventDriven #Microservices #Kafka #Postgres #OutboxPattern
