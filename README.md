# Payment Processing Simulator (Golang + Kafka)

This is an event-driven payment simulator built with Golang and Kafka. It mimics a set of distributed microservices processing high-velocity card transactions, simulating real-world authorization routing, fraud detection, and multi-stage settlement workflows inspired by the Thought Machine card scheme simulator.

The system is designed for high concurrency and speed, capable of driving to 10,000 transactions per second (TPS) while keeping processing latency under sub-50ms.

## Features

- **Extreme Throughput**: Uses pure-Go Kafka clients (`segmentio/kafka-go`) with aggressive batching and buffered channels to saturate network I/O.
- **Microservices Architecture**:
  1.  **Transaction Generator**: Generates synthetic load and card traffic.
  2.  **Fraud Detection Service**: Real-time rule evaluation (rejects flagged transactions).
  3.  **Payment Processor**: Simulates bank/card network authorization delays.
  4.  **Settlement Service**: Flushes cleared amounts iteratively to PostgreSQL via batched inserts (`pgxpool`).
- **Resiliency**: Built on concurrent goroutines with `context.Context` cancellation for strict lifecycle management.
- **Graceful Shutdown**: Catches `SIGTERM/SIGINT` and safely disconnects all Kafka consumers and flushes DB connections before exiting to prevent data corruption.

## Prerequisites

- [Go 1.22+](https://go.dev/)
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (Must be running)
- `make`

## Getting Started

### 1. Start the Infrastructure
The provided `docker-compose.yml` spins up Zookeeper, Kafka, and PostgreSQL.

```bash
make docker-up
```

*Wait approximately 15 seconds for Kafka to fully initialize.*

### 2. Build the Simulator

Compile the Go codebase into an executable binary:
```bash
make build
```

### 3. Run the Load Test Simulation

Start all microservices concurrently natively wrapped inside the simulator binary:
```bash
make run
```

You will see terminal output indicating the services are active. The Application will immediately begin blasting `10,000 TPS` and distributing the processing load across goroutines.

### 4. Open the Streamlit Dashboard
The project includes a Python Streamlit UI that reads the PostgreSQL database in real-time. 

First, ensure you have initialized the virtual environment (done automatically if following these steps with the agent) and then run:
```bash
make dash
```
Open `http://localhost:8501` to view your live settlement volumes and TPS metrics seamlessly!

### 5. Stopping
Press `CTRL+C` in the terminal to trigger a Graceful Shutdown. The application will wait for current batches to flush to the database and cleanly commit Kafka offsets before quitting.

Clean up the docker environment with:
```bash
make docker-down
```
