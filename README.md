# Node Kafka

A lightweight, zero-dependency implementation of a message broker inspired by Apache Kafka, built from scratch using Node.js and TCP.

## Overview

This project implements the core concepts of a distributed commit log system:
- **Topics & Partitions**: Logical separation and horizontal scaling of data.
- **Persistent Commit Log**: Segment-based storage with byte-offset indexing.
- **Consumer Groups**: Progress tracking and message delivery guarantees across multiple consumers.
- **TCP Protocol**: A custom JSON-over-TCP protocol for communication.

## Architecture

The system consists of three main components interacting over TCP:

- **Broker**: The central server that manages topic partitions, appends messages to logs, and handles consumer offsets.
- **Producer**: A client that sends messages to specific topics and partitions.
- **Consumer**: A polling client that reads messages and commits its progress to the broker.

### Data Flow

1. **Produce**: The Producer sends a `PRODUCE` request. The Broker appends it to the `CommitLog` and returns the file offset.
2. **Fetch**: The Consumer sends a `FETCH` request with an offset. The Broker reads from that offset and returns matching messages.
3. **Commit**: The Consumer sends a `COMMIT_OFFSET` request to save its progress in a Consumer Group.

## Getting Started

### Prerequisites
- Node.js (v14+)

### 1. Start the Broker
The broker listens on port `9092` by default.
```bash
node broker.js
```

### 2. Run a Consumer
In a new terminal, start a consumer to monitor a topic:
```bash
node example_test/run-consumer.js
```

### 3. Run a Producer
In another terminal, send some test messages:
```bash
node example_test/run-producer.js
```

## Core Components

- **`broker.js`**: The TCP server handling requests.
- **`commitLog.js`**: Handles file-based storage, rotation, and reading.
- **`producer.js`**: Client library for sending messages.
- **`consumer.js`**: Client library for polling and group management.

## Project Structure

```text
├── broker.js         # Broker implementation
├── commitLog.js      # segment-based storage logic
├── producer.js       # Producer client
├── consumer.js       # Consumer client
├── data/             # Persistent storage for logs
└── example_test/     # Ready-to-run scripts for testing
```

## License
ISC
