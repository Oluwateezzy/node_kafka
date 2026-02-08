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

## Key Features (Educational Edition)

This version of `node_kafka` has been enhanced with deep visibility and architectural realism to help students understand how message brokers work "under the hood."

### 1. Protocol Visibility (TCP Framing)
The broker now logs raw TCP chunks vs. parsed JSON packets. This helps visualize how stream-based protocols handle message boundaries.
- **Check the console**: Look for `[TCP] Hex:` and `[PARSED] Request type:` logs.

### 2. Segment Inspector Tool
Verify the on-disk storage layout directly.
```bash
node tools/inspect.js data/test-topic/0/0000000000.log
```
This tool shows the **Physical Position** (byte offset) vs. the **Logical Offset** for every message in a segment.

### 3. Sparse Indexing
Implemented `.index` files to demonstrate how Kafka avoids linear scans in massive log files.
- **Optimization**: The broker only records an index entry every 100 bytes (configurable).
- **Check the data folder**: Look for `.index` files alongside `.log` segments.

### 4. Metadata & Discovery API
Simulates how producers discover the cluster layout.
- **New Request**: `type: 'METADATA'`
- **Discovery**: Producers can call `await producer.getMetadata('topic')` to fetch broker and partition information.

## Getting Started

### Prerequisites
- Node.js (v14+)

### 1. Start the Broker
```bash
node broker.js
```

### 2. Run the Segment Inspector (after producing data)
```bash
node tools/inspect.js <path-to-log-file>
```

### 3. Test Metadata Discovery
```bash
node tools/test_producer_metadata.js
```

## Core Components

- **`broker.js`**: Now includes protocol logging and a Metadata API.
- **`commitLog.js`**: Now implements Sparse Indexing with `.index` files.
- **`tools/inspect.js`**: Low-level log inspection utility.
- **`producer.js`**: Enhanced with metadata discovery methods.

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
