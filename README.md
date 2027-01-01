# Distributed Key-Value Store

A Java-based distributed key-value storage engine designed to explore the fundamentals of distributed systems.

## Project Overview

The goal of this project is to understand how multiple storage nodes can work together to store and retrieve data reliably.

## Key Learning Objectives

- Consistent hashing for distributing data across nodes.
- TCP socket communication between storage nodes.
- Data replication and quorum-based operations.
- Write-Ahead Logging (WAL) for crash recovery.
- Multithreading and concurrent request handling.

## Technology Stack

- Java
- TCP Sockets
- SHA-256
- CRC32
- Java Concurrency API

## Development Status

Work in progress.

- [x] Consistent hash ring with virtual nodes (thread-safe)
- [ ] TCP communication between nodes
- [ ] Replication and quorum reads/writes
- [ ] Write-Ahead Log and crash recovery