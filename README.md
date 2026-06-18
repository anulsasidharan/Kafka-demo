# Kafka and Distributed Systems

Hands-on demos of Apache Kafka covering core concepts (producers, consumers, brokers, topics, partitions, replication, and consumer groups) with two deployment modes: the classic **Zookeeper** architecture and modern **KRaft** mode.

## Demos

| Demo | Architecture | Use case | Details |
|------|--------------|----------|---------|
| **Zookeeper Mode** | Kafka + Zookeeper (2 containers) | Uber-style ride-sharing events | [Kafka_Zookeeper/README.md](Kafka_Zookeeper/README.md) |
| **KRaft Mode** | Kafka only — no Zookeeper (1 container) | Netflix-style streaming analytics | [Kafka_Kraft/README.md](Kafka_Kraft/README.md) |

Both demos include Docker Compose setup, Python producer/consumer scripts, and step-by-step instructions in their respective README files.

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (with Docker Compose)
- Python 3.10+

## Architecture Explainers

Interactive HTML overviews are included at the project root:

- `kafka_architecture_explainer.html` — general Kafka architecture
- `kafka_kraft_architecture_explainer.html` — KRaft-specific architecture

## KRaft vs Zookeeper

| | Zookeeper Mode | KRaft Mode |
|---|----------------|------------|
| Coordination | External Zookeeper ensemble | Built-in Raft controller |
| Containers | 2 (Zookeeper + Kafka) | 1 (Kafka only) |
| Metadata | Stored in Zookeeper znodes | Stored in Kafka `__cluster_metadata` topic |
| Status | Legacy (deprecated) | Default since Kafka 3.3+ |
| Host port | `9092` | `9093` |

The two demos can run side by side — they use different host ports and separate Docker Compose stacks.

## Getting Started

1. Pick a demo and open its README:
   - [Kafka_Zookeeper/README.md](Kafka_Zookeeper/README.md) — start here for the classic architecture
   - [Kafka_Kraft/README.md](Kafka_Kraft/README.md) — start here for the modern, Zookeeper-free setup
2. Follow the **Quick Start** section in that README to start the cluster, install dependencies, and run the producer and consumer.
