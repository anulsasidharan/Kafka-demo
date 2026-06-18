# Kafka Demo — Zookeeper Mode

This demo runs Apache Kafka with **Zookeeper** for cluster coordination (the classic architecture). It simulates an **Uber-style ride-sharing** event pipeline.

## Architecture

```
Producer  -->  Kafka Broker  -->  Consumer
                  |
            Zookeeper (coordination)
```

| Component | Role |
|-----------|------|
| **Zookeeper** | Stores broker metadata, leader election, configuration |
| **Broker** | Receives, stores, and serves messages |
| **Topic** | `uber-ride-events` — ride lifecycle events |
| **Producer** | Publishes ride events (requested, assigned, completed, etc.) |
| **Consumer** | Reads events in a consumer group for analytics |

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (with Docker Compose)
- Python 3.10+

## Quick Start

### 1. Start the cluster

```powershell
cd Kafka_Zookeeper
docker compose up -d
```

Wait ~30 seconds for Kafka to be ready. Verify:

```powershell
docker compose ps
```

### 2. Install Python dependencies

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 3. (Optional) Create topic with 3 partitions

```powershell
python create_topic.py
```

Topics are auto-created by default; this step explicitly sets 3 partitions for partition demos.

### 4. Run the consumer (Terminal 1)

```powershell
python consumer.py
```

### 5. Run the producer (Terminal 2)

```powershell
python producer.py
```

The producer sends 20 ride events. The consumer prints each event with its partition and offset.

## What to Demonstrate

1. **Zookeeper dependency** — Show `docker compose ps`; Zookeeper must run before Kafka starts.
2. **Producer → Broker → Consumer** — Events flow through the pipeline in real time.
3. **Partitions** — Same `rider_id` key routes to the same partition.
4. **Consumer groups** — Run two consumers with the same group to see load balancing.

## Useful Commands

```powershell
# List topics inside the broker
docker exec kafka-zookeeper-demo kafka-topics --bootstrap-server localhost:9092 --list

# Describe topic partitions
docker exec kafka-zookeeper-demo kafka-topics --bootstrap-server localhost:9092 --describe --topic uber-ride-events

# Stop the cluster
docker compose down
```

## Configuration

| Setting | Value |
|---------|-------|
| Bootstrap server | `localhost:9092` |
| Topic | `uber-ride-events` |
| Consumer group | `uber-analytics-group` |

Edit `config.py` to change these values.

## KRaft vs Zookeeper

In this demo, **Zookeeper** handles:
- Broker registration and discovery
- Controller election
- Topic and partition metadata

Kafka 3.x+ supports **KRaft** (Kafka Raft) which removes the Zookeeper dependency. See the `Kafka_Kraft` folder for that mode.
