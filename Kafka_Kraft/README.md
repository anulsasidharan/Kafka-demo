# Kafka Demo — KRaft Mode

This demo runs Apache Kafka in **KRaft** (Kafka Raft) mode — no Zookeeper required. It simulates a **Netflix-style streaming analytics** pipeline.

## Architecture

```
Producer  -->  Kafka Broker + Controller  -->  Consumer
               (combined KRaft node)
```

| Component | Role |
|-----------|------|
| **Controller** | Manages metadata via Raft consensus (built into Kafka) |
| **Broker** | Receives, stores, and serves messages |
| **Topic** | `netflix-view-events` — play, pause, complete events |
| **Producer** | Publishes view events keyed by user |
| **Consumer** | Aggregates genre counts for recommendation analytics |

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (with Docker Compose)
- Python 3.10+

## Quick Start

### 1. Start the cluster

```powershell
cd Kafka_Kraft
docker compose up -d
```

Wait ~30 seconds for Kafka to be ready. Verify:

```powershell
docker compose ps
docker logs kafka-kraft-demo --tail 30
```

> **Note:** This demo uses port **9093** on the host (not 9092) so it can run alongside the Zookeeper demo without conflict.

### 2. Install Python dependencies

**Always activate the virtual environment** before running any Python script in this folder.

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Your prompt should show `(.venv)`. This project uses **`kafka-python-ng`** (not the unmaintained `kafka-python` package). If you run scripts from Conda `(base)` without activating `.venv`, you may see:

```
ModuleNotFoundError: No module named 'kafka.vendor.six.moves'
```

Fix: activate `.venv`, or install the correct package in your active environment:

```powershell
pip uninstall kafka-python kafka -y
pip install kafka-python-ng>=2.2.0
```

Verify the correct package is loaded:

```powershell
python -c "import kafka; print(kafka.__file__)"
```

The path should be under `Kafka_Kraft\.venv\...`, not `AppData\Roaming\Python\...`.

### 3. (Optional) Create topic with 3 partitions

```powershell
python create_topic.py
```

### 4. Run the consumer (Terminal 1)

```powershell
.venv\Scripts\Activate.ps1
python consumer.py
```

### 5. Run the producer (Terminal 2)

```powershell
.venv\Scripts\Activate.ps1
python producer.py
```

The producer sends 20 view events. The consumer prints events and running genre totals.

## What to Demonstrate

1. **No Zookeeper** — Only one container (`kafka-kraft-demo`); metadata is managed internally.
2. **Combined roles** — This node runs as both `broker` and `controller` (`KAFKA_PROCESS_ROLES`).
3. **Producer → Broker → Consumer** — Same pub/sub flow as the Zookeeper demo.
4. **Partitioning by user** — Events for the same `user_id` land on the same partition.

## Useful Commands

Kafka uses **dual listeners**: `localhost:9093` for host clients (Python) and `kafka:9092` for in-container CLI tools.

### From the host (Python scripts)

Connect via **`localhost:9093`** (see `config.py`).

```powershell
# List topics (requires activated .venv)
python -c "from kafka import KafkaAdminClient; from config import BOOTSTRAP_SERVERS; print(sorted(KafkaAdminClient(bootstrap_servers=BOOTSTRAP_SERVERS).list_topics()))"

# Create topic with 3 partitions
python create_topic.py
```

### From inside the container (Docker CLI)

Use **`kafka:9092`**, not `localhost:9093`. Port 9093 is only exposed on the host.

```powershell
# List topics
docker exec kafka-kraft-demo kafka-topics --bootstrap-server kafka:9092 --list

# Describe topic
docker exec kafka-kraft-demo kafka-topics --bootstrap-server kafka:9092 --describe --topic netflix-view-events

# Stop the cluster
docker compose down
```

> **Important:** There must be a space after `--bootstrap-server` (e.g. `--bootstrap-server kafka:9092`, not `--bootstrap-serverkafka:9092`).

## Configuration

| Setting | Value |
|---------|-------|
| Bootstrap server (host / Python) | `localhost:9093` |
| Bootstrap server (docker exec) | `kafka:9092` |
| Topic | `netflix-view-events` |
| Consumer group | `netflix-recommendation-group` |

Edit `config.py` to change these values.

## Troubleshooting

| Problem | Cause | Fix |
|---------|-------|-----|
| `No module named 'kafka.vendor.six.moves'` | Wrong Kafka package or wrong Python env | Activate `.venv` and use `kafka-python-ng` |
| `NoBrokersAvailable` | Kafka not running or wrong port | Run `docker compose up -d`, wait ~30s, use `localhost:9093` |
| `docker exec` warns on `localhost:9093` | 9093 is a host port, not available inside the container | Use `--bootstrap-server kafka:9092` |
| `Invalid file descriptor: -1` on Windows | Python 3.13 + kafka-python-ng selector bug | Already patched in `consumer.py` via `kafka_compat.py`; restart consumer |
| Listener config changed but errors persist | Old container still running | Run `docker compose down` then `docker compose up -d` |

## KRaft vs Zookeeper

| | Zookeeper Mode | KRaft Mode |
|---|----------------|------------|
| Coordination | External Zookeeper ensemble | Built-in Raft controller |
| Containers | 2 (Zookeeper + Kafka) | 1 (Kafka only) |
| Metadata | Stored in Zookeeper znodes | Stored in Kafka `__cluster_metadata` topic |
| Status | Legacy (deprecated) | Default since Kafka 3.3+ |

See the `Kafka_Zookeeper` folder for the classic architecture demo.
