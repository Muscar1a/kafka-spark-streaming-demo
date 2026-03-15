# Kafka-Spark Streaming: Heart Disease Real-Time Pipeline

> A real-time MLOps data pipeline using **Kafka** for message ingestion, **PySpark Structured Streaming** for data processing, and **uv** for high-performance Python package management.

---

## System Architecture

The pipeline follows a standard streaming pattern:

```
[Producer] ──► [Kafka Broker] ──► [Spark Consumer]
  Python           Docker          PySpark Structured
  script           managed         Streaming
```

| Component | Role |
|-----------|------|
| **Producer** | Downloads the Heart Disease Cleveland dataset and streams it record-by-record to a Kafka topic |
| **Broker** | Kafka (running via Docker) manages the stream of messages |
| **Consumer** | Spark Structured Streaming consumes messages, applies a schema, and processes data in real-time |

---

## Prerequisites

Ensure the following are installed before running this project:

| Tool | Purpose | Notes |
|------|---------|-------|
| **Docker & Docker Compose** | Orchestrates Kafka + Zookeeper | — |
| **uv** | Fast Python package manager | `pip install uv` |
| **Java JRE/JDK 11 or 17** | Required by Apache Spark | — |

---

## Getting Started

### 1. Spin up the infrastructure

Start the Kafka broker and Zookeeper environment:

```bash
docker compose up -d --build
```

### 2. Create the Kafka topic

Initialize the Python environment and install dependencies:

```bash
uv sync
```

Initialize the `heart_disease` topic required for the flow:

```bash
uv run python -m src.kafka.create_topic
```

### 3. Start Spark Streaming processing

In a **new terminal**, launch the Spark consumer. This session will stay open and wait for incoming data:

```bash
uv run python -m src.spark.spark_processing
```

### 4. Trigger the ingestion flow

In a **separate terminal**, run the producer script to begin streaming records from the dataset:

```bash
uv run python -m src.kafka.flow
```

---

## Project Structure

```
.
├── src/
│   ├── kafka/
│   │   ├── flow.py          # Ingestion logic (Kaggle download + publisher loop)
│   │   ├── publisher.py     # confluent-kafka wrapper with delivery handling
│   │   └── create_topic.py  # Topic initialization script
│   ├── spark/
│   │   └── spark_processing.py  # PySpark Structured Streaming logic
│   └── base.py              # Shared Pydantic and Spark schemas
└── docker-compose.yaml      # Kafka and Zookeeper configuration
```

---

## Dataset

[Heart Disease Cleveland Dataset](https://www.kaggle.com/datasets/cherngs/heart-disease-cleveland-uci) — UCI ML Repository via Kaggle.