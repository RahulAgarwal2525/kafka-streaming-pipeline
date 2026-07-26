# Real-Time Kafka Streaming Pipeline

## 📖 Project Overview

This project is an end-to-end **Real-Time Data Engineering** pipeline. It simulates a live stream of website click events, processes them through a message broker, and persists them into a relational database for downstream analytics.

The architecture demonstrates modern streaming principles by **decoupling the data generation (Producer)** from the **data ingestion (Consumer)** using **Apache Kafka** running in **KRaft mode**.

---

## 🛠️ Tech Stack

- **Message Broker:** Apache Kafka (KRaft mode)
- **Programming Language:** Python 3
- **Target Database:** PostgreSQL 15
- **Infrastructure:** Docker & Docker Compose
- **Monitoring UI:** Redpanda Console & pgAdmin4

---

## 📂 Project Structure

```text
kafka-streaming-pipeline/
│
├── sql/
│   └── init.sql            # Automatically creates the destination table on DB boot
│
├── scripts/
│   ├── producer.py         # Generates mock live click events and publishes to Kafka
│   └── consumer.py         # Subscribes to Kafka, processes events, and writes to Postgres
│
├── docker-compose.yml      # Infrastructure as Code (Kafka, UI, Postgres, pgAdmin)
└── requirements.txt        # Python dependencies
```

---

## 🚀 Setup & Execution Instructions

### 1. Start the Infrastructure

Use Docker Compose to spin up Kafka, PostgreSQL, and the monitoring interfaces.

```bash
docker compose up -d
```

---

### 2. Install Dependencies

Ensure Python is installed, then install the required packages.

```bash
pip install -r requirements.txt
```

---

### 3. Run the Pipeline

Open **two separate terminal windows** to run the producer and consumer concurrently.

#### Terminal 1 – Start the Producer

```bash
python scripts/producer.py
```

This continuously generates mock website click events and publishes them to the **`live_website_clicks`** Kafka topic.

#### Terminal 2 – Start the Consumer

```bash
python scripts/consumer.py
```

The consumer subscribes to the Kafka topic, processes incoming events, and securely inserts them into PostgreSQL with built-in error handling.

---

## 📊 Monitoring & Validation

### Kafka Stream (Redpanda Console)

Open:

```text
http://localhost:8081
```

Navigate to:

> **Topics → live_website_clicks**

to observe messages flowing through Kafka in real time.

### PostgreSQL Database (pgAdmin)

Open:

```text
http://localhost:5051
```

Connect to the PostgreSQL server running on **port 5432** (or the configured database host) and query the **`live_website_clicks`** table to verify that events are being persisted successfully.

---

## 🚧 Challenges Solved

### Docker Networking

Configured **dual-listener mappings (`INTERNAL` and `EXTERNAL`)** in Kafka to enable seamless communication between Docker containers (such as the Redpanda Console) and Python applications running on the host machine.

### Port Conflicts

Remapped default container ports (for example, exposing PostgreSQL on **5433** on the host) to avoid conflicts with existing local services.

### Fault Tolerance

Implemented robust exception handling using **`psycopg2.Error`** along with database rollback operations in the consumer. This ensures the pipeline continues running even when malformed messages or temporary database connectivity issues occur.

---

## ✅ Pipeline Flow

```text
Producer (Python)
        │
        ▼
Apache Kafka (KRaft)
        │
        ▼
Consumer (Python)
        │
        ▼
PostgreSQL
        │
        ▼
pgAdmin / SQL Queries
```