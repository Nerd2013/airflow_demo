# Airflow Orchestration Demo (Listener → Airflow)

This project demonstrates how to use **Apache Airflow as an orchestration engine**, triggered by an **external Python listener**, with dynamic task creation, parallel execution, ordering guarantees, and clean completion signaling.

The goal is to show **production-style orchestration patterns**, not just a toy DAG.

---

## Architecture Overview

```
Message / Payload
        ↓
Python Listener
  - batching
  - ordering
  - trigger DAG
  - wait for completion
        ↓
Apache Airflow
  - DAG run per payload
  - dynamic task mapping
  - parallel execution
  - retries & failure handling
        ↓
Completion signal (DAG run state)
```

**Key design principle:**
> The listener owns *ordering and batching*.  
> Airflow owns *orchestration, retries, and parallelism*.

---

## Project Structure

```
airflow-orchestration-demo/
├── airflow/
│   ├── docker-compose.yml
│   ├── dags/
│   │   └── file_processing_demo.py
│   ├── logs/
│   └── plugins/
├── listener/
│   ├── listener.py
│   ├── airflow_client.py
│   └── requirements.txt
└── README.md
```

---

## Prerequisites

- Docker Desktop (running)
- Python 3.8+
- VS Code (recommended)
- Git

---

## Step-by-Step Setup

### 1. Clone the repository

```bash
git clone https://github.com/Nerd2013/airflow_demo.git
cd airflow-orchestration-demo
```

---

### 2. Start Airflow (Docker)

```bash
cd airflow
docker compose up -d
```

---

### 3. Create Airflow Admin User (one-time)

```bash
docker compose run --rm airflow-webserver airflow users create \
  --username admin \
  --password admin \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email admin@example.com
```

---

### 4. Access Airflow UI

Open in browser:

```
http://localhost:8080
```

Login:
- **Username:** admin
- **Password:** admin

---

### 5. Create Airflow Pool (Important)

This enforces **ordering guarantees**.

In Airflow UI:
```
Admin → Pools → Create Pool
```

- **Name:** `group_pool`
- **Slots:** `1`

This ensures:
- Tasks for the same group run sequentially
- Other groups can run in parallel

---

### 6. Install Listener Dependencies

```bash
cd ../listener
pip install -r requirements.txt
```

---

### 7. Run the Listener (Demo Trigger)

```bash
python listener.py
```

---

## Payload Format

Example payload sent by the listener:

```json
{
  "group": "G1",
  "files": [
    { "path": "a.csv" },
    { "path": "b.csv" }
  ]
}
```

Each payload results in **one DAG run**.

---

## What the DAG Does

1. Creates a working directory (`mkdir`)
2. Reads payload from `dag_run.conf`
3. Dynamically spawns one task per file
4. Executes tasks in parallel (with pool limits)
5. Runs finalization and notification
6. Emits a single DAG-run completion state

---

## How Completion Is Determined

**The listener waits on the DAG run state**, not individual tasks.

Valid terminal states:
- `success`
- `failed`

This is the **correct integration boundary**.

---

## Gotchas & Things to Be Careful About ⚠️

### 1. Airflow parses DAG files repeatedly
- DAG files must be **pure Python definitions**
- Do **not** put runtime logic or API calls at top-level

---

### 2. Do NOT use SQLite in production
SQLite is used here **only for demo simplicity**.

---

### 3. Pools do NOT create tasks — they limit execution
- `expand()` controls how many tasks exist
- Pools control how many run concurrently

---

### 4. Airflow is NOT a queue consumer
- Do not let Airflow poll Kafka / SQS directly
- Use an external listener

---

### 5. DAG run is the unit of work
- Do not track individual task states externally
- Always track `dag_run_id`

---

### 6. Ordering across messages is external
Airflow does **not** guarantee ordering across DAG runs.

---

## Why This Design Is Production-Grade

- Clear separation of concerns
- Event-driven orchestration
- Dynamic task mapping
- Explicit concurrency control
- Clean failure semantics
- Scales horizontally

---

## Summary

This project demonstrates **how Airflow should be used in real systems** — not as a monolith, but as a reliable orchestration engine integrated cleanly with upstream services.
