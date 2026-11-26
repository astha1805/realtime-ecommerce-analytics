# Northline Commerce — Real-Time Analytics Pipeline

End-to-end **streaming analytics** platform for synthetic UK e-commerce events.

**Python producer → Apache Kafka (KRaft) → Apache Druid → live Streamlit dashboard**

Built as a portfolio project for **data engineering / data management** roles: ingestion, streaming ETL, OLAP modelling, and an operational analytics UI.

---

## Architecture

```
┌──────────────────┐     JSON events      ┌─────────────────────────────┐
│  Python producer │ ───────────────────► │  Apache Kafka (KRaft mode)  │
│     main.py      │                      │  2 controllers + 2 brokers  │
└──────────────────┘                      │  topic: ecommerce_data      │
                                          └──────────────┬──────────────┘
                                                         │ streaming ingest
                                                         ▼
                                          ┌─────────────────────────────┐
                                          │       Apache Druid          │
                                          │  ZooKeeper + Postgres meta  │
                                          │  transforms: total_sales,   │
                                          │  country_city               │
                                          └──────────────┬──────────────┘
                                                         │ SQL (HTTP)
                                                         ▼
                                          ┌─────────────────────────────┐
                                          │  Northline dashboard        │
                                          │  Streamlit · live refresh   │
                                          └─────────────────────────────┘
```

## What’s included

| Layer | Technology | Role |
|---|---|---|
| Producer | Python 3.11, `kafka-python` | Generates click / view / purchase events (UK cities) |
| Message bus | Apache Kafka **3.8.1** (KRaft) | Durable, replayable event log |
| Analytics DB | Apache Druid **31.0.0** | Real-time OLAP, time-partitioned segments |
| Metadata | PostgreSQL 16, ZooKeeper 3.9 | Druid metadata + cluster coordination |
| Orchestration | Docker Compose | Reproducible multi-service environment |
| Dashboard | Streamlit, Plotly, pandas | Live KPIs and charts over Druid SQL |

## Event schema

| Field | Type | Notes |
|---|---|---|
| `user_id` | long | Synthetic user |
| `event_type` | string | `click`, `view`, `purchase` |
| `country` | string | Always `GB` |
| `city` | string | Real UK cities |
| `device` | string | `mobile`, `desktop`, `tablet` |
| `product_id` | long | Synthetic product |
| `price` | double | Item price |
| `quantity` | long | Units |
| `timestamp` | millis | Becomes Druid `__time` |
| `total_sales` | double | **Derived at ingest:** `price * quantity` |
| `country_city` | string | **Derived at ingest:** `GB-<city>` |

## Prerequisites

- Docker Desktop with **~8 GB RAM** allocated to Docker
- Python **3.11** (3.13 not recommended)
- ~10 GB free disk for images/volumes

## Quick start

```bash
# 1. Clone
git clone https://github.com/<YOUR_USERNAME>/<YOUR_REPO>.git
cd <YOUR_REPO>

# 2. Python environment
python3.11 -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\activate
pip install -r requirements.txt

# 3. Start infrastructure (Kafka + Druid + Postgres + ZooKeeper)
docker compose up -d

# 4. Create the Kafka topic (first time only)
docker exec -it kafka-broker-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka-broker-1:19092 \
  --create --topic ecommerce_data \
  --partitions 1 --replication-factor 2

# 5. Produce sample events
python main.py

# 6. Connect Druid → Kafka (one-time in the UI)
#    Open http://localhost:8888
#    Load data → Streaming → Apache Kafka
#    Bootstrap servers: kafka-broker-1:19092,kafka-broker-2:19092
#    Topic: ecommerce_data
#    Timestamp column: timestamp (millis)
#    Transforms: country_city, total_sales = price * quantity
#    Use earliest offset = true → Submit supervisor

# 7. Launch the dashboard
streamlit run dashboard.py
```

| Service | URL |
|---|---|
| Druid console | http://localhost:8888 |
| Dashboard | http://localhost:8501 |

After the supervisor is `RUNNING`, run `python main.py` again and watch the dashboard KPIs update within seconds.

## Example analytics SQL

```sql
-- Sales by device
SELECT device, SUM(total_sales) AS total_sales, AVG(total_sales) AS avg_sales
FROM ecommerce_data
GROUP BY device
ORDER BY total_sales DESC;

-- Activity by city
SELECT city,
       APPROX_COUNT_DISTINCT(user_id) AS unique_users,
       COUNT(*) AS event_count
FROM ecommerce_data
GROUP BY city
ORDER BY event_count DESC;

-- Per-minute timeline
SELECT FLOOR(__time TO MINUTE) AS data_minute,
       COUNT(*) AS event_count,
       SUM(total_sales) AS total_sales
FROM ecommerce_data
WHERE __time >= CURRENT_TIMESTAMP - INTERVAL '1' DAY
GROUP BY FLOOR(__time TO MINUTE)
ORDER BY data_minute;
```

## Project layout

```
├── docker-compose.yml   # Kafka, Druid, Postgres, ZooKeeper
├── environment          # Shared Druid settings (Kafka indexing extension)
├── main.py              # Event producer
├── dashboard.py         # Live Streamlit dashboard (Northline Commerce)
├── requirements.txt     # Python dependencies
└── README.md
```

## Design notes (interview talking points)

- **Why Kafka** — decouples producers from consumers; buffers spikes; enables replay and fan-out
- **Why KRaft** — Kafka manages its own metadata via controller quorum (no ZooKeeper for Kafka)
- **Why Druid** — OLAP on event streams; fast aggregations; hourly segments; streaming supervisors
- **Streaming ETL** — parse JSON, extract event time, derive measures/dimensions at ingest
- **Offset tracking** — Druid stores Kafka offsets with metadata in Postgres (safe restart/replay)
- **Ops trade-offs** — Docker volumes for durable state; JVM heap caps for laptop resource limits

## Stop / clean up

```bash
docker compose down       # stop containers, keep volumes (data retained)
docker compose down -v    # stop and delete volumes (full reset)
```

## Licence

MIT — feel free to fork and adapt for learning.
