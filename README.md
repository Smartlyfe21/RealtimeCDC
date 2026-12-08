# RealtimeCDC

**Real-time change data capture and event streaming for an e-commerce platform.**

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Kafka](https://img.shields.io/badge/Confluent%20Platform-7.6.1-231F20?logo=apachekafka)
![Debezium](https://img.shields.io/badge/Debezium-2.5-E53935)
![Node.js](https://img.shields.io/badge/Node.js-20-339933?logo=nodedotjs&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

## Overview

RealtimeCDC is a containerized, event-driven data engineering project that captures committed changes from a PostgreSQL e-commerce database and streams them through Apache Kafka using Debezium. Independent downstream consumers process business events and deliver live updates to a browser dashboard through WebSockets.

Instead of repeatedly querying source tables to identify changes, the pipeline uses PostgreSQL logical decoding of the write-ahead log (WAL). It demonstrates how operational database changes can become actionable events for downstream applications, monitoring and analytics.

The local demo captured customer inserts, updates and deletes. A new order worth **$1,066.08** triggered a high-value order alert, and its line items appeared in the consumer logs.

## Key features

- Log-based CDC using PostgreSQL logical replication and Debezium's `pgoutput` plugin.
- Initial snapshot and continuous streaming of five e-commerce tables.
- Kafka running in KRaft mode, with persistent broker data and independent consumer groups.
- Debezium before/after row images, operation codes, source metadata, transaction metadata and delete tombstones.
- Python consumer with entity-specific business logic, logging, event statistics and graceful shutdown.
- Node.js dashboard backend with KafkaJS, Express and WebSockets for real-time browser updates.
- Kafka UI for inspecting topics, messages and consumer groups; Kafka Connect REST API for connector status.
- Synthetic data generation with Faker and configurable operation intervals and duration.
- PostgreSQL row-count verification function, replication status view, business metrics view and CDC tracking triggers.
- Docker Compose orchestration of six services.

## System architecture

```mermaid
flowchart TD
    A[Python and Faker data generator] -->|SQL transactions| B[(PostgreSQL 16)]
    B -->|WAL / logical replication| C[Debezium PostgreSQL connector]
    C -->|CDC records| D[(Apache Kafka / KRaft)]
    D -->|cdc-consumer-group| E[Python CDC consumer]
    D -->|cdc-dashboard-group| F[Node.js / KafkaJS consumer]
    D -.-> G[Kafka UI]
    C -.->|Connector status| G
    E --> H[Business hooks and logs]
    F -->|WebSockets| I[Browser dashboard]
```

The Python business consumer and the Node.js dashboard consumer each maintain their own Kafka offsets. A browser can keep receiving events while the Python consumer is stopped.

## Technology stack

| Layer               | Technology                              | Purpose                                          |
| ------------------- | --------------------------------------- | ------------------------------------------------ |
| Source database     | PostgreSQL 16 Alpine                    | Relational data and WAL                          |
| Change capture      | Debezium Connect 2.5                    | Logical decoding, snapshots and change envelopes |
| Streaming           | Apache Kafka (Confluent Platform 7.6.1) | Durable event log and consumer groups            |
| Business processing | Python 3.12, confluent-kafka, Rich      | Event handlers and terminal monitoring           |
| Data generation     | Python, psycopg2, Faker                 | Synthetic database activity                      |
| Dashboard backend   | Node.js 20, Express, KafkaJS, ws        | Kafka consumption and WebSocket broadcasting     |
| Frontend            | HTML, JavaScript                        | Live counters and event inspection               |
| Monitoring          | Kafka UI, Kafka Connect API, SQL views  | Topic, connector and database inspection         |
| Infrastructure      | Docker Compose                          | Local multi-service orchestration                |

## Repository structure

```text
RealtimeCDC/
├── consumer/
│   ├── consumer.py
│   ├── Dockerfile
│   └── requirements.txt
├── dashboard/
│   ├── public/
│   │   └── index.html
│   ├── server.js
│   ├── package.json
│   └── Dockerfile
├── debezium/
│   └── postgres-connector.json
├── postgres/
│   ├── init.sql
│   ├── pg_hba.conf
│   └── postgresql.conf
├── scripts/
│   ├── generate-data.py
│   └── requirements.txt
├── docker-compose.yml
├── .gitignore
└── README.md
```

## Database and CDC topics

The source database is `enterprise_db`, using the `ecommerce` schema. The connector routes table topics to the `cdc.<table>` naming convention.

| Source table  | Kafka topic       | Example changes                              |
| ------------- | ----------------- | -------------------------------------------- |
| `customers`   | `cdc.customers`   | Registration, tier changes, spending         |
| `products`    | `cdc.products`    | Price changes                                |
| `orders`      | `cdc.orders`      | New orders and status transitions            |
| `order_items` | `cdc.order_items` | Product quantities, unit prices, line totals |
| `inventory`   | `cdc.inventory`   | Stock changes and restocking                 |

```mermaid
erDiagram
    CUSTOMERS ||--o{ ORDERS : places
    ORDERS ||--o{ ORDER_ITEMS : contains
    PRODUCTS ||--o{ ORDER_ITEMS : referenced_by
    PRODUCTS ||--o{ INVENTORY : stocked_in
```

Auxiliary topics include `cdc.transaction`, `__debezium-heartbeat.cdc`, and Kafka Connect's configuration, offset and status topics. These are not additional business tables.

### Change event format

An illustrative customer update envelope (fields abbreviated):

```json
{
  "before": { "id": "example-id", "tier": "bronze" },
  "after": { "id": "example-id", "tier": "gold" },
  "source": {
    "db": "enterprise_db",
    "schema": "ecommerce",
    "table": "customers",
    "snapshot": "false"
  },
  "op": "u",
  "ts_ms": 1796632640600
}
```

| Code | Meaning               | Typical row image                                 |
| ---- | --------------------- | ------------------------------------------------- |
| `c`  | INSERT                | `after` populated                                 |
| `u`  | UPDATE                | `before` and `after`, subject to replica identity |
| `d`  | DELETE                | `before` populated, `after` null                  |
| `r`  | Initial snapshot read | `after` populated                                 |
| `t`  | TRUNCATE              | No individual row image                           |

Delete tombstones are null-valued Kafka records and are handled separately from delete envelopes. The Python consumer supports truncate events; the current browser dashboard does not have a separate truncate counter. Snapshot reads are not ordinary SQL SELECT activity.

## Business logic hooks

| Handler     | Demonstrated or implemented behavior                                           |
| ----------- | ------------------------------------------------------------------------------ |
| Customers   | Logs new registrations and platinum-tier updates                               |
| Products    | Displays SKU, name, category and price                                         |
| Orders      | Logs new orders above $1,000 and displays status                               |
| Order items | Logs quantity and unit price                                                   |
| Inventory   | Logs stock information and flags available stock at or below the reorder point |

These are example event-driven handlers, not external notification delivery or a complete inventory management system.

## Getting started

### Prerequisites

- Docker Desktop or Docker Engine with Docker Compose v2.
- A terminal with `curl`; Python 3 is optional for formatting JSON output.
- Available local ports 3000, 5432, 8080, 8083, 9092 and 29092.

Run commands from the repository root. The existing configuration uses demonstration credentials, plaintext Kafka and published ports; run only in a trusted local development environment. Do not expose these services to the public internet.

### 1. Start the stack

```bash
docker compose config --quiet && docker compose up -d --build --wait
docker compose ps
```

The PostgreSQL initialization scripts run when its data directory is first initialized. Existing database data is retained on later starts.

### 2. Register the Debezium connector

Wait until PostgreSQL, Kafka and Debezium are healthy. On a fresh deployment, register the connector using its included configuration:

```bash
curl -fsS -X POST http://localhost:8083/connectors \
  -H 'Content-Type: application/json' \
  --data-binary @debezium/postgres-connector.json
```

If the connector already exists, skip registration and check its status instead:

```bash
curl -fsS http://localhost:8083/connectors/postgres-cdc-connector/status
```

The connector and task should both report `RUNNING`.

### 3. Generate streaming activity

Run the generator in a temporary Python 3.12 container on the Compose network. The example assumes the Compose project name is `realtimecdc`, as in the original demonstration; substitute the actual project network name if necessary (`docker network ls`).

```bash
docker run --rm \
  --network realtimecdc_cdc-network \
  -v "$PWD/scripts:/scripts:ro" \
  python:3.12-slim \
  sh -c 'python -m pip install -q -r /scripts/requirements.txt &&
         exec python -u /scripts/generate-data.py --host postgres --port 5432 --interval 2 --duration 60'
```

The generator simulates customer creation and updates, order creation, order lifecycle transitions, stock changes and product price adjustments. It does not randomly delete customers. Omit `--duration` for continuous generation and stop with Ctrl+C.

### 4. Inspect the streaming system

| Interface                     | Local address                      |
| ----------------------------- | ---------------------------------- |
| Live CDC dashboard            | <http://localhost:3000>            |
| Kafka UI                      | <http://localhost:8080>            |
| Kafka Connect API             | <http://localhost:8083/connectors> |
| Kafka bootstrap server (host) | `localhost:29092`                  |
| PostgreSQL (host)             | `localhost:5432`                   |

The dashboard displays operation counters, event rate, table activity and recent CDC events. Kafka UI allows inspection of Kafka record keys, values, partitions and offsets.

```bash
docker compose exec kafka kafka-topics \
  --bootstrap-server kafka:9092 --list

docker compose logs --tail=80 cdc-consumer
docker compose logs --tail=50 dashboard
```

## End-to-end validation

The following results were recorded during the local demonstration on December 7, 2026.

| Check                    | Observed result                                                                                                          |
| ------------------------ | ------------------------------------------------------------------------------------------------------------------------ |
| Docker services          | Six running; PostgreSQL, Kafka and Debezium healthy                                                                      |
| Python imports           | psycopg2 and Faker imported successfully                                                                                 |
| Generator syntax         | `py_compile` passed                                                                                                      |
| Data generation          | 30 operations reported in 60.2 seconds; no database errors reported                                                      |
| Debezium connector       | Connector and task 0 both `RUNNING`                                                                                      |
| Kafka                    | The topic listing contained all five captured tables, and the consumer handled order-item create events.                 |
| Controlled customer test | One INSERT, one UPDATE and one DELETE succeeded                                                                          |
| Python consumer          | Logged the three customer changes and delete tombstone                                                                   |
| Browser dashboard        | Screenshots from a generator run showed total events rising from 28 to 49, creates from 0 to 3, and updates from 1 to 5. |

A generator operation counts one completed function call. One order can produce several row events across its order and line items. The controlled customer test and the browser counter screenshots came from separate observations.

### Reproduce the manual CRUD smoke test

Keep the dashboard open. This test creates a unique temporary customer, updates its tier and deletes only that record. Each statement commits separately under the default psql autocommit behavior.

```bash
docker compose exec -T postgres psql \
  -U cdc_user -d enterprise_db \
  -v ON_ERROR_STOP=1 <<'SQL'
INSERT INTO ecommerce.customers
    (email, first_name, last_name, phone, tier, total_spent)
VALUES
    ('cdc-test-' || uuid_generate_v4()::text || '@example.com',
     'CDC', 'Test', '555-0100', 'bronze', 100)
RETURNING id AS test_id \gset

UPDATE ecommerce.customers
SET tier = 'gold'
WHERE id = :'test_id'
RETURNING id, tier;

DELETE FROM ecommerce.customers
WHERE id = :'test_id'
RETURNING id;
SQL
```

The update and delete should each affect one row and print the same ID. Inspect `cdc.customers` in Kafka UI for operation codes `c`, `u` and `d`, correlated by the generated customer ID, and match the ID with the before/after details in the dashboard. The Python consumer logs the test email and tier. This connector enables delete tombstones. Kafka UI can show the null-valued record after a delete, and the dashboard skips it. Transaction metadata may increase the current dashboard's Reads counter; see limitations below.

### Generator and database checks

A separate check on a fresh PostgreSQL 16 instance loaded `postgres/init.sql` and confirmed the seed counts of 5 customers, 10 products and 10 inventory rows. It exercised all six generator functions and checked that the stored `order_items.total` matched `quantity × unit_price`. A customer insert, update and delete also produced the three corresponding rows in `ecommerce.cdc_metrics`.

The customer generator uses a fixed 15-character synthetic phone format to fit the database’s `VARCHAR(20)` field. A repeat test inserted 100 customers successfully with this format. These were database component tests. The Docker, Kafka and dashboard results above come from the local demo.

## Monitoring and verification

The project provides basic operational visibility through Kafka UI, connector status, Python logs and the live dashboard. PostgreSQL also includes a table-count function and a replication-slot status view:

```bash
docker compose exec postgres psql -U cdc_user -d enterprise_db \
  -c 'SELECT * FROM ecommerce.get_table_counts();'

docker compose exec postgres psql -U cdc_user -d enterprise_db \
  -c 'SELECT * FROM ecommerce.cdc_replication_status;'

docker compose exec postgres psql -U cdc_user -d enterprise_db \
  -c 'SELECT * FROM ecommerce.dashboard_metrics;'
```

The replication view exposes retained WAL information; its `lag_seconds` expression relies on standby replay time and is not a validated end-to-end CDC latency measurement. CDC tracking triggers are defined for customers, products, orders and inventory. A signals table is provisioned, but signal-driven workflows have not been tested. The audit log table is defined; comprehensive audit-log population is not implemented.

## Stop the project

```bash
docker compose down
```

This stops the containers without intentionally deleting the named Kafka volume or the PostgreSQL bind-mounted data directory. Avoid `docker compose down -v` if you want to preserve Kafka data. Do not delete `postgres_data/` unless you intentionally want to reset the database.

## Known limitations and future improvements

- **Dashboard statistics:** transaction metadata can be counted as snapshot reads because the dashboard defaults missing operation codes to `r`. Row-level INSERT, UPDATE and DELETE events were successfully demonstrated; aggregate reads and total counts should not be treated as exact row-change metrics.
- **Business data quality:** inventory `available` is not automatically recalculated from quantity and reserved stock, so low-stock alerts may be inaccurate. Decimal values are configured as doubles in Debezium; use exact decimal handling for financial workloads.
- **Reliability:** consumer offsets are automatically committed; processing failures can be skipped. Explicit acknowledgement, retry/dead-letter strategies, idempotent processing and restart/replay tests remain future work.
- **Observability:** dashboard counters are in memory and reset when its server restarts. Automated latency, recovery and consumer-lag alerting have not been implemented or validated.
- **Security:** development credentials are embedded in configuration, ports are published, Kafka uses plaintext, and PostgreSQL has local trust rules. The configured PII mask is not active in the connector's transform chain. Use synthetic data only; externalize secrets, restrict network access and implement authentication, TLS and effective masking before production use.
- **Scale and reproducibility:** Kafka is a single broker with replication factor one; no high-availability or load testing has been performed. Dependency lockfiles, pinned monitoring image versions and a clean-machine deployment test would improve reproducibility.
- **Testing:** manual end-to-end smoke tests passed. A dedicated automated integration suite and full control-plane/recovery tests remain future enhancements.

## Acknowledgements

This project was developed as a hands-on implementation inspired by [Yusuf Ganiyu's Change Data Capture tutorial](https://www.youtube.com/watch?v=seWB09D_pq0), with local integration, debugging and validation of the PostgreSQL, Debezium, Kafka and WebSocket workflow. See the original tutorial for its teaching material and source-code access terms.
