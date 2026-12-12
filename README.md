# Data Pipelines Platform

A cloud-native stack demonstrating the integration of open-source data engineering tools. One operational source database feeds **three independent, parallel pipelines**: a real-time CDC mirror, a batch analytical warehouse, and an Iceberg lakehouse — topped with an AI data assistant that answers natural-language questions against all of them.

## Architecture

![Architecture Diagram](docs/images/architecture.png)

📄 The full design rationale is in the accompanying paper: [Data to Analytics Pipeline — Proof of Concept](https://github.com/kalluripradeep/modern-etl-stack/raw/main/docs/Data-to-Analytics-Pipeline-POC.pdf) (downloads the PDF)

📊 The accompanying slide deck: [Cloud Native Data Pipeline Platforms for AI](https://github.com/kalluripradeep/modern-etl-stack/raw/main/docs/Cloud-Native-Data-Pipeline-Platforms-for-AI-Deck.pdf) (downloads the PDF)

```text
                         ┌──► PIPE 3 · Real-Time Analytics (seconds)
                         │     WAL → Debezium → Kafka → ClickHouse mirror.* (column store)
                         │
 postgres-source ────────┼──► PIPE 1 · Analytical Warehouse (batch)
  (operational DB,       │     Airflow ingest → postgres-dest raw.* → dbt → int.* → prs.v_*
   transactions)         │                   └─► SeaweedFS bronze/ (parquet)
                         │                              │
                         └──────────────────────────────┴──► PIPE 2 · Lakehouse (batch, big data)
                                                             Spark → Iceberg tables (silver, SeaweedFS)
                                                             queried via Trino
```

One destination per pipeline, each matched to an access pattern: the source Postgres stays the transactional system of record; Pipe 1 delivers tested batch marts in Postgres; Pipe 2 delivers big historical data in Iceberg via Trino; Pipe 3 delivers real-time analytics in ClickHouse.

All three pipelines run in parallel from the same source. Pipes 1 and 3 are fully independent; Pipe 2 consumes the bronze parquet produced by Pipe 1's ingestion DAG.

## Data Pipelines

### 1. Analytical Warehouse — Batch Analysis

Airflow extracts snapshots from the operational database in chunked micro-batches, lands them in the `raw` schema of the destination warehouse, and dbt transforms them into cleaned (`int`) and presentation (`prs`) layers. Best for business reporting, BI tools, and any workload where daily freshness is enough. Simple to deploy and debug, minimal infrastructure.

### 2. Lakehouse — Big Historical Data, Many Query Engines

The same ingestion run writes parquet files to SeaweedFS (bronze). Spark jobs clean and MERGE them into **Apache Iceberg** tables (silver), and **Trino** exposes those tables over ANSI SQL (`iceberg.lake.*`) to BI tools, notebooks, and the AI assistant. The Iceberg catalog is a JDBC catalog stored in the destination Postgres, so Spark and Trino always see the same tables. On Kubernetes, Trino is deployed via the official Helm chart (coordinator plus workers — scale with `server.workers` in `k8s/trino/helm-values.yaml`). Designed for data volumes that would be too expensive to keep in an operational database.

### 3. Real-Time Analytics — Streaming CDC into ClickHouse

Debezium captures every insert/update/delete from the source WAL into Kafka, and **ClickHouse** consumes the topics with its built-in Kafka engine, materializing them into columnar tables (query the `mirror.*_current` views). Seconds-level freshness for live dashboards and operational monitoring, without touching the source database's performance. Kafka in the middle buys durability and replay — the mirror can be rebuilt from the retained log — and lets future consumers subscribe to the same change stream without adding replication slots on the source.

### AI Data Assistant

A Next.js dashboard with an agentic analyst: it introspects the schemas of all three stores, runs read-only SQL with automatic error-retry, and answers in plain language. Runs in demo mode without an API key; add an Anthropic API key to enable it, and set `DASHBOARD_AUTH_PASSWORD` to require a login.

Which engine answers is not the model's guess. Each store's freshness is measured per request against the SLA it declares, and one outside its SLA is withheld rather than offered — the assistant used to pick from adjectives in its prompt, and #188 and #225 both caught that being confidently wrong. Columns classified `pii` or `phi` in the data contract are refused by the database itself, not filtered in the application, and every answer emits a provenance line taken from the queries that ran.

**[docs/GOVERNANCE.md](docs/GOVERNANCE.md)** is the full account — what is enforced, what is only recorded, and where it does not reach. `GET /api/catalog` serves the dbt test results and the lineage graph as JSON, behind the dashboard's auth.

### dbt MCP Server

The transformation layer is exposed over the **Model Context Protocol** by
[dbt-mcp](https://docs.getdbt.com/docs/dbt-ai/about-mcp), dbt Labs' own server,
so an assistant can *operate* dbt — run, build, test, compile, inspect lineage,
generate model YAML — rather than only read the tables dbt produced.

```bash
make mcp-dbt      # checks prerequisites, prints the client config
```

It is intentionally not vendored. A copy lived in this repository until #70
deleted 469 files that nothing consumed — no image build, no manifest, no
import. It is a published package, so `uvx dbt-mcp` fetches it and the repo
only owns the wiring.

**Two flags matter more than the rest.** Semantic Layer, Discovery, Admin API
and SQL tools all require a dbt Cloud account (`DBT_HOST`, `DBT_TOKEN`,
`DBT_PROD_ENV_ID`…). Left enabled against dbt Core they are still advertised
and fail on the first call: 49 tools of which roughly 30 are dead. Disabling
them leaves **16 that all work**. `DISABLE_DBT_CODEGEN` is inverted — it
defaults to true, so codegen has to be switched on.

| Group | Works on dbt Core | Tools |
|---|---|---|
| dbt CLI | yes | `run`, `build`, `test`, `compile`, `parse`, `list`, `docs`, `clone`, `show` |
| Codegen | yes, once enabled | `generate_model_yaml`, `generate_source`, `generate_staging_model` |
| Dev lineage / docs | yes | `get_lineage_dev`, `get_node_details_dev`, `search_product_docs` |
| Semantic Layer, Discovery, Admin API, SQL | **no — dbt Cloud** | `query_metrics`, `get_model_health`, `execute_sql`, `text_to_sql`, … |

**Scope.** `show` runs SQL via `dbt show --inline` against the dbt target, so it
reaches the **warehouse only**. The Iceberg lakehouse and the ClickHouse mirror
are invisible to dbt, and therefore to dbt-mcp — for those, query Trino and
ClickHouse directly, or use the AI dashboard, which talks to all three.

**A working `dbt` is the one real prerequisite,** and `make mcp-dbt` checks it
by running it rather than by finding it on `PATH`. An editable install from a
source checkout can be present and still fail on import, in which case every
dbt-mcp tool returns a Python traceback that reads like an MCP fault. If you
need a clean one, pin it — an unpinned `pip install dbt-core` can resolve to a
2.0 pre-release that ships no `dbt` console script at all:

```bash
python -m venv .venv-dbt
.venv-dbt/bin/pip install 'dbt-core==1.9.*' 'dbt-postgres==1.9.*'
DBT_PATH=$PWD/.venv-dbt/bin/dbt make mcp-dbt
```

## Adding a Source Table

Tables are defined once in [`airflow/dags/config/pipelines.yml`](airflow/dags/config/pipelines.yml) — the single source of truth. The ingestion DAG reads it directly; the ClickHouse mirror schema and Debezium connector are generated from it:

```bash
# 1. Add the table to airflow/dags/config/pipelines.yml
# 2. Regenerate the derived artifacts
make generate
```

CI fails if the generated files drift from the manifest, so they can never silently diverge.

### Bringing your own source tables

To point the platform at tables from an existing Postgres, add a block per table to the manifest (primary key, columns with their Postgres types, and the columns an upsert overwrites), then `make generate`.

**What the manifest edit gives you:** your table is ingested into the warehouse (`raw.*_source`) and the lake (SeaweedFS bronze), and gets a full live ClickHouse mirror (`mirror.*_current`) — no code. Curated marts (dbt `int`/`prs`) and Iceberg silver tables on top are business logic you write, since transformations are specific to your data.

Two more things to know:

- **Supported column types.** The generator maps `BIGINT`, `INTEGER`, `SMALLINT`, `BOOLEAN`, `REAL`, `DOUBLE PRECISION`, `NUMERIC(p,s)`, `DATE`, `TIMESTAMP`, `TEXT`, `VARCHAR`, `CHAR`, `UUID`, `JSON`, and `JSONB` to ClickHouse. `UUID`/`JSON`/`JSONB` are stored as `String` in the mirror; `NUMERIC` becomes an exact `Decimal`. An unlisted type fails fast at manifest load — add it to `_PG_TO_CLICKHOUSE` in [`pipeline_config.py`](airflow/dags/pipeline_config.py) or declare the column as `TEXT`.
- **Incremental & real-time prerequisites.** For incremental batch loads, give each table a `cursor_column` (a monotonically increasing `updated_at`); omit it and every run does a full re-extract. For the real-time CDC mirror (Pipe 3), the source Postgres needs `wal_level=logical` plus a replication slot — the bundled `postgres-source` is already configured this way, but an existing production database must be set up for logical replication first.

## Observability

Prometheus scrapes Airflow (via statsd), Kafka consumer lag (kafka-exporter), SeaweedFS, node metrics, and the dashboard's own `/api/metrics` as the `etl-governance` job. Two Grafana dashboards are provisioned: **Data Platform Health** (pipeline runs, CDC lag, source freshness, a daily-revenue anomaly z-score) and **Governance and Trust** (store freshness against SLA, stores withheld, queries by outcome with `denied` kept separate from `error`, dbt pass rate per table). Alertmanager routes five alert rules (DAG failures, import errors, CDC lag, stale sources, revenue anomalies) — add a Slack/email receiver in `monitoring/alertmanager.yml` to deliver them.

`docs/BENCHMARKING.md` records what the platform was actually measured at, on the cluster rather than on a laptop, and which theories the measurements refuted.

`docs/IMPROVEMENTS-2026-12.md` is a short account of eleven changes merged in late 2026 — a warehouse parallelising onto a single core, and four defects the governance layer only revealed when it was first run against a live stack. Both strands are the same story: code that passed its tests for months and was wrong the first time anyone read its output.

| Service | Local URL |
|---|---|
| Grafana dashboards | <http://localhost:3000> |
| Prometheus | <http://localhost:9090> |
| Alertmanager | <http://localhost:9095> |

## Database Schema Structure

The destination warehouse (`destdb`) is strictly organized:

- **`raw`:** batch snapshots straight from the source (`*_source` tables).
- **`int`:** cleaned, deduplicated integration layer (`*_clean` tables).
- **`gold`:** dimensional star schema for analytics and BI (see below).
- **`prs`:** presentation views for simple headline metrics (`prs.v_daily_revenue`, …).
- **`iceberg_catalog`:** Iceberg JDBC catalog metadata (managed by Spark/Trino — do not touch).

### Gold layer — star schema

`gold` is the layer BI tools and the AI assistant should query. One fact surrounded by conformed dimensions:

```text
      dim_customer          dim_date
            \                 /
             \               /
              fact_order_items          ← grain: one order line item
             /
            /
      dim_product
```

| Model | Grain | Notes |
|---|---|---|
| `fact_order_items` | one row per order line | Measures `quantity`, `unit_price`, `line_amount`. `order_id` is kept as a degenerate dimension. |
| `dim_customer` | one row per customer | Keyed on the natural `customer_id`. |
| `dim_product` | one row per product | `list_price` is the catalogue price; the price charged lives on the fact. |
| `dim_date` | one row per calendar day | Built from the observed order range. |

Measures are additive at every level, so order totals are `sum(line_amount)` grouped by `order_id`, and dbt `relationships` tests enforce that every fact row resolves to a row in each dimension.

```sql
select d.calendar_year, d.month_name, p.category, sum(f.line_amount) as revenue
from gold.fact_order_items as f
inner join gold.dim_date    as d on f.order_date_day = d.date_day
inner join gold.dim_product as p on f.product_id     = p.product_id
where f.order_status <> 'cancelled'
group by 1, 2, 3
order by revenue desc;
```

## Technology Stack

| Layer | Component |
|---|---|
| **Orchestration** | Apache Airflow 3.3 |
| **CDC / Streaming** | Debezium 2.5 & Apache Kafka (KRaft) |
| **Object Storage** | SeaweedFS (S3-compatible) |
| **Warehouse Transformation** | dbt-core (incremental models + tests) |
| **Batch Compute** | Apache Spark 3.5 & Apache Iceberg 1.4 |
| **Lakehouse Query Engine** | Trino |
| **Row Warehouse / Mirror** | PostgreSQL 15 |
| **Columnar Mirror** | ClickHouse 25.3 |
| **AI Assistant** | Next.js + Claude (agentic SQL over all stores) |
| **Monitoring & alerting** | Prometheus, Grafana & Alertmanager |

## Quick Start

```bash
# 1. Initialize environment variables (edit passwords as needed)
cp .env.example .env

# 2. Spin up containers
make up

# 3. Wait ~60 seconds for services to become healthy, then seed data
make seed

# 4. Register the Debezium CDC connector
make register-connector
```

Kubernetes: `bash k8s/generate-secrets.sh && bash k8s/deploy.sh` (see [DEPLOY_GUIDE.md](DEPLOY_GUIDE.md)).

## Service Access URLs

| Service | Local URL | Credentials (from `.env`) |
|---|---|---|
| **Airflow UI** | <http://localhost:8080> | admin / admin |
| **AI Dashboard** | <http://localhost:3001> *(started by `make up`; 3000 is Grafana's)* | open unless `DASHBOARD_AUTH_PASSWORD` set |
| **Trino UI** | <http://localhost:8082> | any username |
| **ClickHouse** | <http://localhost:8123> | `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD` |
| **SeaweedFS Console** | <http://localhost:9001> | `SEAWEEDFS_ROOT_USER` / `SEAWEEDFS_ROOT_PASSWORD` |
| **Kafka UI** | <http://localhost:8001> | `KAFKA_UI_USER` / `KAFKA_UI_PASSWORD` |
| **Spark Master** | <http://localhost:8081> | — |
| **Grafana** | <http://localhost:3000> *(compose)* | `GRAFANA_ADMIN_USER` / password |

## Orchestration & Pipeline Details

### Airflow DAGs

1. **`ingest_source_to_bronze`** *(The Ingestion Engine)*
   - Extracts every source table in chunks; loads **Postgres `raw`** (warehouse) and **SeaweedFS `bronze`** (lakehouse) in the same pass.
   - Triggers the dbt task group and the Spark DAG when done.
2. **`dbt_transformations`** *(Cosmos task group)*
   - Cleans `raw` into `int`, builds `prs` views, runs all dbt tests.
3. **`spark_transform_silver`** *(The Lakehouse Engine)*
   - Spark MERGEs bronze parquet into Iceberg tables (`iceberg.lake.*`).
4. **`iceberg_maintenance`** *(Storage reclamation)*
   - Daily at 00:00 UTC, on its own schedule rather than inside the silver DAG.
   - Expires snapshots and removes orphan files every run; compacts on Sundays.
   - Separate so that "did maintenance run today" is one DAG run with a state — it used to be a task gated on the hour, which skipped 23 times a day and logged success each time.

### Querying the lakehouse

```sql
-- via Trino (http://localhost:8082, any user)
SELECT status, count(*), sum(total_amount)
FROM iceberg.lake.orders
GROUP BY status;
```

### Querying the columnar mirror

```sql
-- via ClickHouse (http://localhost:8123)
SELECT status, count() FROM mirror.orders_current GROUP BY status;
```

## Project Operations

```bash
make up                  # Start infrastructure
make down                # Tear down infrastructure
make logs                # Tail aggregated container logs
make ps                  # Service health check
make seed                # Generate sample source data
make register-connector  # Initialize Debezium CDC connector
```

## Storage Growth

Every layer here writes continuously, and most of it is bounded by something
that has to be asked for rather than assumed. The non-obvious one is Iceberg.

### Compaction does not reclaim space — expiry does

Iceberg is copy-on-write. `rewrite_data_files` (compaction) merges small files
into larger ones by **writing new files**; the old ones stay, because earlier
snapshots still reference them. Iceberg keeps every snapshot until told
otherwise, so compaction on its own *increases* storage. Running maintenance
more often makes the problem worse, not better.

Two procedures actually release space, and both are in
`spark/jobs/iceberg_maintenance.py`:

| Procedure | What it does |
|---|---|
| `expire_snapshots` | Drops snapshots past the retention window, so the files they held become unreferenced |
| `remove_orphan_files` | Deletes files no snapshot references — typically left by a write that failed partway |

Because expiry is cheap and compaction is expensive, they run on different
cadences: **expiry every day, compaction on Sundays**. The job picks its mode
from the day of the week; the `iceberg_maintenance` DAG only decides how often
it is invoked. Waiting a week to release disk is enough to fill a modest node.

The retention window is a disk budget rather than a preference. The transforms
use `MERGE INTO`, and Iceberg's default copy-on-write rewrites every data file
holding a matched row — on a small dimension that is the whole table, every
run. So each run leaves a complete generation behind and the window decides how
many are kept: hourly against seven days is roughly 168 of them. One catch-up
run expired 2208 data files from a fifty-row table before the window was cut to
two days.

### What else is bounded, and where

| Data | Bound | Set in |
|---|---|---|
| Bronze parquet | 7 days, `BRONZE_RETENTION_DAYS` | `prune_bronze` task in the ingest DAG |
| Iceberg snapshots | 2 days, `ICEBERG_RETENTION_DAYS`, keep last 5 | `iceberg_maintenance.py` |
| Prometheus TSDB | 2GB, whichever of size/time hits first | `k8s/monitoring/prometheus.yaml` |
| Spark worker dirs | 24h TTL, swept every 30 min | `SPARK_WORKER_OPTS` in the worker manifest |
| Docker build layers | pruned after each build | `k8s/deploy.sh` |

On a single-node cluster the PersistentVolumes are the node's disk, so any of
these growing without limit eventually stops pods being scheduled at all —
see the DiskPressure section in [DEPLOY_GUIDE.md](DEPLOY_GUIDE.md) for what
that looks like and how to recover.

## Security Notes

- The AI dashboard executes only single read-only SELECT statements, over a SELECT-only database role, behind optional HTTP Basic Auth.
- Kafka UI and Grafana require logins; SeaweedFS and ClickHouse use credentials from `.env` / `etl-secrets`.
- For Kubernetes, generate non-default credentials with `bash k8s/generate-secrets.sh` before deploying.
