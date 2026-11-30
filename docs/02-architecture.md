# 02 Architecture

| | |
|---|---|
| **Status** | Draft v1.0 |
| **Related documents** | [Requirements](01-requirements.md), [Naming conventions](03-naming-conventions.md), [Tech stack and concepts](04-tech-stack-and-concepts.md) |

## 1. Principles

1. **Landing first.** Every source writes raw files to the landing zone first. Bronze reads only from landing, never from a source system.
2. **Immutable raw data.** Landing files are never edited, only added, so any load can be replayed.
3. **One layer, one purpose.** Landing stores raw files, Bronze stores raw records, Silver stores trusted records, Gold stores business models.
4. **Metadata driven.** A configuration table describes each source, so adding a source is a configuration change.
5. **Idempotent by design.** Re-running a load never creates duplicates.
6. **Environment parity.** Item names are identical in every environment, and only the workspace name changes.

## 2. End-to-end view

```mermaid
flowchart LR
  subgraph SRC[Sources]
    A1[Olist CSV files]
    A2[Order Management DB]
    A3[Finance JSON]
    A4[Partner Parquet]
    A5[Excel files]
    A6[REST APIs]
  end
  A7[Order and click events]
  SRC --> L[(Landing<br/>raw files)]
  L --> B[(Bronze<br/>Delta)]
  B --> S[(Silver<br/>Delta)]
  S --> G[(Gold<br/>star schema)]
  G --> M[Direct Lake<br/>semantic model]
  M --> P[Power BI reports]
  A7 --> ES[Eventstream]
  ES --> EH[Eventhouse<br/>KQL]
  EH --> RTD[Real-time dashboard]
  ES --> L
```

## 3. Layers

| Layer | Lakehouse | Format | Purpose | Key rules |
|---|---|---|---|---|
| Landing | `lh_landing` (Files only) | Raw CSV, JSON, Parquet, XLSX, XML | Exact copy of what the source delivered | No transformation, immutable, logged in `ctl_landing_log` |
| Bronze | `lh_bronze` | Delta | Raw records, loaded as-is | Append-only, adds `_source_system`, `_source_file`, `_ingest_ts`, `_batch_id` |
| Silver | `lh_silver` | Delta | Cleaned, typed, deduplicated, conformed | Data quality rules, quarantine, SCD Type 2 customers |
| Gold | `lh_gold` | Delta | Business-ready star schema and aggregates | Surrogate keys, optimized for Direct Lake |
| Serving | `lh_serving` (BI workspace) | Shortcuts | Read-only view of Gold for BI | No data copied |

### Landing folder pattern

```
Files/landing/<source_system>/<entity>/ingest_date=YYYY-MM-DD/<original_file_name>
```

Examples:

- `landing/olist_files/orders/ingest_date=2018-07-15/orders_2018-07-15.csv`
- `landing/oms_sql/customers/ingest_date=2018-07-15/customers_20180715T0500.parquet`
- `landing/fx_api/rates/ingest_date=2018-07-15/rates_20180715.json`
- `landing/events_stream/order_events/ingest_date=2018-07-15/hour=14/part-0001.json`

### Landing rules

1. Files are only added, never edited or overwritten. A re-delivery gets a new file name.
2. The raw format is kept. The exception is database extracts, which are written as Parquet to preserve data types.
3. No transformation of any kind happens in landing.
4. Every file is recorded in `ctl_landing_log` (source, entity, path, size, checksum, `landed_ts`, `status`). Bronze loads only files with status `landed`, then marks them `processed`.

## 4. Ingestion matrix

| # | Source | Landing format | Mode | Landing tool | Bronze table |
|---|---|---|---|---|---|
| 1 | Olist order files | CSV | Daily batch by `ingest_date` | Pipeline Copy | `brz_orders`, `brz_order_items`, `brz_payments`, `brz_reviews` |
| 2 | Order Management DB | Parquet | Incremental by `updated_at` watermark | Pipeline Copy | `brz_customers`, `brz_products`, `brz_sellers` |
| 3 | Finance settlement | Nested JSON | Daily batch | Pipeline Copy | `brz_settlement` |
| 4 | Partner product catalog | Parquet | Weekly full refresh | Pipeline Copy | `brz_catalog` |
| 5 | Marketing spend, seller onboarding | XLSX | Monthly | Pipeline Copy | `brz_marketing_spend`, `brz_seller_onboarding` |
| 6 | Brazil states and regions (IBGE API) | JSON | One-time plus monthly refresh | Pipeline REST | `brz_ref_geography` |
| 7 | Daily FX rates | JSON | Daily, incremental by date | Pipeline REST | `brz_fx_rates` |
| 8 | Carrier tracking (optional) | XML | Daily batch | Pipeline Copy | `brz_carrier_tracking` |
| 9 | Order lifecycle and click events | JSON | Real-time stream | Eventstream, Spark Structured Streaming | `brz_events` |
| 10 | Geolocation | CSV | One-time | Pipeline Copy | `brz_geolocation` |

## 5. Real-time design

```mermaid
flowchart LR
  SIM[Python event simulator] --> ES[Eventstream<br/>custom endpoint]
  ES --> EH[Eventhouse<br/>KQL database]
  EH --> RTD[Real-time dashboard]
  EH --> ACT[Activator alerts]
  ES --> SPK1[Spark Structured Streaming]
  SPK1 --> LND[Landing<br/>raw JSON files]
  LND --> SPK2[Spark Structured Streaming<br/>file source]
  SPK2 --> BRZ[Bronze brz_events]
```

| Path | Destination | Latency | Used for |
|---|---|---|---|
| Hot | Eventhouse (KQL database) | Seconds | Live order and payment dashboard, alerts |
| Cold | Landing JSON files, then Bronze Delta | About one minute | History, replay, joins with batch data in Silver and Gold |

**Event schema (JSON):** `event_id`, `event_type`, `order_id`, `customer_id`, `product_id`, `event_ts`, `device`, `amount`, `status`.
**Event types:** `page_view`, `add_to_cart`, `order_placed`, `payment_success`, `payment_failed`, `shipped`, `delivered`.

Late and duplicate events are expected. Silver deduplicates on `event_id` and uses an event-time watermark.

## 6. Silver and Gold design

### Silver

| Table | Notes |
|---|---|
| `slv_orders`, `slv_order_items`, `slv_payments`, `slv_reviews` | Deduplicated on business key, typed, validated |
| `slv_customer` | SCD Type 2: `valid_from`, `valid_to`, `is_current`, business key `customer_unique_id` |
| `slv_products`, `slv_sellers` | SCD Type 1 with change log |
| `slv_geography` | One row per zip prefix |
| `dq_quarantine`, `dq_results` | Rejected rows and rule outcomes per run |

### Gold (star schema)

| Table | Grain |
|---|---|
| `dim_customer` | One row per customer version (SCD Type 2) |
| `dim_product`, `dim_seller`, `dim_geography`, `dim_date` | One row per entity or per day |
| `fact_orders` | One row per order |
| `fact_order_items` | One row per order item |
| `fact_payments` | One row per payment |
| `fact_reviews` | One row per review |
| `agg_daily_sales` | Day by state |
| `recon_payments` | Day-level match between Gold and settlement |

## 7. Expected volumes (design targets)

The counts below are targets for the generated data. Replace the empty cells with actual counts from your runs.

| Table | Expected rows | Actual |
|---|---|---|
| `brz_orders` | about 100K (source plus about 1% injected duplicates) | |
| `brz_order_items` | about 114K | |
| `brz_payments` | about 105K | |
| `brz_geolocation` | about 1.0M | |
| `brz_events` | about 400K | |
| `slv_orders` | about 98K | |
| `slv_order_items` | about 111K | |
| `slv_customer` | about 101K (96K customers plus about 4.8K new versions) | |
| `dq_quarantine` | about 4K to 5K | |
| `dim_customer` | about 101K | |
| `fact_order_items` | about 111K | |
| `agg_daily_sales` | about 15K to 19K | |

## 8. Orchestration

- **Master pipeline** `pl_master_daily_load` runs the layers in order, scheduled daily at 5:00 AM.
- **Child pipelines** follow `pl_ingest_<source>_<entity>`, driven by a config table (source, format, connector, watermark column, target table, load type).
- Retry policy on each activity, and failure notification through Teams or email.
- Each run writes to `audit_pipeline_runs`.

## 9. Environments and workspaces

```mermaid
flowchart TB
  GH[GitHub repo<br/>branches dev and main] --> DEV
  subgraph ENG[Engineering]
    DEV[ws-meridian-dev] --> TEST[ws-meridian-test] --> PROD[ws-meridian-prod]
  end
  subgraph BI[BI]
    BDEV[ws-meridian-bi-dev] --> BTEST[ws-meridian-bi-test] --> BPROD[ws-meridian-bi-prod]
  end
  DEV -. Gold shortcuts .-> BDEV
  TEST -. Gold shortcuts .-> BTEST
  PROD -. Gold shortcuts .-> BPROD
```

| Workspace type | Contents |
|---|---|
| Engineering | `lh_landing`, `lh_bronze`, `lh_silver`, `lh_gold`, pipelines, notebooks, Eventstream, Eventhouse |
| BI | `lh_serving` (shortcuts to Gold), semantic model `sm_meridian_sales`, reports, real-time dashboard |

Dev is connected to the `dev` branch (folder `fabric`), the BI dev workspace to folder `fabric-bi`. Test and Prod are populated through deployment pipelines.

## 10. Security

| Area | Approach |
|---|---|
| Access | Workspace roles. Engineers in engineering workspaces, report authors only in BI workspaces |
| Data exposure | BI users see Gold only, through shortcuts |
| Row-level security | Roles by region in the semantic model |
| PII | Masked or excluded in Gold |
| Secrets | Stored in connections or a vault, never in notebooks or Git |

## 11. Observability

- `audit_pipeline_runs`: one row per pipeline and table per run (status, rows read and written, duration)
- `ctl_landing_log`: file-level status
- `dq_results`: rule outcomes per run
- Fabric Monitoring hub for run history
- Alerts for pipeline failures and for spikes in failed payments

## 12. Design decisions

| Decision | Alternatives considered | Rationale |
|---|---|---|
| Landing zone before Bronze | Load sources straight into Bronze | Replayability, audit trail, decoupling from source availability |
| One lakehouse per layer | One lakehouse with schemas | Stronger access control and clearer lineage |
| Delta format everywhere after landing | Plain Parquet | ACID transactions, `MERGE`, time travel |
| Watermark-based copy for the database | Fabric Mirroring | Mirroring gives current state only and bypasses landing, while SCD Type 2 needs change history |
| Excel copied as a file | Dataflow Gen2 | Dataflow writes tables directly and would bypass landing |
| Eventstream for the hot path, Spark Structured Streaming for the cold path | Eventstream to Lakehouse only | Shows both tools, and keeps the landing-first rule for streaming data |
| SCD Type 2 for customers, Type 1 for products | Type 2 everywhere | Customer location at order time matters, product category corrections do not |
| Separate BI workspaces | One workspace per environment | Least privilege and independent release cycles |
| Direct Lake semantic model | Import mode | No data copy, always current, fits Delta tables |
