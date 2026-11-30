# 01 Requirements

| | |
|---|---|
| **Project** | E-commerce Data Platform on Microsoft Fabric |
| **Client** | Meridian Retail (fictional) |
| **Document status** | Draft v1.0 |
| **Related documents** | [Architecture](02-architecture.md), [Naming conventions](03-naming-conventions.md), [Tech stack and concepts](04-tech-stack-and-concepts.md) |

## 1. Background

Meridian Retail is a large online marketplace with millions of orders a year, many independent
sellers and customers across regions. Data lives in several operational systems that do not talk to
each other.

### Problem statement

- Reports take days to produce.
- Numbers differ between teams (sales, finance, operations).
- Nobody trusts the data, and there is no history of how customer and product attributes changed.
- There is no near real-time view of orders and payments.

### Goal

Build one governed, documented and automated **lakehouse on Microsoft Fabric** that ingests data
from all sources, assures its quality, and serves trusted analytics to business users.

## 2. Stakeholders

| Stakeholder | Interest |
|---|---|
| Executive team | Daily sales dashboard, trusted headline numbers |
| Finance | Payments that reconcile with the source system |
| Operations | Delivery delays, cancellations, live order and payment monitoring |
| Marketing | Customer 360, repeat purchase and lifetime value, marketing spend |
| Seller management | Seller performance and ratings |
| Data and IT team | Maintainable, monitored, secure, version-controlled pipelines |

## 3. Business requirements

| ID | Requirement | Success measure |
|---|---|---|
| BR-1 | Daily sales dashboard by region, category and seller | Ready by 7:00 AM every day |
| BR-2 | Customer 360: lifetime value, repeat rate, location at the time of each order | Any order shows the address valid on its date |
| BR-3 | Seller performance: delivery delays, cancellations, ratings | One report page per seller metric |
| BR-4 | Finance reconciliation: lakehouse payments match the settlement system | Daily match rate reported, mismatches listed |
| BR-5 | Full history of changes to customer and product attributes | Change history queryable, no overwrites |
| BR-6 | Near real-time view of order and payment events | Events visible within seconds |

## 4. Functional requirements

| ID | Requirement | Related BR |
|---|---|---|
| FR-1 | Ingest data from files (CSV, JSON, Parquet, Excel, XML), a relational database, REST APIs and an event stream | All |
| FR-2 | Land all raw data in a landing zone first, unchanged, in its original format | All |
| FR-3 | Load incrementally and idempotently, so a re-run never creates duplicates | BR-1 |
| FR-4 | Keep every source record in Bronze with ingestion metadata | BR-5 |
| FR-5 | Clean, deduplicate, type and conform data in Silver | BR-1, BR-3 |
| FR-6 | Track history of customer addresses with SCD Type 2 | BR-2, BR-5 |
| FR-7 | Overwrite product attribute corrections (SCD Type 1), and log the change | BR-5 |
| FR-8 | Apply data quality rules and send failing records to quarantine tables | BR-4 |
| FR-9 | Publish a star schema in Gold with conformed dimensions | BR-1 to BR-3 |
| FR-10 | Reconcile payments between Gold and the finance settlement feed | BR-4 |
| FR-11 | Process streaming events through a hot path (seconds) and a cold path (history) | BR-6 |
| FR-12 | Serve data through a Direct Lake semantic model and Power BI reports | BR-1 to BR-4 |
| FR-13 | Raise an alert when a pipeline fails or a data quality threshold is breached | All |

## 5. Non-functional requirements

| ID | Category | Requirement |
|---|---|---|
| NFR-1 | Reliability | Pipelines retry on transient failures and are safe to re-run |
| NFR-2 | Timeliness | Daily load completes before 7:00 AM, streaming latency in seconds |
| NFR-3 | Data quality | Every load records rule results, and failures are traceable to the source file |
| NFR-4 | Security | Role-based access by workspace, row-level security by region, PII masked outside engineering |
| NFR-5 | Auditability | Every table row carries its source file and load batch, and every run is logged |
| NFR-6 | Maintainability | Metadata-driven pipelines, so a new source is added with configuration rather than new code |
| NFR-7 | Release management | All code in Git, promotion through Dev, Test and Prod |
| NFR-8 | Performance | Gold tables optimized for Direct Lake, with compacted files |
| NFR-9 | Cost control | Streaming workloads run in scheduled windows on trial capacity |

## 6. Data requirements

| Area | Requirement |
|---|---|
| Sources | Olist CSV files, Order Management database, finance settlement JSON, partner catalog Parquet, Excel files, public REST APIs, carrier XML (optional), event stream |
| Volume (design target) | About 100,000 orders, 112,000 order items, 33,000 products, 3,000 sellers, 1,000,000 geolocation rows, about 400,000 streaming events |
| History | Customer address changes tracked from the first load |
| Retention | Raw landing files kept in full to allow replay |

## 7. Data quality requirements

| Rule type | Example |
|---|---|
| Completeness | `order_id`, `customer_id` must not be null |
| Uniqueness | One current row per business key in Silver |
| Validity | Price and freight not negative, status in the allowed list |
| Consistency | Delivery date not earlier than purchase date |
| Referential integrity | Every order item references a valid order, product and seller |
| Reconciliation | Daily payment totals match the settlement feed |

Failing rows go to a quarantine table with the rule name and source file, and are never silently dropped.

## 8. Assumptions and constraints

- Microsoft Fabric trial capacity is the only compute available.
- The source data is a public dataset extended with synthetic feeds, so no real personal data is processed.
- Meridian Retail is fictional, and its requirements are written to mirror a realistic engagement.

## 9. Out of scope

- Machine learning and forecasting
- Customer-facing applications
- Production-grade disaster recovery and multi-region deployment

## 10. Success criteria

- [ ] Every source in the ingestion matrix lands in the landing zone and loads to Bronze
- [ ] Re-running any pipeline for the same day leaves row counts unchanged
- [ ] Customer address history is correct for a sampled set of orders
- [ ] Data quality results are visible for every run, with rejected rows in quarantine
- [ ] Payments reconcile, and the daily match rate is reported
- [ ] Streaming events appear on the live dashboard within seconds
- [ ] Power BI reports are served from the Direct Lake model
- [ ] A change deployed from Dev reaches Prod through the deployment pipeline
- [ ] The repository documents every design decision
