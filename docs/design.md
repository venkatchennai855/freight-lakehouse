# Freight Lakehouse: design

Status: version 1 is complete. The on-time delivery dashboard was added after it.

## 1. What this project shows

A metadata-driven Lakehouse pipeline on Databricks. It ingests nested XML, JSON events and a change feed for a fictional freight company, keeps history, isolates bad records and serves a small star schema.

A reviewer should be able to confirm four claims from the code:

| Claim | Evidence in the repo |
|---|---|
| Ingestion is metadata-driven | A fourth source is added with a config file and no change to ingestion code |
| History is correct | A shipment reports the customer details that applied when it was booked |
| Bad data is handled | Every generated defect is accounted for in a quarantine table or by deduplication |
| The code is tested | Transformations are plain functions with unit tests that run in GitHub Actions |

All data is synthetic, and all code is written from scratch for this repo.

## 2. Architecture

```mermaid
flowchart LR
    G[Data generator] --> V[(Landing volume)]
    C[Source configs] --> B
    V --> B[Bronze<br/>raw, append-only]
    B --> S[Silver<br/>validated, deduplicated]
    B --> Q[Quarantine<br/>failed rows and reasons]
    S --> H[Customer history<br/>SCD Type 2]
    S --> D[Gold<br/>star schema]
    H --> D
```

One Lakeflow Spark Declarative Pipeline runs every layer on serverless compute. A Lakeflow Job runs the pipeline, then a reconciliation check.

## 3. Sources

| Source | Format | Behaviour to handle |
|---|---|---|
| `shipments` | Nested XML: manifest > shipment > stops, packages | Repeating elements, optional fields, corrected manifests sent again |
| `tracking_events` | JSON lines | Duplicate, late and out-of-order events |
| `customers` | JSON change feed: insert, update, delete | History, deletes, changes arriving out of order |
| `carriers` (added in milestone 4) | CSV | Proves that a new source needs only config |

### Data generator

The generator takes a seed, so the same input always produces the same files. It also writes an **answer key** with the number of valid rows, duplicates and each type of defect. The reconciliation check compares the pipeline output with that key.

## 4. Metadata-driven ingestion

Each source has one YAML file. A single module reads the configs and creates one bronze streaming table per source using Auto Loader.

```yaml
name: shipments
format: xml
path: shipments/
reader_options:
  rowTag: manifest
schema_file: shipments.ddl
target: shipments_raw
```

- `rowTag` is `manifest`, not `shipment`. Splitting on `shipment` would lose the manifest-level fields, such as its ID and creation time.
- Schemas are explicit. Unexpected fields go to a rescued-data column instead of being dropped silently.
- Every bronze row records its source file and ingestion time.
- Configs are validated on load, so a typo fails early with a clear message.

Config covers **ingestion only**. Business logic stays in Python, because pushing it into YAML makes it harder to read and test.

## 5. Tables

| Layer | Table | Type | Notes |
|---|---|---|---|
| Bronze | `shipments_raw`, `tracking_events_raw`, `customers_raw` | Streaming tables | Generated from config |
| Silver | `shipments` | Streaming table, Auto CDC Type 1 | Latest version per shipment, ordered by manifest creation time |
| Silver | `shipment_stops`, `shipment_packages` | Materialized views | Exploded from the current `shipments` rows |
| Silver | `tracking_events` | Streaming table, Auto CDC Type 1 | One row per event ID |
| Silver | `customers_history` | Streaming table, Auto CDC Type 2 | One row per customer version |
| Silver | `<source>_quarantine` | Streaming tables | Original row plus the rules it failed |
| Gold | `dim_customer`, `dim_date` | Materialized views | |
| Gold | `fact_shipment` | Materialized view | One row per shipment |
| Gold | `daily_lane_performance` | Materialized view | On-time rate by date, origin, destination and service level |

### Decisions worth explaining

**Stops and packages come from the current shipment row.** If they were loaded separately, a corrected manifest that removes a package would leave the old package behind.

**Facts join to customer history as of the booking time.** The match is `booked_at >= __START_AT` and `booked_at < __END_AT`, where an empty end date means current. A shipment booked before a customer's first known version uses that first version and is flagged, so it isn't dropped. A shipment with no applicable version, such as one booked after the customer was deleted, is kept with an empty customer key and flagged.

**Rules produce reasons, not just drops.** Each validation adds a list of failed rules to the row. Valid rows continue and the rest go to quarantine. Pipeline expectations record the same rules as metrics.

**The dashboard shows overdue shipments next to the on-time rate.** The rate covers delivered shipments, so a shipment that never arrives would not lower it. "Overdue" is measured against the latest delivery in the data, not today's date, because the data covers a fixed period.

## 6. Repo structure

```text
freight-lakehouse/
├── README.md                      # Overview, diagram, results, how to run
├── LICENSE                        # MIT
├── databricks.yml                 # Bundle: dev, replay, qa and prod targets
├── pyproject.toml
├── .github/workflows/ci.yml       # Lint, unit tests, QA and production deployment
├── docs/
│   ├── design.md
│   └── images/
├── dashboards/
│   └── on_time_delivery.lvdash.json
├── resources/
│   ├── freight.pipeline.yml
│   ├── freight.job.yml
│   ├── on_time_delivery.dashboard.yml
│   └── storage.yml                # Schemas and landing volume
├── scripts/
│   ├── check_late_arrivals.sh
│   └── check_qa.sh            # Rebuilds QA and checks the results
├── src/freight/
│   ├── config/
│   │   ├── loader.py              # Reads and validates source configs
│   │   ├── sources/*.yml
│   │   └── schemas/*.ddl
│   ├── transforms/                # Plain DataFrame functions, no pipeline imports
│   │   ├── shipments.py
│   │   ├── tracking.py
│   │   ├── customers.py
│   │   ├── quality.py
│   │   └── gold.py
│   ├── pipeline/                  # Thin pipeline definitions that call transforms
│   │   ├── bronze.py
│   │   ├── silver_*.py
│   │   └── gold_*.py
│   ├── generator/                 # Synthetic data and answer key
│   └── reconcile.py
└── tests/
    ├── unit/
    └── fixtures/                  # Small hand-written XML and JSON files
```

Keeping `transforms/` free of pipeline imports means the logic can be tested with ordinary PySpark, without a Databricks workspace.

## 7. Testing

| Level | Covers | Runs |
|---|---|---|
| Unit | XML flattening, validation rules, as-of join, config validation, generator repeatability, every dashboard query | Every push, in GitHub Actions |
| Reconciliation | Row counts and defects against the answer key | After each pipeline run, on Databricks |
| QA | A clean deployment, a full pipeline run and reconciliation | Every push to `main`, before production can be approved |
| Late arrivals | Older files loaded in a second run give the same silver and gold tables | `scripts/check_late_arrivals.sh`, on a temporary `replay` target |
| Rerun | A second run with no new files changes no silver or gold row counts | By hand, before each release |

Unit test cases to include: a shipment with no packages, a single stop, a missing optional field, a corrected manifest, a customer change exactly at booking time, and a deleted customer.

Auto Loader and Auto CDC only run on Databricks here, so reconciliation covers them, not unit tests. QA runs it before each production deployment.

QA is deleted and rebuilt every time. Auto Loader skips files it has already read, so new code would otherwise not be tested on the full data. The cost is that QA doesn't test upgrading tables that already hold data.

## 8. Platform limits that shaped this

The target is [Databricks Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations).

| Limit | Effect on the design |
|---|---|
| Serverless only | No cluster configuration |
| One active pipeline per type | One pipeline for all layers; dev, QA and prod runs can't overlap |
| One workspace | `dev`, `qa` and `prod` are kept apart by schema names and permissions, not by workspace |
| Five concurrent job tasks | The job stays small |
| Restricted outbound internet | Data is generated and landed as files, with no live API calls |
| Daily compute quota | Small default data size, triggered runs, no continuous mode |
| Non-commercial use only | Suitable for a personal project, not for client work |

Local and CI tests use PySpark 4, which needs Java 17 or later and has built-in XML support.

### Confirmed by running it

- Auto Loader reads nested XML from a volume, using an explicit schema.
- One pipeline publishes to separate bronze, silver and gold schemas.
- A service principal can deploy from GitHub Actions with a client ID and secret. Sign-in without a stored secret would be better, but setting it up needs account-level access, which Free Edition doesn't offer.

## 9. Security

- The bundle uses a dedicated profile for the personal workspace, and every documented command names it.
- QA and production deployments use separate service principals. Neither is an admin, and the QA one has no access to production tables.
- Their secrets are GitHub environment secrets, and each production deployment needs approval.
- No tokens, workspace URLs or personal email addresses are committed. The address for failure alerts is a GitHub environment secret, and a production deployment stops if it is missing.
- `.databricks/`, `.env` and generated data are ignored by Git.

## 10. Milestones

| # | Deliverable | Done when |
|---|---|---|
| 1 | Repo skeleton, CI, generator, platform checks | CI passes, and the same seed gives identical files |
| 2 | Bronze and silver, including quarantine | Reconciliation matches the answer key |
| 3 | Customer history and gold | As-of join tests pass, and gold totals match silver |
| 4 | `carriers` added through config | The change touches only config, schema, generator, tests and expected row counts |
| 5 | README with diagram, results and lessons | A new reader can run it from the instructions alone |

Publish to GitHub after milestone 2, when there is something real to show.

## 11. Out of scope for version 1

Streaming from Kafka, dashboards, a serving app, machine learning and row-level security. A dashboard has since been added.
