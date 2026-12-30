# Freight Lakehouse

[![CI/CD](https://github.com/venkatchennai855/freight-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/venkatchennai855/freight-lakehouse/actions/workflows/ci.yml)

A Databricks pipeline that turns nested XML, JSON and CSV files from a fictional freight company into a tested star schema. All data is synthetic.

- **Sources are config.** Each one is a short YAML file and a schema. Adding `carriers` took no new ingestion code.
- **Bad rows are kept, with reasons.** Every planted defect ends up in a quarantine table that names the rules it broke.
- **History is correct.** Each shipment links to the customer details that applied when it was booked.
- **Results are checked, not assumed.** The data generator writes an answer key, and the job fails if any count differs from it.

## Tech stack

| Area | Tools |
|---|---|
| Platform | Databricks Free Edition, serverless compute only |
| Storage and governance | Delta Lake tables and a managed volume, in Unity Catalog |
| Ingestion | Auto Loader, reading nested XML, JSON and CSV |
| Transformation | Lakeflow Spark Declarative Pipelines, PySpark and Spark SQL |
| Change data capture | Auto CDC, Type 1 and Type 2 |
| Data quality | Pipeline expectations, quarantine tables and a reconciliation check |
| Orchestration | Lakeflow Jobs, with an email alert when a production run fails |
| Dashboard | Databricks AI/BI, on a serverless SQL warehouse |
| Infrastructure as code | Declarative Automation Bundles and the Databricks CLI |
| CI/CD | GitHub Actions, with an approval gate and a service principal per environment |
| Languages and config | Python 3.11 or later, SQL, YAML and Bash |
| Local development | PySpark 4 on Java 17, pytest and Ruff |

## Architecture

```mermaid
flowchart LR
    G[Data generator] --> V[(Landing volume)]
    G --> K[Answer key]
    C[Source configs] --> B
    V --> B[Bronze<br/>raw, append-only]
    B --> S[Silver<br/>latest valid rows,<br/>customer history]
    B --> Q[Quarantine<br/>failed rows and reasons]
    S --> D[Gold<br/>star schema]
    D --> A[Dashboard]
    D --> R{Reconcile}
    S --> R
    Q --> R
    K --> R
```

One pipeline builds every layer, using the medallion pattern. A job runs it, then reconciles the results.

| Layer | What it holds | How it is built |
|---|---|---|
| **Bronze** | Every row as received, with its source file and load time | Streaming tables, one per source config |
| **Silver** | Valid, deduplicated rows, full customer history, and quarantined rows with reasons | Streaming tables with Auto CDC, plus materialized views for stops and packages |
| **Gold** | A star schema and a daily lane summary | Materialized views |

### Design concepts

| Concept | How it works here |
|---|---|
| **Metadata-driven ingestion** | [One function](src/freight/pipeline/bronze.py) builds every bronze table from the YAML configs. Mistakes in a config are rejected before anything runs |
| **Incremental processing** | Auto Loader reads only new files, and bronze and silver streaming tables process only new rows |
| **Idempotency** | Auto Loader's checkpoint records which files it has read, so a rerun doesn't load them twice. Auto CDC merges by key, so a repeated shipment, event or customer change doesn't create a second valid row |
| **Change data capture** | Customers arrive as inserts, updates and deletes, and are [kept as Type 2 history](src/freight/pipeline/silver_customers.py). Shipments and tracking events are Type 1, so only the latest version is kept |
| **Late and out-of-order data** | Changes are ordered by timestamps from the source, not by arrival. A late file lands in the right place in history |
| **Point-in-time joins** | Each shipment links to the customer version that applied [when it was booked](src/freight/transforms/gold.py). Shipments with no matching version are kept and flagged |
| **Fault tolerance** | Streaming tables continue from their last checkpoint after a failure. Databricks retries pipeline runs started by the job when the error is recoverable. Bad rows go to quarantine instead of stopping the run |
| **Alerting** | A failed or timed-out production run sends an email. A count that doesn't match the answer key fails the run, so wrong results raise an alert too |
| **Recovery** | Bronze keeps the raw rows and the landing volume keeps the files, so every table can be rebuilt. QA does a full rebuild on every push to `main` |
| **Schema evolution** | Schemas are explicit, and change only through a reviewed edit to a [schema file](src/freight/config/schemas). Until then, a new field or a value of the wrong type is kept in `_rescued_data`, so nothing is lost and the run continues |
| **Data quality** | [Named rules](src/freight/transforms/quality.py) are recorded as pipeline metrics and stored with each failed row. A missing value counts as a failure, not a pass |
| **Reconciliation** | [37 checks](src/freight/reconcile.py) compare the tables with an answer key, and any difference fails the job |
| **Separation of concerns** | Business logic is in plain functions that run without Databricks. Pipeline files only connect them to tables |
| **Environment isolation** | Dev, QA and production use separate schemas, and QA and production have separate identities |

The [design document](docs/design.md) explains the reasons and trade-offs.

## Results

From a run on Databricks with the default data (seed 42):

| Check | Expected | Found |
|---|---|---|
| Shipment rows received, from nested XML | 534 | 534 |
| Current valid shipments | 479 | 479 |
| Stops / packages | 1,426 / 1,161 | 1,426 / 1,161 |
| Tracking events received / unique and valid | 1,908 / 1,816 | 1,908 / 1,816 |
| Rows quarantined: shipments / tracking events | 21 / 36 | 21 / 36 |
| Customer versions / current customers | 81 / 44 | 81 / 44 |
| Shipments delivered / on time | 427 / 318 | 427 / 318 |

- **Rerunning is safe.** A second run with no new files left the tables unchanged.
- **Files can arrive in any order.** Holding back eight files and loading them in a later run gave identical silver and gold tables. They included customer changes older than ones already loaded, and shipments whose corrections had arrived first.

## Gold tables

| Table | One row per |
|---|---|
| `fact_shipment` | Shipment, with its lane, weight, delivery times and on-time result |
| `dim_customer` | Customer version, with the dates it was valid |
| `dim_date` | Calendar date |
| `daily_lane_performance` | Booking date, origin, destination and service level |

## Dashboard

[An AI/BI dashboard](dashboards/on_time_delivery.lvdash.json) reads the gold tables and deploys with the rest of the bundle. It shows two on-time rates, because the usual one hides a problem:

| On-time rate | Result |
|---|---|
| Delivered shipments only | 74.5% (318 of 427) |
| Counting overdue shipments as missed | 66.4% (318 of 479) |

All 52 undelivered shipments were already past their promised time, as of the latest delivery in the data. The first rate leaves them out.

![Dashboard with two on-time rates, 109 late and 52 overdue shipments, and charts by booking date, service level, origin city and length of delay](docs/images/dashboard.png)

## Where to look

| Path | What it holds |
|---|---|
| [`src/freight/config`](src/freight/config) | Source configs, schemas and the loader that validates them |
| [`src/freight/pipeline`](src/freight/pipeline) | Thin table definitions for bronze, silver and gold |
| [`src/freight/transforms`](src/freight/transforms) | The logic, as plain functions that run without Databricks |
| [`dashboards`](dashboards) | The on-time delivery dashboard. Tests run each of its queries locally |
| [`src/freight/generator`](src/freight/generator) | Synthetic data and the answer key |
| [`src/freight/reconcile.py`](src/freight/reconcile.py) | The check that runs after every pipeline run |

## Run it locally

You need Python 3.11 or later, and Java 17 or later for the Spark tests. Set `JAVA_HOME`, or unpack a JDK 17 into `.tools/`, which Git ignores.

```bash
git clone https://github.com/venkatchennai855/freight-lakehouse.git
cd freight-lakehouse
python -m venv .venv
source .venv/bin/activate    # Windows, in Git Bash: source .venv/Scripts/activate
python -m pip install -e ".[dev]"
python -m pytest
```

Then generate the data:

```bash
python -m freight.generator --out data --seed 42
```

This writes source files to `data/landing/` and the answer key to `data/answer_key.json`. The same seed always produces identical files.

## Run it on Databricks

You need the [Databricks CLI](https://docs.databricks.com/aws/en/dev-tools/cli/install) and a workspace with Unity Catalog and serverless compute. Free Edition is enough. On Windows, use Git Bash.

1. Sign in and choose a name for the profile. Every command below names it, so a default profile is never used by accident.

   ```bash
   PROFILE=freight
   databricks auth login --host <workspace-url> --profile $PROFILE
   ```

2. Deploy. This creates three schemas and a volume in the `workspace` catalog, plus the pipeline, job and dashboard. To use another catalog, add `--var catalog=<name>` to every `bundle` command. The dashboard uses Free Edition's `Serverless Starter Warehouse`. If yours has another name, also add `--var warehouse_id=<id>`.

   ```bash
   databricks bundle deploy --target dev --profile $PROFILE
   databricks bundle summary --target dev --profile $PROFILE
   ```

3. Copy the bronze schema name from the summary, and upload the data.

   ```bash
   VOLUME=dbfs:/Volumes/workspace/<bronze-schema>/landing
   databricks fs cp data/landing $VOLUME --recursive --profile $PROFILE
   databricks fs cp data/answer_key.json $VOLUME/answer_key.json --profile $PROFILE
   ```

4. Run the pipeline and the reconciliation check. It takes a few minutes.

   ```bash
   databricks bundle run freight_refresh --target dev --profile $PROFILE
   ```

   The output lists every check and ends with `Reconciliation passed.` The dashboard link is in the bundle summary.

5. Remove everything when you're done, including the tables and uploaded files.

   ```bash
   databricks bundle destroy --target dev --profile $PROFILE
   ```

Load only one generated data set per deployment. A second one adds to the first, so the counts would no longer match a single answer key.

To repeat the late-arrival check, run `scripts/check_late_arrivals.sh $PROFILE`. It uses a separate `replay` target, which you can remove with the same `destroy` command and `--target replay`.

## CI/CD

[One GitHub Actions workflow](.github/workflows/ci.yml) tests each change and promotes it from QA to production:

```mermaid
flowchart LR
    P[Pull request] --> T[Lint and tests]
    T -->|merged to main| Q[QA<br/>rebuild, run, reconcile]
    Q -->|passed| A{Approval}
    A --> D[Production<br/>deploy]
```

| Stage | Target | What happens |
|---|---|---|
| Development | `dev` | Each developer deploys their own copy by hand |
| Test | None | Every push to `main` and every pull request runs lint and all tests on Python 3.11, 3.12 and 3.13 |
| QA | `qa` | Every push to `main` rebuilds QA from scratch, loads the sample data, runs the pipeline and compares the results with the answer key |
| Production | `prod` | The same commit is deployed, but only after QA passes and the deployment is approved |

- **QA covers what local tests can't.** Auto Loader and Auto CDC only run on Databricks here, so a change could pass every test and still break the pipeline.
- **QA starts empty.** Auto Loader skips files it has already read, so leftover tables would hide mistakes in new code.
- **Each environment has its own service principal.** Neither is an admin, and the one for QA has no access to production tables. Their credentials are GitHub environment secrets that only jobs running from `main` can read.
- **Production data is protected.** A deployment that would delete it stops instead of continuing.

All targets share one workspace, because Free Edition provides only one. They are kept apart by schema names and permissions. A company would normally use separate workspaces.

To run the QA check by hand, generate the data and run `scripts/check_qa.sh data $PROFILE`. It deletes and rebuilds the `qa` target.

## Add a source

Add a [config file](src/freight/config/sources/carriers.yml) and a [schema](src/freight/config/schemas/carriers.ddl), then deploy. The new source lands in bronze. Silver and gold logic is written in Python on purpose, because business rules in YAML are harder to read and test.

## Lessons learned

- **Matching totals can hide wrong answers.** Joining shipments to the latest customer details gives the right number of rows, but puts 38 of 479 shipments in the wrong customer city. The answer key now includes shipments per customer city, so that mistake fails the job.
- **Order by when things happened, not when they arrived.** Shipments and customer history are ordered by the source's own timestamps, which is why late files need no special handling.
- **Derive child rows from the current parent.** Corrected shipments can drop a package. Building the stop and package tables from the current shipment means no old rows are left behind.
- **Missing values slip past simple rules.** In SQL, `weight > 0` is neither true nor false when the weight is missing. Every rule here treats an unknown result as a failure.
- **Know what local tests can't prove.** Auto Loader and Auto CDC only run on Databricks here, so the job checks them against the answer key after every run.

## Limits

This is a personal project on small synthetic data, so it says nothing about performance at scale. Deploying to production does not load data or run the pipeline.

- **No schedule.** The job runs on demand.
- **Schema changes need a person.** Nothing reports new values in `_rescued_data` yet, so someone has to look for them.
- **Quarantine isn't deduplicated.** The same bad row sent again in a new file is recorded again.

## License

[MIT](LICENSE)
