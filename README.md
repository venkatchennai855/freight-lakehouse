# Freight Lakehouse

A metadata-driven Lakehouse pipeline for Databricks, built on synthetic data for a fictional freight company.

**Status: milestone 4 of 5.** Every layer from raw files to the gold star schema runs on Databricks and matches the generator's answer key. A final documentation pass comes next. See the [design](docs/design.md) for the full plan.

## Results so far

From a run on the default synthetic data (seed 42):

| Check | Expected | Found |
|---|---|---|
| Shipment rows received, from nested XML | 534 | 534 |
| Current valid shipments | 479 | 479 |
| Stops / packages | 1,426 / 1,161 | 1,426 / 1,161 |
| Shipments quarantined | 21 | 21 |
| Tracking events received | 1,908 | 1,908 |
| Unique valid tracking events | 1,816 | 1,816 |
| Tracking events quarantined | 36 | 36 |
| Customer versions / current customers | 81 / 44 | 81 / 44 |
| Shipments delivered / on time | 427 / 318 | 427 / 318 |
| Shipments booked before the customer's first version | 30 | 30 |

Running the job again with no new files left the contents of the tables unchanged.

**Why customer history matters:** each shipment links to the customer details that applied when it was booked. Using the customers' latest details instead would put 38 of the 479 shipments in the wrong customer city. The answer key holds the expected number of shipments per customer city, so the job would fail on that mistake.

**Files can arrive in any order.** A second check holds back eight files from the middle of the period and loads them in a later run. They include customer changes older than ones already loaded, and original manifests whose corrections came first. Every silver and gold table ended up identical to loading everything at once.

## Add a source

`carriers`, a CSV source, was added without changing any ingestion code. It took:

- [a config file](src/freight/config/sources/carriers.yml) naming the format, folder, reader options and target table
- [a schema](src/freight/config/schemas/carriers.ddl)

The generator, tests and expected row counts were extended to cover it. A new source lands in bronze only. Silver and gold logic is written in Python, on purpose.

## Gold tables

| Table | One row per |
|---|---|
| `fact_shipment` | Shipment, with its lane, weight, delivery times and on-time result |
| `dim_customer` | Customer version, with the dates it was valid |
| `dim_date` | Calendar date |
| `daily_lane_performance` | Booking date, origin, destination and service level |

## Generate the data

Requires Python 3.11 or later.

```bash
pip install -e ".[dev]"
python -m freight.generator --out data --seed 42
```

This writes source files to `data/landing/` and an answer key to `data/answer_key.json`. The same seed and sizes always produce identical files. The answer key records how many rows are valid, duplicated or defective, so pipeline results can be checked exactly.

## Run the checks

The Spark tests need Java 17 or later. Set `JAVA_HOME`, or unpack a JDK 17 into `.tools/`, which Git ignores.

```bash
ruff check .
ruff format --check .
pytest
```

## Run it on Databricks

Always name the profile, so a default profile is never used by accident.

```bash
databricks bundle validate --strict --target dev --profile <personal-profile>
databricks bundle deploy --target dev --profile <personal-profile>
databricks bundle summary --target dev --profile <personal-profile>
```

The summary shows the name of the bronze schema. Upload the generated files and the answer key to its `landing` volume:

```bash
VOLUME=dbfs:/Volumes/workspace/<bronze-schema>/landing
databricks fs cp data/landing "$VOLUME" --recursive --profile <personal-profile>
databricks fs cp data/answer_key.json "$VOLUME/answer_key.json" --profile <personal-profile>
```

Then run the pipeline and the reconciliation check. The job fails if any count differs from the answer key.

```bash
databricks bundle run freight_refresh --target dev --profile <personal-profile>
```

To repeat the late-arrival check, use the separate `replay` target, which leaves dev alone. Run it with the project's Python environment active, then remove the copy:

```bash
scripts/check_late_arrivals.sh <personal-profile>
databricks bundle destroy --target replay --profile <personal-profile>
```

Use one generated data set per deployment. Loading a second one adds to the first, so the counts would no longer match a single answer key.
