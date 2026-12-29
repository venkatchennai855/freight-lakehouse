# Freight Lakehouse

A metadata-driven Lakehouse pipeline for Databricks, built on synthetic data for a fictional freight company.

**Status: milestone 2 of 5.** Bronze, silver and quarantine tables run on Databricks and match the generator's answer key. Customer history and the gold layer come next. See the [design](docs/design.md) for the full plan.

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

Running the job again with no new files left the contents of all nine tables unchanged.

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

Use one generated data set per deployment. Loading a second one adds to the first, so the counts would no longer match a single answer key.
