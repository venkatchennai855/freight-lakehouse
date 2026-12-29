"""Compare the pipeline's tables with the generator's answer key, and fail if they differ.

Runs as a job task. It imports nothing from this package, so the task needs no installation.
"""

import argparse
import json
from pathlib import Path
from typing import Any


def expected_counts(key: dict[str, Any]) -> dict[str, int]:
    shipments, events, customers = key["shipments"], key["tracking_events"], key["customers"]
    counts = {
        "bronze shipments": shipments["rows_written"],
        "bronze tracking_events": events["rows_written"],
        "bronze customers": customers["rows_written"],
        "shipments": shipments["valid_unique"],
        "shipment_stops": shipments["current_stops"],
        "shipment_packages": shipments["current_packages"],
        "tracking_events": events["valid_unique"],
        "shipments_quarantine": sum(shipments["quarantined"].values()),
        "tracking_events_quarantine": sum(events["quarantined"].values()),
    }
    for source in ("shipments", "tracking_events"):
        for rule, count in key[source]["quarantined"].items():
            counts[f"{source}_quarantine: {rule}"] = count
    return counts


def differences(expected: dict[str, int], actual: dict[str, int]) -> list[str]:
    return [
        f"{name}: expected {expected.get(name, 0)}, found {actual.get(name, 0)}"
        for name in sorted(expected.keys() | actual.keys())
        if expected.get(name, 0) != actual.get(name, 0)
    ]


def actual_counts(spark: Any, bronze: str, silver: str) -> dict[str, int]:
    counts = {
        "bronze shipments": spark.sql(
            f"SELECT coalesce(sum(size(shipments.shipment)), 0) FROM {bronze}.shipments_raw"
        ).first()[0]
    }
    for source in ("tracking_events", "customers"):
        counts[f"bronze {source}"] = spark.table(f"{bronze}.{source}_raw").count()
    for table in (
        "shipments",
        "shipment_stops",
        "shipment_packages",
        "tracking_events",
        "shipments_quarantine",
        "tracking_events_quarantine",
    ):
        counts[table] = spark.table(f"{silver}.{table}").count()
    for source in ("shipments", "tracking_events"):
        rows = spark.sql(
            f"""SELECT rule, count(*) FROM {silver}.{source}_quarantine
                LATERAL VIEW explode(failed_rules) AS rule GROUP BY rule"""
        ).collect()
        counts.update({f"{source}_quarantine: {rule}": count for rule, count in rows})
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bronze", required=True, help="catalog.schema of the bronze tables")
    parser.add_argument("--silver", required=True, help="catalog.schema of the silver tables")
    parser.add_argument("--answer-key", type=Path, required=True)
    args = parser.parse_args()

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    expected = expected_counts(json.loads(args.answer_key.read_text(encoding="utf-8")))
    actual = actual_counts(spark, args.bronze, args.silver)
    for name in sorted(expected.keys() | actual.keys()):
        print(f"{name}: expected {expected.get(name, 0)}, found {actual.get(name, 0)}")
    if problems := differences(expected, actual):
        raise RuntimeError("Reconciliation failed. " + "; ".join(problems))
    print("Reconciliation passed.")


if __name__ == "__main__":
    main()
