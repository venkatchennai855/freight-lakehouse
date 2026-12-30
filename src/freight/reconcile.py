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
        "bronze carriers": key["carriers"]["rows_written"],
        "shipments": shipments["valid_unique"],
        "shipment_stops": shipments["current_stops"],
        "shipment_packages": shipments["current_packages"],
        "tracking_events": events["valid_unique"],
        "shipments_quarantine": sum(shipments["quarantined"].values()),
        "tracking_events_quarantine": sum(events["quarantined"].values()),
        "customers_quarantine": 0,
        "customers_history": customers["history_versions"],
        "customers_history current": customers["current"],
        "dim_customer": customers["history_versions"],
        "fact_shipment": shipments["valid_unique"],
        "fact_shipment before first customer version": shipments[
            "booked_before_first_customer_version"
        ],
        "fact_shipment without a customer version": 0,
        "fact_shipment packages": shipments["current_packages"],
        "fact_shipment delivered": events["delivered_shipments"],
        "fact_shipment on time": events["on_time_shipments"],
        "daily_lane_performance shipments": shipments["valid_unique"],
        "daily_lane_performance delivered": events["delivered_shipments"],
        "daily_lane_performance on time": events["on_time_shipments"],
        "dates missing from dim_date": 0,
    }
    for city, count in shipments["by_customer_city_at_booking"].items():
        counts[f"fact_shipment by customer city at booking: {city}"] = count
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


def actual_counts(spark: Any, bronze: str, silver: str, gold: str) -> dict[str, int]:
    counts = {
        "bronze shipments": spark.sql(
            f"SELECT coalesce(sum(size(shipments.shipment)), 0) FROM {bronze}.shipments_raw"
        ).first()[0]
    }
    for source in ("tracking_events", "customers", "carriers"):
        counts[f"bronze {source}"] = spark.table(f"{bronze}.{source}_raw").count()
    for table in (
        "shipments",
        "shipment_stops",
        "shipment_packages",
        "tracking_events",
        "shipments_quarantine",
        "tracking_events_quarantine",
        "customers_quarantine",
        "customers_history",
    ):
        counts[table] = spark.table(f"{silver}.{table}").count()
    for source in ("shipments", "tracking_events"):
        rows = spark.sql(
            f"""SELECT rule, count(*) FROM {silver}.{source}_quarantine
                LATERAL VIEW explode(failed_rules) AS rule GROUP BY rule"""
        ).collect()
        counts.update({f"{source}_quarantine: {rule}": count for rule, count in rows})
    return counts | gold_counts(spark, silver, gold)


def gold_counts(spark: Any, silver: str, gold: str) -> dict[str, int]:
    counts = {
        "customers_history current": spark.sql(
            f"SELECT count(*) FROM {silver}.customers_history WHERE __END_AT IS NULL"
        ).first()[0],
        "dim_customer": spark.table(f"{gold}.dim_customer").count(),
        "dates missing from dim_date": spark.sql(
            f"""SELECT count(*) FROM (
                    SELECT booked_date AS date FROM {gold}.fact_shipment
                    UNION SELECT to_date(promised_by) FROM {gold}.fact_shipment
                    UNION SELECT to_date(delivered_at) FROM {gold}.fact_shipment
                    WHERE delivered_at IS NOT NULL
                ) LEFT ANTI JOIN {gold}.dim_date USING (date)"""
        ).first()[0],
    }
    facts = spark.sql(
        f"""SELECT
                count(*) AS `fact_shipment`,
                count_if(customer_match = 'before_first_version')
                    AS `fact_shipment before first customer version`,
                count_if(customer_key IS NULL) AS `fact_shipment without a customer version`,
                coalesce(sum(package_count), 0) AS `fact_shipment packages`,
                count(delivered_at) AS `fact_shipment delivered`,
                count_if(is_on_time) AS `fact_shipment on time`
            FROM {gold}.fact_shipment"""
    ).first()
    lanes = spark.sql(
        f"""SELECT
                coalesce(sum(shipments), 0) AS `daily_lane_performance shipments`,
                coalesce(sum(delivered_shipments), 0) AS `daily_lane_performance delivered`,
                coalesce(sum(on_time_shipments), 0) AS `daily_lane_performance on time`
            FROM {gold}.daily_lane_performance"""
    ).first()
    cities = spark.sql(
        f"""SELECT customer.city, count(*)
            FROM {gold}.fact_shipment JOIN {gold}.dim_customer AS customer USING (customer_key)
            GROUP BY customer.city"""
    ).collect()
    counts |= facts.asDict() | lanes.asDict()
    return counts | {
        f"fact_shipment by customer city at booking: {city}": count for city, count in cities
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bronze", required=True, help="catalog.schema of the bronze tables")
    parser.add_argument("--silver", required=True, help="catalog.schema of the silver tables")
    parser.add_argument("--gold", required=True, help="catalog.schema of the gold tables")
    parser.add_argument("--answer-key", type=Path, required=True)
    args = parser.parse_args()

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    expected = expected_counts(json.loads(args.answer_key.read_text(encoding="utf-8")))
    actual = actual_counts(spark, args.bronze, args.silver, args.gold)
    for name in sorted(expected.keys() | actual.keys()):
        print(f"{name}: expected {expected.get(name, 0)}, found {actual.get(name, 0)}")
    if problems := differences(expected, actual):
        raise RuntimeError("Reconciliation failed. " + "; ".join(problems))
    print("Reconciliation passed.")


if __name__ == "__main__":
    main()
