from datetime import date

import pytest
from pyspark.sql import Window
from pyspark.sql import functions as F

from freight.transforms import gold
from freight.transforms.quality import passed, with_failed_rules
from freight.transforms.shipments import SHIPMENT_RULES, flatten_manifests
from freight.transforms.tracking import TRACKING_RULES

HISTORY = """
    SELECT customer_id, 'Name' AS name, city, 'enterprise' AS segment,
        CAST(start AS TIMESTAMP) AS __START_AT, CAST(end AS TIMESTAMP) AS __END_AT
    FROM VALUES
        ('moved', 'Perth', '2026-01-02 00:00:00', '2026-01-05 00:00:00'),
        ('moved', 'Sydney', '2026-01-05 00:00:00', NULL),
        ('deleted', 'Hobart', '2026-01-02 00:00:00', '2026-01-04 00:00:00')
    AS versions(customer_id, city, start, end)
"""


@pytest.fixture(scope="module")
def customers(spark):
    return gold.dim_customer(spark.sql(HISTORY)).cache()


def test_customer_versions_have_unique_keys_and_current_flags(customers):
    rows = customers.collect()
    assert len({row.customer_key for row in rows}) == len(rows)
    assert {(row.customer_id, row.city): row.is_current for row in rows} == {
        ("moved", "Perth"): False,
        ("moved", "Sydney"): True,
        ("deleted", "Hobart"): False,
    }


def test_shipments_use_the_customer_version_at_booking(spark, customers):
    cases = {
        ("moved", "2026-01-01 23:59:59"): ("Perth", "before_first_version"),
        ("moved", "2026-01-02 00:00:00"): ("Perth", "as_of_booking"),
        ("moved", "2026-01-04 23:59:59"): ("Perth", "as_of_booking"),
        ("moved", "2026-01-05 00:00:00"): ("Sydney", "as_of_booking"),
        ("moved", "2026-02-01 00:00:00"): ("Sydney", "as_of_booking"),
        ("deleted", "2026-01-03 00:00:00"): ("Hobart", "as_of_booking"),
        ("deleted", "2026-01-04 00:00:00"): (None, "unmatched"),
        ("never_seen", "2026-01-03 00:00:00"): (None, "unmatched"),
    }
    values = ", ".join(f"('{customer}', '{booked}')" for customer, booked in cases)
    shipments = spark.sql(
        f"""SELECT customer_id, CAST(booked AS TIMESTAMP) AS booked_at, booked
            FROM VALUES {values} AS shipments(customer_id, booked)"""
    )
    rows = (
        gold.with_customer_version(shipments, customers)
        .join(customers.select("customer_key", "city"), "customer_key", "left")
        .collect()
    )
    assert len(rows) == len(cases)
    assert {(row.customer_id, row.booked): (row.city, row.customer_match) for row in rows} == cases


@pytest.fixture(scope="module")
def facts(spark, customers):
    # Stops are out of order on purpose.
    shipments = spark.sql(
        """SELECT shipment_id, 'moved' AS customer_id, 'express' AS service_level,
                TIMESTAMP'2026-01-02 09:00:00' AS booked_at,
                TIMESTAMP'2026-01-03 09:00:00' AS promised_by,
                array(
                    named_struct('sequence', 10, 'type', 'delivery', 'city', 'Cairns'),
                    named_struct('sequence', 2, 'type', 'hub', 'city', 'Sydney'),
                    named_struct('sequence', 1, 'type', 'pickup', 'city', 'Perth')
                ) AS stops,
                array(
                    named_struct('package_id', 'P1', 'weight_kg', 1.1D, 'description', 'toys'),
                    named_struct('package_id', 'P2', 'weight_kg', 2.2D, 'description', NULL)
                ) AS packages
            FROM VALUES ('on_time'), ('late'), ('in_transit'), ('no_events')
            AS shipments(shipment_id)"""
    )
    events = spark.sql(
        """SELECT shipment_id, event_type, CAST(occurred AS TIMESTAMP) AS occurred_at
            FROM VALUES
                ('on_time', 'DELIVERED', '2026-01-03 09:00:00'),
                ('on_time', 'PICKED_UP', '2026-01-02 10:00:00'),
                ('late', 'PICKED_UP', '2026-01-02 10:00:00'),
                ('late', 'DELIVERED', '2026-01-04 09:00:01'),
                ('in_transit', 'PICKED_UP', '2026-01-02 10:00:00')
            AS events(shipment_id, event_type, occurred)"""
    )
    return gold.fact_shipment(shipments, events, customers).cache()


def test_fact_has_one_row_per_shipment_with_delivery_result(facts):
    rows = {row.shipment_id: row for row in facts.collect()}
    assert facts.count() == len(rows) == 4
    assert {name: row.is_on_time for name, row in rows.items()} == {
        "on_time": True,
        "late": False,
        "in_transit": None,
        "no_events": None,
    }
    assert rows["on_time"].latest_event == "DELIVERED"
    assert rows["no_events"].latest_event is None
    row = rows["late"]
    assert (row.origin_city, row.destination_city) == ("Perth", "Cairns")
    assert (row.stop_count, row.package_count, row.total_weight_kg) == (3, 2, 3.3)


def test_lane_rate_ignores_undelivered_shipments(facts):
    [lane] = gold.daily_lane_performance(facts).collect()
    assert (lane.shipments, lane.delivered_shipments, lane.on_time_shipments) == (4, 2, 1)
    assert lane.on_time_rate == 0.5
    [empty] = gold.daily_lane_performance(facts.filter("delivered_at IS NULL")).collect()
    assert empty.on_time_rate is None


def test_dates_run_from_first_booking_to_last_delivery(facts):
    rows = gold.dim_date(facts).orderBy("date").collect()
    assert [row.date for row in rows] == [date(2026, 1, day) for day in (2, 3, 4)]
    assert [row.day_name for row in rows] == ["Friday", "Saturday", "Sunday"]
    assert [row.is_weekend for row in rows] == [False, True, True]


def test_generated_data_gives_the_answer_key(landed):
    """Stand in for Auto CDC with window functions, then check gold against the key."""
    frames, key = landed
    newest = Window.partitionBy("shipment_id").orderBy(F.desc("manifest_created_at"))
    shipments = (
        passed(with_failed_rules(flatten_manifests(frames["shipments"]), SHIPMENT_RULES))
        .withColumn("position", F.row_number().over(newest))
        .filter("position = 1")
    )
    events = passed(with_failed_rules(frames["tracking_events"], TRACKING_RULES))
    in_order = Window.partitionBy("customer_id").orderBy("changed_at")
    history = (
        frames["customers"]
        .withColumn("__START_AT", F.col("changed_at"))
        .withColumn("__END_AT", F.lead("changed_at").over(in_order))
        .filter("operation <> 'DELETE'")
    )

    customers = gold.dim_customer(history)
    facts = gold.fact_shipment(shipments, events, customers).cache()
    assert customers.count() == key["customers"]["history_versions"]
    assert customers.filter("is_current").count() == key["customers"]["current"]
    assert facts.count() == key["shipments"]["valid_unique"]
    assert facts.filter("customer_match = 'unmatched'").count() == 0
    assert (
        facts.filter("customer_match = 'before_first_version'").count()
        == key["shipments"]["booked_before_first_customer_version"]
    )
    assert facts.filter("is_on_time").count() == key["tracking_events"]["on_time_shipments"]
    cities = facts.join(customers, "customer_key").groupBy("city").count().collect()
    assert {row["city"]: row["count"] for row in cities} == key["shipments"][
        "by_customer_city_at_booking"
    ]
