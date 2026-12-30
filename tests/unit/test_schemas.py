"""Read generated files with Spark, using the project's own source configs."""

import pytest
from pyspark.sql import functions as F

from freight.transforms.quality import with_failed_rules
from freight.transforms.shipments import SHIPMENT_RULES, flatten_manifests
from freight.transforms.tracking import TRACKING_RULES


def test_nested_xml_is_read_in_full(landed):
    frames, key = landed
    shipments = frames["shipments"].select(
        "_manifest_id", "_created_at", F.explode("shipments.shipment").alias("shipment")
    )
    assert shipments.count() == key["shipments"]["rows_written"]
    required = ["_manifest_id", "_created_at", "shipment.shipment_id", "shipment.booked_at"]
    for column in required:
        assert shipments.filter(F.col(column).isNull()).count() == 0, column


def test_stop_attributes_and_text_are_read(landed):
    frames, _ = landed
    stops = frames["shipments"].select(F.explode("shipments.shipment.stops.stop").alias("stops"))
    stops = stops.select(F.explode("stops").alias("stop")).select("stop.*")
    assert stops.filter("_sequence IS NULL OR _type IS NULL OR city IS NULL").count() == 0
    assert {row._type for row in stops.select("_type").distinct().collect()} <= {
        "pickup",
        "hub",
        "delivery",
    }


@pytest.mark.parametrize(
    ("source", "timestamp"), [("tracking_events", "occurred_at"), ("customers", "changed_at")]
)
def test_json_sources_are_read_in_full(landed, source, timestamp):
    frames, key = landed
    assert frames[source].count() == key[source]["rows_written"]
    assert frames[source].filter(F.col(timestamp).isNull()).count() == 0


def test_rules_catch_exactly_the_planted_defects(landed):
    frames, key = landed
    checked = {
        "shipments": with_failed_rules(flatten_manifests(frames["shipments"]), SHIPMENT_RULES),
        "tracking_events": with_failed_rules(frames["tracking_events"], TRACKING_RULES),
    }
    for source, rows in checked.items():
        found = rows.select(F.explode("failed_rules").alias("rule")).groupBy("rule").count()
        assert {row["rule"]: row["count"] for row in found.collect()} == key[source]["quarantined"]


def test_csv_source_keeps_quoted_names_and_types(landed):
    frames, key = landed
    rows = frames["carriers"].collect()
    assert len(rows) == key["carriers"]["rows_written"]
    assert "Fraser, Lee & Co" in {row["name"] for row in rows}
    assert all(isinstance(row["active"], bool) for row in rows)
