from pathlib import Path

import pytest

from freight.config import load_sources
from freight.transforms.quality import failed, passed, with_failed_rules
from freight.transforms.shipments import (
    SHIPMENT_RULES,
    flatten_manifests,
    shipment_packages,
    shipment_stops,
)
from freight.transforms.tracking import TRACKING_RULES

FIXTURE = Path(__file__).parents[1] / "fixtures" / "manifests.xml"


@pytest.fixture(scope="module")
def checked(spark):
    source = next(source for source in load_sources() if source.name == "shipments")
    manifests = (
        spark.read.format("xml")
        .options(**source.reader_options)
        .schema(source.schema)
        .load(FIXTURE.as_posix())
    )
    return with_failed_rules(flatten_manifests(manifests), SHIPMENT_RULES).cache()


def test_each_shipment_lists_the_rules_it_breaks(checked):
    found = {row.shipment_id: set(row.failed_rules) for row in checked.collect()}
    assert found == {
        "good": set(),
        "no_packages": {"no_packages"},
        "single_stop_no_weight": {"too_few_stops", "non_positive_weight"},
        "nearly_empty": {
            "missing_customer_id",
            "unknown_service_level",
            "missing_booking_time",
            "promised_before_booking",
            "too_few_stops",
            "no_packages",
        },
    }


def test_every_row_goes_to_exactly_one_side(checked):
    good, bad = passed(checked), failed(checked)
    assert [row.shipment_id for row in good.collect()] == ["good"]
    assert good.count() + bad.count() == checked.count()
    assert "failed_rules" not in good.columns


def test_stops_and_packages_get_one_row_each(checked):
    good = passed(checked)
    stops = [tuple(row) for row in shipment_stops(good).orderBy("stop_sequence").collect()]
    assert stops == [("good", 1, "pickup", "Perth"), ("good", 2, "delivery", "Sydney")]
    packages = [tuple(row) for row in shipment_packages(good).orderBy("package_id").collect()]
    assert packages == [("good", "P1", 2.5, "books"), ("good", "P2", 1.0, None)]


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({}, []),
        ({"shipment_id": None}, ["missing_shipment_id"]),
        ({"event_type": "TELEPORTED"}, ["unknown_event_type"]),
        ({"event_type": None}, ["unknown_event_type"]),
        ({"event_id": None, "occurred_at": None}, ["missing_event_id", "missing_event_time"]),
    ],
)
def test_tracking_rules(spark, change, expected):
    event = {
        "event_id": "E1",
        "shipment_id": "S1",
        "event_type": "DELIVERED",
        "occurred_at": "2026-01-01T00:00:00Z",
        "received_at": "2026-01-01T00:05:00Z",
    } | change
    columns = [
        f"cast({'NULL' if value is None else repr(value)} AS STRING) AS {name}"
        for name, value in event.items()
    ]
    rows = spark.sql(f"SELECT {', '.join(columns)}")
    assert with_failed_rules(rows, TRACKING_RULES).first().failed_rules == expected
