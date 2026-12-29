"""Silver: the latest valid version of each shipment, and the rows that failed."""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from freight.transforms.quality import failed, passed, strict, with_failed_rules
from freight.transforms.shipments import (
    SHIPMENT_RULES,
    flatten_manifests,
    shipment_packages,
    shipment_stops,
)

spark = SparkSession.getActiveSession()
BRONZE = spark.conf.get("freight.bronze_schema")


# Stored rather than a view, so each file is flattened once and each rule is counted once.
@dp.table(name="shipments_checked", private=True)
@dp.expect_all(strict(SHIPMENT_RULES))
def shipments_checked():
    manifests = spark.readStream.table(f"{BRONZE}.shipments_raw")
    return with_failed_rules(flatten_manifests(manifests), SHIPMENT_RULES)


@dp.table(name="shipments_quarantine", comment="Shipments that broke a rule, and which rules")
def shipments_quarantine():
    return failed(spark.readStream.table("shipments_checked"))


@dp.temporary_view(name="shipments_valid")
def shipments_valid():
    return passed(spark.readStream.table("shipments_checked"))


dp.create_streaming_table(
    name="shipments", comment="One row per shipment, from its most recent manifest"
)
dp.create_auto_cdc_flow(
    target="shipments",
    source="shipments_valid",
    keys=["shipment_id"],
    sequence_by="manifest_created_at",
    stored_as_scd_type=1,
)


# Built from current shipments, so a corrected manifest cannot leave old stops or packages behind.
@dp.materialized_view(name="shipment_stops", comment="One row per stop of each current shipment")
def stops():
    return shipment_stops(spark.read.table("shipments"))


@dp.materialized_view(
    name="shipment_packages", comment="One row per package of each current shipment"
)
def packages():
    return shipment_packages(spark.read.table("shipments"))
