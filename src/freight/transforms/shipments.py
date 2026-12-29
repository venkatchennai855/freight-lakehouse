"""Flatten nested shipment manifests."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

SHIPMENT_RULES = {
    "missing_shipment_id": "shipment_id IS NOT NULL",
    "missing_customer_id": "customer_id IS NOT NULL",
    "unknown_service_level": "service_level IN ('economy', 'standard', 'express')",
    "missing_booking_time": "booked_at IS NOT NULL",
    "promised_before_booking": "promised_by >= booked_at",
    "too_few_stops": "size(stops) >= 2",
    "no_packages": "size(packages) > 0",
    "non_positive_weight": "forall(packages, package -> package.weight_kg > 0)",
}


def flatten_manifests(manifests: DataFrame) -> DataFrame:
    """Return one row per shipment, keeping stops and packages as arrays."""
    return manifests.select(
        F.col("_manifest_id").alias("manifest_id"),
        F.col("_created_at").alias("manifest_created_at"),
        F.explode("shipments.shipment").alias("shipment"),
    ).select(
        "manifest_id",
        "manifest_created_at",
        "shipment.shipment_id",
        "shipment.customer_id",
        "shipment.service_level",
        "shipment.booked_at",
        "shipment.promised_by",
        F.expr(
            """transform(
                coalesce(shipment.stops.stop, array()),
                stop -> struct(stop._sequence AS sequence, stop._type AS type, stop.city AS city)
            )"""
        ).alias("stops"),
        F.expr("coalesce(shipment.packages.package, array())").alias("packages"),
    )


def shipment_stops(shipments: DataFrame) -> DataFrame:
    return shipments.select("shipment_id", F.explode("stops").alias("stop")).select(
        "shipment_id",
        F.col("stop.sequence").alias("stop_sequence"),
        F.col("stop.type").alias("stop_type"),
        "stop.city",
    )


def shipment_packages(shipments: DataFrame) -> DataFrame:
    return shipments.select("shipment_id", F.explode("packages").alias("package")).select(
        "shipment_id", "package.package_id", "package.weight_kg", "package.description"
    )
