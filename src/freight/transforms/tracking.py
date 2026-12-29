"""Tracking event rules."""

from pyspark.sql import DataFrame

TRACKING_RULES = {
    "missing_event_id": "event_id IS NOT NULL",
    "missing_shipment_id": "shipment_id IS NOT NULL",
    "unknown_event_type": (
        "event_type IN ('PICKED_UP', 'ARRIVED_HUB', 'OUT_FOR_DELIVERY', 'DELIVERED')"
    ),
    "missing_event_time": "occurred_at IS NOT NULL",
    "missing_received_time": "received_at IS NOT NULL",
}


def tracking_columns(events: DataFrame) -> DataFrame:
    return events.select(
        "event_id", "shipment_id", "event_type", "city", "occurred_at", "received_at"
    )
