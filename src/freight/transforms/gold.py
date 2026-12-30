"""Star schema: customer and date dimensions, a shipment fact and a lane summary."""

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def dim_customer(history: DataFrame) -> DataFrame:
    """Return one row per customer version. A deleted customer has no current version."""
    return history.select(
        F.sha2(F.concat_ws("|", "customer_id", F.unix_micros("__START_AT")), 256).alias(
            "customer_key"
        ),
        "customer_id",
        "name",
        "city",
        "segment",
        F.col("__START_AT").alias("valid_from"),
        F.col("__END_AT").alias("valid_to"),
        F.col("__END_AT").isNull().alias("is_current"),
    )


def with_customer_version(shipments: DataFrame, customers: DataFrame) -> DataFrame:
    """Add the key of the customer version that applied at booking time.

    A shipment booked before its customer's first version uses that first version. A shipment with
    no applicable version is kept with an empty key. customer_match says which case each row is.
    """
    first_from = F.min("valid_from").over(Window.partitionBy("customer_id"))
    versions = customers.select(
        F.col("customer_id").alias("version_customer_id"),
        "customer_key",
        "valid_from",
        "valid_to",
        (F.col("valid_from") == first_from).alias("is_first"),
    )
    booked = F.col("booked_at")
    applied = (booked >= F.col("valid_from")) & (
        F.col("valid_to").isNull() | (booked < F.col("valid_to"))
    )
    too_early = F.col("is_first") & (booked < F.col("valid_from"))
    # Versions of one customer never overlap, so at most one of them matches a shipment.
    same_customer = F.col("customer_id") == F.col("version_customer_id")
    return (
        shipments.join(versions, same_customer & (applied | too_early), "left")
        .withColumn(
            "customer_match",
            F.when(F.col("customer_key").isNull(), "unmatched")
            .when(booked < F.col("valid_from"), "before_first_version")
            .otherwise("as_of_booking"),
        )
        .drop("version_customer_id", "valid_from", "valid_to", "is_first")
    )


def fact_shipment(shipments: DataFrame, events: DataFrame, customers: DataFrame) -> DataFrame:
    """Return one row per shipment. is_on_time is empty until the shipment is delivered."""
    progress = events.groupBy("shipment_id").agg(
        F.min(F.when(F.col("event_type") == "PICKED_UP", F.col("occurred_at"))).alias(
            "picked_up_at"
        ),
        F.min(F.when(F.col("event_type") == "DELIVERED", F.col("occurred_at"))).alias(
            "delivered_at"
        ),
        F.max_by("event_type", "occurred_at").alias("latest_event"),
    )
    return (
        with_customer_version(shipments, customers)
        .join(progress, "shipment_id", "left")
        .select(
            "shipment_id",
            "customer_key",
            "customer_id",
            "customer_match",
            "service_level",
            # Stops compare by sequence first, so these are the first and last stops.
            F.array_min("stops")["city"].alias("origin_city"),
            F.array_max("stops")["city"].alias("destination_city"),
            F.to_date("booked_at").alias("booked_date"),
            "booked_at",
            "promised_by",
            "picked_up_at",
            "delivered_at",
            "latest_event",
            (F.col("delivered_at") <= F.col("promised_by")).alias("is_on_time"),
            F.size("stops").alias("stop_count"),
            F.size("packages").alias("package_count"),
            F.expr(
                "round(aggregate(packages, 0D, (total, package) -> total + package.weight_kg), 2)"
            ).alias("total_weight_kg"),
        )
    )


def dim_date(facts: DataFrame) -> DataFrame:
    """Return every date from the first booking to the last promised or actual delivery."""
    return (
        facts.agg(
            F.min("booked_date").alias("first"),
            F.greatest(F.max(F.to_date("promised_by")), F.max(F.to_date("delivered_at"))).alias(
                "last"
            ),
        )
        .select(F.explode(F.sequence("first", "last")).alias("date"))
        .select(
            "date",
            F.year("date").alias("year"),
            F.quarter("date").alias("quarter"),
            F.month("date").alias("month"),
            F.date_format("date", "MMMM").alias("month_name"),
            F.date_format("date", "EEEE").alias("day_name"),
            (F.weekday("date") >= 5).alias("is_weekend"),
        )
    )


def daily_lane_performance(facts: DataFrame) -> DataFrame:
    """Summarise by booking date and lane. The rate covers delivered shipments only."""
    return (
        facts.groupBy("booked_date", "origin_city", "destination_city", "service_level")
        .agg(
            F.count("*").alias("shipments"),
            F.count("delivered_at").alias("delivered_shipments"),
            F.count_if("is_on_time").alias("on_time_shipments"),
            F.round(F.sum("total_weight_kg"), 2).alias("total_weight_kg"),
        )
        .withColumn(
            "on_time_rate",
            F.expr("round(try_divide(on_time_shipments, delivered_shipments), 4)"),
        )
    )
