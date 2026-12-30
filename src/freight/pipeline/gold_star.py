"""Gold: the star schema and the lane summary."""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from freight.transforms import gold

spark = SparkSession.getActiveSession()
GOLD = spark.conf.get("freight.gold_schema")


@dp.materialized_view(
    name=f"{GOLD}.dim_customer", comment="One row per customer version, with its valid dates"
)
def dim_customer():
    return gold.dim_customer(spark.read.table("customers_history"))


@dp.materialized_view(
    name=f"{GOLD}.fact_shipment",
    comment="One row per shipment, linked to the customer version that applied at booking",
)
@dp.expect("customer_version_found", "customer_match <> 'unmatched'")
def fact_shipment():
    return gold.fact_shipment(
        spark.read.table("shipments"),
        spark.read.table("tracking_events"),
        spark.read.table(f"{GOLD}.dim_customer"),
    )


@dp.materialized_view(name=f"{GOLD}.dim_date", comment="One row per calendar date in use")
def dim_date():
    return gold.dim_date(spark.read.table(f"{GOLD}.fact_shipment"))


@dp.materialized_view(
    name=f"{GOLD}.daily_lane_performance",
    comment="On-time delivery by booking date, origin, destination and service level",
)
def daily_lane_performance():
    return gold.daily_lane_performance(spark.read.table(f"{GOLD}.fact_shipment"))
