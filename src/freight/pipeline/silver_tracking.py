"""Silver: one row per tracking event, and the rows that failed."""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from freight.transforms.quality import failed, passed, strict, with_failed_rules
from freight.transforms.tracking import TRACKING_RULES, tracking_columns

spark = SparkSession.getActiveSession()
BRONZE = spark.conf.get("freight.bronze_schema")


@dp.table(name="tracking_events_checked", private=True)
@dp.expect_all(strict(TRACKING_RULES))
def tracking_events_checked():
    events = spark.readStream.table(f"{BRONZE}.tracking_events_raw")
    return with_failed_rules(tracking_columns(events), TRACKING_RULES)


@dp.table(
    name="tracking_events_quarantine", comment="Tracking events that broke a rule, and which rules"
)
def tracking_events_quarantine():
    return failed(spark.readStream.table("tracking_events_checked"))


@dp.temporary_view(name="tracking_events_valid")
def tracking_events_valid():
    return passed(spark.readStream.table("tracking_events_checked"))


dp.create_streaming_table(name="tracking_events", comment="One row per tracking event")
dp.create_auto_cdc_flow(
    target="tracking_events",
    source="tracking_events_valid",
    keys=["event_id"],
    sequence_by="received_at",
    stored_as_scd_type=1,
)
