"""Silver: every version of each customer, and the changes that failed."""

from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from freight.transforms.customers import CUSTOMER_RULES, customer_columns
from freight.transforms.quality import failed, passed, strict, with_failed_rules

spark = SparkSession.getActiveSession()
BRONZE = spark.conf.get("freight.bronze_schema")


@dp.table(name="customers_checked", private=True)
@dp.expect_all(strict(CUSTOMER_RULES))
def customers_checked():
    changes = spark.readStream.table(f"{BRONZE}.customers_raw")
    return with_failed_rules(customer_columns(changes), CUSTOMER_RULES)


@dp.table(
    name="customers_quarantine", comment="Customer changes that broke a rule, and which rules"
)
def customers_quarantine():
    return failed(spark.readStream.table("customers_checked"))


@dp.temporary_view(name="customers_valid")
def customers_valid():
    return passed(spark.readStream.table("customers_checked"))


dp.create_streaming_table(
    name="customers_history",
    comment="One row per customer version. A delete ends the last version",
)
# Ordered by when a change happened, not when it arrived, so late files still land correctly.
dp.create_auto_cdc_flow(
    target="customers_history",
    source="customers_valid",
    keys=["customer_id"],
    sequence_by="changed_at",
    apply_as_deletes="operation = 'DELETE'",
    except_column_list=["operation", "changed_at"],
    stored_as_scd_type=2,
)
