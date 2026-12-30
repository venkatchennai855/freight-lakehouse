"""Customer change feed rules."""

from pyspark.sql import DataFrame

CUSTOMER_RULES = {
    "missing_customer_id": "customer_id IS NOT NULL",
    "missing_change_time": "changed_at IS NOT NULL",
    "unknown_operation": "operation IN ('INSERT', 'UPDATE', 'DELETE')",
}


def customer_columns(changes: DataFrame) -> DataFrame:
    return changes.select("operation", "changed_at", "customer_id", "name", "city", "segment")
