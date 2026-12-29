"""Record which rules each row breaks, instead of silently dropping it."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Rule name -> SQL condition a good row meets. Names describe the failure they catch.
Rules = dict[str, str]


def strict(rules: Rules) -> Rules:
    """Make a rule fail when its condition is unknown, which is how SQL treats missing values."""
    return {name: f"coalesce({condition}, false)" for name, condition in rules.items()}


def with_failed_rules(rows: DataFrame, rules: Rules) -> DataFrame:
    """Add failed_rules: the names of the rules each row breaks, empty for a good row."""
    checks = [F.when(~F.expr(condition), F.lit(name)) for name, condition in strict(rules).items()]
    return rows.withColumn("failed_rules", F.array_compact(F.array(*checks)))


def passed(rows: DataFrame) -> DataFrame:
    return rows.filter(F.size("failed_rules") == 0).drop("failed_rules")


def failed(rows: DataFrame) -> DataFrame:
    return rows.filter(F.size("failed_rules") > 0)
