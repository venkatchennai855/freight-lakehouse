"""Run every dashboard query locally, so a renamed gold column fails here and not in a chart."""

import json
import re
from pathlib import Path

import pytest
from pyspark.sql import functions as F

DASHBOARD = json.loads(
    (Path(__file__).parents[2] / "dashboards" / "on_time_delivery.lvdash.json").read_text(
        encoding="utf-8"
    )
)
[DATASET] = DASHBOARD["datasets"]
MEASURES = {column["displayName"]: column["expression"] for column in DATASET["columns"]}
WIDGETS = {
    item["widget"]["name"]: item["widget"]
    for page in DASHBOARD["pages"]
    for item in page["layout"]
    if "queries" in item["widget"]
}


def widget_sql(widget: dict, dataset: str) -> str:
    """Write the widget's query as plain SQL over an already created dataset view."""
    [query] = [entry["query"] for entry in widget["queries"]]
    fields = ", ".join(
        re.sub(r"MEASURE\(`(.+?)`\)", lambda match: MEASURES[match[1]], field["expression"])
        + f" AS `{field['name']}`"
        for field in query["fields"]
    )
    where = " AND ".join(item["expression"] for item in query.get("filters", [])) or "true"
    grouping = "" if query["disaggregated"] else " GROUP BY ALL"
    return f"SELECT {fields} FROM {dataset} WHERE {where}{grouping}"


def field_names(encodings: object) -> set[str]:
    if isinstance(encodings, list):
        return set().union(*map(field_names, encodings))
    if isinstance(encodings, dict):
        found = {encodings["fieldName"]} if "fieldName" in encodings else set()
        return found.union(*map(field_names, encodings.values()))
    return set()


@pytest.fixture(scope="module")
def dashboard(spark):
    """The dataset over five shipments. The latest delivery is on 4 January at 12:00."""
    spark.sql(
        """SELECT shipment_id, 'key' AS customer_key, 'express' AS service_level,
                'Perth' AS origin_city, 'Cairns' AS destination_city,
                DATE'2026-01-02' AS booked_date, CAST(promised AS TIMESTAMP) AS promised_by,
                CAST(delivered AS TIMESTAMP) AS delivered_at, delivered <= promised AS is_on_time
            FROM VALUES
                ('early', '2026-01-03 09:00:00', '2026-01-03 08:00:00'),
                ('exact', '2026-01-03 09:00:00', '2026-01-03 09:00:00'),
                ('late', '2026-01-04 09:00:00', '2026-01-04 12:00:00'),
                ('overdue', '2026-01-04 02:00:00', NULL),
                ('moving', '2026-01-05 09:00:00', NULL)
            AS shipments(shipment_id, promised, delivered)"""
    ).createOrReplaceTempView("fact_shipment")
    spark.sql("SELECT 'other' AS customer_key, 'Name' AS name").createOrReplaceTempView(
        "dim_customer"
    )
    spark.sql("".join(DATASET["queryLines"])).createOrReplaceTempView("dashboard_shipments")
    return spark.table("dashboard_shipments")


def test_each_shipment_has_the_right_outcome(dashboard):
    rows = {row.shipment_id: row for row in dashboard.collect()}
    assert {name: row.outcome for name, row in rows.items()} == {
        "early": "On time",
        "exact": "On time",
        "late": "Late",
        "overdue": "Overdue",
        "moving": "On its way",
    }
    assert (rows["late"].hours_past_promise, rows["late"].delay) == (3, "2 to 4 h")
    assert (rows["overdue"].hours_past_promise, rows["overdue"].delay) == (10, "8 to 16 h")
    assert rows["late"].customer == "Unknown"


def test_measures(dashboard):
    [row] = dashboard.agg(*(F.expr(sql).alias(name) for name, sql in MEASURES.items())).collect()
    assert row.asDict() == {
        "Shipments": 5,
        "On-time rate": pytest.approx(2 / 3),
        "Promise kept rate": 0.5,
        "Delivered late": 1,
        "Overdue shipments": 1,
    }


@pytest.mark.parametrize("name", WIDGETS)
def test_widget_query_runs_and_supplies_its_fields(spark, dashboard, name):
    widget = WIDGETS[name]
    result = spark.sql(widget_sql(widget, "dashboard_shipments"))
    assert result.count() > 0
    assert field_names(widget["spec"]["encodings"]) == set(result.columns)
