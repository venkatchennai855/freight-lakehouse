"""Check the answer key by recounting the written files independently."""

import csv
import json
import subprocess
import sys
import xml.etree.ElementTree as ET
from collections import Counter
from pathlib import Path

import pytest

from freight.generator import GeneratorSettings, build, write

EVENT_TYPES = {"PICKED_UP", "ARRIVED_HUB", "OUT_FOR_DELIVERY", "DELIVERED"}


@pytest.fixture(scope="module", params=[1, 42, 2026])
def output(request, tmp_path_factory) -> Path:
    out = tmp_path_factory.mktemp("generated")
    write(build(GeneratorSettings(seed=request.param)), out)
    return out


def answer_key(out: Path) -> dict:
    return json.loads((out / "answer_key.json").read_text(encoding="utf-8"))


def json_rows(out: Path, source: str) -> list[dict]:
    files = sorted((out / "landing" / source).glob("*.json"))
    return [
        json.loads(line) for file in files for line in file.read_text(encoding="utf-8").splitlines()
    ]


def shipment_rows(out: Path) -> list[dict]:
    rows = []
    for file in (out / "landing" / "shipments").glob("*.xml"):
        for manifest in ET.parse(file).getroot().iter("manifest"):
            for node in manifest.iter("shipment"):
                rows.append(
                    {
                        "created_at": manifest.get("created_at"),
                        "id": node.findtext("shipment_id"),
                        "customer_id": node.findtext("customer_id"),
                        "booked_at": node.findtext("booked_at"),
                        "promised_by": node.findtext("promised_by"),
                        "stops": len(node.findall("stops/stop")),
                        "weights": [
                            float(w.text) for w in node.findall("packages/package/weight_kg")
                        ],
                    }
                )
    return rows


def shipment_defect(row: dict) -> str | None:
    if row["customer_id"] is None:
        return "missing_customer_id"
    if not row["weights"]:
        return "no_packages"
    return "non_positive_weight" if min(row["weights"]) <= 0 else None


def current_shipments(out: Path) -> dict[str, dict]:
    valid = [row for row in shipment_rows(out) if shipment_defect(row) is None]
    return {row["id"]: row for row in sorted(valid, key=lambda row: row["created_at"])}


def event_defect(row: dict) -> str | None:
    if row["shipment_id"] is None:
        return "missing_shipment_id"
    return None if row["event_type"] in EVENT_TYPES else "unknown_event_type"


def test_shipment_counts_match_files(output):
    key, rows = answer_key(output)["shipments"], shipment_rows(output)
    current = current_shipments(output)
    defects = Counter(defect for row in rows if (defect := shipment_defect(row)))

    assert key["rows_written"] == len(rows)
    assert key["quarantined"] == defects
    assert key["valid_unique"] == len(current)
    assert key["superseded"] == len(rows) - defects.total() - len(current)
    assert key["current_stops"] == sum(row["stops"] for row in current.values())
    assert key["current_packages"] == sum(len(row["weights"]) for row in current.values())


def test_event_counts_match_files(output):
    key, rows = answer_key(output)["tracking_events"], json_rows(output, "tracking_events")
    defects = Counter(defect for row in rows if (defect := event_defect(row)))
    valid = {row["event_id"]: row for row in rows if event_defect(row) is None}

    assert key["rows_written"] == len(rows)
    assert key["quarantined"] == defects
    assert key["valid_unique"] == len(valid)
    assert key["duplicates"] == len(rows) - defects.total() - len(valid)

    promised = {row["id"]: row["promised_by"] for row in current_shipments(output).values()}
    deliveries = [row for row in valid.values() if row["event_type"] == "DELIVERED"]
    assert key["delivered_shipments"] == len(deliveries)
    assert key["on_time_shipments"] == sum(
        row["occurred_at"] <= promised[row["shipment_id"]] for row in deliveries
    )


def test_customer_counts_match_files(output):
    key, rows = answer_key(output)["customers"], json_rows(output, "customers")
    by_customer: dict[str, list[dict]] = {}
    for row in sorted(rows, key=lambda row: row["changed_at"]):
        by_customer.setdefault(row["customer_id"], []).append(row)

    versions = current = 0
    for history in by_customer.values():
        assert history[0]["operation"] == "INSERT"
        assert len({row["changed_at"] for row in history}) == len(history)
        for before, after in zip(history, history[1:], strict=False):
            if after["operation"] == "UPDATE":
                assert before["city"] != after["city"]
        versions += sum(row["operation"] != "DELETE" for row in history)
        current += history[-1]["operation"] != "DELETE"

    assert key["rows_written"] == len(rows)
    assert key["history_versions"] == versions
    assert key["current"] == current
    assert key["deleted"] == len(by_customer) - current


def test_carrier_count_matches_file(output):
    [file] = (output / "landing" / "carriers").glob("*.csv")
    with file.open(encoding="utf-8", newline="") as lines:
        rows = list(csv.DictReader(lines))
    assert answer_key(output)["carriers"]["rows_written"] == len(rows)
    # At least one name needs quoting, so a reader that splits on every comma would fail.
    assert any("," in row["name"] for row in rows)


def test_bookings_fit_customer_history(output):
    created, deleted = {}, {}
    for row in json_rows(output, "customers"):
        if row["operation"] == "INSERT":
            created[row["customer_id"]] = row["changed_at"]
        elif row["operation"] == "DELETE":
            deleted[row["customer_id"]] = row["changed_at"]

    current = current_shipments(output).values()
    assert all(row["booked_at"] < deleted.get(row["customer_id"], "9999") for row in current)
    early = sum(row["booked_at"] < created[row["customer_id"]] for row in current)
    assert answer_key(output)["shipments"]["booked_before_first_customer_version"] == early


def test_customer_city_at_booking_matches_files(output):
    changes = [row for row in json_rows(output, "customers") if row["operation"] != "DELETE"]
    at_booking, latest = Counter(), Counter()
    for shipment in current_shipments(output).values():
        own = [row for row in changes if row["customer_id"] == shipment["customer_id"]]
        earlier = [row for row in own if row["changed_at"] <= shipment["booked_at"]]
        version = (
            max(earlier, key=lambda row: row["changed_at"])
            if earlier
            else min(own, key=lambda row: row["changed_at"])
        )
        at_booking[version["city"]] += 1
        latest[max(own, key=lambda row: row["changed_at"])["city"]] += 1

    assert answer_key(output)["shipments"]["by_customer_city_at_booking"] == at_booking
    # Otherwise the key could not tell a join to history from a join to current details.
    assert at_booking != latest


def test_default_data_contains_every_awkward_case(tmp_path):
    write(build(GeneratorSettings()), tmp_path)
    key = answer_key(tmp_path)
    assert set(key["shipments"]["quarantined"]) == {
        "missing_customer_id",
        "no_packages",
        "non_positive_weight",
    }
    assert set(key["tracking_events"]["quarantined"]) == {
        "missing_shipment_id",
        "unknown_event_type",
    }
    assert key["shipments"]["superseded"] > 0
    assert key["shipments"]["booked_before_first_customer_version"] > 0
    assert key["tracking_events"]["duplicates"] > 0
    assert key["customers"]["deleted"] > 0
    changes = [row["changed_at"] for row in json_rows(tmp_path, "customers")]
    assert changes != sorted(changes)


def test_same_seed_gives_identical_files_across_processes(tmp_path):
    def generate(name: str, seed: int) -> dict[str, bytes]:
        out = tmp_path / name
        command = [sys.executable, "-m", "freight.generator", "--out", str(out)]
        subprocess.run([*command, "--seed", str(seed)], check=True, capture_output=True)
        return {
            file.relative_to(out).as_posix(): file.read_bytes()
            for file in out.rglob("*")
            if file.is_file()
        }

    first = generate("first", 7)
    assert first == generate("second", 7)
    assert first != generate("other", 8)
    assert not any(b"\r" in content for content in first.values())


def test_existing_output_is_not_overwritten(tmp_path):
    dataset = build(GeneratorSettings(customers=5, shipments=5))
    write(dataset, tmp_path)
    with pytest.raises(FileExistsError):
        write(dataset, tmp_path)


@pytest.mark.parametrize("change", [{"customers": 0}, {"shipments": 0}, {"days": 1}])
def test_impossible_sizes_are_rejected(change):
    with pytest.raises(ValueError):
        GeneratorSettings(**change)
