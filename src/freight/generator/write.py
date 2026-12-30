"""Write generated data as landing files."""

import csv
import io
import json
import xml.etree.ElementTree as ET
from collections.abc import Callable, Iterable
from datetime import date, datetime
from pathlib import Path
from typing import Any

from freight.generator.build import START, Dataset, Row


def write(dataset: Dataset, out: Path) -> None:
    """Write landing files and the answer key. Existing output is never overwritten."""
    landing, answer_key = out / "landing", out / "answer_key.json"
    if landing.exists() or answer_key.exists():
        raise FileExistsError(f"{out} already holds generated data. Choose another folder.")

    for manifest in dataset.manifests:
        _write_text(
            landing / "shipments" / f"{manifest['manifest_id']}.xml", _manifest_xml(manifest)
        )
    _write_json_lines(
        landing / "tracking_events",
        dataset.tracking_events,
        day=lambda row: row["received_at"].date(),
    )
    _write_json_lines(
        landing / "customers", dataset.customer_changes, day=lambda row: row["lands_on"]
    )
    _write_text(landing / "carriers" / f"{START:%Y-%m-%d}.csv", _csv(dataset.carriers))
    _write_text(answer_key, json.dumps(dataset.answer_key, indent=2) + "\n")


def _write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    # Fixed line endings keep files identical on every operating system.
    path.write_text(text, encoding="utf-8", newline="\n")


def _timestamp(value: datetime) -> str:
    return value.strftime("%Y-%m-%dT%H:%M:%SZ")


def _write_json_lines(folder: Path, rows: Iterable[Row], day: Callable[[Row], date]) -> None:
    by_day: dict[date, list[str]] = {}
    for row in rows:
        fields = {
            key: _timestamp(value) if isinstance(value, datetime) else value
            for key, value in row.items()
            if key != "lands_on"
        }
        by_day.setdefault(day(row), []).append(json.dumps(fields))
    for landed, lines in sorted(by_day.items()):
        _write_text(folder / f"{landed:%Y-%m-%d}.json", "\n".join(lines) + "\n")


def _csv(rows: list[Row]) -> str:
    text = io.StringIO()
    writer = csv.DictWriter(text, fieldnames=list(rows[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return text.getvalue()


def _manifest_xml(manifest: Row) -> str:
    root = ET.Element("manifests")
    node = ET.SubElement(
        root,
        "manifest",
        manifest_id=manifest["manifest_id"],
        created_at=_timestamp(manifest["created_at"]),
    )
    shipments = ET.SubElement(node, "shipments")
    for row in manifest["shipments"]:
        shipment = ET.SubElement(shipments, "shipment")
        for key in ("shipment_id", "customer_id", "service_level", "booked_at", "promised_by"):
            _add_text(shipment, key, row[key])
        stops = ET.SubElement(shipment, "stops")
        for stop in row["stops"]:
            element = ET.SubElement(
                stops, "stop", sequence=str(stop["sequence"]), type=stop["type"]
            )
            _add_text(element, "city", stop["city"])
        packages = ET.SubElement(shipment, "packages")
        for package in row["packages"]:
            element = ET.SubElement(packages, "package")
            for key in ("package_id", "weight_kg", "description"):
                _add_text(element, key, package[key])
    ET.indent(root)
    return ET.tostring(root, encoding="unicode") + "\n"


def _add_text(parent: ET.Element, tag: str, value: Any) -> None:
    """Add a child element. Missing values are left out, as real feeds often do."""
    if value is not None:
        text = _timestamp(value) if isinstance(value, datetime) else str(value)
        ET.SubElement(parent, tag).text = text
