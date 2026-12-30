"""Build synthetic freight data, including known defects, from a seed."""

import copy
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from random import Random
from typing import Any

START = datetime(2026, 1, 1, tzinfo=UTC)
CITIES = ["Adelaide", "Brisbane", "Cairns", "Darwin", "Hobart", "Melbourne", "Perth", "Sydney"]
SEGMENTS = ["enterprise", "mid_market", "small_business"]
SERVICE_DAYS = {"economy": 5, "standard": 3, "express": 1}
EVENT_TYPES = ["PICKED_UP", "ARRIVED_HUB", "OUT_FOR_DELIVERY", "DELIVERED"]
CARRIERS = ["Coastline Freight", "Fraser, Lee & Co", "Outback Haulage", "Red Dune Logistics"]
GOODS = ["books", "clothing", "furniture", "machine parts", "medical supplies", "toys"]

Row = dict[str, Any]


@dataclass(frozen=True)
class GeneratorSettings:
    seed: int = 42
    customers: int = 50
    shipments: int = 500
    days: int = 14

    def __post_init__(self) -> None:
        if self.customers < 1 or self.shipments < 1:
            raise ValueError("customers and shipments must be at least 1")
        if self.days < 7:
            raise ValueError("days must be at least 7")


@dataclass(frozen=True)
class Dataset:
    manifests: list[Row]
    tracking_events: list[Row]
    customer_changes: list[Row]
    carriers: list[Row]
    answer_key: Row


def build(settings: GeneratorSettings) -> Dataset:
    rng = Random(settings.seed)
    changes, lifetimes = _customer_changes(rng, settings)
    shipments, bad_shipments = _shipments(rng, settings, lifetimes)
    corrections = _corrections(rng, shipments)
    manifests = _manifests(shipments + bad_shipments, corrections)

    current = {row["shipment_id"]: row for row in shipments}
    current.update({row["shipment_id"]: row for row in corrections})
    events, event_key = _tracking_events(rng, list(current.values()))

    carriers = _carriers(settings)

    operations = Counter(row["operation"] for row in changes)
    answer_key = {
        "settings": {
            "seed": settings.seed,
            "customers": settings.customers,
            "shipments": settings.shipments,
            "days": settings.days,
        },
        "shipments": {
            "rows_written": len(shipments) + len(bad_shipments) + len(corrections),
            "valid_unique": len(current),
            "superseded": len(corrections),
            "quarantined": dict(sorted(Counter(row["defect"] for row in bad_shipments).items())),
            "current_stops": sum(len(row["stops"]) for row in current.values()),
            "current_packages": sum(len(row["packages"]) for row in current.values()),
            "booked_before_first_customer_version": sum(
                row["booked_at"] < lifetimes[row["customer_id"]][0] for row in current.values()
            ),
            "by_customer_city_at_booking": _customer_cities(changes, list(current.values())),
        },
        "tracking_events": event_key,
        "customers": {
            "rows_written": len(changes),
            "history_versions": operations["INSERT"] + operations["UPDATE"],
            "current": operations["INSERT"] - operations["DELETE"],
            "deleted": operations["DELETE"],
        },
        "carriers": {"rows_written": len(carriers)},
    }
    return Dataset(manifests, events, changes, carriers, answer_key)


def _moment(rng: Random, start: datetime, end: datetime) -> datetime:
    return start + timedelta(seconds=rng.randint(0, int((end - start).total_seconds())))


def _customer_changes(
    rng: Random, settings: GeneratorSettings
) -> tuple[list[Row], dict[str, tuple[datetime, datetime | None]]]:
    """Return the change feed, and when each customer was created and deleted."""
    changes: list[Row] = []
    lifetimes = {}
    end = START + timedelta(days=settings.days)
    for number in range(1, settings.customers + 1):
        customer = {
            "customer_id": f"C{number:05d}",
            "name": f"Customer {number:05d}",
            "city": rng.choice(CITIES),
            "segment": rng.choice(SEGMENTS),
        }
        created = _moment(rng, START, START + timedelta(days=2))
        changes.append({"operation": "INSERT", "changed_at": created, **customer})

        changed = created
        for _ in range(rng.choice([0, 0, 1, 1, 2])):
            changed = _moment(rng, changed + timedelta(hours=1), changed + timedelta(days=2))
            # Always a real change, so every update produces a new history version.
            customer["city"] = rng.choice([city for city in CITIES if city != customer["city"]])
            changes.append({"operation": "UPDATE", "changed_at": changed, **customer})

        deleted = None
        if rng.random() < 0.1:
            deleted = _moment(rng, changed + timedelta(hours=1), end)
            changes.append({"operation": "DELETE", "changed_at": deleted, **customer})
        lifetimes[customer["customer_id"]] = (created, deleted)

    # Some changes reach the feed a day late, so files arrive out of order.
    for row in changes:
        row["lands_on"] = (row["changed_at"] + timedelta(days=rng.random() < 0.1)).date()
    rng.shuffle(changes)
    return changes, lifetimes


def _carriers(settings: GeneratorSettings) -> list[Row]:
    # A separate random stream, so adding this source left the other files unchanged.
    rng = Random(f"{settings.seed}:carriers")
    return [
        {
            "carrier_id": f"R{number:03d}",
            "name": name,
            "home_city": rng.choice(CITIES),
            "service_level": rng.choice(sorted(SERVICE_DAYS)),
            "active": rng.random() < 0.8,
        }
        for number, name in enumerate(CARRIERS, start=1)
    ]


def _customer_cities(changes: list[Row], shipments: list[Row]) -> dict[str, int]:
    """Count shipments by the city their customer had at booking, or first had if booked earlier."""
    versions: dict[str, list[Row]] = {}
    for change in sorted(changes, key=lambda row: row["changed_at"]):
        if change["operation"] != "DELETE":
            versions.setdefault(change["customer_id"], []).append(change)
    cities: Counter[str] = Counter()
    for shipment in shipments:
        history = versions[shipment["customer_id"]]
        applied = [row for row in history if row["changed_at"] <= shipment["booked_at"]]
        cities[applied[-1]["city"] if applied else history[0]["city"]] += 1
    return dict(sorted(cities.items()))


def _shipments(
    rng: Random,
    settings: GeneratorSettings,
    lifetimes: dict[str, tuple[datetime, datetime | None]],
) -> tuple[list[Row], list[Row]]:
    """Return valid shipments and shipments with exactly one defect each."""
    good, bad = [], []
    end = START + timedelta(days=settings.days)
    customer_ids = sorted(lifetimes)
    for number in range(1, settings.shipments + 1):
        customer_id = rng.choice(customer_ids)
        # Nobody books after being deleted.
        booked = _moment(rng, START, (lifetimes[customer_id][1] or end) - timedelta(seconds=1))
        service = rng.choice(sorted(SERVICE_DAYS))
        cities = rng.sample(CITIES, rng.randint(2, 4))
        shipment = {
            "shipment_id": f"S{number:07d}",
            "customer_id": customer_id,
            "service_level": service,
            "booked_at": booked,
            "promised_by": booked + timedelta(days=SERVICE_DAYS[service]),
            "stops": [
                {
                    "sequence": position,
                    "type": "pickup"
                    if position == 1
                    else "delivery"
                    if position == len(cities)
                    else "hub",
                    "city": city,
                }
                for position, city in enumerate(cities, start=1)
            ],
            "packages": [
                {
                    "package_id": f"P{number:07d}-{item}",
                    "weight_kg": round(rng.uniform(0.5, 80), 2),
                    # An optional field, left out of some packages.
                    "description": rng.choice(GOODS) if rng.random() < 0.8 else None,
                }
                for item in range(1, rng.randint(1, 4) + 1)
            ],
        }
        if rng.random() < 0.05:
            _break_shipment(rng, shipment)
            bad.append(shipment)
        else:
            good.append(shipment)
    return good, bad


def _break_shipment(rng: Random, shipment: Row) -> None:
    defect = rng.choice(["missing_customer_id", "non_positive_weight", "no_packages"])
    shipment["defect"] = defect
    if defect == "missing_customer_id":
        shipment["customer_id"] = None
    elif defect == "non_positive_weight":
        shipment["packages"][0]["weight_kg"] = -1.0
    else:
        shipment["packages"] = []


def _corrections(rng: Random, shipments: list[Row]) -> list[Row]:
    """Send some shipments again with a package removed."""
    corrections = []
    for shipment in shipments:
        if len(shipment["packages"]) > 1 and rng.random() < 0.08:
            corrected = copy.deepcopy(shipment)
            corrected["packages"].pop()
            corrections.append(corrected)
    return corrections


def _manifests(shipments: list[Row], corrections: list[Row]) -> list[Row]:
    """Group shipments into one manifest per booking day, plus one for that day's corrections."""
    manifests = []
    for kind, rows, delay in (("A", shipments, 1), ("B", corrections, 2)):
        by_day: dict[Any, list[Row]] = {}
        for row in rows:
            by_day.setdefault(row["booked_at"].date(), []).append(row)
        for day, day_rows in sorted(by_day.items()):
            created = datetime(day.year, day.month, day.day, tzinfo=UTC) + timedelta(days=delay)
            manifests.append(
                {
                    "manifest_id": f"M{day:%Y%m%d}-{kind}",
                    "created_at": created,
                    "shipments": sorted(day_rows, key=lambda row: row["shipment_id"]),
                }
            )
    return manifests


def _tracking_events(rng: Random, shipments: list[Row]) -> tuple[list[Row], Row]:
    events: list[Row] = []
    bad: Counter[str] = Counter()
    delivered = on_time = 0

    for shipment in shipments:
        allowed = shipment["promised_by"] - shipment["booked_at"]
        steps = len(EVENT_TYPES) if rng.random() < 0.9 else rng.randint(1, len(EVENT_TYPES) - 1)
        # Above 1 means the delivery misses its promised time.
        pace = rng.uniform(0.5, 1.2)
        for step in range(steps):
            occurred = shipment["booked_at"] + allowed * pace * (step + 1) / len(EVENT_TYPES)
            occurred = occurred.replace(microsecond=0)
            delay = timedelta(minutes=rng.randint(1, 30))
            if rng.random() < 0.05:
                delay += timedelta(days=rng.randint(1, 3))
            stops = shipment["stops"]
            events.append(
                {
                    "event_id": f"E{shipment['shipment_id'][1:]}-{step + 1}",
                    "shipment_id": shipment["shipment_id"],
                    "event_type": EVENT_TYPES[step],
                    "city": stops[0 if step == 0 else -1 if step >= 2 else len(stops) // 2]["city"],
                    "occurred_at": occurred,
                    "received_at": occurred + delay,
                }
            )
        if steps == len(EVENT_TYPES):
            delivered += 1
            on_time += events[-1]["occurred_at"] <= shipment["promised_by"]

    valid = len(events)
    duplicates = [
        {**event, "received_at": event["received_at"] + timedelta(minutes=rng.randint(1, 90))}
        for event in events
        if rng.random() < 0.03
    ]
    broken = []
    for number, event in enumerate(rng.sample(events, max(1, valid // 50)), start=1):
        defect = rng.choice(["missing_shipment_id", "unknown_event_type"])
        bad[defect] += 1
        change = (
            {"shipment_id": None}
            if defect == "missing_shipment_id"
            else {"event_type": "TELEPORTED"}
        )
        broken.append({**event, "event_id": f"X{number:07d}", **change})

    events = events + duplicates + broken
    rng.shuffle(events)
    return events, {
        "rows_written": len(events),
        "valid_unique": valid,
        "duplicates": len(duplicates),
        "quarantined": dict(sorted(bad.items())),
        "delivered_shipments": delivered,
        "on_time_shipments": on_time,
    }
