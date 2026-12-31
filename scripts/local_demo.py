"""Synthetic, local-only airport operations reference pipeline (Python 3.10+).

No credentials, cloud connections, airline feeds, or third-party packages.
All identifiers and events are fictional. Never overwrite an existing output.
"""
from __future__ import annotations

import argparse
import csv
import json
import random
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

FLIGHT_FIELDS = (
    "flight_id", "date", "origin", "dest", "gate_id",
    "scheduled_departure", "actual_departure", "scheduled_arrival",
    "actual_arrival", "departure_delay_mins", "arrival_delay_mins", "baggage_count",
)
INCIDENT_FIELDS = ("incident_id", "flight_id", "incident_type")


def timestamp(value: datetime) -> str:
    return value.isoformat(timespec="seconds")


def generate(rows: int, seed: int) -> tuple[list[dict], list[dict]]:
    if not 1 <= rows <= 100_000:
        raise ValueError("rows must be between 1 and 100000")
    rng = random.Random(seed)
    base = datetime(2025, 1, 1, tzinfo=timezone.utc)
    flights, incidents = [], []
    for i in range(rows):
        scheduled = base + timedelta(minutes=i * 13)
        scheduled_arrival = scheduled + timedelta(minutes=rng.choice((75, 120, 180, 240)))
        departure_delay = rng.randint(-10, 90)
        arrival_delay = rng.randint(-15, 100)
        duration = int((scheduled_arrival - scheduled).total_seconds() / 60)
        arrival_delay = max(arrival_delay, departure_delay - duration + 1)
        origin = rng.choice(("SYN-A", "SYN-B", "SYN-C"))
        dest = rng.choice([code for code in ("SYN-A", "SYN-B", "SYN-C") if code != origin])
        flight_id = f"SYN-F{i + 1:06d}"
        flights.append({
            "flight_id": flight_id, "date": scheduled.date().isoformat(),
            "origin": origin, "dest": dest, "gate_id": f"{origin}-G{rng.randint(1, 4)}",
            "scheduled_departure": timestamp(scheduled),
            "actual_departure": timestamp(scheduled + timedelta(minutes=departure_delay)),
            "scheduled_arrival": timestamp(scheduled_arrival),
            "actual_arrival": timestamp(scheduled_arrival + timedelta(minutes=arrival_delay)),
            "departure_delay_mins": departure_delay, "arrival_delay_mins": arrival_delay,
            "baggage_count": rng.randint(0, 250),
        })
        for _ in range(rng.choices((0, 1, 2), weights=(7, 2, 1))[0]):
            incidents.append({
                "incident_id": f"SYN-I{len(incidents)+1:06d}", "flight_id": flight_id,
                "incident_type": rng.choice(("Synthetic baggage delay", "Synthetic gate delay")),
            })
    return flights, incidents


def parse_utc(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() != timedelta(0):
        raise ValueError("timestamps must include UTC offset (+00:00)")
    return parsed


def validate(flights: list[dict], incidents: list[dict]) -> None:
    if not flights:
        raise ValueError("no flights")
    flight_ids, incident_ids = set(), set()
    for row in flights:
        if any(key not in row or row[key] is None or row[key] == "" for key in FLIGHT_FIELDS):
            raise ValueError("missing flight field")
        fid = row["flight_id"]
        if fid in flight_ids:
            raise ValueError(f"duplicate flight ID: {fid}")
        flight_ids.add(fid)
        if any(type(row[field]) is not int for field in
               ("departure_delay_mins", "arrival_delay_mins", "baggage_count")):
            raise ValueError(f"invalid integer metric: {fid}")
        if row["baggage_count"] < 0:
            raise ValueError(f"negative baggage count: {fid}")
        if not -15 <= row["departure_delay_mins"] <= 180:
            raise ValueError(f"departure delay out of range: {fid}")
        if not -30 <= row["arrival_delay_mins"] <= 240:
            raise ValueError(f"arrival delay out of range: {fid}")
        if row["origin"] == row["dest"]:
            raise ValueError(f"same origin and destination: {fid}")
        sd, ad, sa, aa = (parse_utc(row[k]) for k in
                          ("scheduled_departure", "actual_departure",
                           "scheduled_arrival", "actual_arrival"))
        if sa <= sd or aa <= ad or row["date"] != sd.date().isoformat():
            raise ValueError(f"inconsistent flight times: {fid}")
        if (ad - sd).total_seconds() != 60 * row["departure_delay_mins"]:
            raise ValueError(f"departure delay does not match timestamps: {fid}")
        if (aa - sa).total_seconds() != 60 * row["arrival_delay_mins"]:
            raise ValueError(f"arrival delay does not match timestamps: {fid}")
    for row in incidents:
        if any(key not in row or not row[key] for key in INCIDENT_FIELDS):
            raise ValueError("missing incident field")
        iid = row["incident_id"]
        if iid in incident_ids:
            raise ValueError(f"duplicate incident ID: {iid}")
        incident_ids.add(iid)
        if row["flight_id"] not in flight_ids:
            raise ValueError(f"orphan incident: {iid}")


def transform(flights: list[dict], incidents: list[dict]) -> tuple[list[dict], dict]:
    validate(flights, incidents)
    counts = Counter(row["flight_id"] for row in incidents)
    silver = [
        {**row, "incident_count": counts[row["flight_id"]],
         "on_time": row["departure_delay_mins"] <= 15 and row["arrival_delay_mins"] <= 15}
        for row in flights
    ]
    destinations, gates, baggage = defaultdict(list), defaultdict(list), Counter()
    for row in silver:
        destinations[row["dest"]].append(row)
        gates[row["gate_id"]].append(row)
        baggage[(row["origin"], row["date"])] += row["baggage_count"]
    gold = {
        "avg_delay_by_dest": [
            {"dest": dest, "avg_departure_delay": round(sum(r["departure_delay_mins"] for r in group) / len(group), 6)}
            for dest, group in sorted(destinations.items())
        ],
        "on_time_stats": [
            {"dest": dest, "on_time_flights": (n := sum(r["on_time"] for r in group)),
             "total_flights": len(group), "on_time_rate": round(n / len(group), 6)}
            for dest, group in sorted(destinations.items())
        ],
        "incident_rate_by_gate": [
            {"gate_id": gate, "total_incidents": (n := sum(r["incident_count"] for r in group)),
             "flights_handled": len(group), "incident_rate": round(n / len(group), 6)}
            for gate, group in sorted(gates.items())
        ],
        "baggage_throughput": [
            {"origin": origin, "date": date, "total_baggage": total}
            for (origin, date), total in sorted(baggage.items())
        ],
    }
    if len(silver) != len(flights):
        raise ValueError("flight count did not reconcile")
    if sum(r["total_incidents"] for r in gold["incident_rate_by_gate"]) != len(incidents):
        raise ValueError("incident count did not reconcile")
    if sum(r["total_baggage"] for r in gold["baggage_throughput"]) != sum(
        r["baggage_count"] for r in flights
    ):
        raise ValueError("baggage count did not reconcile")
    if sum(r["total_flights"] for r in gold["on_time_stats"]) != len(flights):
        raise ValueError("gold flight count did not reconcile")
    return silver, gold


def write_csv(path: Path, rows: list[dict], fields: tuple[str, ...] | None = None) -> None:
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields or tuple(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def run(output: Path, rows: int = 1000, seed: int = 42) -> dict:
    flights, incidents = generate(rows, seed)
    silver, gold = transform(flights, incidents)
    # A new output directory is mandatory; do not destroy user data.
    output.mkdir(parents=True, exist_ok=False)
    bronze = output / "bronze"
    silver_dir = output / "silver"
    gold_dir = output / "gold"
    for directory in (bronze, silver_dir, gold_dir):
        directory.mkdir()
    write_csv(bronze / "flights.csv", flights, FLIGHT_FIELDS)
    with (bronze / "incidents.jsonl").open("w", encoding="utf-8") as stream:
        for row in incidents:
            stream.write(json.dumps(row, sort_keys=True) + "\n")
    write_csv(silver_dir / "flights_enriched.csv", silver)
    for name, records in gold.items():
        write_csv(gold_dir / f"{name}.csv", records)
    report = {
        "synthetic": True, "seed": seed, "bronze_flights": len(flights),
        "bronze_incidents": len(incidents), "silver_flights": len(silver),
        "gold_flights": sum(r["total_flights"] for r in gold["on_time_stats"]),
        "gold_incidents": sum(r["total_incidents"] for r in gold["incident_rate_by_gate"]),
        "gold_baggage": sum(r["total_baggage"] for r in gold["baggage_throughput"]),
        "checks_passed": ["unique IDs", "required fields", "UTC timestamps",
                         "delay consistency", "range checks", "incident references",
                         "flight, incident and baggage reconciliation"],
    }
    (output / "validation.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path, help="new local output directory")
    parser.add_argument("--rows", type=int, default=1000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    try:
        report = run(args.out, args.rows, args.seed)
    except (ValueError, FileExistsError) as error:
        parser.error(str(error))
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
