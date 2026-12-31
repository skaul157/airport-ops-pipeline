"""Unit tests for the local, fictional-data reference path."""
import copy
import json
import tempfile
import unittest
from pathlib import Path

from scripts.local_demo import generate, run, transform, validate


class LocalDemoTests(unittest.TestCase):
    def setUp(self):
        self.flights, self.incidents = generate(100, 42)

    def test_generation_is_deterministic(self):
        self.assertEqual(generate(100, 42), (self.flights, self.incidents))

    def test_reconciliation(self):
        silver, gold = transform(self.flights, self.incidents)
        self.assertEqual(len(silver), 100)
        self.assertEqual(sum(x["total_flights"] for x in gold["on_time_stats"]), 100)
        self.assertEqual(sum(x["total_incidents"] for x in gold["incident_rate_by_gate"]), len(self.incidents))
        self.assertEqual(sum(x["total_baggage"] for x in gold["baggage_throughput"]),
                         sum(x["baggage_count"] for x in self.flights))

    def test_on_time_rule_uses_both_delays(self):
        silver, _ = transform(self.flights, self.incidents)
        for row in silver:
            self.assertEqual(row["on_time"], row["departure_delay_mins"] <= 15 and row["arrival_delay_mins"] <= 15)

    def test_duplicate_flight_rejected(self):
        with self.assertRaisesRegex(ValueError, "duplicate flight"):
            validate(self.flights + [self.flights[0]], self.incidents)

    def test_duplicate_incident_rejected(self):
        with self.assertRaisesRegex(ValueError, "duplicate incident"):
            validate(self.flights, self.incidents + [self.incidents[0]])

    def test_orphan_incident_rejected(self):
        incidents = copy.deepcopy(self.incidents)
        incidents[0]["flight_id"] = "SYN-MISSING"
        with self.assertRaisesRegex(ValueError, "orphan incident"):
            validate(self.flights, incidents)

    def test_negative_baggage_rejected(self):
        self.flights[0]["baggage_count"] = -1
        with self.assertRaisesRegex(ValueError, "negative baggage"):
            validate(self.flights, self.incidents)

    def test_inconsistent_delay_rejected(self):
        self.flights[0]["departure_delay_mins"] += 1
        with self.assertRaisesRegex(ValueError, "departure delay does not match"):
            validate(self.flights, self.incidents)

    def test_no_incidents_supported(self):
        silver, gold = transform(self.flights, [])
        self.assertTrue(all(x["incident_count"] == 0 for x in silver))
        self.assertEqual(sum(x["total_incidents"] for x in gold["incident_rate_by_gate"]), 0)

    def test_run_creates_reproducible_files_and_does_not_overwrite(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            a, b = root / "a", root / "b"
            report = run(a, 100, 42)
            self.assertTrue(report["synthetic"])
            self.assertEqual(report, json.loads((a / "validation.json").read_text()))
            run(b, 100, 42)
            paths = sorted(p.relative_to(a) for p in a.rglob("*") if p.is_file())
            self.assertEqual(len(paths), 8)
            for path in paths:
                self.assertEqual((a / path).read_bytes(), (b / path).read_bytes())
            before = (a / "validation.json").read_bytes()
            with self.assertRaises(FileExistsError):
                run(a, 100, 42)
            self.assertEqual((a / "validation.json").read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
