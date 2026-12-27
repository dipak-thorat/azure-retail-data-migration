"""Regression scenarios for the release controls."""
import sqlite3
import unittest
from pathlib import Path

import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from local_etl import connect, run

from tempfile import TemporaryDirectory
from backfill import backfill


class Controls(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "late.csv"
        self.file = Path(tmp.name) / "test.db"
        self.db = connect(self.file)
        self.addCleanup(self.db.close)
        for name in ["full", "incremental"]:
            run(self.db, ROOT / f"data/{name}.csv")
        self.bound = self.db.execute("SELECT watermark FROM control").fetchone()[0]
        self.path.write_text("sale_id,store_id,product_category,business_date,amount,last_modified,channel\n"
                             "S010,STORE02,Grocery,2024-12-01,1.00,2024-12-01T01:00:00,web\n")

    def replay(self):
        return backfill(self.db, self.path, "2024-12-01", "2024-12-31", self.bound)

    def test_old_window_and_additive_field(self):
        self.assertEqual(self.replay(), ("SUCCESS", 1, self.bound))
        self.assertEqual(self.replay()[0], "SKIPPED")
        self.assertEqual(self.db.execute("SELECT watermark FROM control").fetchone()[0], self.bound)
        self.assertEqual(self.db.execute("SELECT SUM(total_cents) FROM gold").fetchone()[0], 59823)

    def test_drift(self):
        self.path.write_text(self.path.read_text().replace("channel","unknown"))
        with self.assertRaisesRegex(ValueError, "drift"):
            self.replay()

    def test_concurrent_writer(self):
        other = connect(self.file)
        self.addCleanup(other.close)
        other.execute("BEGIN IMMEDIATE")
        self.db.execute("PRAGMA busy_timeout=1")
        with self.assertRaises(sqlite3.OperationalError):
            self.replay()
        other.execute("UPDATE control SET watermark='2026-01-01T00:00:00'")
        other.commit()
        with self.assertRaisesRegex(ValueError, "stale"):
            self.replay()

if __name__ == "__main__":
    unittest.main(verbosity=2)
