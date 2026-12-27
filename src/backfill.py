"""Bounded repair of late sales outside the normal 48-hour overlap."""
import csv
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from local_etl import FIELDS, _load


def backfill(db, source, start, end, checkpoint):
    if date.fromisoformat(start) > date.fromisoformat(end):
        raise ValueError("reversed interval")
    with source.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream, strict=True)
        if reader.fieldnames not in (FIELDS, FIELDS + ["channel"]):
            raise ValueError("schema drift")
        selected = []
        for row in reader:
            if None in row or None in row.values():
                raise ValueError("ragged input")
            day = date.fromisoformat(row["business_date"]).isoformat()
            if start <= day <= end:
                selected.append([row[k] for k in FIELDS])
    if not selected:
        raise ValueError("empty window")
    with TemporaryDirectory() as folder, db:
        db.execute("BEGIN IMMEDIATE")
        original = db.execute("SELECT watermark FROM control WHERE id=1").fetchone()[0]
        if original != checkpoint:
            raise ValueError("stale checkpoint")
        batch = Path(folder) / f"repair-{start}-{end}-{source.name}"
        with batch.open("w", newline="", encoding="utf-8") as stream:
            writer = csv.writer(stream)
            writer.writerow(FIELDS)
            writer.writerows(selected)
        result = _load(db, batch, False, 0)
        db.execute("UPDATE control SET watermark=? WHERE id=1", (original,))
        return result["status"], len(selected), original


if __name__ == "__main__":
    from argparse import ArgumentParser
    from local_etl import connect
    parser = ArgumentParser()
    parser.add_argument("database", type=Path)
    parser.add_argument("file", type=Path)
    parser.add_argument("start")
    parser.add_argument("end")
    parser.add_argument("checkpoint")
    args = parser.parse_args()
    if not args.database.is_file():
        parser.error("provide an initialized database")
    print(backfill(connect(args.database), args.file, args.start, args.end, args.checkpoint))
