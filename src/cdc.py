"""Model ordered update and delete events after a snapshot."""
import csv
from local_etl import ROOT, connect, run


def apply(db, changes):
    with db:
        for event in changes:
            seq = int(event["sequence"])
            key, op = event["sale_id"], event["operation"]
            if op not in {"U", "D"} or seq < 1:
                raise ValueError("CDC_INVALID")
            amount = int(event["amount_cents"]) if op == "U" else None
            old = db.execute("SELECT * FROM applied_changes WHERE seq=?", (seq,)).fetchone()
            version = (seq, key, op, amount)
            if old:
                if version != old:
                    raise ValueError("DQ_CONFLICT")
                continue
            if not db.execute("SELECT 1 FROM fact_sales WHERE sale_id=?", (key,)).fetchone():
                raise ValueError("CDC_UNKNOWN_KEY")
            db.execute("INSERT INTO applied_changes VALUES (?,?,?,?)", version)
            db.execute("""UPDATE fact_sales SET change_seq=?, deleted=?,
                        amount_cents=COALESCE(?,amount_cents)
                        WHERE sale_id=? AND change_seq<?""", (seq, op == "D", amount, key, seq))


def snapshot(db):
    for name in ("full", "incremental"):
        run(db, ROOT / f"data/{name}.csv")
    db.executescript((ROOT / "sql/star.sql").read_text())


if __name__ == "__main__":
    with connect(":memory:") as db:
        snapshot(db)
        with (ROOT / "data/changes.csv").open() as source:
            apply(db, csv.DictReader(source))
        print(db.execute("SELECT COUNT(*),SUM(amount_cents) FROM active_sales").fetchone())
