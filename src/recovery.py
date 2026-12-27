"""Exercise failure recovery without touching an existing warehouse."""
from local_etl import ROOT, connect, run


def snapshot(db):
    return db.execute("""SELECT watermark, COUNT(*), SUM(amount_cents)
                         FROM control CROSS JOIN silver GROUP BY watermark""").fetchone()


if __name__ == '__main__':
    with connect(':memory:') as db:
        run(db, ROOT / 'data/full.csv')
        batch = ROOT / 'data/incremental.csv'
        before = snapshot(db)
        print('Before failure', before)
        try:
            run(db, batch, fail=True)
        except RuntimeError as error:
            if str(error) != 'Simulated failure before checkpoint':
                raise
        if snapshot(db) != before:
            raise RuntimeError('Partial load detected')
        print('After rollback', snapshot(db))
        run(db, batch)
        print('After retry', snapshot(db))
        print('Replay', run(db, batch)['status'])
