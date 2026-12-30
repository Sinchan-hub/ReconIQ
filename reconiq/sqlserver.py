"""Publish a committed SQLite snapshot to SQL Server using one transaction."""
import argparse,os,re,sqlite3
from pathlib import Path
TABLES=("reconciliation","quality","audit","rejected","manifest","raw_valid")
def publish(db, connexion):
    import pyodbc
    with sqlite3.connect(db) as source:
        # Explicit read transaction makes all table exports one consistent snapshot.
        source.execute("BEGIN")
        with pyodbc.connect(connexion,autocommit=False) as target:
            cur=target.cursor()
            try:
                script=(Path(__file__).resolve().parents[1]/"sql"/"sqlserver.sql").read_text()
                for batch in re.split(r"(?im)^GO\s*$",script):
                    if batch.strip(): cur.execute(batch)
                for table in TABLES:
                    result=source.execute("SELECT * FROM "+table)
                    cols=[d[0] for d in result.description]
                    cur.execute("DELETE FROM dbo."+table)
                    insert="INSERT INTO dbo."+table+" ("+",".join("["+x+"]" for x in cols)+") VALUES ("+",".join("?" for _ in cols)+")"
                    while rows:=result.fetchmany(1000):
                        cur.executemany(insert,rows)
                    n=cur.execute("SELECT COUNT_BIG(*) FROM dbo."+table).fetchone()[0]
                    assert n==source.execute("SELECT COUNT(*) FROM "+table).fetchone()[0],table
                target.commit()
            except Exception:
                target.rollback(); raise
if __name__=="__main__":
    p=argparse.ArgumentParser(); p.add_argument("--db",default="state/reconiq.db"); a=p.parse_args()
    if not os.environ.get("RECONIQ_SQL_CONNECTION"): p.error("Set RECONIQ_SQL_CONNECTION first")
    publish(a.db,os.environ["RECONIQ_SQL_CONNECTION"]); print("SQL Server snapshot published")
