"""Incremental file ingestion in a SQLite transaction, followed by snapshot reconciliation."""
import argparse, csv, hashlib, json, sqlite3, time, uuid
from pathlib import Path
from datetime import datetime, timezone
from .generate import FIELDS, write
from .core import validate, reconcile, RESULT_FIELDS

SCHEMA="""
CREATE TABLE IF NOT EXISTS raw_valid(source TEXT,row_id TEXT,order_id TEXT,business_date TEXT,amount_paise INTEGER,payment_id TEXT,channel TEXT,PRIMARY KEY(source,row_id));
CREATE TABLE IF NOT EXISTS manifest(path TEXT PRIMARY KEY, sha256 TEXT NOT NULL, run_id TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS rejected(run_id TEXT,path TEXT,line INTEGER,source TEXT,reason TEXT,payload TEXT);
CREATE TABLE IF NOT EXISTS quality(run_id TEXT,path TEXT,source TEXT,total INTEGER,accepted INTEGER,rejected INTEGER,completeness_pct REAL,validity_pct REAL,uniqueness_pct REAL,quality_pct REAL);
CREATE TABLE IF NOT EXISTS audit(run_id TEXT PRIMARY KEY,started TEXT,ended TEXT,status TEXT,files INTEGER,accepted INTEGER,rejected INTEGER,error TEXT);
CREATE TABLE IF NOT EXISTS reconciliation(order_id TEXT PRIMARY KEY,business_date TEXT,order_rows INTEGER,payment_rows INTEGER,settlement_rows INTEGER,order_paise INTEGER,payment_paise INTEGER,settlement_paise INTEGER,exposure_paise INTEGER,status TEXT,flags TEXT,priority TEXT,robust_z REAL,anomaly INTEGER);
"""
def timestamp(): return datetime.now(timezone.utc).isoformat()
def pct(n,d): return round(100*n/d,2) if d else 100.0
def export(conn,out):
    out=Path(out); out.mkdir(parents=True,exist_ok=True)
    for table in ("reconciliation","quality","audit","rejected","manifest"):
        cur=conn.execute("SELECT * FROM "+table)
        fields=[x[0] for x in cur.description]
        rows=[dict(zip(fields,r)) for r in cur]
        write(out/(table+".csv"),fields,rows)
    daily=conn.execute("""SELECT business_date,COUNT(*) AS orders,SUM(CASE WHEN status='MATCHED' THEN 1 ELSE 0 END) AS matched,
    SUM(order_paise) AS order_paise,SUM(payment_paise) AS payment_paise,SUM(settlement_paise) AS settlement_paise,
    SUM(exposure_paise) AS exposure_paise,SUM(anomaly) AS anomalies FROM reconciliation GROUP BY business_date ORDER BY business_date""")
    fields=[x[0] for x in daily.description]; write(out/"daily_kpis.csv",fields,[dict(zip(fields,r)) for r in daily])
    q=conn.execute("SELECT count(*),coalesce(sum(status='MATCHED'),0),coalesce(sum(exposure_paise),0),coalesce(sum(anomaly),0) FROM reconciliation").fetchone()
    summary=dict(order_keys=q[0],matched=q[1],exceptions=q[0]-q[1],match_rate_pct=pct(q[1],q[0]),exposure_paise=q[2],anomalies=q[3],accepted_rows=conn.execute("SELECT count(*) FROM raw_valid").fetchone()[0],rejected_rows=conn.execute("SELECT count(*) FROM rejected").fetchone()[0])
    (out/"summary.json").write_text(json.dumps(summary,indent=2),encoding="utf-8")
    return summary

def run(root="data/incoming",db="state/reconiq.db",out="outputs",engine="python",through=None):
    root=Path(root); db=Path(db); db.parent.mkdir(parents=True,exist_ok=True)
    conn=sqlite3.connect(db); conn.executescript(SCHEMA)
    run_id=uuid.uuid4().hex; start=timestamp(); files=accepted=rejected=0
    try:
        paths=sorted(p for p in root.glob("*/*.csv") if p.stem in FIELDS and (through is None or p.parent.name<=through))
        if not paths: raise ValueError("No input source files selected")
        conn.execute("BEGIN IMMEDIATE")
        for path in paths:
            rel=path.relative_to(root).as_posix(); digest=hashlib.sha256(path.read_bytes()).hexdigest()
            old=conn.execute("SELECT sha256 FROM manifest WHERE path=?",(rel,)).fetchone()
            if old:
                if old[0]!=digest: raise ValueError(f"Committed file modified: {rel}; deliver a new immutable batch")
                continue
            source=path.stem; total=a=r=complete=valid=unique=0
            with path.open(newline="",encoding="utf-8-sig") as f:
                reader=csv.DictReader(f)
                if reader.fieldnames!=FIELDS[source]: raise ValueError(f"Schema mismatch: {rel}")
                for line,row in enumerate(reader,2):
                    total+=1
                    complete+=int(all(row.get(k) not in (None,"") for k in FIELDS[source]))
                    record,reason=validate(source,row)
                    if record: valid+=1
                    duplicate=conn.execute("SELECT 1 FROM raw_valid WHERE source=? AND row_id=?",(source,row.get("row_id"))).fetchone()
                    unique+=int(not duplicate)
                    if not reason and duplicate: reason="DUPLICATE_ROW_ID"
                    if reason:
                        conn.execute("INSERT INTO rejected VALUES(?,?,?,?,?,?)",(run_id,rel,line,source,reason,json.dumps(row))); r+=1
                    else:
                        conn.execute("INSERT INTO raw_valid VALUES(?,?,?,?,?,?,?)",record); a+=1
            conn.execute("INSERT INTO quality VALUES(?,?,?,?,?,?,?,?,?,?)",(run_id,rel,source,total,a,r,pct(complete,total),pct(valid,total),pct(unique,total),pct(a,total)))
            conn.execute("INSERT INTO manifest VALUES(?,?,?)",(rel,digest,run_id))
            files+=1; accepted+=a; rejected+=r
        if files:
            results=reconcile(conn.execute("SELECT * FROM raw_valid").fetchall(),engine)
            conn.execute("DELETE FROM reconciliation")
            conn.executemany("INSERT INTO reconciliation VALUES("+",".join("?" for _ in RESULT_FIELDS)+")",([r[k] for k in RESULT_FIELDS] for r in results))
        conn.execute("INSERT INTO audit VALUES(?,?,?,?,?,?,?,?)",(run_id,start,timestamp(),"SUCCESS",files,accepted,rejected,"")); conn.commit()
    except Exception as exc:
        conn.rollback(); conn.execute("INSERT INTO audit VALUES(?,?,?,?,?,?,?,?)",(run_id,start,timestamp(),"FAILED",0,0,0,str(exc))); conn.commit()
        raise
    finally:
        try: summary=export(conn,out)
        finally: conn.close()
    return summary

if __name__=="__main__":
    p=argparse.ArgumentParser(); p.add_argument("--root",default="data/incoming"); p.add_argument("--db",default="state/reconiq.db"); p.add_argument("--out",default="outputs"); p.add_argument("--engine",choices=["python","spark"],default="python"); p.add_argument("--through")
    a=p.parse_args(); print(json.dumps(run(a.root,a.db,a.out,a.engine,a.through),indent=2))
