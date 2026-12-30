from pathlib import Path
import csv,sqlite3
import pytest
from reconiq.core import reconcile,validate
from reconiq.generate import generate
from reconiq.pipeline import run
from reconiq.evaluate import evaluate

def row(source,oid,amount,pid="p",rid="r"):
    return (source,rid,oid,"2026-01-01",amount,pid if source!="orders" else "", "UPI" if source=="orders" else "")

def test_exact_match():
    r=reconcile([row(s,"o",100) for s in ("orders","payments","settlements")])[0]
    assert r["status"]=="MATCHED" and r["exposure_paise"]==0

def test_no_fanout_and_exposure():
    r=reconcile([row("orders","o",100),row("payments","o",100),row("payments","o",100,rid="r2"),row("settlements","o",100)])[0]
    assert r["payment_paise"]==200 and r["exposure_paise"]==100 and "DUPLICATE_PAYMENT" in r["flags"]

def test_link_mismatch():
    r=reconcile([row("orders","o",100),row("payments","o",100),row("settlements","o",100,pid="other")])[0]
    assert r["flags"]=="LINK_MISMATCH" and r["exposure_paise"]==0

def test_orphan_and_missing():
    a,b=reconcile([row("orders","a",500),row("settlements","b",900)])
    assert a["flags"]=="MISSING_PAYMENT" and a["exposure_paise"]==500
    assert "MISSING_ORDER" in b["flags"] and "LINK_MISMATCH" in b["flags"]

def test_validation():
    rec,reason=validate("orders",dict(row_id="x",order_id="o",business_date="bad",amount_paise="-2",channel="UPI"))
    assert rec is None and "INVALID_DATE" in reason and "INVALID_AMOUNT" in reason

def test_robust_z():
    rows=[row("orders",str(i),a) for i,a in enumerate([100,101,102,103,104,100000])]
    assert reconcile(rows)[-1]["anomaly"]==1

def test_incremental_replay_and_truth(tmp_path):
    root=tmp_path/"in"; db=tmp_path/"s.db"; out=tmp_path/"out"
    generate(root,1000,2)
    a=run(root,db,out,through="2026-01-01")
    b=run(root,db,out)
    c=run(root,db,out)
    assert a["order_keys"]==500 and b["order_keys"]==1000 and c==b
    assert evaluate(root,out)["recall"]==1
    with sqlite3.connect(db) as con:
        assert con.execute("SELECT files FROM audit ORDER BY started DESC LIMIT 1").fetchone()[0]==0
        assert con.execute("SELECT sum(total),sum(accepted),sum(rejected) FROM quality").fetchone()[0]==b["accepted_rows"]+b["rejected_rows"]

def test_mutation_rolls_back(tmp_path):
    root=tmp_path/"in"; db=tmp_path/"s.db"; out=tmp_path/"out"
    generate(root,100,2)
    run(root,db,out,through="2026-01-01")
    file=root/"2026-01-01"/"orders.csv"
    file.write_text(file.read_text()+"\n")
    with pytest.raises(ValueError,match="modified"): run(root,db,out)
    with sqlite3.connect(db) as con:
        assert con.execute("SELECT count(*) FROM manifest").fetchone()[0]==3
        assert con.execute("SELECT count(*) FROM audit WHERE status='FAILED'").fetchone()[0]==1

def test_schema_failure_atomic(tmp_path):
    root=tmp_path/"in"; db=tmp_path/"s.db"; out=tmp_path/"out"
    generate(root,100,1)
    (root/"2026-01-01"/"settlements.csv").write_text("bad,header\n")
    with pytest.raises(ValueError,match="Schema mismatch"): run(root,db,out)
    with sqlite3.connect(db) as con:
        assert con.execute("SELECT count(*) FROM raw_valid").fetchone()[0]==0

def test_spark_parity():
    pytest.importorskip("pyspark")
    rows=[row("orders","a",100),row("payments","a",90),row("settlements","a",90),row("payments","b",200)]
    assert reconcile(rows,"spark")==reconcile(rows)

def test_duplicate_row_id_is_quarantined(tmp_path):
    root=tmp_path/"in"; db=tmp_path/"s.db"; out=tmp_path/"out"
    generate(root,10,1)
    f=root/"2026-01-01"/"orders.csv"
    first=f.read_text().splitlines()[1]
    with f.open("a") as stream: stream.write(first+"\n")
    run(root,db,out)
    with sqlite3.connect(db) as con:
        assert con.execute("SELECT count(*) FROM rejected WHERE reason='DUPLICATE_ROW_ID'").fetchone()[0]==1
        assert con.execute("SELECT count(*) FROM raw_valid WHERE source='orders'").fetchone()[0]==10

def test_late_settlement_clears_exception(tmp_path):
    from reconiq.generate import FIELDS,write
    root=tmp_path/"in"; db=tmp_path/"s.db"; out=tmp_path/"out"
    batch=root/"2026-01-01"
    write(batch/"orders.csv",FIELDS["orders"],[dict(row_id="r1",order_id="o1",business_date="2026-01-01",amount_paise=100,channel="UPI")])
    write(batch/"payments.csv",FIELDS["payments"],[dict(row_id="r2",order_id="o1",business_date="2026-01-01",amount_paise=100,payment_id="p1")])
    assert run(root,db,out)["exceptions"]==1
    write(root/"2026-01-02"/"settlements.csv",FIELDS["settlements"],[dict(row_id="r3",order_id="o1",business_date="2026-01-02",amount_paise=100,payment_id="p1")])
    assert run(root,db,out)["exceptions"]==0
