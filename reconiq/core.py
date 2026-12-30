"""Deterministic cleaning, reconciliation and robust statistical scoring."""
import re, statistics
from datetime import date
from collections import defaultdict

def validate(source, row):
    errors=[]
    for k in ("row_id","order_id"):
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", row.get(k,"") or ""): errors.append("INVALID_"+k.upper())
    try: date.fromisoformat(row.get("business_date",""))
    except (ValueError, TypeError): errors.append("INVALID_DATE")
    try:
        amount=int(row.get("amount_paise",""))
        if not 0 < amount <= 10**12: raise ValueError()
    except (TypeError, ValueError): errors.append("INVALID_AMOUNT"); amount=None
    field="channel" if source=="orders" else "payment_id"
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", row.get(field,"") or ""): errors.append("INVALID_"+field.upper())
    if errors: return None, "|".join(errors)
    return (source,row["row_id"],row["order_id"],row["business_date"],amount,row.get("payment_id",""),row.get("channel","")), ""

def aggregate(rows, engine="python"):
    """One row per order per source prevents many-to-many fanout."""
    if engine=="spark":
        from pyspark.sql import SparkSession, functions as F
        spark=SparkSession.builder.master("local[2]").appName("ReconIQ").config("spark.sql.shuffle.partitions","4").config("spark.ui.enabled","false").getOrCreate()
        try:
            df=spark.createDataFrame(rows, "source string,row_id string,order_id string,business_date string,amount_paise long,payment_id string,channel string")
            agg=df.groupBy("order_id","source").agg(F.count("*").alias("n"), F.sum("amount_paise").alias("amount"),F.min("business_date").alias("dt"),F.collect_set("payment_id").alias("ids"))
            return {(r.order_id,r.source):(r.n,r.amount,r.dt,set(r.ids)) for r in agg.collect()}
        finally: spark.stop()
    grouped=defaultdict(list)
    for r in rows: grouped[r[2],r[0]].append(r)
    return {k:(len(rs),sum(r[4] for r in rs),min(r[3] for r in rs),{r[5] for r in rs}) for k,rs in grouped.items()}

def reconcile(rows, engine="python"):
    groups=aggregate(rows,engine)
    order_amounts=[v[1] for k,v in groups.items() if k[1]=="orders" and v[0]==1]
    median=statistics.median(order_amounts) if order_amounts else 0
    mad=statistics.median(abs(x-median) for x in order_amounts) if order_amounts else 0
    results=[]
    for oid in sorted({k[0] for k in groups}):
        default=(0,0,"",set())
        o,p,s=[groups.get((oid,k),default) for k in ("orders","payments","settlements")]
        flags=[]
        if not o[0]: flags.append("MISSING_ORDER")
        if not p[0]: flags.append("MISSING_PAYMENT")
        if p[0] and not s[0]: flags.append("MISSING_SETTLEMENT")
        if o[0]>1: flags.append("DUPLICATE_ORDER")
        if p[0]>1: flags.append("DUPLICATE_PAYMENT")
        if s[0]>1: flags.append("DUPLICATE_SETTLEMENT")
        if s[0] and not s[3].issubset(p[3]): flags.append("LINK_MISMATCH")
        if o[0] and p[0] and o[1]!=p[1] or p[0] and s[0] and p[1]!=s[1]: flags.append("AMOUNT_MISMATCH")
        exposure=max(o[1],p[1],s[1])-min(o[1],p[1],s[1])
        score=round(0.67448975*abs(o[1]-median)/mad,4) if mad and o[0]==1 else 0.0
        status="EXCEPTION" if flags else "MATCHED"
        priority="HIGH" if flags and (exposure>=500000 or any("DUPLICATE" in f or "MISSING_ORDER"==f for f in flags)) else "MEDIUM" if flags else "NONE"
        results.append(dict(order_id=oid,business_date=min(x[2] for x in (o,p,s) if x[2]),order_rows=o[0],payment_rows=p[0],settlement_rows=s[0],order_paise=o[1],payment_paise=p[1],settlement_paise=s[1],exposure_paise=exposure,status=status,flags="|".join(flags),priority=priority,robust_z=score,anomaly=int(score>3.5)))
    return results

RESULT_FIELDS=["order_id","business_date","order_rows","payment_rows","settlement_rows","order_paise","payment_paise","settlement_paise","exposure_paise","status","flags","priority","robust_z","anomaly"]
