"""Generate deterministic, entirely synthetic daily CSV deliveries."""
import argparse, csv, random
from pathlib import Path
from datetime import date, timedelta

FIELDS = {
    "orders": ["row_id","order_id","business_date","amount_paise","channel"],
    "payments": ["row_id","order_id","business_date","amount_paise","payment_id"],
    "settlements": ["row_id","order_id","business_date","amount_paise","payment_id"],
}

def write(path, fields, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader(); w.writerows(rows)

def generate(root, count=50000, days=5, seed=42):
    if count < days or days < 1: raise ValueError("count must be >= days >= 1")
    rng = random.Random(seed)
    root = Path(root)
    for d in range(days):
        batch = (date(2026, 1, 1) + timedelta(days=d)).isoformat()
        tables = {k: [] for k in FIELDS}
        truth = []
        for i in range(d * count // days, (d+1) * count // days):
            oid, pid = f"O{i+1:07}", f"P{i+1:07}"
            amount = rng.randint(200,10000)*100
            if i % 499 == 0: amount *= 25  # known high-value statistical stress cases
            r = rng.random()
            label = ("MISSING_SETTLEMENT" if r<.018 else "AMOUNT_MISMATCH" if r<.035 else
                     "DUPLICATE_PAYMENT" if r<.048 else "DUPLICATE_SETTLEMENT" if r<.057 else
                     "MISSING_PAYMENT" if r<.065 else "LINK_MISMATCH" if r<.071 else
                     "INVALID_RECORD" if r<.077 else "MATCHED")
            order = dict(row_id="R"+oid,order_id=oid,business_date=batch,amount_paise=amount,channel=rng.choice(["UPI","CARD","NETBANKING"]))
            payment = dict(row_id="R"+pid,order_id=oid,business_date=batch,amount_paise=amount,payment_id=pid)
            settlement = dict(row_id="S"+pid,order_id=oid,business_date=batch,amount_paise=amount,payment_id=pid)
            tables["orders"].append(order)
            if label != "MISSING_PAYMENT":
                tables["payments"].append(payment)
            if label not in {"MISSING_PAYMENT","MISSING_SETTLEMENT"}:
                if label=="AMOUNT_MISMATCH": settlement["amount_paise"] -= 10000
                if label=="LINK_MISMATCH": settlement["payment_id"] = "UNKNOWN"+pid
                if label=="INVALID_RECORD": settlement["amount_paise"] = "not-a-number"
                tables["settlements"].append(settlement)
            if label=="DUPLICATE_PAYMENT": tables["payments"].append(payment | {"row_id":"D"+pid})
            if label=="DUPLICATE_SETTLEMENT": tables["settlements"].append(settlement | {"row_id":"D"+settlement["row_id"]})
            truth.append({"order_id":oid,"scenario":label})
        for source, rows in tables.items(): write(root/batch/f"{source}.csv",FIELDS[source],rows)
        write(root/batch/"ground_truth.csv",["order_id","scenario"],truth)

if __name__=="__main__":
    p=argparse.ArgumentParser(); p.add_argument("--root",default="data/incoming"); p.add_argument("--orders",type=int,default=50000); p.add_argument("--days",type=int,default=5); p.add_argument("--seed",type=int,default=42)
    a=p.parse_args(); generate(a.root,a.orders,a.days,a.seed)
