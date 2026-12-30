"""Check known injected scenarios; invalid source records imply missing settlement."""
import argparse,csv,json
from pathlib import Path
def evaluate(root, out):
    truth={}
    for p in Path(root).glob("*/ground_truth.csv"):
        with p.open() as f:
            for r in csv.DictReader(f): truth[r["order_id"]]=r["scenario"]
    with (Path(out)/"reconciliation.csv").open() as f: results={r["order_id"]:r for r in csv.DictReader(f)}
    counts=dict(tp=0,fp=0,tn=0,fn=0); exact=0
    for oid,r in results.items():
        if oid not in truth: continue
        expected=truth[oid]; wanted=expected!="MATCHED"; flagged=r["status"]=="EXCEPTION"
        counts["tp" if wanted and flagged else "fn" if wanted else "fp" if flagged else "tn"]+=1
        exact+=int((expected=="MATCHED" and not flagged) or (expected!="MATCHED" and ("MISSING_SETTLEMENT" if expected=="INVALID_RECORD" else expected) in r["flags"].split("|")))
    n=sum(counts.values())
    return counts|dict(evaluated=n,scenario_hit_rate=exact/n if n else 0,precision=counts["tp"]/max(1,counts["tp"]+counts["fp"]),recall=counts["tp"]/max(1,counts["tp"]+counts["fn"]))
if __name__=="__main__":
    p=argparse.ArgumentParser(); p.add_argument("--root",default="data/incoming"); p.add_argument("--out",default="outputs"); a=p.parse_args()
    result=evaluate(a.root,a.out); (Path(a.out)/"evaluation.json").write_text(json.dumps(result,indent=2)); print(result)
