"""Offline dashboard from actual generated CSV/JSON output, no external dependencies."""
import argparse,csv,html,json
from pathlib import Path
from collections import Counter
def dashboard(out):
    out=Path(out); s=json.loads((out/"summary.json").read_text())
    with (out/"reconciliation.csv").open() as f: rows=list(csv.DictReader(f))
    with (out/"daily_kpis.csv").open() as f: daily=list(csv.DictReader(f))
    flags=Counter(x for r in rows for x in r["flags"].split("|") if x)
    inr=lambda p: f"₹{int(p)/100:,.2f}"
    esc=html.escape
    def bars(items):
        maxval=max((v for _,v in items),default=1) or 1
        return "".join(f'<div class="barrow"><span>{esc(k)}</span><div class="track"><div class="bar" style="width:{100*v/maxval:.2f}%"></div></div><b>{v:,}</b></div>' for k,v in items)
    cards="".join(f'<div class="card"><small>{esc(k)}</small><strong>{esc(v)}</strong></div>' for k,v in [("Order keys",f'{s["order_keys"]:,}'),("Match rate",f'{s["match_rate_pct"]:.2f}%'),("Exceptions",f'{s["exceptions"]:,}'),("Exposure indicator",inr(s["exposure_paise"])),("Rejected rows",f'{s["rejected_rows"]:,}'),("Amount anomalies",f'{s["anomalies"]:,}')])
    items=sorted((r for r in rows if r["status"]=="EXCEPTION"),key=lambda r:-int(r["exposure_paise"]))[:20]
    table="".join("<tr>"+"".join(f"<td>{esc(str(v))}</td>" for v in (r["order_id"],r["business_date"],r["flags"],r["priority"],inr(r["exposure_paise"])))+"</tr>" for r in items)
    page=f"""<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>ReconIQ | Financial control</title><style>
*{{box-sizing:border-box}}body{{margin:0;background:#f2f5f7;color:#162b36;font:15px system-ui,sans-serif}}main{{max-width:1200px;margin:auto;padding:32px}}header{{background:#132e3b;color:white;padding:28px 32px}}header h1{{margin:0;font-size:30px}}header p{{margin:7px 0 0;color:#b6d5dc}}.cards{{display:grid;grid-template-columns:repeat(auto-fit,minmax(175px,1fr));gap:14px}}.card,.panel{{background:white;border:1px solid #d7e1e5;border-radius:12px;padding:20px}}small{{color:#526b75}}strong{{display:block;font-size:25px;margin-top:8px}}.panels{{display:grid;grid-template-columns:repeat(auto-fit,minmax(300px,1fr));gap:16px;margin:20px 0}}h2{{font-size:17px;margin-top:0}}.barrow{{display:grid;grid-template-columns:minmax(100px,1fr) 1fr 57px;align-items:center;gap:9px;margin:12px 0;font-size:12px}}.track{{background:#eaf0f2;height:10px;border-radius:6px}}.bar{{height:10px;background:#087e83;border-radius:6px}}table{{width:100%;border-collapse:collapse;font-size:13px}}th,td{{padding:10px;text-align:left;border-bottom:1px solid #dce6e9}}th{{color:#526b75}}.note{{color:#526b75;font-size:13px;line-height:1.5}}.scroll{{overflow:auto}}
</style><header><h1>ReconIQ</h1><p>Financial control · Synthetic demonstration data</p></header><main>
<div class="cards">{cards}</div><div class="panels"><section class="panel"><h2>Exception reasons</h2>{bars(flags.most_common())}<p class="note">Flags can overlap; counts need not sum to total exceptions.</p></section><section class="panel"><h2>Exceptions by business date</h2>{bars([(r['business_date'],int(r['orders'])-int(r['matched'])) for r in daily])}</section></div>
<section class="panel scroll"><h2>Exception queue · 20 highest exposure keys</h2><table><thead><tr><th>Order ID</th><th>Date</th><th>Reasons</th><th>Priority</th><th>Exposure</th></tr></thead><tbody>{table}</tbody></table></section>
<p class="note">Exposure is a discrepancy indicator, not confirmed loss. All records are generated; this is an offline HTML preview, not a Power BI report.</p></main></html>"""
    (out/"dashboard.html").write_text(page,encoding="utf-8")
if __name__=="__main__":
    p=argparse.ArgumentParser(); p.add_argument("--out",default="outputs"); dashboard(p.parse_args().out)
