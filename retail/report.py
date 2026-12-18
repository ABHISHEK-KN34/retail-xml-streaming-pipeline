"""Export a self-contained, offline report from a completed local run."""

import argparse
from html import escape
from pathlib import Path

from deltalake import DeltaTable


def render(root):
    def read(table):
        return DeltaTable(str(root / table)).to_pyarrow_table(engine="datafusion").to_pylist()

    sales = sorted(read("gold/daily_store_sales"), key=lambda r: (r["event_date"], r["store_id"]))
    issues = sorted(read("silver/quarantine"), key=lambda r: r["source"])

    def total(key):
        return sum(r[key] for r in sales)

    largest = max((r["collected_inr"] for r in sales), default=1)
    details = "".join(
        f"""<tr><td>{r["event_date"]}</td><td>{escape(r["store_id"])}</td>
      <td>{r["orders"]}</td><td>{r["discounts"]:,.2f}</td><td>{r["tax_collected"]:,.2f}</td>
      <td><i style="width:{100 * r["collected_inr"] / largest:.1f}%"></i><b>{r["collected_inr"]:,.2f}</b></td></tr>"""
        for r in sales
    )
    rejected = "".join(
        f"""<tr><td>{escape(r["order_id"] or "Unknown")}</td><td>{escape(r["source"])}</td>
    <td>{escape(r["reason"].replace("_", " ").capitalize())}</td></tr>"""
        for r in issues
    )
    return f"""<!doctype html><html lang="en"><meta charset="utf-8">
    <meta name="viewport" content="width=device-width,initial-scale=1">
    <title>Retail reconciliation | Daily sales</title>
    <style>
    *{{box-sizing:border-box}}body{{background:#f5f4ee;color:#172e30;font:16px system-ui;margin:0}}
    main{{max-width:1040px;margin:auto;padding:5vw 4vw}}header,section{{display:flex;justify-content:space-between;gap:22px;flex-wrap:wrap}}
    header,small{{font:600 12px monospace;letter-spacing:.1em;text-transform:uppercase}}
    h1{{font:normal clamp(36px,6vw,68px) Georgia;letter-spacing:-.045em;margin:26px 0}}
    section{{background:#103b39;color:white;padding:28px 4%;border-radius:10px}}small{{color:#a6e0c8}}
    strong{{font-size:clamp(26px,4vw,40px);display:block;margin-top:6px;font-weight:500}}
    h2{{font:normal 28px Georgia;margin:36px 0 14px}}article{{overflow:auto}}
    table{{width:100%;border-collapse:collapse;white-space:nowrap;font-variant-numeric:tabular-nums}}
    td,th{{border-bottom:1px solid #ccd5cd;text-align:right;padding:14px 10px;position:relative}}
    th{{font-size:12px;color:#506864;background:#e7ebe3}}td:nth-child(-n+2),th:nth-child(-n+2){{text-align:left}}
    i{{position:absolute;left:0;top:20%;height:60%;background:#bde8d2;border-left:3px solid #208765}}
    b{{position:relative}}footer{{margin-top:32px;color:#526361;font-size:14px}}.issues td:last-child{{color:#9e4519}}
    </style><main><header><span>Retail operations / India</span><span>Delta Lake &nbsp; · &nbsp; INR</span></header>
    <h1>Sales reconciliation</h1><section>
    <div><small>Collected incl. tax</small><strong>₹{total("collected_inr"):,.2f}</strong></div>
    <div><small>Accepted orders</small><strong>{total("orders")}</strong></div>
    <div><small>Quarantined rows</small><strong>{len(issues)}</strong></div></section>
    <h2>Daily store sales</h2><article><table><thead><tr><th>Business date</th><th>Store</th><th>Orders</th>
    <th>Discounts</th><th>Tax</th><th>Collected (₹)</th></tr></thead><tbody>{details}</tbody></table></article>
    <h2>Excluded from sales</h2><article><table class="issues"><thead><tr><th>Order</th><th>Source file</th><th>Reason</th></tr></thead>
    <tbody>{rejected or '<tr><td colspan="3">No exceptions</td></tr>'}</tbody></table></article>
    <footer>Business dates use Indian Standard Time. Each accepted order contributes once, including orders paid with multiple methods.</footer></main></html>"""


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--lake", type=Path, default="lakehouse")
    parser.add_argument("--out", type=Path, default="sales.html")
    args = parser.parse_args()
    args.out.write_text(render(args.lake), encoding="utf-8")
