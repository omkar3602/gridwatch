"""Writes site/index.html: one page summarising what GridWatch holds. Open the file directly; no server needed.

    python -m pipeline.report
"""
import json
from pathlib import Path

import psycopg

from .load import DB as DSN

OUT = Path(__file__).parents[1] / "site" / "index.html"
BIG = ["PJM", "MISO", "ERCO", "CISO", "NYIS", "ISNE", "SWPP", "SOCO"]
FUELS = ["coal", "gas", "nuclear", "oil", "hydro", "solar", "wind", "other"]


def data(db):
    q = lambda sql, *a: [dict(zip([c.name for c in cur.description], r)) for cur in [db.execute(sql, a)] for r in cur.fetchall()]  # noqa: E731
    return {
        "totals": q("""SELECT count(*) AS hours, count(DISTINCT ba) AS operators, min(hour_end)::date::text AS first, max(hour_end)::text AS last
                       FROM marts.fct_grid_hourly""")[0],
        "accuracy": q("""SELECT ba, round((100 * sum(mape * hours) / sum(hours))::numeric, 2)::float AS mape, round((100 * avg(bias))::numeric, 2)::float AS bias, sum(hours)::int AS hours
                         FROM marts.mart_forecast_accuracy_monthly WHERE month >= date_trunc('year', now()) AND ba = ANY(%s) GROUP BY ba ORDER BY mape""", BIG),
        "mix": q(f"""SELECT ba, {', '.join(f'sum(coalesce({f}_mwh, 0))::float AS {f}' for f in FUELS)}
                     FROM marts.mart_fuel_mix_daily WHERE day > now() - interval '30 days' AND ba = ANY(%s) GROUP BY ba ORDER BY ba""", BIG),
        "revisions": q("""SELECT count(*) AS changes, count(DISTINCT (ba, hour_end)) AS hours, round(avg(abs(change_mw)))::float AS avg_abs_mw
                          FROM marts.mart_revisions""")[0],
        "first_reported": q("""SELECT count(*) AS hours, count(*) FILTER (WHERE revisions > 0) AS revised FROM marts.fct_demand_first_reported""")[0],
        "alerts": q("SELECT ba, alert, hour_end::text, round(demand_mw)::float AS demand_mw, round(usual_mw)::float AS usual_mw FROM marts.mart_data_alerts ORDER BY hour_end DESC LIMIT 20"),
    }


PAGE = """<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>GridWatch</title><style>
:root { color-scheme: light dark; --bg:#fafaf8; --card:#fff; --ink:#1d1d1b; --muted:#6b6b66; --line:#e4e3de; --bar:#3b6fb6; }
@media (prefers-color-scheme: dark) { :root { --bg:#151514; --card:#1f1f1d; --ink:#ecebe6; --muted:#9a9993; --line:#33332f; --bar:#78a6e8; } }
body { margin:0; font:15px/1.5 system-ui, sans-serif; background:var(--bg); color:var(--ink) } main { max-width:900px; margin:0 auto; padding:36px 20px 60px }
h1 { margin:0; font-size:26px } h2 { font-size:17px; margin:0 0 6px } .muted { color:var(--muted) } .small { font-size:13px; color:var(--muted) }
.card { background:var(--card); border:1px solid var(--line); border-radius:12px; padding:16px 18px; margin-top:16px }
.tiles { display:flex; gap:28px; flex-wrap:wrap } .tile b { display:block; font-size:24px }
table { width:100%; border-collapse:collapse; font-size:14px; font-variant-numeric:tabular-nums } th, td { padding:5px 6px; border-bottom:1px solid var(--line); text-align:right }
th:first-child, td:first-child { text-align:left } th { font-size:12px; color:var(--muted); font-weight:600 }
.bar { display:inline-block; height:8px; border-radius:0 4px 4px 0; background:var(--bar); vertical-align:middle; margin-left:6px }
</style></head><body><main>
<h1>GridWatch</h1><p class="muted">Hourly US electricity demand and generation from EIA-930, with NOAA weather. Generated <span id="gen"></span>.</p>
<div class="card tiles" id="tiles"></div>
<div class="card"><h2>How good are the operators' own day-ahead forecasts? (this year)</h2><p class="small">Mean absolute percentage error; bias is the average over- (+) or under- (−) forecast.</p><table id="acc"></table></div>
<div class="card"><h2>What generated the power, last 30 days</h2><p class="small">Share of each operator's generation. "Other" includes batteries and anything EIA doesn't classify.</p><table id="mix"></table></div>
<div class="card"><h2>Data alerts</h2><p class="small">Demand that stopped arriving for 48 hours, or an hour more than 3× above or below its last-week average.</p><table id="alerts"></table></div>
</main><script>
const D = __DATA__, $ = s => document.querySelector(s), n = x => Number(x).toLocaleString(), esc = s => String(s).replace(/[&<>]/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;"}[c]));
$("#gen").textContent = D.generated;
const t = D.totals, r = D.revisions, f = D.first_reported;
$("#tiles").innerHTML = [[n(t.hours), "operator-hours since " + t.first], [t.operators, "grid operators"], [n(r.changes), "published figures EIA later changed"],
  [n(f.hours), "hours kept as first reported"]].map(([v, l]) => `<div class="tile"><b>${v}</b><span class="small">${l}</span></div>`).join("");
$("#acc").innerHTML = "<tr><th>Operator</th><th>Error</th><th>Bias</th><th>Hours</th></tr>" + D.accuracy.map(a =>
  `<tr><td>${a.ba}</td><td>${a.mape.toFixed(2)}%<span class="bar" style="width:${a.mape * 10}px"></span></td><td>${a.bias > 0 ? "+" : ""}${a.bias.toFixed(2)}%</td><td>${n(a.hours)}</td></tr>`).join("");
const fuels = __FUELS__;
$("#mix").innerHTML = "<tr><th>Operator</th>" + fuels.map(x => `<th>${x}</th>`).join("") + "</tr>" + D.mix.map(m => { const tot = fuels.reduce((s, x) => s + m[x], 0) || 1;
  return `<tr><td>${m.ba}</td>` + fuels.map(x => `<td>${m[x] / tot >= 0.005 ? (100 * m[x] / tot).toFixed(0) + "%" : "–"}</td>`).join("") + "</tr>"; }).join("");
$("#alerts").innerHTML = D.alerts.length ? "<tr><th>Operator</th><th>Alert</th><th>Hour</th><th>Demand MW</th><th>Usual MW</th></tr>" + D.alerts.map(a =>
  `<tr><td>${esc(a.ba)}</td><td>${a.alert}</td><td>${a.hour_end.slice(0, 16)}</td><td>${a.demand_mw == null ? "–" : n(a.demand_mw)}</td><td>${a.usual_mw == null ? "–" : n(a.usual_mw)}</td></tr>`).join("") : "<tr><td>No alerts.</td></tr>";
</script></body></html>"""


def main():
    from datetime import datetime
    with psycopg.connect(DSN) as db:
        d = data(db)
    d["generated"] = datetime.now().strftime("%Y-%m-%d %H:%M")
    OUT.parent.mkdir(exist_ok=True)
    OUT.write_text(PAGE.replace("__DATA__", json.dumps(d, default=str)).replace("__FUELS__", json.dumps(FUELS)))
    print("wrote", OUT, {k: d[k] for k in ("totals", "revisions", "first_reported")}, len(d["alerts"]), "alerts")


if __name__ == "__main__":
    main()
