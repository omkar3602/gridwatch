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
:root { --paper:#fbfaf7; --ink:#111; --muted:#666; --line:#ddd; --rule:#111; --red:#c8102e; --hi:#ffd34d;
  --coal:#4a4a4a; --gas:#e07b39; --nuclear:#7b5ea7; --oil:#8c564b; --hydro:#2b7bba; --solar:#f2c12e; --wind:#3fa796; --other:#bbb; }
* { box-sizing:border-box } body { margin:0; background:var(--paper); color:var(--ink); font:16px/1.55 Georgia,"Times New Roman",serif }
.sans { font-family:-apple-system,"Helvetica Neue",Arial,sans-serif }
main { max-width:980px; margin:0 auto; padding:26px 22px 60px }
.mast { border-bottom:4px double var(--rule); padding-bottom:10px; display:flex; align-items:baseline; justify-content:space-between; flex-wrap:wrap; gap:8px }
.mast h1 { margin:0; font-size:40px; letter-spacing:-.02em; font-weight:700 } .mast h1 b { color:var(--red) } .mast .date { font:13px -apple-system,Arial,sans-serif; color:var(--muted); text-transform:uppercase; letter-spacing:.1em }
.stats { display:grid; grid-template-columns:repeat(3,1fr); border-bottom:1px solid var(--rule); font-family:-apple-system,Arial,sans-serif }
.stats div { padding:14px 0 12px; } .stats div + div { border-left:1px solid var(--line); padding-left:18px } .stats b { display:block; font-size:28px; font-weight:700; font-variant-numeric:tabular-nums } .stats span { font-size:13px; color:var(--muted) }
.alert b { color:var(--red) }
h2 { font-size:24px; margin:30px 0 2px; line-height:1.2 } .kicker { font:700 11px -apple-system,Arial,sans-serif; color:var(--red); text-transform:uppercase; letter-spacing:.14em; margin-top:30px }
.kicker + h2 { margin-top:4px } .dek { color:var(--muted); margin:0 0 14px; font-style:italic }
.rows { font-family:-apple-system,Arial,sans-serif; font-size:14px } .r { display:grid; grid-template-columns:170px 1fr 70px; gap:12px; align-items:center; padding:6px 0; border-bottom:1px solid var(--line) }
.r .n { font-weight:600 } .r .v { text-align:right; font-variant-numeric:tabular-nums; font-weight:600 }
.track { height:14px; background:#eee; position:relative } .track i { position:absolute; top:0; bottom:0; background:var(--ink) } .track i.over { background:var(--red) }
.mix { display:flex; height:16px } .mix i { display:block; height:16px } .mix i + i { border-left:2px solid var(--paper) }
.key { display:flex; flex-wrap:wrap; gap:4px 14px; font:12px -apple-system,Arial,sans-serif; color:var(--muted); margin:10px 0 0 } .key i { display:inline-block; width:10px; height:10px; margin-right:5px; vertical-align:-1px }
.box { border:1px solid var(--rule); padding:14px 16px; margin-top:8px; font-family:-apple-system,Arial,sans-serif; font-size:14px } .box p { margin:4px 0 } .box b { color:var(--red) }
@media (max-width:640px) { .stats { grid-template-columns:1fr } .stats div + div { border-left:0; padding-left:0; border-top:1px solid var(--line) } .r { grid-template-columns:110px 1fr 56px } }
</style></head><body><main>
<header class="mast"><h1>Grid<b>Watch</b></h1><span class="date" id="gen"></span></header>
<section class="stats" id="tiles"></section>
<p class="kicker">Forecasts</p><h2>Who sees tomorrow coming?</h2><p class="dek">How far each grid operator's day-ahead forecast landed from actual demand this year. Red means it tends to forecast too high.</p>
<div class="rows" id="acc"></div>
<p class="kicker">Power mix</p><h2>Where the electricity came from</h2><p class="dek">Share of generation by source over the last 30 days.</p>
<div class="rows" id="mix"></div><div class="key" id="key"></div>
<p class="kicker">Watchlist</p><h2>Something looks off</h2><p class="dek">Regions whose numbers stopped arriving, or jumped far from their usual level.</p>
<div class="box" id="alerts"></div>
</main><script>
const D = __DATA__, $ = s => document.querySelector(s), n = x => Number(x).toLocaleString(), esc = s => String(s).replace(/[&<>]/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;"}[c]));
const NAME = {PJM:"PJM · Mid-Atlantic", MISO:"MISO · Midwest", ERCO:"ERCOT · Texas", CISO:"CAISO · California", NYIS:"NYISO · New York", ISNE:"ISO New England", SWPP:"SPP · Great Plains", SOCO:"Southern Co. · Southeast", SPA:"Southwestern Power Admin."};
const nm = b => NAME[b] || b;
$("#gen").textContent = new Date(D.generated.replace(" ", "T")).toLocaleDateString("en-US", {weekday:"long", month:"long", day:"numeric", year:"numeric"});
const t = D.totals;
$("#tiles").innerHTML = `<div><b>${(t.hours / 1e6).toFixed(2)}M</b><span>hours of grid data since ${t.first.slice(0, 4)}</span></div><div><b>${t.operators}</b><span>grid operators tracked</span></div>
  <div class="${D.alerts.length ? "alert" : ""}"><b>${D.alerts.length}</b><span>${D.alerts.length === 1 ? "region" : "regions"} on the watchlist</span></div>`;
const worst = Math.max(...D.accuracy.map(a => a.mape));
$("#acc").innerHTML = D.accuracy.map(a => `<div class="r"><span class="n">${nm(a.ba)}</span><span class="track"><i class="${a.bias > 0 ? "over" : ""}" style="left:0;width:${100 * a.mape / worst}%"></i></span><span class="v">${a.mape.toFixed(1)}%</span></div>`).join("");
const fuels = __FUELS__;
$("#mix").innerHTML = D.mix.map(m => { const tot = fuels.reduce((s, x) => s + m[x], 0) || 1;
  return `<div class="r"><span class="n">${nm(m.ba)}</span><span class="mix">` + fuels.filter(x => m[x] / tot >= 0.01).map(x => `<i title="${x} ${(100 * m[x] / tot).toFixed(0)}%" style="width:${100 * m[x] / tot}%;background:var(--${x})"></i>`).join("") +
  `</span><span class="v">${(100 * (m.solar + m.wind + m.hydro) / tot).toFixed(0)}%<br><small style="font-weight:400;color:var(--muted)">renewable</small></span></div>`; }).join("");
$("#key").innerHTML = fuels.map(x => `<span><i style="background:var(--${x})"></i>${x}</span>`).join("");
const what = a => a.alert === "stopped" ? "stopped reporting" : a.alert === "spike" ? "jumped well above normal" : "dropped well below normal";
$("#alerts").innerHTML = D.alerts.length ? D.alerts.map(a => `<p><b>${esc(nm(a.ba))}</b> ${what(a)} at ${a.hour_end.slice(11, 16)} on ${a.hour_end.slice(0, 10)}${a.demand_mw != null ? ` — ${n(a.demand_mw)} MW against a usual ${n(a.usual_mw)} MW` : ""}.</p>`).join("") : "<p>All quiet. Every region is reporting normally.</p>";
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
