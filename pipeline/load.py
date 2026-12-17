"""Loads EIA hourly grid data and NOAA hourly weather into raw.*, picking up only what changed.

    python -m pipeline.load              files that could still change, plus any never loaded
    python -m pipeline.load --all        ask about every file from START_YEAR on (monthly backfill)
"""
import argparse
import csv
import io
import os
import re
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

import psycopg
import requests

DB = os.environ.get("GW_DB", "postgresql://gridwatch@127.0.0.1:5434/gridwatch")
START_YEAR = int(os.environ.get("GW_START_YEAR", "2024"))
EIA = "https://www.eia.gov/electricity/gridmonitor/sixMonthFiles/EIA930_BALANCE_{}_{}.csv"
NOAA = "https://www.ncei.noaa.gov/oa/global-historical-climatology-network/hourly/access/by-year/{0}/psv/GHCNh_{1}_{0}.psv"
STATIONS = Path(__file__).parents[1] / "transform/seeds/stations.csv"

KEY = ["ba", "hour_end"]
VALUES = ["region", "demand_forecast", "demand", "demand_adj", "net_generation", "net_generation_adj", "interchange",
          "interchange_adj", "coal", "gas", "nuclear", "oil", "hydro", "pumped_storage", "solar", "wind", "battery", "other"]
FUELS = [("coal", "coal"), ("natural gas", "gas"), ("nuclear", "nuclear"), ("petroleum", "oil"), ("hydropower", "hydro"),
         ("pumped storage", "pumped_storage"), ("solar", "solar"), ("wind", "wind"), ("battery storage", "battery")]


def column_for(header: str) -> str | None:
    """Which of our columns an EIA header feeds. Several may feed one (solar with and without storage)."""
    h = re.sub(r"\s+", " ", header).strip().lower()
    plain = {"balancing authority": "ba", "utc time at end of hour": "hour_end", "region": "region",
             "demand forecast (mw)": "demand_forecast", "demand (mw)": "demand", "demand (mw) (adjusted)": "demand_adj",
             "net generation (mw)": "net_generation", "net generation (mw) (adjusted)": "net_generation_adj",
             "total interchange (mw)": "interchange", "total interchange (mw) (adjusted)": "interchange_adj"}
    if h in plain:
        return plain[h]
    m = re.fullmatch(r"net generation \(mw\) from (.*) \(adjusted\)", h)
    if not m:
        return None
    # "hydropower excluding pumped storage" is hydro, and so is the older "hydropower and pumped storage";
    # "solar with integrated battery storage" is solar
    fuel = m[1].split(" excluding ")[0].split(" with")[0]
    return next((col for name, col in FUELS if name in fuel), "other")


def number(text: str) -> float | None:
    text = text.replace(",", "").strip()
    return float(text) if text else None


def balance_rows(lines):
    reader = csv.reader(lines)
    columns = [column_for(h.lstrip("\ufeff")) for h in next(reader)]
    missing = {*KEY, *VALUES} - set(columns)
    if missing - {"battery", "pumped_storage"}:      # older files may lack these two
        raise ValueError(f"EIA changed its file layout, missing: {sorted(missing)}")
    for line in reader:
        row = dict.fromkeys(VALUES)
        for col, text in zip(columns, line):
            if col in ("ba", "region"):
                row[col] = text
            elif col == "hour_end":
                row[col] = datetime.strptime(text, "%m/%d/%Y %I:%M:%S %p").replace(tzinfo=timezone.utc)
            elif col and (v := number(text)) is not None:
                row[col] = (row[col] or 0) + v
        yield [row[c] for c in KEY + VALUES]


def weather_rows(lines):
    """Hourly means. Values NOAA marks as suspect or wrong are left out."""
    hours = defaultdict(lambda: ([], [], []))
    for r in csv.DictReader(lines, delimiter="|", quoting=csv.QUOTE_NONE):
        t = datetime.fromisoformat(r["DATE"]).replace(tzinfo=timezone.utc)
        end = t.replace(minute=0, second=0) + timedelta(hours=1 if t.minute or t.second else 0)
        for i, (col, low, high) in enumerate((("temperature", -60, 60), ("dew_point_temperature", -70, 40), ("wind_speed", 0, 75))):
            if r[col] and r[col + "_Quality_Code"] not in {"2", "3", "6", "7"} and low <= float(r[col]) <= high:
                hours[end][i].append(float(r[col]))
    for end, values in hours.items():
        yield [end, *(sum(v) / len(v) if v else None for v in values)]


def fetch(db, url: str):
    """(text lines, etag, as_of), or None when unchanged since the last load, older than it, or not published yet."""
    known = db.execute("SELECT etag, as_of FROM raw.files WHERE url = %s", (url,)).fetchone()
    r = requests.get(url, headers={"If-None-Match": known[0]} if known and known[0] else {}, timeout=180)
    if r.status_code in (304, 404) or (known and known[0] and r.headers.get("ETag") == known[0]):
        return None
    r.raise_for_status()
    as_of = parsedate_to_datetime(r.headers["Last-Modified"])
    if known and as_of < known[1]:          # a stale copy must not undo newer figures
        return None
    r.encoding = "utf-8"
    if r.text.lstrip()[:1] == "<":          # NOAA answers some retired addresses with a web page
        raise ValueError(f"got a web page instead of data from {url}")
    return io.StringIO(r.text), r.headers.get("ETag"), as_of


def load_balance(db, rows, as_of) -> tuple[int, int, int]:
    """Returns rows read, new and changed. Changed rows keep their old figures in raw.balance_history."""
    cols, vals = ", ".join(KEY + VALUES), ", ".join(VALUES)
    diff = f"({', '.join('b.' + v for v in VALUES)}) IS DISTINCT FROM ({', '.join('s.' + v for v in VALUES)})"
    db.execute("DROP TABLE IF EXISTS stage")
    db.execute("CREATE TEMP TABLE stage (LIKE raw.balance) ON COMMIT DROP")
    db.execute("ALTER TABLE stage ALTER as_of DROP NOT NULL, ALTER loaded_at DROP NOT NULL")
    n = 0
    with db.cursor().copy(f"COPY stage ({cols}) FROM STDIN") as copy:
        for row in rows:
            copy.write_row(row)
            n += 1
    db.execute("ANALYZE stage")
    changed = db.execute(
        f"""WITH old AS (INSERT INTO raw.balance_history SELECT b.*, %(t)s FROM raw.balance b JOIN stage s USING (ba, hour_end)
                         WHERE b.as_of <= %(t)s AND {diff} RETURNING 1) SELECT count(*) FROM old""", {"t": as_of}).fetchone()[0]
    db.execute(f"""UPDATE raw.balance b SET ({vals}, as_of, loaded_at) = ROW({', '.join('s.' + v for v in VALUES)}, %(t)s, now())
                   FROM stage s WHERE b.ba = s.ba AND b.hour_end = s.hour_end AND b.as_of <= %(t)s AND {diff}""", {"t": as_of})
    new = db.execute(f"""INSERT INTO raw.balance ({cols}, as_of) SELECT {cols}, %s FROM stage ON CONFLICT DO NOTHING""", (as_of,)).rowcount
    return n, new, changed


def load_weather(db, station, rows, as_of) -> tuple[int, int, int]:
    rows = [[station, *r, as_of] for r in rows]
    db.execute("DROP TABLE IF EXISTS stage")
    db.execute("CREATE TEMP TABLE stage (LIKE raw.weather INCLUDING DEFAULTS) ON COMMIT DROP")
    with db.cursor().copy("COPY stage (station, hour_end, temp_c, dew_point_c, wind_ms, as_of) FROM STDIN") as copy:
        for row in rows:
            copy.write_row(row)
    before = db.execute("SELECT count(*) FROM raw.weather").fetchone()[0]
    touched = db.execute("""INSERT INTO raw.weather AS w SELECT * FROM stage ON CONFLICT (station, hour_end) DO UPDATE
        SET temp_c = excluded.temp_c, dew_point_c = excluded.dew_point_c, wind_ms = excluded.wind_ms, as_of = excluded.as_of, loaded_at = now()
        WHERE (w.temp_c, w.dew_point_c, w.wind_ms) IS DISTINCT FROM (excluded.temp_c, excluded.dew_point_c, excluded.wind_ms)""").rowcount
    new = db.execute("SELECT count(*) FROM raw.weather").fetchone()[0] - before
    return len(rows), new, touched - new


def sources(today, everything, loaded):
    """Recent files get revised, so they're always asked about; older ones only with --all or when never loaded."""
    for year in range(START_YEAR, today.year + 1):
        for half, (name, last_month) in enumerate((("Jan_Jun", 6), ("Jul_Dec", 12))):
            if (year, half) <= (today.year, int(today.month > 6)):
                url = EIA.format(year, name)
                months_old = (today.year - year) * 12 + today.month - last_month
                if everything or url not in loaded or months_old <= 6:
                    yield url, None
    for station in sorted({r["station"] for r in csv.DictReader(open(STATIONS))}):
        for year in range(START_YEAR, today.year + 1):
            url = NOAA.format(year, station)
            if everything or url not in loaded or year == today.year or (year == today.year - 1 and today.month <= 2):
                yield url, station


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--all", action="store_true")
    args = ap.parse_args()
    with psycopg.connect(DB, autocommit=True) as db:
        loaded = {u for u, in db.execute("SELECT url FROM raw.files")}
        for url, station in sources(datetime.now(timezone.utc), args.all, loaded):
            with db.transaction():           # a file loads completely or not at all
                got = fetch(db, url)
                name = url.rsplit("/", 1)[1]
                if got is None:
                    print(f"{name}: no change", flush=True)
                    continue
                lines, etag, as_of = got
                counts = load_weather(db, station, weather_rows(lines), as_of) if station else load_balance(db, balance_rows(lines), as_of)
                db.execute("""INSERT INTO raw.files VALUES (%s, %s, %s, now(), %s, %s, %s) ON CONFLICT (url) DO UPDATE SET
                    (etag, as_of, loaded_at, rows_read, rows_new, rows_changed) =
                    (excluded.etag, excluded.as_of, excluded.loaded_at, excluded.rows_read, excluded.rows_new, excluded.rows_changed)""",
                    (url, etag, as_of, *counts))
                print("{}: {:,} read, {:,} new, {:,} changed".format(name, *counts), flush=True)


if __name__ == "__main__":
    main()
