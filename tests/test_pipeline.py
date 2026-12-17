"""Follows a revised EIA figure from the file to the marts, in a throwaway database."""
import os
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg
import pytest
import requests

from pipeline import load as loader
from pipeline.load import balance_rows, column_for, fetch, load_balance, load_weather, weather_rows

ROOT = Path(__file__).parents[1]
BIN = os.environ.get("PG_BIN", "/opt/homebrew/opt/postgresql@17/bin")
PG = ["-h", "127.0.0.1", "-p", "5434", "-U", "gridwatch"]
DAY = datetime(2026, 1, 10, tzinfo=timezone.utc)

HEADER = ("Balancing Authority,UTC Time at End of Hour,Region,Demand Forecast (MW),Demand (MW),Demand (MW) (Adjusted),Net Generation (MW),"
          "Net Generation (MW) (Adjusted),Total Interchange (MW),Total Interchange (MW) (Adjusted),Net Generation (MW) from Coal (Adjusted),"
          "Net Generation (MW) from Natural Gas (Adjusted),Net Generation (MW) from Nuclear (Adjusted),Net Generation (MW) from All Petroleum Products (Adjusted),"
          "Net Generation (MW) from Hydropower and Pumped Storage (Adjusted),Net Generation (MW) from Solar without Integrated Battery Storage (Adjusted),"
          "Net Generation (MW) from Solar with Integrated Battery Storage (Adjusted),Net Generation (MW) from Wind (Adjusted),Net Generation (MW) from Other Fuel Sources (Adjusted)")


def eia_file(demand):
    rows = [f'NYIS,{(DAY + timedelta(hours=h)).strftime("%m/%d/%Y %I:%M:%S %p")},NY,"15,000",{d},{d},14000,14000,0,0,0,7000,3000,0,3000,100,50,800,50'
            for h, d in enumerate(demand, 1)]
    return balance_rows([HEADER, *rows])


@pytest.fixture
def db():
    subprocess.run([f"{BIN}/dropdb", *PG, "--if-exists", "--force", "gridwatch_test"], check=True)
    subprocess.run([ROOT / "scripts/db.sh", "load", "gridwatch_test"], check=True)
    with psycopg.connect("postgresql://gridwatch@127.0.0.1:5434/gridwatch_test", autocommit=True) as conn:
        yield conn


def dbt(*args):
    r = subprocess.run([ROOT / ".venv/bin/dbt", *args], cwd=ROOT / "transform", capture_output=True, text=True,
                       env={**os.environ, "DBT_PROFILES_DIR": ".", "GW_DBNAME": "gridwatch_test", "DBT_TARGET_PATH": "target/test"})
    assert r.returncode == 0, r.stdout


def load(db, demand, day):
    with db.transaction():
        return load_balance(db, eia_file(demand), DAY + timedelta(days=day))


def test_revision_reaches_the_marts(db):
    assert load(db, [15000, 16000, 17000], 1) == (3, 3, 0)
    with db.transaction():
        load_weather(db, "USW00014732", [[DAY + timedelta(hours=1), -2.0, -8.0, 4.0]], DAY + timedelta(days=1))
    dbt("seed"), dbt("run")

    assert load(db, [15000, 16000, 17000], 2) == (3, 0, 0)               # same figures: nothing to do
    assert load(db, [15000, 16500, 17000, 17500], 3) == (4, 1, 1)        # one revised, one new
    dbt("run")

    facts = db.execute("SELECT demand_mw, solar, temp_c FROM marts.fct_grid_hourly ORDER BY hour_end").fetchall()
    assert [f[0] for f in facts] == [15000, 16500, 17000, 17500]
    assert facts[0][1:] == (150, -2)                                     # both solar columns added up, weather joined
    assert db.execute("SELECT before_mw, after_mw, change_mw FROM marts.mart_revisions").fetchall() == [(16000, 16500, 500)]


def test_only_newer_files_are_read(db, monkeypatch):
    db.execute("INSERT INTO raw.files VALUES ('u', 'b', '2026-01-10 12:00+00', now(), 1, 1, 0)")

    def answer(etag, modified, text="a,b"):
        r = requests.Response()
        r.status_code, r._content = 200, text.encode()
        r.headers.update({"ETag": etag, "Last-Modified": modified})
        monkeypatch.setattr(loader.requests, "get", lambda *a, **k: r)

    answer("b", "Sat, 10 Jan 2026 12:00:00 GMT")
    assert fetch(db, "u") is None                        # same file
    answer("a", "Fri, 09 Jan 2026 12:00:00 GMT")
    assert fetch(db, "u") is None                        # a stale copy
    answer("c", "Sun, 11 Jan 2026 12:00:00 GMT")
    assert fetch(db, "u")[1] == "c"
    answer("d", "Mon, 12 Jan 2026 12:00:00 GMT", "<!DOCTYPE HTML>")
    with pytest.raises(ValueError, match="web page"):
        fetch(db, "u")


def test_columns_and_weather():
    assert column_for("Net Generation (MW) from Hydropower Excluding Pumped Storage (Adjusted)") == "hydro"
    assert column_for("Net Generation (MW) from Pumped Storage  (Adjusted)") == "pumped_storage"
    assert column_for("Net Generation (MW) from Solar witho Integrated Battery Storage (Adjusted)") == "solar"    # EIA's own typo
    assert column_for("Net Generation (MW) from Coal (Imputed)") is None
    with pytest.raises(ValueError, match="layout"):
        next(balance_rows(["Balancing Authority,Something New"]))
    head = "DATE|temperature|temperature_Quality_Code|dew_point_temperature|dew_point_temperature_Quality_Code|wind_speed|wind_speed_Quality_Code"
    rows = list(weather_rows([head, "2026-01-10T00:51:00|4||1||3|", "2026-01-10T01:00:00|6||1||3|", "2026-01-10T01:20:00|99||1||3|"]))
    assert rows[0] == [DAY + timedelta(hours=1), 5, 1, 3] and rows[1][1] is None
