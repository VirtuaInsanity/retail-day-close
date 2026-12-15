import csv
import json
import os
from collections import defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile
from zoneinfo import ZoneInfo

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

ROOT = Path(__file__).resolve().parent


def timestamp(value):
    moment = datetime.fromisoformat(value)
    if moment.tzinfo is None:
        raise ValueError("timestamp requires an offset")
    return moment


def aggregate(rows, day: date, cutoff: datetime):
    seen = {}
    totals = defaultdict(int)
    zones = {}
    for row in rows:
        received = timestamp(row["received_at"])
        if received >= cutoff:
            continue
        sale, shop = row["sale_id"], row["shop"]
        sold = timestamp(row["sold_at"])
        cents = int(row["cents"])
        zone = row["timezone"]
        if not sale or not shop or cents <= 0 or received < sold:
            raise ValueError("invalid sale")
        if zones.setdefault(shop, zone) != zone:
            raise ValueError("inconsistent shop timezone")
        details = shop, sold, cents
        if sale in seen:
            if seen[sale] != details:
                raise ValueError(f"conflicting sale: {sale}")
            continue
        seen[sale] = details
        if sold.astimezone(ZoneInfo(zone)).date() == day:
            totals[shop] += cents
    return dict(sorted(totals.items()))


def close_days(data_interval_end, **context):
    folder = Path(os.getenv("RETAIL_OUTPUT", ROOT / "out"))
    folder.mkdir(parents=True, exist_ok=True)
    with (ROOT / "sales.csv").open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    # На 12:00 UTC предыдущий локальный день закрыт и в западных поясах.
    latest = data_interval_end.date() - timedelta(days=1)
    for offset in range(3):
        day = latest - timedelta(days=offset)
        totals = aggregate(rows, day, data_interval_end)
        target = folder / f"{day}.json"
        snapshot = {"as_of": data_interval_end.isoformat(), "totals_cents": totals}
        if target.exists() and timestamp(json.loads(target.read_text())["as_of"]) > data_interval_end:
            continue  # Старый backfill не должен затирать более свежий отчёт.
        with NamedTemporaryFile("w", dir=folder, delete=False) as tmp:
            json.dump(snapshot, tmp, sort_keys=True)
        os.replace(tmp.name, target)


with DAG(
    "retail_day_close",
    schedule="0 12 * * *",
    start_date=pendulum.datetime(2026, 1, 1, 12, tz="UTC"),
    catchup=False,
    max_active_runs=1,
) as dag:
    PythonOperator(task_id="rebuild_three_days", python_callable=close_days, retries=1)
