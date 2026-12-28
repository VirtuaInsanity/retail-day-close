import csv
import json
import logging
import os
from collections import defaultdict
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile
from zoneinfo import ZoneInfo

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator
from airflow.utils.types import DagRunType

ROOT = Path(__file__).resolve().parent
LOG = logging.getLogger(__name__)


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


def repair_request(dag_run):
    """Return a validated manual repair, or None for the normal rolling run."""
    conf = dag_run.conf if dag_run else None
    if not conf:
        return None
    if dag_run.run_type != DagRunType.MANUAL:
        raise ValueError("repair requires a manual DAG run")
    if not isinstance(conf, dict) or not {"repair_date", "cutoff"} <= conf.keys():
        raise ValueError("repair_date and cutoff are required")
    if conf.keys() - {"repair_date", "cutoff", "apply"}:
        raise ValueError("unknown repair field")
    raw_date, raw_cutoff = conf["repair_date"], conf["cutoff"]
    if not isinstance(raw_date, str) or not isinstance(raw_cutoff, str):
        raise ValueError("expected ISO date and offset-aware cutoff strings")
    day = date.fromisoformat(raw_date)
    if day.isoformat() != raw_date:
        raise ValueError("repair_date must use YYYY-MM-DD")
    cutoff = timestamp(raw_cutoff).astimezone(timezone.utc)
    # Keep the same closure boundary as the scheduled noon-UTC run.
    closed_at = datetime.combine(day, time(12), tzinfo=timezone.utc) + timedelta(days=1)
    if cutoff < closed_at:
        raise ValueError("business date is not closed at cutoff")
    if cutoff > datetime.now(timezone.utc):
        raise ValueError("cutoff cannot be in the future")
    apply = conf.get("apply", False)
    if not isinstance(apply, bool):
        raise ValueError("apply must be a JSON boolean")
    return day, cutoff, apply


def write_snapshot(target, snapshot):
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = None
    try:
        with NamedTemporaryFile("w", dir=target.parent, delete=False) as tmp:
            temporary = Path(tmp.name)
            json.dump(snapshot, tmp, sort_keys=True)
        os.replace(temporary, target)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def close_days(data_interval_end, **context):
    try:
        repair = repair_request(context.get("dag_run"))
    except (ValueError, OverflowError) as error:
        # Invalid configuration will not become valid by retrying.
        raise AirflowFailException(str(error)) from error
    if repair is None:
        cutoff, apply = data_interval_end, True
        # На 12:00 UTC предыдущий локальный день закрыт и в западных поясах.
        latest = cutoff.date() - timedelta(days=1)
        days = [latest - timedelta(days=offset) for offset in range(3)]
    else:
        day, cutoff, apply = repair
        days = [day]

    folder = Path(os.getenv("RETAIL_OUTPUT", ROOT / "out"))
    with (ROOT / "sales.csv").open(encoding="utf-8", newline="") as stream:
        rows = list(csv.DictReader(stream))

    # Validate the requested batch before touching the output directory.
    snapshots = [(day, {"as_of": cutoff.isoformat(),
                        "totals_cents": aggregate(rows, day, cutoff)}) for day in days]
    # Read every existing cutoff before the first write. A malformed
    # report must not leave the rolling batch partially refreshed.
    existing = []
    for day, snapshot in snapshots:
        target = folder / f"{day}.json"
        try:
            previous = target.read_text() if target.exists() else None
            previous_cutoff = (
                timestamp(json.loads(previous)["as_of"]) if previous is not None else None
            )
        except (ValueError, KeyError, TypeError) as error:
            raise AirflowFailException(
                f"Invalid existing snapshot {target}: {error}"
            ) from error
        existing.append((target, snapshot, previous, previous_cutoff))

    for target, snapshot, previous, previous_cutoff in existing:
        day = target.stem
        if previous_cutoff is not None and previous_cutoff > cutoff:
            LOG.info("Skipped %s: a newer snapshot is already present", day)
            continue
        if not apply:
            LOG.info("Dry-run %s: %s", day, json.dumps(snapshot, sort_keys=True))
            continue
        # Do not trigger downstream file watchers for an identical snapshot.
        if previous == json.dumps(snapshot, sort_keys=True):
            LOG.info("Unchanged %s as of %s", day, snapshot["as_of"])
            continue
        write_snapshot(target, snapshot)
        LOG.info("Saved %s as of %s", day, snapshot["as_of"])


with DAG(
    "retail_day_close",
    schedule="0 12 * * *",
    start_date=pendulum.datetime(2026, 1, 1, 12, tz="UTC"),
    catchup=False,
    max_active_runs=1,
) as dag:
    PythonOperator(task_id="rebuild_three_days", python_callable=close_days, retries=1)
