import csv
import json

import pendulum
import pytest
from airflow.models import DagBag

from retail_close import ROOT, aggregate, close_days


def at(day):
    return pendulum.datetime(2026, 1, day, 12, tz="UTC")


def test_discovery():
    bag = DagBag(str(ROOT / "retail_close.py"), include_examples=False)
    assert not bag.import_errors
    assert bag.dags["retail_day_close"].task_ids == ["rebuild_three_days"]


def test_late_arrival_and_backfill(tmp_path, monkeypatch):
    monkeypatch.setenv("RETAIL_OUTPUT", str(tmp_path))
    target = tmp_path / "2026-01-10.json"
    close_days(at(11))
    assert json.loads(target.read_text())["totals_cents"] == {"north": 550}
    close_days(at(12))
    result = target.read_bytes()
    assert json.loads(result)["totals_cents"] == {"north": 970}
    assert json.loads((tmp_path / "2026-01-11.json").read_text())["totals_cents"] == {"east": 700}
    close_days(at(12))
    close_days(at(11))
    assert target.read_bytes() == result


def test_bad_batch():
    with (ROOT / "sales.csv").open() as stream:
        row = next(csv.DictReader(stream))
    assert aggregate([row, row], at(10).date(), at(11)) == {"north": 250}
    with pytest.raises(ValueError, match="conflicting"):
        aggregate([row, dict(row, cents="2")], at(10).date(), at(11))
    with pytest.raises(ValueError, match="offset"):
        aggregate([dict(row, sold_at="2026-01-09T22:01:00")], at(10).date(), at(11))
