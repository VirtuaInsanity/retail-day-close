import csv
import json

import pendulum
import pytest
from airflow.exceptions import AirflowFailException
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
    # All three unchanged files must survive a repeated scheduled cutoff.
    inodes = {file.name: file.stat().st_ino for file in tmp_path.glob("*.json")}
    close_days(at(12))
    assert {file.name: file.stat().st_ino for file in tmp_path.glob("*.json")} == inodes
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


def test_cutoff_is_exclusive_even_with_an_offset():
    day = at(10).date()
    sale = {
        "shop": "north",
        "timezone": "Europe/Moscow",
        "sold_at": "2026-01-10T09:00:00Z",
        "cents": "100",
    }
    rows = [
        dict(sale, sale_id="before", received_at="2026-01-11T14:59:59+03:00"),
        dict(sale, sale_id="boundary", received_at="2026-01-11T15:00:00+03:00"),
        dict(sale, sale_id="after", received_at="2026-01-11T15:00:01+03:00"),
    ]

    assert aggregate(rows, day, at(11)) == {"north": 100}
    # The boundary and later rows are included once the cutoff advances.
    assert aggregate(rows, day, at(12)) == {"north": 300}


def manual(conf):
    from types import SimpleNamespace
    from airflow.utils.types import DagRunType

    return SimpleNamespace(run_type=DagRunType.MANUAL, conf=conf)


def test_manual_repair_late_arrival(tmp_path, monkeypatch):
    import shutil
    import retail_close

    source = tmp_path / "input"
    source.mkdir()
    shutil.copyfile(ROOT / "sales.csv", source / "sales.csv")
    with (source / "sales.csv").open("a") as stream:
        stream.write("late,north,Europe/Moscow,2026-01-10T09:00:00Z,2026-01-20T12:00:00Z,100\n")
    monkeypatch.setattr(retail_close, "ROOT", source)
    output = tmp_path / "out"
    monkeypatch.setenv("RETAIL_OUTPUT", str(output))
    target = output / "2026-01-10.json"
    close_days(at(12))
    original = target.read_bytes()
    close_days(at(21))
    assert target.read_bytes() == original
    existing_files = sorted(output.iterdir())

    conf = {"repair_date": "2026-01-10", "cutoff": "2026-01-20T15:00:00+03:00"}
    close_days(at(21), dag_run=manual(conf))
    assert target.read_bytes() == original
    assert sorted(output.iterdir()) == existing_files
    close_days(at(21), dag_run=manual(dict(conf, apply=True)))
    assert json.loads(target.read_text())["totals_cents"] == {"north": 970}

    newer = dict(conf, cutoff="2026-01-20T12:00:01Z", apply=True)
    close_days(at(21), dag_run=manual(newer))
    result = target.read_bytes()
    assert json.loads(result) == {
        "as_of": "2026-01-20T12:00:01+00:00",
        "totals_cents": {"north": 1070},
    }
    inode = target.stat().st_ino
    close_days(at(21), dag_run=manual(newer))
    close_days(at(21), dag_run=manual(dict(conf, apply=True)))
    assert target.read_bytes() == result
    assert target.stat().st_ino == inode
    assert sorted(output.iterdir()) == existing_files

    # A corrected input at the same cutoff is not an unchanged replay.
    with (source / "sales.csv").open("a") as stream:
        stream.write("correction,north,Europe/Moscow,2026-01-10T09:00:00Z,2026-01-20T12:00:00Z,50\n")
    close_days(at(21), dag_run=manual(newer))
    assert json.loads(target.read_text()) == {
        "as_of": "2026-01-20T12:00:01+00:00",
        "totals_cents": {"north": 1120},
    }
    assert target.stat().st_ino != inode


@pytest.mark.parametrize("changes", [
    {"repair_date": "20260110"},
    {"repair_date": "2026-01-32"},
    {"cutoff": "2026-01-20T12:00:00"},
    {"cutoff": "2026-01-11T11:59:59Z"},
    {"cutoff": "2999-01-01T12:00:00Z"},
    {"apply": "true"},
    {"unknown": 1},
    {"repair_date": None},
])
def test_invalid_repair_has_no_side_effects(tmp_path, monkeypatch, changes):
    output = tmp_path / "not-created"
    monkeypatch.setenv("RETAIL_OUTPUT", str(output))
    conf = {"repair_date": "2026-01-10", "cutoff": "2026-01-20T12:00:00Z", "apply": True}
    with pytest.raises(AirflowFailException):
        close_days(at(21), dag_run=manual(dict(conf, **changes)))
    assert not output.exists()


def test_dry_run_does_not_create_output(tmp_path, monkeypatch, caplog):
    output = tmp_path / "not-created"
    monkeypatch.setenv("RETAIL_OUTPUT", str(output))
    with caplog.at_level("INFO"):
        close_days(at(21), dag_run=manual({
            "repair_date": "2026-01-10", "cutoff": "2026-01-20T12:00:00Z",
        }))
    assert not output.exists()
    assert '"north": 970' in caplog.text


def test_scheduled_run_cannot_request_repair(tmp_path, monkeypatch):
    from airflow.utils.types import DagRunType

    output = tmp_path / "not-created"
    monkeypatch.setenv("RETAIL_OUTPUT", str(output))
    run = manual({"repair_date": "2026-01-10", "cutoff": "2026-01-20T12:00:00Z"})
    run.run_type = DagRunType.SCHEDULED
    with pytest.raises(AirflowFailException, match="manual"):
        close_days(at(21), dag_run=run)
    assert not output.exists()


@pytest.mark.parametrize("broken", [
    "{invalid",
    '{"totals_cents": {}}',
    '{"as_of": 12}',
    '{"as_of": "2026-01-10T12:00:00"}',
])
def test_bad_existing_snapshot_prevents_batch_writes(tmp_path, monkeypatch, broken):
    monkeypatch.setenv("RETAIL_OUTPUT", str(tmp_path))
    latest = tmp_path / "2026-01-11.json"
    latest.write_text('{"as_of": "2026-01-11T12:00:00+00:00", "totals_cents": {}}')
    malformed = tmp_path / "2026-01-10.json"
    malformed.write_text(broken)
    before = {file.name: (file.read_bytes(), file.stat().st_ino)
              for file in tmp_path.iterdir()}
    with pytest.raises(AirflowFailException, match="2026-01-10.json"):
        close_days(at(12))
    assert {file.name: (file.read_bytes(), file.stat().st_ino)
            for file in tmp_path.iterdir()} == before
