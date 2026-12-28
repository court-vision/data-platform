"""
`DataQualityService.run_checks`: the run and its results come back, and each check is one point of
`quality.check`: how many rows were wrong, and which, by their ids. Which checks alert at once and
which wait for the morning's email follows from their own severity. The two tables of before and
`db.execute_sql` are stubbed: no database.
"""

from contextlib import nullcontext
from types import SimpleNamespace

import pytest

from services import data_quality_service as dq_module
from services.data_quality_service import CORE_SQL_CHECKS, QUALITY, DataQualityService, SQLQualityCheck

CHECKS = {
    "crit_fail": SQLQualityCheck("crit_fail", "critical", "SELECT crit_fail", "null player ids", sample_sql="SELECT its rows"),
    "crit_ok": SQLQualityCheck("crit_ok", "critical", "SELECT crit_ok", "never"),
    "crit_error": SQLQualityCheck("crit_error", "critical", "SELECT crit_error", "unused"),
    "warn_fail": SQLQualityCheck("warn_fail", "warning", "SELECT warn_fail", "stale runs"),
}
COUNTS = {"SELECT crit_fail": 3, "SELECT crit_ok": 0, "SELECT warn_fail": 1}
ROWS = [(1641705, "Victor Wembanyama", -2), (1642264, "Stephon Castle", -1)]


@pytest.fixture
def service(monkeypatch):
    def execute_sql(sql):
        if sql == "SELECT crit_error":
            raise RuntimeError("relation does not exist")
        if sql == "SELECT its rows":
            return SimpleNamespace(description=[("player_id",), ("player",), ("min",)], fetchall=lambda: ROWS)
        return SimpleNamespace(fetchone=lambda: (COUNTS[sql],))

    kept = SimpleNamespace(runs=[], checks=[])
    monkeypatch.setattr(dq_module.db, "execute_sql", execute_sql)
    monkeypatch.setattr(dq_module.db, "atomic", nullcontext)
    monkeypatch.setattr(dq_module.DataQualityRun, "create", staticmethod(lambda **fields: kept.runs.append(fields)))
    monkeypatch.setattr(dq_module.DataQualityCheck, "create", staticmethod(lambda **fields: kept.checks.append(fields)))

    svc = DataQualityService()
    svc._checks = dict(CHECKS)
    svc.kept = kept
    return svc


@pytest.mark.unit
def test_a_run_and_what_each_check_found(service, measured):
    run, results = service.run_checks(list(CHECKS), triggered_by="gofer")

    assert (run.status, run.total_checks, run.passed_checks, run.failed_checks, run.triggered_by) == ("failed", 4, 1, 3, "gofer")
    assert {result.check_name: (result.status, result.failures) for result in results} == {
        "crit_fail": ("failed", 3), "crit_ok": ("passed", 0), "crit_error": ("error", 1), "warn_fail": ("failed", 1)}

    points = {point["subject"]: point for point in measured("quality.check")}
    assert {name: (point["outcome"], point.get("value"), point.get("why")) for name, point in points.items()} == {
        "crit_fail": ("failed", 3, "null player ids"),
        "crit_ok": ("ok", 0, None),
        "crit_error": ("failed", None, "the check itself broke: RuntimeError"),
        "warn_fail": ("failed", 1, "stale runs")}
    assert all(point["labels"]["run"] == run.id and point["labels"]["by"] == "gofer" for point in points.values())
    assert [name for name, point in points.items() if "broke" in point["labels"]] == ["crit_error"]


@pytest.mark.unit
def test_a_point_has_the_wrong_rows_and_nobodys_name(service, measured):
    _, (result,) = service.run_checks(["crit_fail"])

    assert result.as_dict()["details"] == {"failures": 3, "sample": [
        {"player_id": 1641705, "player": "Victor Wembanyama", "min": -2}, {"player_id": 1642264, "player": "Stephon Castle", "min": -1}]}
    (point,) = measured("quality.check")
    assert point["detail"]["sample"] == [{"player_id": 1641705, "min": -2}, {"player_id": 1642264, "min": -1}]
    assert "Victor" not in str(point)


@pytest.mark.unit
def test_the_tables_of_before_get_the_same_run(service):
    run, _ = service.run_checks(["crit_fail", "crit_ok"], triggered_by="manual")
    (row,), checks = service.kept.runs, service.kept.checks
    assert (row["id"], row["status"], row["total_checks"], row["failed_checks"]) == (run.id, "failed", 2, 1)
    assert [(c["run_id"], c["check_name"], c["status"], c["failures"]) for c in checks] == [
        (run.id, "crit_fail", "failed", 3), (run.id, "crit_ok", "passed", 0)]


@pytest.mark.unit
def test_a_run_counts_though_the_tables_of_before_are_gone(service, monkeypatch, measured):
    def gone(**fields):
        raise RuntimeError("relation does not exist")

    monkeypatch.setattr(dq_module.DataQualityRun, "create", staticmethod(gone))
    run, _ = service.run_checks(["crit_ok"])
    assert run.status == "success" and len(measured("quality.check")) == 1


@pytest.mark.unit
def test_a_checks_own_severity_says_how_loud_it_is():
    at_once, morning = QUALITY.said["rules"]
    assert (at_once["level"], morning["level"]) == ("critical", "warning")
    assert set(at_once["subjects"]) == {check.name for check in CORE_SQL_CHECKS if check.severity == "critical"}
    assert "subjects" not in morning and at_once["count"] == morning["count"] == 1


@pytest.mark.unit
def test_no_check_of_that_name_is_no_run(service, measured):
    with pytest.raises(LookupError, match="not_a_check"):
        service.run_checks(["not_a_check"])
    assert not measured("quality.check") and not service.kept.runs
