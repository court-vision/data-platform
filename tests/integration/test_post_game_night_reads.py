"""
What a look at a post-game night reads and writes, against Postgres: the newest
run and how it ended, the night's successes between its last tip and the next
night's, whether a night has begun, the next game night, the bus's due events
(ops.emit_due / ops.cancel_due, as the backend's migration 0069 leaves them, or
a stand-in with their bodies on a database those migrations never ran on), and
an event recorded once.
"""

from datetime import date, datetime, time, timedelta

import pytest
import pytz

from db.base import db
from cv_core.db.models.nba.games import Game
from db.models.nba.pipeline_batch import ALL_SKIPPED, DISPATCHED, PipelineBatch
from cv_core.db.models.pipeline_run import PipelineRun
from services import events as bus

NIGHT = date(2026, 3, 4)
SINCE = datetime(2026, 3, 5, 3, 0)   # the night's last tip, 22:00 ET, naive UTC


def _run(name: str, started: datetime, status: str) -> None:
    PipelineRun.create(pipeline_name=name, started_at=started, status=status)


@pytest.mark.integration
class TestTheNewestRun:
    def test_a_failed_newest_run_gives_its_start_and_status(self, integration_db):
        _run("player_game_stats", datetime(2026, 3, 5, 5, 45), "success")
        _run("player_game_stats", datetime(2026, 3, 5, 6, 0), "failed")
        assert PipelineRun.last_run_since("player_game_stats", SINCE) == (datetime(2026, 3, 5, 6, 0), "failed")

    def test_a_success_after_a_failure_is_the_newest(self, integration_db):
        _run("player_game_stats", datetime(2026, 3, 5, 5, 45), "failed")
        _run("player_game_stats", datetime(2026, 3, 5, 6, 0), "success")
        assert PipelineRun.last_run_since("player_game_stats", SINCE) == (datetime(2026, 3, 5, 6, 0), "success")

    def test_last_nights_run_is_not_tonights(self, integration_db):
        _run("player_game_stats", datetime(2026, 3, 4, 6, 0), "failed")
        assert PipelineRun.last_run_since("player_game_stats", SINCE) is None

    def test_a_run_still_going_is_its_own_status(self, integration_db):
        _run("player_game_stats", datetime(2026, 3, 5, 6, 0), "running")
        assert PipelineRun.last_run_since("player_game_stats", SINCE) == (datetime(2026, 3, 5, 6, 0), "running")

    def test_a_timestamptz_start_comes_back_naive_utc(self, integration_db):
        # Production's nba.pipeline_runs.started_at is timestamptz (backend 0001),
        # so Postgres answers an aware time. Dec 14 2026: the post-game look
        # crashed localizing one.
        db.execute_sql(
            "ALTER TABLE nba.pipeline_runs ALTER COLUMN started_at TYPE timestamptz "
            "USING started_at AT TIME ZONE 'UTC'"
        )
        try:
            _run("player_game_stats", datetime(2026, 3, 5, 6, 0, tzinfo=pytz.utc), "failed")
            assert PipelineRun.last_run_since("player_game_stats", SINCE) == (datetime(2026, 3, 5, 6, 0), "failed")
        finally:
            db.execute_sql(
                "ALTER TABLE nba.pipeline_runs ALTER COLUMN started_at TYPE timestamp "
                "USING started_at AT TIME ZONE 'UTC'"
            )


@pytest.mark.integration
class TestTheNightsOwnSuccesses:
    NEXT_SINCE = datetime(2026, 3, 7, 0, 30)   # the next game night's last tip, 19:30 ET on the 6th

    def test_a_success_before_the_next_nights_tip_counts(self, integration_db):
        _run("daily_matchup_scores", datetime(2026, 3, 5, 8, 5), "success")
        assert PipelineRun.was_successful_on_date(
            "daily_matchup_scores", NIGHT, after=SINCE, before=self.NEXT_SINCE
        )

    def test_the_next_nights_success_does_not(self, integration_db):
        _run("daily_matchup_scores", datetime(2026, 3, 7, 8, 5), "success")
        assert not PipelineRun.was_successful_on_date(
            "daily_matchup_scores", NIGHT, after=SINCE, before=self.NEXT_SINCE
        )
        assert PipelineRun.was_successful_on_date("daily_matchup_scores", NIGHT, after=SINCE)


@pytest.mark.integration
class TestANightBegun:
    def test_a_look_that_recorded_a_batch_has_begun_the_night(self, integration_db):
        assert PipelineBatch.started("post_game", NIGHT) is False
        PipelineBatch.open("post_game", NIGHT, ALL_SKIPPED, "time_gated", {})
        assert PipelineBatch.started("post_game", NIGHT) is True
        assert PipelineBatch.started("post_game", NIGHT + timedelta(days=1)) is False
        assert PipelineBatch.started("pre_game", NIGHT) is False

    def test_a_forced_batch_does_not(self, integration_db):
        """An operator's run during the games is not live stats calling them final."""
        PipelineBatch.open("post_game", NIGHT, DISPATCHED, "dispatched", {}, "job-1", True)
        assert PipelineBatch.started("post_game", NIGHT) is False


@pytest.mark.integration
def test_the_next_game_night_is_the_next_date_with_a_tip_time(integration_db):
    def game(game_id: str, day: date, tip):
        Game.create(game_id=game_id, game_date=day, home_team="SAS", away_team="DAL",
                    season="2025-26", start_time_et=tip)

    game("0022500801", NIGHT, time(22, 0))
    game("0022500802", date(2026, 3, 5), None)          # no tip time yet: not a night to plan
    game("0022500803", date(2026, 3, 6), time(19, 30))
    assert Game.next_game_date_after(NIGHT) == date(2026, 3, 6)
    assert Game.next_game_date_after(date(2026, 3, 6)) is None


@pytest.fixture
def due_events(integration_db):
    """ops.events with due times, and ops.emit_due / ops.cancel_due as migration 0069 has them."""
    (real,), = db.execute_sql(
        "SELECT to_regprocedure('ops.emit_due(text,jsonb,timestamptz)') IS NOT NULL").fetchall()
    if real:
        (last,), = db.execute_sql("SELECT COALESCE(max(id), 0) FROM ops.events").fetchall()
        yield
        db.execute_sql("DELETE FROM ops.events WHERE id > %s AND kind LIKE 'test.%%'", (last,))
        return
    (had_schema,), = db.execute_sql("SELECT to_regnamespace('ops') IS NOT NULL").fetchall()
    db.execute_sql("""
        CREATE SCHEMA IF NOT EXISTS ops;
        CREATE TABLE ops.events (
            id bigserial PRIMARY KEY, kind text NOT NULL, keys jsonb NOT NULL DEFAULT '{}',
            at timestamptz NOT NULL DEFAULT now(), due_at timestamptz);
        CREATE TABLE ops.events_handled (
            event_id bigint NOT NULL REFERENCES ops.events (id) ON DELETE CASCADE, job text NOT NULL,
            handled_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (event_id, job));
        CREATE FUNCTION ops.cancel_due(p_kind text, p_keys jsonb) RETURNS integer
        LANGUAGE plpgsql AS $$
        DECLARE n integer;
        BEGIN
            DELETE FROM ops.events e
            WHERE e.kind = p_kind AND e.keys = p_keys AND e.due_at IS NOT NULL
              AND NOT EXISTS (SELECT 1 FROM ops.events_handled h WHERE h.event_id = e.id);
            GET DIAGNOSTICS n = ROW_COUNT;
            RETURN n;
        END $$;
        CREATE FUNCTION ops.emit_due(p_kind text, p_keys jsonb, p_due_at timestamptz) RETURNS bigint
        LANGUAGE plpgsql AS $$
        DECLARE new_id bigint;
        BEGIN
            PERFORM ops.cancel_due(p_kind, p_keys);
            INSERT INTO ops.events (kind, keys, due_at) VALUES (p_kind, COALESCE(p_keys, '{}'), p_due_at)
            RETURNING id INTO new_id;
            RETURN new_id;
        END $$;
    """)
    yield
    if had_schema:
        db.execute_sql("""
            DROP FUNCTION ops.emit_due(text, jsonb, timestamptz); DROP FUNCTION ops.cancel_due(text, jsonb);
            DROP TABLE ops.events_handled; DROP TABLE ops.events""")
    else:
        db.execute_sql("DROP SCHEMA ops CASCADE")


def _due_rows(kind: str) -> list[tuple]:
    return db.execute_sql(
        "SELECT keys, due_at FROM ops.events WHERE kind = %s AND due_at IS NOT NULL ORDER BY id", (kind,)
    ).fetchall()


@pytest.mark.integration
class TestDueEvents:
    def test_a_nights_due_time_is_replaced_not_added_to(self, due_events):
        first = pytz.utc.localize(datetime(2026, 3, 5, 8, 0))
        then = pytz.timezone("US/Eastern").localize(datetime(2026, 3, 5, 3, 15))
        # The route and the next night's plan write the same keys, whatever order the dates come in.
        bus.emit_due("test.post_game.due", bus.date_keys([NIGHT]), first)
        bus.emit_due("test.post_game.due", bus.date_keys([NIGHT, NIGHT]), then)

        rows = _due_rows("test.post_game.due")
        assert len(rows) == 1
        assert rows[0][0] == {"dates": ["2026-03-04"]}
        assert rows[0][1] == then

    def test_cancelling_leaves_no_due_time_and_other_nights_alone(self, due_events):
        at = pytz.utc.localize(datetime(2026, 3, 5, 8, 0))
        bus.emit_due("test.post_game.due", bus.date_keys([NIGHT]), at)
        bus.emit_due("test.post_game.due", bus.date_keys([date(2026, 3, 6)]), at + timedelta(days=2))
        bus.cancel_due("test.post_game.due", bus.date_keys([NIGHT]))

        assert [keys for keys, _ in _due_rows("test.post_game.due")] == [{"dates": ["2026-03-06"]}]

    def test_a_naive_due_time_is_refused(self, due_events):
        with pytest.raises(ValueError):
            bus.emit_due("test.post_game.due", bus.date_keys([NIGHT]), datetime(2026, 3, 5, 8, 0))

    def test_a_bus_that_cannot_be_written_to_does_not_raise(self, integration_db, monkeypatch):
        def broken(*args, **kwargs):
            raise RuntimeError("function ops.emit_due(text, jsonb, timestamp with time zone) does not exist")

        monkeypatch.setattr(type(db), "execute_sql", broken)
        bus.emit_due("test.post_game.due", bus.date_keys([NIGHT]), pytz.utc.localize(datetime(2026, 3, 5)))
        bus.cancel_due("test.post_game.due", bus.date_keys([NIGHT]))
        bus.emit("test.slate.final", bus.date_keys([NIGHT]))


@pytest.fixture
def once_bus(emit_event):
    """ops.events with ops.emit_event (real or stand-in); the test's own events removed after."""
    (last,), = db.execute_sql("SELECT COALESCE(max(id), 0) FROM ops.events").fetchall()
    yield
    db.execute_sql("DELETE FROM ops.events WHERE id > %s AND kind LIKE 'test.%%'", (last,))


def _events(kind: str) -> list:
    return [keys for (keys,) in db.execute_sql("SELECT keys FROM ops.events WHERE kind = %s ORDER BY id", (kind,))]


@pytest.mark.integration
class TestAnEventRecordedOnce:
    def test_the_first_records_it_and_a_repeat_does_not(self, once_bus):
        assert bus.emit_once("test.game_logs.stored", bus.date_keys([NIGHT])) is True
        assert bus.emit_once("test.game_logs.stored", bus.date_keys([NIGHT])) is False
        assert bus.emit_once("test.game_logs.stored", bus.date_keys([NIGHT + timedelta(days=1)])) is True

        assert _events("test.game_logs.stored") == [{"dates": ["2026-03-04"]}, {"dates": ["2026-03-05"]}]

    def test_an_event_recorded_by_another_writer_counts(self, once_bus):
        bus.emit("test.game_logs.stored", bus.date_keys([NIGHT]))
        assert bus.emit_once("test.game_logs.stored", bus.date_keys([NIGHT])) is False
        assert len(_events("test.game_logs.stored")) == 1

    def test_a_bus_that_cannot_be_read_records_it_anyway(self, once_bus, monkeypatch):
        """A repeat reruns something idempotent; a missing one is a step that never happens."""
        real = type(db).execute_sql

        def unreadable(self, sql, *args, **kwargs):
            if "FROM ops.events" in sql:
                raise RuntimeError("permission denied for table events")
            return real(self, sql, *args, **kwargs)

        monkeypatch.setattr(type(db), "execute_sql", unreadable)
        assert bus.emit_once("test.game_logs.stored", bus.date_keys([NIGHT])) is True
        monkeypatch.undo()
        assert _events("test.game_logs.stored") == [{"dates": ["2026-03-04"]}]
