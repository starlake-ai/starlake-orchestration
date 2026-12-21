#
# Copyright © 2025 Starlake AI (https://starlake.ai)
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""The most frequent crons of the root task are measured around the run's
anchor, not from the wall clock of the DAG build (issue #183).

A transform pipeline without schedule reads A, a load at 03:30 every day, B,
from Monday to Saturday at 06:00, and C, every day but Monday at 06:00. The
root task classified the crons when the DAG was built, from the wall clock:
built after Friday 06:00, B's next two ticks were Saturday and Monday, B was
not most frequent, and its window for a Friday anchor was (Wednesday 06:00,
Thursday 06:00]: Thursday's event of B was accepted for Friday's run, on every
Friday until the next deployment. The root task now measures the frequencies
around the anchor, at run time: B and C are most frequent every day, and the
run waits for their tick of the anchor's day.
"""

from __future__ import annotations

import importlib
from datetime import timedelta

import pytest

from tests.snowflake.test_snowflake_data_cycle_window import at, check

A = "starlake.every_day_at_03_30"
B = "starlake.monday_to_saturday"
C = "starlake.every_day_but_monday"

TABLES = [(A, "30 3 * * *", 0), (B, "0 6 * * 1-6", 0), (C, "0 6 * * 0,2-6", 0)]

OPTIONS = [
    pytest.param({"data_cycle_enabled": "true"}, id="default-data-cycle"),
    pytest.param({}, id="no-data-cycle"),
]

FRIDAY = at(2030, 6, 7, 3, 30)
SATURDAY = at(2030, 6, 8, 3, 30)


def a_is_the_computed_cron(monkeypatch) -> None:
    """The computed cron is the first of the most frequent group, ordered by
    their next tick from the day the test runs: A is put first, so that the
    run is anchored on A's tick of 03:30, as in the issue. The frequencies
    stay the ones measured at the build."""
    from ai.starlake import common
    from ai.starlake.orchestration import starlake_orchestration
    measured = common.sort_crons_by_frequency
    a_cron = TABLES[0][1]

    def sort_crons_by_frequency(cron_expressions, *args, **kwargs):
        grouped, _ = measured(cron_expressions, *args, **kwargs)
        grouped = {
            frequency: sorted(crons, key=lambda cron: cron != a_cron)
            for frequency, crons in grouped.items()
        }
        return grouped, [cron for frequency in sorted(grouped) for cron in grouped[frequency]]

    monkeypatch.setattr(starlake_orchestration, "sort_crons_by_frequency", sort_crons_by_frequency)


def run(monkeypatch, anchor, audit, options, now):
    """The root task of the run anchored on `anchor`, in a DAG built and run
    at `now`."""
    croniter_module = importlib.import_module("croniter.croniter")
    monkeypatch.setattr(croniter_module, "time", lambda: now.timestamp())
    a_is_the_computed_cron(monkeypatch)
    pipeline, session = check(monkeypatch, dict(audit, **{A: [anchor]}), anchor, options=options, tables=TABLES, ts=now, wall_clock=now)
    assert pipeline.computed_cron_expr == TABLES[0][1]
    return session


@pytest.mark.parametrize("options", OPTIONS)
@pytest.mark.parametrize("now", [
    pytest.param(at(2030, 6, 7, 5, 0), id="friday-05:00"),
    pytest.param(at(2030, 6, 7, 6, 40), id="friday-06:40"),
    pytest.param(at(2030, 6, 8, 6, 40), id="saturday-06:40"),
])
def test_a_friday_run_refuses_the_thursday_event_of_a_monday_to_saturday_load(monkeypatch, options, now):
    session = run(monkeypatch, FRIDAY, {B: [at(2030, 6, 6, 6)], C: [at(2030, 6, 7, 6)]}, options, now)

    assert session.verdict is False
    assert session.window(B) == (at(2030, 6, 6, 6), at(2030, 6, 7, 6))
    assert session.window(C) == (at(2030, 6, 6, 6), at(2030, 6, 7, 6))


@pytest.mark.parametrize("options", OPTIONS)
@pytest.mark.parametrize("now", [
    pytest.param(at(2030, 6, 7, 6, 40), id="friday-06:40"),
    pytest.param(at(2030, 6, 8, 6, 40), id="saturday-06:40"),
])
def test_a_friday_run_accepts_the_friday_events(monkeypatch, options, now):
    session = run(monkeypatch, FRIDAY, {B: [at(2030, 6, 7, 6)], C: [at(2030, 6, 7, 6)]}, options, now)

    assert session.verdict is True


@pytest.mark.parametrize("options", OPTIONS)
@pytest.mark.parametrize("now", [
    pytest.param(at(2030, 6, 8, 5, 0), id="saturday-05:00"),
    pytest.param(at(2030, 6, 8, 6, 40), id="saturday-06:40"),
])
def test_a_saturday_run_refuses_the_friday_event_of_a_load_off_on_mondays(monkeypatch, options, now):
    """Built after Saturday 06:00, C's next two ticks were Sunday and Tuesday:
    C was not most frequent, and Friday's event of C was accepted for
    Saturday's run."""
    session = run(monkeypatch, SATURDAY, {B: [at(2030, 6, 8, 6)], C: [at(2030, 6, 7, 6)]}, options, now)

    assert session.verdict is False
    assert session.window(C) == (at(2030, 6, 7, 6), at(2030, 6, 8, 6))


DAILY = "starlake.daily_through_a_stream"
WEEKLY = "starlake.weekly_on_mondays"
MONDAY = at(2030, 6, 10, 3, 30)


def test_a_most_frequent_dataset_read_through_a_stream_stays_the_most_frequent(monkeypatch):
    """The root task does not check a most frequent dataset read through a
    stream (its stream is the task's condition), but its cron is among those
    from which the most frequent ones are picked: without it, the weekly
    load, the only cron checked, was picked as the most frequent one and
    waited for its tick of Monday 06:00, after the anchor."""
    from ai.starlake.orchestration import StarlakeDependencies, StarlakeDependency, StarlakeDependencyType
    from tests.snowflake.snowflake_test_mixin import SnowflakeTestMixin
    from tests.snowflake.test_snowflake_data_cycle_window import pin_wall_clock, run_root_task

    pin_wall_clock(monkeypatch, MONDAY)
    dependencies = StarlakeDependencies([
        StarlakeDependency(
            name="finance.monthly_position",
            dependency_type=StarlakeDependencyType.TASK,
            dependencies=[
                StarlakeDependency(name=DAILY, dependency_type=StarlakeDependencyType.TABLE, cron="30 3 * * *", stream="starlake.daily_stream"),
                StarlakeDependency(name=WEEKLY, dependency_type=StarlakeDependencyType.TABLE, cron="0 6 * * 1"),
            ],
        ),
    ])
    pipeline = SnowflakeTestMixin().create_orchestration(options={}).sl_create_pipeline(dependencies=dependencies)
    with pipeline:
        pass
    assert pipeline.computed_cron_expr == "30 3 * * *"
    assert "SYSTEM$STREAM_HAS_DATA('starlake.daily_stream')" in pipeline.dag.condition

    session = run_root_task(pipeline, {WEEKLY: [at(2030, 6, 3, 6)]}, MONDAY + timedelta(minutes=15), MONDAY)

    # the period of its latest tick, up to the anchor
    assert session.window(WEEKLY) == (at(2030, 5, 27, 6), MONDAY)
    assert session.verdict is True
