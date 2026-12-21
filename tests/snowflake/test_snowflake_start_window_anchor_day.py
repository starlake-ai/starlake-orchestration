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
"""The root task's window of a most frequent cron without a tick on the
anchor's day (issue #177).

A transform pipeline without schedule reads three daily-ish loads: A every
day, B from Monday to Saturday, C every day but Monday, all at 06:00. Its root
task polls, anchors the run on the scheduled date (the latest tick of the
pipeline's computed cron, A's) and looks each dependency up in the audit table.
For a most frequent cron, it waits for the dependency's tick of the anchor's
day, even a later one. B has no tick on Sunday and C none on Monday: the window
used to run from their latest tick, excluded, to their next tick, a later day
whose event does not exist yet, so the pipeline never ran for Sunday nor
Monday. Without a tick on the anchor's day, the window now runs from the period
of the dependency's latest tick at or before the anchor up to the anchor.
"""

from __future__ import annotations

from datetime import datetime
from typing import List

import pytest
import pytz

from tests.snowflake.test_snowflake_data_cycle_window import at, check

A = "starlake.every_day"
B = "starlake.monday_to_saturday"
C = "starlake.every_day_but_monday"
D = "starlake.every_day_at_eight"

EVERY_DAY = "0 6 * * *"
MONDAY_TO_SATURDAY = "0 6 * * 1-6"
EVERY_DAY_BUT_MONDAY = "0 6 * * 0,2-6"
EVERY_DAY_AT_EIGHT = "0 8 * * *"

WEEK = [(A, EVERY_DAY, 0), (B, MONDAY_TO_SATURDAY, 0), (C, EVERY_DAY_BUT_MONDAY, 0)]

# The setup of the issue (a data cycle enabled and defaulted to the
# pipeline's computed cron: every dependency keeps its own window), and no
# data cycle at all.
OPTIONS = [
    pytest.param({"data_cycle_enabled": "true"}, id="default-data-cycle"),
    pytest.param({}, id="no-data-cycle"),
]

# Which crons count as most frequent, and which one is the computed cron
# (the first one), depends on the day the DAG is built: get_cron_frequency
# measures the gap between the next two ticks from the wall clock, and
# sort_crons_by_frequency orders a group by the next tick from today. Both are
# pinned here, as groups of crons from the most frequent. A cron that is not
# most frequent keeps the window of its latest tick, its upper bound raised to
# the anchor: both classifications give the same windows on the days without a
# tick.
ALL_MOST_FREQUENT = [[EVERY_DAY, MONDAY_TO_SATURDAY, EVERY_DAY_BUT_MONDAY, EVERY_DAY_AT_EIGHT]]
EVERY_DAY_ONLY = [[EVERY_DAY], [MONDAY_TO_SATURDAY, EVERY_DAY_BUT_MONDAY]]

CLASSIFICATIONS = [
    pytest.param(ALL_MOST_FREQUENT, id="all-most-frequent"),
    pytest.param(EVERY_DAY_ONLY, id="every-day-only"),
]


def classify(monkeypatch, groups: List[List[str]]) -> None:
    from ai.starlake.orchestration import starlake_orchestration
    from ai.starlake.snowflake import starlake_snowflake_orchestration

    def sort_crons_by_frequency(cron_expressions, *args, **kwargs):
        present = set(cron_expressions)
        grouped = {}
        for rank, group in enumerate(groups, start=1):
            crons = [cron for cron in group if cron in present]
            if crons:
                grouped[rank * 24 * 3600] = crons
        return grouped, [cron for crons in grouped.values() for cron in crons]

    monkeypatch.setattr(starlake_orchestration, "sort_crons_by_frequency", sort_crons_by_frequency)
    # the root task classifies the crons of all the checked datasets around
    # the anchor (issue #183): the pinned most frequent group
    monkeypatch.setattr(
        starlake_snowflake_orchestration,
        "most_frequent_crons",
        lambda crons, reference_time=None: sorted(cron for cron in crons if cron in groups[0]),
    )


def run(monkeypatch, groups, audit, logical_date, options, tables=WEEK):
    classify(monkeypatch, groups)
    pipeline, session = check(monkeypatch, audit, logical_date, options=options, tables=tables)
    # the classification is the pinned one, the run anchored on the first cron
    crons = [cron for _, cron, _ in tables]
    assert {dataset.sink for dataset in pipeline.most_frequent_datasets} == {sink for sink, cron, _ in tables if cron in groups[0]}
    assert pipeline.computed_cron_expr == next(cron for cron in groups[0] if cron in crons)
    assert pipeline.dag.data_cycle_mode_datasets == set()
    assert session.return_values in ([logical_date.strftime("%Y-%m-%d %H:%M:%S +0000")], [""])
    return session


@pytest.mark.parametrize("options", OPTIONS)
@pytest.mark.parametrize("groups", CLASSIFICATIONS)
class TestNoTickOnTheAnchorDay:

    def test_sunday_accepts_the_saturday_event_of_a_monday_to_saturday_load(self, monkeypatch, options, groups):
        """B has no tick on Sunday: its window, (Friday 06:00, Sunday 06:00],
        holds its Saturday tick, instead of (Saturday 06:00, Monday 06:00]."""
        session = run(monkeypatch, groups, {A: [at(2030, 6, 2, 6)], B: [at(2030, 6, 1, 6)], C: [at(2030, 6, 2, 6)]}, at(2030, 6, 2, 6), options)

        assert session.verdict is True
        assert session.window(B) == (at(2030, 5, 31, 6), at(2030, 6, 2, 6))
        assert session.window(A) == (at(2030, 6, 1, 6), at(2030, 6, 2, 6))

    def test_sunday_refuses_the_friday_event_of_a_monday_to_saturday_load(self, monkeypatch, options, groups):
        """B's latest event is Friday's: its Saturday load is missing, and the
        run waits for it."""
        session = run(monkeypatch, groups, {A: [at(2030, 6, 2, 6)], B: [at(2030, 5, 31, 6)], C: [at(2030, 6, 2, 6)]}, at(2030, 6, 2, 6), options)

        assert session.verdict is False

    def test_monday_accepts_the_sunday_event_of_a_load_off_on_mondays(self, monkeypatch, options, groups):
        """C has no tick on Monday: its window, (Saturday 06:00, Monday 06:00],
        holds its Sunday tick, instead of (Sunday 06:00, Tuesday 06:00]."""
        session = run(monkeypatch, groups, {A: [at(2030, 6, 3, 6)], B: [at(2030, 6, 3, 6)], C: [at(2030, 6, 2, 6)]}, at(2030, 6, 3, 6), options)

        assert session.verdict is True
        assert session.window(C) == (at(2030, 6, 1, 6), at(2030, 6, 3, 6))

    def test_tuesday_finds_the_three_events_of_the_day(self, monkeypatch, options, groups):
        """Every dependency has a tick on Tuesday; C's previous one is on
        Sunday."""
        session = run(monkeypatch, groups, {A: [at(2030, 6, 4, 6)], B: [at(2030, 6, 4, 6)], C: [at(2030, 6, 4, 6)]}, at(2030, 6, 4, 6), options)

        assert session.verdict is True
        assert session.window(A) == (at(2030, 6, 3, 6), at(2030, 6, 4, 6))
        assert session.window(B) == (at(2030, 6, 3, 6), at(2030, 6, 4, 6))
        assert session.window(C) == (at(2030, 6, 2, 6), at(2030, 6, 4, 6))

    def test_an_event_dated_off_the_ticks_on_the_day_off_counts(self, monkeypatch, options, groups):
        """B's event of Sunday 02:00 is dated off its ticks, by an override of
        its scheduled date: it lies in B's window on Sunday."""
        session = run(monkeypatch, groups, {A: [at(2030, 6, 2, 6)], B: [at(2030, 6, 2, 2)], C: [at(2030, 6, 2, 6)]}, at(2030, 6, 2, 6), options)

        assert session.verdict is True


@pytest.mark.parametrize("options", OPTIONS)
def test_a_later_tick_of_the_anchor_day_is_still_waited_for(monkeypatch, options):
    """Unchanged: D is a daily load at 08:00, the run is anchored on A's
    06:00. D has a tick on the anchor's day, later than the anchor: the root
    task waits for it, in (Monday 08:00, Tuesday 08:00], and refuses D's
    Monday event."""
    session = run(
        monkeypatch,
        ALL_MOST_FREQUENT,
        {A: [at(2030, 6, 4, 6)], D: [at(2030, 6, 3, 8)]},
        at(2030, 6, 4, 6),
        options,
        tables=[(A, EVERY_DAY, 0), (D, EVERY_DAY_AT_EIGHT, 0)],
    )

    assert session.verdict is False
    assert session.window(D) == (at(2030, 6, 3, 8), at(2030, 6, 4, 8))


PARIS = pytz.timezone("Europe/Paris")


def paris(*args) -> datetime:
    return PARIS.localize(datetime(*args))


@pytest.mark.parametrize(
    "computed_cron, cron, logical_date, event, expected, window",
    [
        pytest.param(
            "30 1 * * *", "30 23 * * *", paris(2030, 10, 27, 1, 30), paris(2030, 10, 26, 23, 30), False,
            (paris(2030, 10, 26, 23, 30), paris(2030, 10, 27, 23, 30)),
            id="a-25-hour-day-still-waits-for-its-tick-at-23-30",
        ),
        pytest.param(
            "0 6 * * *", "30 0 * * *", paris(2030, 10, 27, 6), paris(2030, 10, 27, 0, 30), True,
            (paris(2030, 10, 26, 0, 30), paris(2030, 10, 27, 6)),
            id="a-25-hour-day-accepts-its-tick-at-00-30",
        ),
        pytest.param(
            "30 1 * * *", "30 0 * * 1-6", paris(2030, 3, 31, 1, 30), paris(2030, 3, 30, 0, 30), True,
            (paris(2030, 3, 29, 0, 30), paris(2030, 3, 31, 1, 30)),
            id="a-23-hour-day-without-a-tick-accepts-the-latest-one",
        ),
        pytest.param(
            "0 6 * * *", "30 23 * * *", paris(2030, 3, 31, 6), paris(2030, 3, 30, 23, 30), False,
            (paris(2030, 3, 30, 23, 30), paris(2030, 3, 31, 23, 30)),
            id="a-23-hour-day-still-waits-for-its-tick-at-23-30",
        ),
    ],
)
def test_the_anchor_day_is_a_day_of_the_job_timezone(monkeypatch, computed_cron, cron, logical_date, event, expected, window):
    """The crons run in the job's timezone, Europe/Paris here, on the days
    clocks change in 2030: 27 October lasts 25 hours, 31 March (a Sunday) 23.
    The day of the anchor and the dependency's ticks are those of the wall
    clock, so the tick of the day is found, or found missing, as on any other
    day. The wall clock of the DAG build is pinned off these days."""
    classify(monkeypatch, [[computed_cron, cron]])
    _, session = check(
        monkeypatch,
        {A: [logical_date], D: [event]},
        logical_date,
        options={"timezone": "Europe/Paris"},
        tables=[(A, computed_cron, 0), (D, cron, 0)],
        wall_clock=at(logical_date.year, logical_date.month, 20, 12),
    )

    assert session.verdict is expected
    assert session.window(D) == window
