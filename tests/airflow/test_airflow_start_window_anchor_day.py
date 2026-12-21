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
"""The start task's window of a most frequent cron without a tick on the
anchor's day (issue #177).

A transform DAG reads three daily-ish loads: A every day, B from Monday to
Saturday, C every day but Monday, all at 06:00. For a most frequent cron, the
start task waits for the dependency's tick of the anchor's day, even a later
one. B has no tick on Sunday and C none on Monday: the window used to end at
their next tick, a later day whose event does not exist yet, while excluding
their latest event, so the DAG never ran for Sunday nor Monday. Without a tick
on the anchor's day, the window now runs from the period of the dependency's
latest tick at or before the anchor up to the anchor.
"""

from __future__ import annotations

import pytest

from tests.airflow.test_airflow_data_cycle_window import at, check
from tests.airflow.test_airflow_dataset_check_event_first import (
    SINK_A,
    SINK_B,
    SINK_C,
    URI_A,
    URI_B,
    URI_C,
    declared,
    scheduled_event,
    scheduled_lookup,
)

EVERY_DAY = "0 6 * * *"
MONDAY_TO_SATURDAY = "0 6 * * 1-6"
EVERY_DAY_BUT_MONDAY = "0 6 * * 0,2-6"

WEEK = [declared(SINK_A, cron=EVERY_DAY), declared(SINK_B, cron=MONDAY_TO_SATURDAY), declared(SINK_C, cron=EVERY_DAY_BUT_MONDAY)]

# The setup of the issue (a data cycle enabled and defaulted to the DAG's
# cron: every dependency keeps its own window), and no data cycle at all.
OPTIONS = [
    pytest.param({"options": {"data_cycle_enabled": "true"}, "default_data_cycle": EVERY_DAY}, id="default-data-cycle"),
    pytest.param({"options": {}}, id="no-data-cycle"),
]

# Which crons count as most frequent used to depend on the wall clock: B and C
# were as frequent as A on most days, not when their next two ticks straddled
# their day off. Since issue #183, the frequencies are measured around the
# anchor, and the three crons are most frequent every day (see
# test_airflow_most_frequent_anchor.py). Both classifications are pinned here:
# they give the same verdicts on the days without a tick (not on the days whose
# tick comes after the anchor), a most frequent cron's window running up to the
# anchor, any other one's ending at its latest tick.
def all_most_frequent(crons, reference_time=None):
    return sorted(crons)


def every_day_only(crons, reference_time=None):
    return [EVERY_DAY]


CLASSIFICATIONS = [
    pytest.param(all_most_frequent, id="all-most-frequent"),
    pytest.param(every_day_only, id="every-day-only"),
]


def upper_bound(most_frequent_crons, anchor, latest_tick):
    return anchor if most_frequent_crons is all_most_frequent else latest_tick


def classify(monkeypatch, most_frequent_crons) -> None:
    from ai.starlake.airflow import starlake_airflow_job as job_module
    monkeypatch.setattr(job_module, "most_frequent_crons", most_frequent_crons)


@pytest.mark.parametrize("setup", OPTIONS)
@pytest.mark.parametrize("most_frequent_crons", CLASSIFICATIONS)
class TestNoTickOnTheAnchorDay:

    def test_sunday_accepts_the_saturday_event_of_a_monday_to_saturday_load(self, monkeypatch, setup, most_frequent_crons):
        """A and C published their Sunday events and triggered the run. B has
        no tick on Sunday: its window, (Friday 06:00, Sunday 06:00], holds its
        Saturday tick, instead of (Saturday 06:00, Monday 06:00]."""
        classify(monkeypatch, most_frequent_crons)
        verdict, _, lookups = check(
            monkeypatch,
            {URI_A: at(2030, 6, 2, 6), URI_C: at(2030, 6, 2, 6)},
            published={URI_B: [scheduled_event(7, URI_B, at(2030, 6, 1, 6))]},
            declared_datasets=WEEK,
            **setup,
        )

        assert verdict is True
        upper = upper_bound(most_frequent_crons, at(2030, 6, 2, 6), at(2030, 6, 1, 6))
        assert lookups.event_lookups() == [scheduled_lookup(URI_B, at(2030, 6, 2, 7), at(2030, 5, 31, 6), upper)]

    def test_sunday_refuses_the_friday_event_of_a_monday_to_saturday_load(self, monkeypatch, setup, most_frequent_crons):
        """B's latest event is Friday's: its Saturday load is missing, and the
        run waits for it."""
        classify(monkeypatch, most_frequent_crons)
        verdict, _, _ = check(
            monkeypatch,
            {URI_A: at(2030, 6, 2, 6), URI_C: at(2030, 6, 2, 6)},
            published={URI_B: [scheduled_event(7, URI_B, at(2030, 5, 31, 6))]},
            declared_datasets=WEEK,
            **setup,
        )

        assert verdict is False

    def test_monday_accepts_the_sunday_event_of_a_load_off_on_mondays(self, monkeypatch, setup, most_frequent_crons):
        """A and B published their Monday events. C has no tick on Monday: its
        window, (Saturday 06:00, Monday 06:00], holds its Sunday tick, instead
        of (Sunday 06:00, Tuesday 06:00]."""
        classify(monkeypatch, most_frequent_crons)
        verdict, _, lookups = check(
            monkeypatch,
            {URI_A: at(2030, 6, 3, 6), URI_B: at(2030, 6, 3, 6)},
            published={URI_C: [scheduled_event(8, URI_C, at(2030, 6, 2, 6))]},
            declared_datasets=WEEK,
            **setup,
        )

        assert verdict is True
        upper = upper_bound(most_frequent_crons, at(2030, 6, 3, 6), at(2030, 6, 2, 6))
        assert lookups.event_lookups() == [scheduled_lookup(URI_C, at(2030, 6, 3, 7), at(2030, 6, 1, 6), upper)]

    def test_tuesday_finds_the_three_triggering_events(self, monkeypatch, setup, most_frequent_crons):
        classify(monkeypatch, most_frequent_crons)
        verdict, _, lookups = check(
            monkeypatch,
            {URI_A: at(2030, 6, 4, 6), URI_B: at(2030, 6, 4, 6), URI_C: at(2030, 6, 4, 6)},
            declared_datasets=WEEK,
            **setup,
        )

        assert verdict is True
        assert lookups.event_lookups() == []

    def test_a_triggering_event_of_the_latest_tick_is_accepted(self, monkeypatch, setup, most_frequent_crons):
        """Strategy ALL, or events coalesced by Airflow: B's Saturday event
        triggers the Sunday run with A's and C's. It is B's latest tick at or
        before the anchor, so it lies in B's window."""
        classify(monkeypatch, most_frequent_crons)
        verdict, _, lookups = check(
            monkeypatch,
            {URI_A: at(2030, 6, 2, 6), URI_B: at(2030, 6, 1, 6), URI_C: at(2030, 6, 2, 6)},
            declared_datasets=WEEK,
            **setup,
        )

        assert verdict is True
        assert lookups.event_lookups() == []


@pytest.mark.parametrize("triggering", [True, False], ids=["triggering", "looked-up"])
def test_an_event_dated_off_the_ticks_on_the_day_off_counts(monkeypatch, triggering):
    """B's event of Sunday 02:00 is dated off its ticks, by an override of its
    scheduled date. The window of B on Sunday runs up to the anchor, so the
    event counts, whether it triggered the run or was looked up."""
    classify(monkeypatch, all_most_frequent)
    b_event = at(2030, 6, 2, 2)
    verdict, _, _ = check(
        monkeypatch,
        {URI_A: at(2030, 6, 2, 6), URI_C: at(2030, 6, 2, 6), **({URI_B: b_event} if triggering else {})},
        published={} if triggering else {URI_B: [scheduled_event(7, URI_B, b_event)]},
        declared_datasets=WEEK,
    )

    assert verdict is True


def test_a_dataset_scheduled_by_the_data_cycle_counts_on_a_day_off(monkeypatch):
    """A cron-less dependency X is scheduled by the declared data cycle, here
    the cron of the weekday load B. Its event is dated by its publication,
    Saturday 03:00: on Saturday, a day off of the cycle, its window runs up to
    the anchor and accepts it."""
    classify(monkeypatch, all_most_frequent)
    weekdays = "0 6 * * 1-5"
    verdict, _, _ = check(
        monkeypatch,
        {URI_A: at(2030, 6, 1, 6)},
        published={
            URI_B: [scheduled_event(7, URI_B, at(2030, 5, 31, 6))],
            URI_C: [scheduled_event(8, URI_C, at(2030, 6, 1, 3))],
        },
        declared_datasets=[declared(SINK_A, cron=EVERY_DAY), declared(SINK_B, cron=weekdays), declared(SINK_C)],
        options={"data_cycle_enabled": "true", "data_cycle": weekdays},
    )

    assert verdict is True


@pytest.mark.parametrize("setup", OPTIONS)
def test_a_later_tick_of_the_anchor_day_is_still_waited_for(monkeypatch, setup):
    """Unchanged: A at 06:00 triggers the run, B is a daily load at 08:00. B
    has a tick on the anchor's day, later than the anchor: the start task
    waits for it, in (Monday 08:00, Tuesday 08:00], and refuses B's Monday
    event."""
    classify(monkeypatch, all_most_frequent)
    verdict, _, lookups = check(
        monkeypatch,
        {URI_A: at(2030, 6, 4, 6)},
        published={URI_B: [scheduled_event(7, URI_B, at(2030, 6, 3, 8))]},
        declared_datasets=[declared(SINK_A, cron=EVERY_DAY), declared(SINK_B, cron="0 8 * * *")],
        **setup,
    )

    assert verdict is False
    assert lookups.event_lookups() == [scheduled_lookup(URI_B, at(2030, 6, 4, 7), at(2030, 6, 3, 8), at(2030, 6, 4, 8))]
