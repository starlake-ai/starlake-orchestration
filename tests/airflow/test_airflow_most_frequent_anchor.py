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
"""The most frequent crons of the start task are measured around the run's
anchor, not from the wall clock (issue #183).

A transform DAG is triggered by A, a load at 03:30 every day, and reads B,
from Monday to Saturday at 06:00, and C, every day but Monday at 06:00. When
the start task ran after Friday 06:00, B's next two ticks were Saturday and
Monday: B was not most frequent any more, its window for the Friday anchor
became (Wednesday 06:00, Thursday 06:00], and Thursday's event of B was
accepted for Friday's run. The frequencies are now measured around the anchor:
B and C are most frequent every day, whenever the start task runs, and the run
waits for their tick of the anchor's day.
"""

from __future__ import annotations

import importlib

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

AT_03_30 = "30 3 * * *"
MONDAY_TO_SATURDAY = "0 6 * * 1-6"
EVERY_DAY_BUT_MONDAY = "0 6 * * 0,2-6"

DATASETS = [declared(SINK_A, cron=AT_03_30), declared(SINK_B, cron=MONDAY_TO_SATURDAY), declared(SINK_C, cron=EVERY_DAY_BUT_MONDAY)]

OPTIONS = [
    pytest.param({"options": {"data_cycle_enabled": "true"}, "default_data_cycle": "0 6 * * *"}, id="daily-data-cycle"),
    pytest.param({"options": {}}, id="no-data-cycle"),
]

FRIDAY = at(2030, 6, 7, 3, 30)
SATURDAY = at(2030, 6, 8, 3, 30)


def pin_wall_clock(monkeypatch, now) -> None:
    """croniter reads the wall clock (time.time) when given no start time:
    the classification used to change with it."""
    croniter_module = importlib.import_module("croniter.croniter")
    monkeypatch.setattr(croniter_module, "time", lambda: now.timestamp())


def run(monkeypatch, anchor, published, setup, now):
    """The start task of the run that A's event of `anchor` triggered, when
    it runs at `now`: the wall clock, and the latest publication it reads."""
    pin_wall_clock(monkeypatch, now)
    return check(
        monkeypatch,
        {URI_A: anchor},
        published=published,
        declared_datasets=DATASETS,
        started_at=now,
        **setup,
    )


@pytest.mark.parametrize("setup", OPTIONS)
@pytest.mark.parametrize("now", [
    pytest.param(at(2030, 6, 7, 5, 0), id="friday-05:00"),
    pytest.param(at(2030, 6, 7, 6, 40), id="friday-06:40"),
    pytest.param(at(2030, 6, 8, 6, 40), id="saturday-06:40"),
])
def test_a_friday_run_refuses_the_thursday_events(monkeypatch, setup, now):
    """The issue's case: B and C only published Thursday's events. Their
    window for the Friday anchor is (Thursday 06:00, Friday 06:00] whatever
    the wall clock: the run waits for Friday's events. At 06:40, B's window
    was (Wednesday 06:00, Thursday 06:00], and the run started on Thursday's
    event of B."""
    verdict, _, lookups = run(
        monkeypatch,
        FRIDAY,
        {
            URI_B: [scheduled_event(7, URI_B, at(2030, 6, 6, 6))],
            URI_C: [scheduled_event(8, URI_C, at(2030, 6, 6, 6))],
        },
        setup,
        now,
    )

    assert verdict is False
    window = (at(2030, 6, 6, 6), at(2030, 6, 7, 6))
    assert scheduled_lookup(URI_B, now, *window) in lookups.event_lookups()
    assert scheduled_lookup(URI_C, now, *window) in lookups.event_lookups()


@pytest.mark.parametrize("setup", OPTIONS)
@pytest.mark.parametrize("now", [
    pytest.param(at(2030, 6, 7, 6, 40), id="friday-06:40"),
    pytest.param(at(2030, 6, 8, 6, 40), id="saturday-06:40"),
])
def test_a_friday_run_accepts_the_friday_events(monkeypatch, setup, now):
    verdict, _, _ = run(
        monkeypatch,
        FRIDAY,
        {
            URI_B: [scheduled_event(7, URI_B, at(2030, 6, 7, 6))],
            URI_C: [scheduled_event(8, URI_C, at(2030, 6, 7, 6))],
        },
        setup,
        now,
    )

    assert verdict is True


@pytest.mark.parametrize("setup", OPTIONS)
@pytest.mark.parametrize("now", [
    pytest.param(at(2030, 6, 8, 5, 0), id="saturday-05:00"),
    pytest.param(at(2030, 6, 8, 6, 40), id="saturday-06:40"),
])
def test_a_saturday_run_waits_for_the_saturday_event_of_a_monday_to_saturday_load(monkeypatch, setup, now):
    """B fires on Saturday, then on Monday. Measured from the next two ticks
    after the anchor (Saturday, Monday), B would be two days apart, not most
    frequent, and its window for the Saturday anchor would end at Friday's
    tick: the run would accept Friday's event of B. B is most frequent: its
    window is (Friday 06:00, Saturday 06:00]."""
    verdict, _, lookups = run(
        monkeypatch,
        SATURDAY,
        {
            URI_B: [scheduled_event(7, URI_B, at(2030, 6, 7, 6))],
            URI_C: [scheduled_event(8, URI_C, at(2030, 6, 8, 6))],
        },
        setup,
        now,
    )

    assert verdict is False
    assert scheduled_lookup(URI_B, now, at(2030, 6, 7, 6), at(2030, 6, 8, 6)) in lookups.event_lookups()
