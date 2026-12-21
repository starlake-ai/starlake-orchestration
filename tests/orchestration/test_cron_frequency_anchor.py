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
"""The frequency of a cron measured around the anchor of a run (issue #183).

get_cron_frequency measured the gap between the next two ticks after the wall
clock, so a cron that does not fire every day ("0 6 * * 1-6") was daily or not
depending on when the start task ran. Given a reference time, it measures the
shortest of the gaps between the last tick at or before it and the next two
ticks after it: the same for every wall clock, and daily on the days the cron
fires, whatever its next day off.
"""

from __future__ import annotations

import importlib
from datetime import datetime, timedelta

import pytest
import pytz

from ai.starlake.common import get_cron_frequency, most_frequent_crons, sort_crons_by_frequency

EVERY_DAY = "0 6 * * *"
MONDAY_TO_SATURDAY = "0 6 * * 1-6"
EVERY_DAY_BUT_MONDAY = "0 6 * * 0,2-6"
ISSUE_CRONS = [EVERY_DAY, MONDAY_TO_SATURDAY, EVERY_DAY_BUT_MONDAY]

ONE_DAY = timedelta(days=1)


def at(*args) -> datetime:
    return datetime(*args, tzinfo=pytz.UTC)


def pin_wall_clock(monkeypatch, now: datetime) -> None:
    """croniter reads the wall clock (time.time) when given no start time."""
    croniter_module = importlib.import_module("croniter.croniter")
    monkeypatch.setattr(croniter_module, "time", lambda: now.timestamp())


# Friday 7 June 2030, 03:30, the anchor of the issue, and the three wall
# clocks at which the issue evaluated its start check
FRIDAY_ANCHOR = at(2030, 6, 7, 3, 30)
WALL_CLOCKS = [
    pytest.param(at(2030, 6, 7, 5, 0), id="friday-05:00"),
    pytest.param(at(2030, 6, 7, 6, 40), id="friday-06:40"),
    pytest.param(at(2030, 6, 8, 6, 40), id="saturday-06:40"),
]


class TestWithoutReferenceTime:

    def test_the_wall_clock_still_decides(self, monkeypatch):
        """Unchanged without a reference time: the next two ticks after now.
        After Friday's tick, a Monday-to-Saturday load is two days apart
        (Saturday, then Monday); before it, a day (Friday, then Saturday)."""
        pin_wall_clock(monkeypatch, at(2030, 6, 7, 6, 40))
        assert get_cron_frequency(MONDAY_TO_SATURDAY) == timedelta(days=2)
        pin_wall_clock(monkeypatch, at(2030, 6, 7, 5, 0))
        assert get_cron_frequency(MONDAY_TO_SATURDAY) == ONE_DAY


class TestAroundTheAnchor:

    @pytest.mark.parametrize("now", WALL_CLOCKS)
    def test_the_issue_example_does_not_depend_on_the_wall_clock(self, monkeypatch, now):
        """The issue's output: at 06:40, "0 6 * * 1-6" was not most frequent
        any more for the Friday anchor; on Saturday, "0 6 * * 0,2-6" was not.
        Around the anchor, the three crons are most frequent whenever the
        check runs."""
        pin_wall_clock(monkeypatch, now)
        assert sorted(most_frequent_crons(ISSUE_CRONS, FRIDAY_ANCHOR)) == sorted(ISSUE_CRONS)
        for cron in ISSUE_CRONS:
            assert get_cron_frequency(cron, FRIDAY_ANCHOR) == ONE_DAY

    @pytest.mark.parametrize("day", range(7))
    def test_a_load_that_fires_on_the_anchor_day_is_daily(self, day):
        """Every anchor at 03:30 of a week, Monday 3 June 2030 first. The gap
        between the next two ticks alone made "0 6 * * 1-6" two days long on
        Saturday (Saturday, then Monday), a day on which it fires: its window
        would then end at Friday's tick. The gap before the next tick keeps
        it daily, as "0 6 * * 0,2-6" on Sunday."""
        anchor = at(2030, 6, 3 + day, 3, 30)
        assert sorted(most_frequent_crons(ISSUE_CRONS, anchor)) == sorted(ISSUE_CRONS)

    def test_an_anchor_on_a_tick_counts_that_tick(self):
        """croniter skips a start time that is a tick, in both directions: the
        anchor's own tick still counts. On Wednesday 06:00, a Monday,
        Wednesday and Friday load is two days apart (Wednesday to Friday);
        without its own tick, the gaps would be Monday to Friday and Friday to
        Monday, three days at least."""
        assert get_cron_frequency("0 6 * * 1,3,5", at(2030, 6, 5, 6)) == timedelta(days=2)
        assert get_cron_frequency(EVERY_DAY, at(2030, 6, 5, 6)) == ONE_DAY

    @pytest.mark.parametrize("cron, expected", [
        ("0 * * * *", timedelta(hours=1)),
        ("*/5 * * * *", timedelta(minutes=5)),
        ("0 6 * * 1", timedelta(days=7)),
        ("0 6 * * 1,3,5", timedelta(days=2)),
    ])
    def test_regular_crons(self, cron, expected):
        for day in range(7):
            assert get_cron_frequency(cron, at(2030, 6, 3 + day, 3, 30)) == expected

    def test_a_weekday_load_is_daily_on_the_weekend_too(self):
        """A weekday load has no tick on Saturday: between Friday and Monday,
        and from Monday on, its shortest gap is a day, as on any weekday (the
        start check then reads its latest event, issue #177)."""
        weekdays = "0 6 * * 1-5"
        assert get_cron_frequency(weekdays, at(2030, 6, 8, 3, 30)) == ONE_DAY
        assert get_cron_frequency(weekdays, at(2030, 6, 9, 3, 30)) == ONE_DAY

    def test_the_reference_time_also_groups_the_sorted_crons(self, monkeypatch):
        pin_wall_clock(monkeypatch, at(2030, 6, 8, 6, 40))
        groups, flattened = sort_crons_by_frequency(ISSUE_CRONS, reference_time=FRIDAY_ANCHOR)
        assert list(groups.keys()) == [24 * 3600]
        assert sorted(flattened) == sorted(ISSUE_CRONS)

    @pytest.mark.parametrize("anchor", [
        pytest.param((2030, 3, 31, 6), id="23-hour-day"),
        pytest.param((2030, 10, 27, 6), id="25-hour-day"),
        pytest.param((2030, 10, 27, 1, 30), id="25-hour-day-before-the-change"),
    ])
    @pytest.mark.parametrize("cron", ["30 23 * * *", "30 0 * * *", EVERY_DAY])
    def test_a_daily_cron_is_daily_on_the_days_clocks_change(self, anchor, cron):
        """The ticks are those of the reference's wall clock, Europe/Paris
        here: a daily cron is one day apart, not 23 or 25 hours, so it is not
        taken for a cron that fires several times a day."""
        paris = pytz.timezone("Europe/Paris")
        assert get_cron_frequency(cron, paris.localize(datetime(*anchor))) == ONE_DAY

    def test_an_hourly_cron_on_the_days_clocks_change(self):
        paris = pytz.timezone("Europe/Paris")
        for anchor in (datetime(2030, 3, 31, 2, 30), datetime(2030, 10, 27, 2, 30)):
            assert get_cron_frequency("0 * * * *", paris.localize(anchor)) == timedelta(hours=1)

    def test_an_invalid_cron_is_rejected(self):
        with pytest.raises(ValueError):
            get_cron_frequency("not a cron", FRIDAY_ANCHOR)
