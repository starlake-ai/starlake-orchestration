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
"""Issue #151 — the start task of a transform DAG consuming tables loaded by
SCHEDULED producers.

A scheduled dependency that did not trigger the run was looked up through its
PRODUCING run's data_interval_end (``run_after`` on Airflow 3), in the same
window as the event's own ``sl_scheduled_date``. A producer triggered at an
instant t between two ticks (a TriggerDagRunOperator without logical date, a
manual run) has ``run_after = t``, admitted only by the next window, while its
event carries the previous tick, admitted only by the current one: no window
admitted both, and the transform ended green having executed nothing.

Pinned here:

- a scheduled dependency is correlated on its events' own
  ``sl_scheduled_date`` — never on the producing run, whatever its schedule
  (a deadline run publishing the 06:00 tick at 18:00) and whatever triggered
  it; the events are fetched by publication time, after the window start and
  up to this run's trigger time;
- the window of a later slot of the same frequency is no longer capped at the
  anchor: an earlier slot published late finds the later one;
- among the events in the window, the greatest scheduled date is retained, the
  latest publication on a tie;
- the interval start pushed by the start task is the ``sl_data_interval_end``
  pushed by the previous successful run's start task, else that run's
  data_interval_end, else the DAG start date.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Any, Dict, List, Optional

import pytest

from ai.starlake.common import StarlakeParameters

from tests.airflow.test_airflow_dataset_check_event_first import (
    DAG_START_DATE,
    DATA_INTERVAL_END,
    DATA_INTERVAL_START,
    MODULE_NAME,
    OPTIONS,
    OPTIONS_MERGE,
    SINK_A,
    SINK_B,
    SINK_C,
    URI_A,
    URI_B,
    URI_C,
    UTC,
    FakeLookups,
    asset_triggered_context,
    dataset_triggered_context,
    declared,
    found_options_key,
    published_event,
    pushed,
    scheduled_event,
    scheduled_lookup,
    starlake_extra,
    start_callable,
    transform_dag,
    with_options,
)

MONTHLY_DELIVERY = "0 6 1-3 * *"
MONTHLY = {"data_cycle_enabled": "true", "data_cycle": "monthly"}
DAILY_06 = "0 6 * * *"


def at(*args) -> datetime:
    return datetime(*args, tzinfo=UTC)


def check(
        monkeypatch,
        triggering: Dict[str, datetime],
        crons: Dict[str, str],
        published: Optional[Dict[str, List[Any]]] = None,
        triggered_at: Optional[datetime] = None,
        started_at: Optional[datetime] = None,
        options: Optional[dict] = None,
        previous_runs=(),
        previous_xcoms=None,
        airflow2: bool = False,
):
    """The start task's verdict for a run triggered at `triggered_at` by the
    events `triggering` ({uri: scheduled date}) of the datasets declared with
    `crons` ({uri: cron}), the lookups finding `published` ({uri: events})."""
    sinks = {URI_A: SINK_A, URI_B: SINK_B, URI_C: SINK_C}
    lookups = FakeLookups(previous_runs=previous_runs, published=published or {}, previous_xcoms=previous_xcoms).install(monkeypatch)
    should_continue = start_callable(
        most_frequent=[declared(sinks[uri], cron=cron) for uri, cron in crons.items()], options=options
    )
    extras = {uri: starlake_extra(uri, sinks[uri], cron=crons[uri], scheduled_date=date) for uri, date in triggering.items()}
    triggered_at = triggered_at or max(triggering.values()) + timedelta(minutes=10)
    started_at = started_at or triggered_at + timedelta(seconds=20)
    if airflow2:
        context = dataset_triggered_context(transform_dag(), extras, dag_run=SimpleNamespace(execution_date=triggered_at))
    else:
        context = asset_triggered_context(transform_dag(), extras, dag_run=SimpleNamespace(run_after=triggered_at))
    verdict = should_continue(start_date=started_at.isoformat(), **context)
    return verdict, context, lookups


# ---------------------------------------------------------------------------
# The reproduction of the issue: scheduled producers started by a
# TriggerDagRunOperator
# ---------------------------------------------------------------------------

class TestProducersTriggeredBetweenTwoTicks:
    """A monthly transform waits for two tables on the cron "0 6 1-3 * *". A
    bridge DAG starts each table's load DAG with a TriggerDagRunOperator (no
    logical date) as soon as its file lands: the load of A is triggered on
    1 December at 06:01:32, the load of B at 06:07:18. Both events carry the
    tick 1 December 06:00; neither producing run has a data interval on
    Airflow 3, and their run_after (06:01:32, 06:07:18) lies after the tick."""

    TICK = at(2026, 12, 1, 6)
    A_PUBLISHED = at(2026, 12, 1, 6, 3, 10)
    B_PUBLISHED = at(2026, 12, 1, 6, 9, 2)
    CRONS = {URI_A: MONTHLY_DELIVERY, URI_B: MONTHLY_DELIVERY}

    def _published(self):
        return {
            URI_A: [scheduled_event(1, URI_A, self.TICK, published_at=self.A_PUBLISHED)],
            URI_B: [scheduled_event(2, URI_B, self.TICK, published_at=self.B_PUBLISHED)],
        }

    @pytest.mark.parametrize("airflow2", [False, True], ids=["airflow3", "airflow2"])
    def test_the_run_triggered_by_the_last_load_finds_the_first_one(self, monkeypatch, airflow2):
        """The run triggered by B looks up A on its own scheduled date: A's
        event is found, and the transform runs on 1 December 06:00."""
        triggered_at = self.B_PUBLISHED + timedelta(milliseconds=500)
        verdict, context, lookups = check(
            monkeypatch, {URI_B: self.TICK}, self.CRONS, published=self._published(), triggered_at=triggered_at, airflow2=airflow2
        )

        assert verdict is True
        assert lookups.event_lookups() == [scheduled_lookup(URI_A, triggered_at, at(2026, 11, 3, 6), self.TICK)]
        assert pushed(context) == {DATA_INTERVAL_START: DAG_START_DATE, DATA_INTERVAL_END: self.TICK}

    def test_the_reverse_arrival_order_finds_the_first_one_too(self, monkeypatch):
        published = {
            URI_A: [scheduled_event(1, URI_A, self.TICK, published_at=self.B_PUBLISHED)],
            URI_B: [scheduled_event(2, URI_B, self.TICK, published_at=self.A_PUBLISHED)],
        }
        verdict, context, _ = check(
            monkeypatch, {URI_A: self.TICK}, self.CRONS, published=published, triggered_at=self.B_PUBLISHED + timedelta(seconds=1)
        )

        assert verdict is True
        assert pushed(context)[DATA_INTERVAL_END] == self.TICK

    def test_the_run_triggered_by_the_first_load_still_waits(self, monkeypatch):
        """The run triggered by A at 06:03 is rightly skipped: B's event is
        published after its trigger, and B's event of November lies in the
        previous window."""
        published = {URI_B: [scheduled_event(2, URI_B, self.TICK, published_at=self.B_PUBLISHED),
                             scheduled_event(3, URI_B, at(2026, 11, 3, 6))]}
        verdict, context, _ = check(
            monkeypatch, {URI_A: self.TICK}, self.CRONS, published=published, triggered_at=self.A_PUBLISHED + timedelta(seconds=1)
        )

        assert verdict is False
        assert pushed(context) == {}

    def test_in_data_cycle_mode_too(self, monkeypatch):
        """With a declared monthly data cycle the dependencies fire in every
        period: A is looked up in (1 December 00:00, 1 December 06:00], whose
        end is the anchor — the run_after of A's producing run always followed
        it."""
        triggered_at = self.B_PUBLISHED + timedelta(milliseconds=500)
        verdict, _, lookups = check(
            monkeypatch, {URI_B: self.TICK}, self.CRONS, published=self._published(), triggered_at=triggered_at, options=MONTHLY
        )

        assert verdict is True
        assert lookups.event_lookups() == [scheduled_lookup(URI_A, triggered_at, at(2026, 12, 1), self.TICK)]

    def test_through_the_pipeline(self, monkeypatch):
        """The same reproduction through the production path: a dependencies
        pipeline whose two upstream tables declare the monthly-delivery cron."""
        from ai.starlake.airflow import AirflowOrchestration
        from ai.starlake.airflow.bash.starlake_airflow_bash_job import StarlakeAirflowBashJob
        from ai.starlake.orchestration import StarlakeDependencies, StarlakeDependency, StarlakeDependencyType

        job = StarlakeAirflowBashJob(filename="test_airflow.py", module_name=MODULE_NAME, options={})
        pipeline = AirflowOrchestration(job=job).sl_create_pipeline(
            dependencies=StarlakeDependencies([
                StarlakeDependency(
                    name="my_transform",
                    dependency_type=StarlakeDependencyType.TASK,
                    dependencies=[
                        StarlakeDependency(name=SINK_A, dependency_type=StarlakeDependencyType.TABLE, cron=MONTHLY_DELIVERY),
                        StarlakeDependency(name=SINK_B, dependency_type=StarlakeDependencyType.TABLE, cron=MONTHLY_DELIVERY),
                    ],
                ),
            ])
        )
        with pipeline:
            start = pipeline.start_task()
            end = pipeline.end_task()
            start >> end

        lookups = FakeLookups(published=self._published()).install(monkeypatch)
        should_continue = pipeline.dag.get_task("start").python_callable
        triggered_at = self.B_PUBLISHED + timedelta(milliseconds=500)
        context = asset_triggered_context(
            pipeline.dag,
            {URI_B: starlake_extra(URI_B, SINK_B, cron=MONTHLY_DELIVERY, scheduled_date=self.TICK)},
            dag_run=SimpleNamespace(run_after=triggered_at),
        )

        assert should_continue(start_date=(triggered_at + timedelta(seconds=20)).isoformat(), **context) is True
        assert [lookup[1]["uri"] for lookup in lookups.event_lookups()] == [URI_A]
        assert pushed(context)[DATA_INTERVAL_END] == self.TICK


class TestProducerScheduleDiffersFromTheEventCron:
    """A's load DAG keeps its table's cron, "0 6 * * *", on its events, and
    also runs daily at its deadline, 18:00, to load a file whose trigger was
    lost: that run's data interval ends at 18:00 (a run_after of 18:00 on
    Airflow 3), its event carries the 06:00 tick. C is loaded at 20:00 and
    triggers the transform, which looks A up in (24 July 06:00, 25 July
    06:00]."""

    def test_the_event_of_a_deadline_run_is_found(self, monkeypatch):
        deadline_event = scheduled_event(1, URI_A, at(2026, 7, 25, 6), published_at=at(2026, 7, 25, 18, 2))
        triggered_at = at(2026, 7, 25, 20, 3)
        verdict, context, lookups = check(
            monkeypatch,
            {URI_C: at(2026, 7, 25, 20)},
            {URI_A: DAILY_06, URI_C: "0 20 * * *"},
            published={URI_A: [deadline_event]},
            triggered_at=triggered_at,
        )

        assert verdict is True
        assert lookups.event_lookups() == [scheduled_lookup(URI_A, triggered_at, at(2026, 7, 24, 6), at(2026, 7, 25, 6))]
        assert pushed(context)[DATA_INTERVAL_END] == at(2026, 7, 25, 20)


class TestAnEarlierSlotPublishedLate:
    """Two daily crons, "0 3 * * *" (C) and "0 6 * * *" (A). The window of a
    later slot of the same frequency is the day's slot, (24 July 06:00,
    25 July 06:00] for A; it was capped at the anchor, so the run triggered by
    C's slot of 03:00 could not see A's slot of 06:00."""

    CRONS = {URI_C: "0 3 * * *", URI_A: DAILY_06}

    def test_the_run_triggered_by_the_late_earlier_slot_finds_the_later_one(self, monkeypatch):
        """C's file of 25 July lands at 07:00, after A's of 06:00: the run it
        triggers finds A's event, already published — that day is no longer
        left unprocessed."""
        verdict, context, lookups = check(
            monkeypatch,
            {URI_C: at(2026, 7, 25, 3)},
            self.CRONS,
            published={URI_A: [scheduled_event(1, URI_A, at(2026, 7, 25, 6))]},
            triggered_at=at(2026, 7, 25, 7, 0, 1),
        )

        assert verdict is True
        assert lookups.event_lookups() == [scheduled_lookup(URI_A, at(2026, 7, 25, 7, 0, 1), at(2026, 7, 24, 6), at(2026, 7, 25, 6))]
        assert pushed(context)[DATA_INTERVAL_END] == at(2026, 7, 25, 6)

    def test_in_the_usual_order_the_earlier_slot_waits_for_the_later_one(self, monkeypatch):
        """C's file lands at 03:00 as usual: A's slot of the day is not
        published yet, and A's slot of the day before opens the window."""
        verdict, context, _ = check(
            monkeypatch,
            {URI_C: at(2026, 7, 25, 3)},
            self.CRONS,
            published={URI_A: [scheduled_event(1, URI_A, at(2026, 7, 24, 6)), scheduled_event(2, URI_A, at(2026, 7, 25, 6))]},
            triggered_at=at(2026, 7, 25, 3, 3, 1),
        )

        assert verdict is False
        assert pushed(context) == {}


# ---------------------------------------------------------------------------
# The window, its bounds and the retained event
# ---------------------------------------------------------------------------

class TestScheduledDateWindow:
    """A (daily, 06:00) triggered the run on 25 July; C (daily, 06:00) did
    not and is looked up in its window (24 July 06:00, 25 July 06:00]."""

    SLOT = at(2026, 7, 25, 6)
    TRIGGERED_AT = at(2026, 7, 25, 6, 10)
    CRONS = {URI_A: DAILY_06, URI_C: DAILY_06}

    def _check(self, monkeypatch, c_events, started_at=None):
        return check(
            monkeypatch,
            {URI_A: self.SLOT},
            self.CRONS,
            published={URI_C: c_events},
            triggered_at=self.TRIGGERED_AT,
            started_at=started_at,
        )

    def test_a_triggering_dataset_on_its_boundary_is_retained_directly(self, monkeypatch):
        verdict, context, lookups = check(monkeypatch, {URI_A: self.SLOT}, {URI_A: DAILY_06}, triggered_at=self.TRIGGERED_AT)

        assert verdict is True
        assert pushed(context) == {DATA_INTERVAL_START: DAG_START_DATE, DATA_INTERVAL_END: self.SLOT}
        assert lookups.event_lookups() == []

    def test_the_lookup_is_bounded_by_the_window_start_and_the_trigger_time(self, monkeypatch):
        """Published after the window start — an event is published at or
        after its scheduled date — and up to this run's trigger time, never its
        start date."""
        _, _, lookups = self._check(monkeypatch, [], started_at=self.TRIGGERED_AT + timedelta(hours=2))

        assert lookups.event_lookups() == [scheduled_lookup(URI_C, self.TRIGGERED_AT, at(2026, 7, 24, 6), self.SLOT)]

    @pytest.mark.parametrize(
        "scheduled_date, expected",
        [
            pytest.param(at(2026, 7, 24, 6), False, id="window-start-excluded"),
            pytest.param(at(2026, 7, 24, 6, 1), True, id="just-after-the-window-start"),
            pytest.param(at(2026, 7, 25, 6), True, id="window-end-included"),
            pytest.param(at(2026, 7, 25, 6, 1), False, id="after-the-window-end"),
        ],
    )
    def test_window_bounds_on_the_scheduled_date(self, monkeypatch, scheduled_date, expected):
        """Every event here is published within the lookup's bounds: only its
        own scheduled date decides."""
        event = scheduled_event(7, URI_C, scheduled_date, published_at=at(2026, 7, 25, 6, 5))
        verdict, _, _ = self._check(monkeypatch, [event])

        assert verdict is expected

    @pytest.mark.parametrize(
        "published_at, expected",
        [
            pytest.param(TRIGGERED_AT, True, id="published-at-the-trigger-time"),
            pytest.param(TRIGGERED_AT + timedelta(microseconds=1), False, id="published-after-the-trigger-time"),
        ],
    )
    def test_window_bounds_on_the_publication(self, monkeypatch, published_at, expected):
        """An event published after this run's trigger has queued the next run,
        which finds it."""
        verdict, _, _ = self._check(monkeypatch, [scheduled_event(7, URI_C, self.SLOT, published_at=published_at)])

        assert verdict is expected

    def test_re_execution_after_a_clear_reproduces_the_verdict(self, monkeypatch):
        """A clear resets the start date past C's event: the trigger time
        bounds the lookup, so the re-executed start task skips again, and the
        run C's event queued processes the day."""
        c_events = [scheduled_event(7, URI_C, self.SLOT, published_at=self.TRIGGERED_AT + timedelta(minutes=5))]
        first, _, _ = self._check(monkeypatch, c_events)
        replay, replay_context, _ = self._check(monkeypatch, c_events, started_at=self.TRIGGERED_AT + timedelta(days=1))

        assert first is False and replay is False
        assert pushed(replay_context) == {}

    def test_the_producing_run_is_never_looked_up(self, monkeypatch):
        """The event carries no producing run in the window — a manual run
        triggered between two ticks — and is found on its scheduled date."""
        event = scheduled_event(7, URI_C, self.SLOT, published_at=at(2026, 7, 25, 6, 4, 30))
        event["source_run_id"] = "manual__2026-07-25T06:02:11.512340+00:00"
        verdict, _, lookups = self._check(monkeypatch, [event])

        assert verdict is True
        assert [name for name, _ in lookups.event_lookups()] == ["find_dataset_events_published"]

    # 1784959200 is 25 July 2026 06:00 UTC as an epoch: inside the window,
    # were it read as one
    @pytest.mark.parametrize("unreadable", [None, "not-a-date", 1784959200])
    def test_an_event_without_a_readable_scheduled_date_is_ignored(self, monkeypatch, unreadable):
        """A foreign producer writing the same table: its event cannot be
        correlated, and must not fail the run — the Starlake event is
        retained."""
        foreign = published_event(8, URI_C, at(2026, 7, 25, 6, 6))
        if unreadable is not None:
            foreign["extra"][StarlakeParameters.SCHEDULED_DATE_PARAMETER.value] = unreadable
        verdict, context, _ = self._check(monkeypatch, [scheduled_event(7, URI_C, self.SLOT), foreign])

        assert verdict is True
        assert pushed(context)[DATA_INTERVAL_END] == self.SLOT

    def test_a_foreign_event_alone_does_not_satisfy_the_dependency(self, monkeypatch):
        verdict, context, _ = self._check(monkeypatch, [published_event(8, URI_C, at(2026, 7, 25, 6, 6))])

        assert verdict is False
        assert pushed(context) == {}

    def test_a_starlake_event_with_an_unreadable_date_fails_the_check(self, monkeypatch):
        """An event that carries Starlake's keys is not silently dropped: a
        malformed date fails the start task, as before."""
        from airflow.exceptions import AirflowException

        broken = scheduled_event(7, URI_C, self.SLOT)
        broken.extra[StarlakeParameters.SCHEDULED_DATE_PARAMETER.value] = "25/07/2026 06:00"

        with pytest.raises(AirflowException, match="unreadable"):
            self._check(monkeypatch, [broken])

    @pytest.mark.parametrize(
        "published_at, expected",
        [
            pytest.param(at(2026, 7, 23, 6, 1), True, id="published-ahead-within-one-window-length"),
            pytest.param(at(2026, 7, 23, 6), False, id="published-more-than-one-window-length-ahead"),
        ],
    )
    def test_an_event_dated_ahead_of_its_publication_is_compared(self, monkeypatch, published_at, expected):
        """A manual run given a future logical date publishes its event before
        the date it carries: the fetch starts one window length before the
        window, so that event is still compared on its date."""
        verdict, _, _ = self._check(monkeypatch, [scheduled_event(7, URI_C, self.SLOT, published_at=published_at)])

        assert verdict is expected


class TestRetainedEvent:
    """B's file arrived on 3 December and triggered the run; A, of the same
    monthly delivery, is looked up in data-cycle mode in (1 December 00:00,
    3 December 06:00]."""

    CRONS = {URI_A: MONTHLY_DELIVERY, URI_B: MONTHLY_DELIVERY}
    TRIGGERED_AT = at(2026, 12, 3, 6, 10)

    def _check(self, monkeypatch, a_events):
        return check(
            monkeypatch, {URI_B: at(2026, 12, 3, 6)}, self.CRONS, published={URI_A: a_events}, triggered_at=self.TRIGGERED_AT, options=MONTHLY
        )

    def test_the_greatest_scheduled_date_is_retained(self, monkeypatch):
        """A's attempts of 1 and 2 December are both in the window; the replay
        of the 1st, published last, does not win over the attempt of the 2nd."""
        a_events = [
            with_options(scheduled_event(1, URI_A, at(2026, 12, 2, 6)), {"all": {"a_file_date": "2026-12-02"}}),
            with_options(
                scheduled_event(2, URI_A, at(2026, 12, 1, 6), published_at=at(2026, 12, 3, 6, 5)),
                {"all": {"a_file_date": "2026-12-01"}},
            ),
        ]
        verdict, context, _ = self._check(monkeypatch, a_events)

        assert verdict is True
        assert pushed(context)[found_options_key()] == [
            {"uri": URI_A, "event_id": 1, OPTIONS: {"all": {"a_file_date": "2026-12-02"}}, OPTIONS_MERGE: None}
        ]

    def test_on_a_tie_the_latest_publication_is_retained(self, monkeypatch):
        """A's slot of 2 December was loaded twice (a re-run): the later
        publication carries the data the transform must read."""
        a_events = [
            with_options(
                scheduled_event(2, URI_A, at(2026, 12, 2, 6), published_at=at(2026, 12, 2, 9)),
                {"all": {"a_file_date": "2026-12-02-rerun"}},
            ),
            with_options(scheduled_event(1, URI_A, at(2026, 12, 2, 6)), {"all": {"a_file_date": "2026-12-02"}}),
        ]
        verdict, context, _ = self._check(monkeypatch, a_events)

        assert verdict is True
        assert pushed(context)[DATA_INTERVAL_END] == at(2026, 12, 3, 6)
        assert pushed(context)[found_options_key()][0]["event_id"] == 2

    def test_on_a_tie_of_date_and_publication_the_greatest_id_is_retained(self, monkeypatch):
        published_at = at(2026, 12, 2, 9)
        a_events = [
            with_options(scheduled_event(5, URI_A, at(2026, 12, 2, 6), published_at=published_at), {"all": {"a_file_date": "second"}}),
            with_options(scheduled_event(3, URI_A, at(2026, 12, 2, 6), published_at=published_at), {"all": {"a_file_date": "first"}}),
        ]
        verdict, context, _ = self._check(monkeypatch, a_events)

        assert verdict is True
        assert pushed(context)[found_options_key()][0]["event_id"] == 5

    def test_a_replay_of_the_previous_delivery_is_refused_on_its_scheduled_date(self, monkeypatch):
        """A's November delivery was reloaded on 2 December: its event is
        published within the period but carries 3 November 06:00, the previous
        period's — A's December delivery is still missing."""
        replay = scheduled_event(3, URI_A, at(2026, 11, 3, 6), published_at=at(2026, 12, 2, 14))
        verdict, context, _ = self._check(monkeypatch, [replay])

        assert verdict is False
        assert pushed(context) == {}


# ---------------------------------------------------------------------------
# The interval start: what the previous successful run's start task accepted
# ---------------------------------------------------------------------------

def previous_run(run_id: Optional[str] = "asset_triggered__2026-07-24T06:07:18+00:00", data_interval_end: Any = None, **kwargs):
    """A previous successful run as the client returns it: on Airflow 3 an
    asset-triggered run reports its run_after (a trigger time) as its
    data_interval_end."""
    attributes = dict(dag_id="my_transform", data_interval_end=data_interval_end, start_date=None)
    if run_id is not None:
        attributes["run_id"] = run_id
    attributes.update(kwargs)
    return SimpleNamespace(**attributes)


class TestPreviousRunCheckedEnd:
    """The pushed interval start was the previous successful run's
    data_interval_end — on Airflow 3 the run_after of an asset-triggered run,
    a wall-clock time next to a logical interval end. It is now what that
    run's start task pushed as sl_data_interval_end: the greatest scheduled
    date of the events it accepted."""

    SLOT = at(2026, 7, 25, 6)
    PREVIOUS_SLOT = at(2026, 7, 24, 6)
    PREVIOUS_RUN_AFTER = at(2026, 7, 24, 6, 7, 18)
    RUN_ID = "asset_triggered__2026-07-24T06:07:18+00:00"

    def _check(self, monkeypatch, previous_runs, previous_xcoms=None, **kwargs):
        return check(
            monkeypatch,
            {URI_A: self.SLOT},
            {URI_A: DAILY_06},
            triggered_at=at(2026, 7, 25, 6, 10),
            previous_runs=previous_runs,
            previous_xcoms=previous_xcoms,
            **kwargs,
        )

    def test_the_interval_starts_where_the_previous_run_ended(self, monkeypatch):
        verdict, context, lookups = self._check(
            monkeypatch,
            [previous_run(data_interval_end=self.PREVIOUS_RUN_AFTER.isoformat())],
            previous_xcoms={self.RUN_ID: {DATA_INTERVAL_END: self.PREVIOUS_SLOT}},
        )

        assert verdict is True
        assert pushed(context) == {DATA_INTERVAL_START: self.PREVIOUS_SLOT, DATA_INTERVAL_END: self.SLOT}
        assert lookups.lookups("xcom_pull_from_run") == [
            {"dag_id": "my_transform", "run_id": self.RUN_ID, "task_id": "start", "key": DATA_INTERVAL_END}
        ]

    def test_an_iso_string_is_read_too(self, monkeypatch):
        """A value read back through a backend that stores its string form."""
        _, context, _ = self._check(
            monkeypatch,
            [previous_run(data_interval_end=self.PREVIOUS_RUN_AFTER.isoformat())],
            previous_xcoms={self.RUN_ID: {DATA_INTERVAL_END: "2026-07-24T06:00:00+00:00"}},
        )

        assert pushed(context)[DATA_INTERVAL_START] == self.PREVIOUS_SLOT

    def test_a_naive_value_is_read_as_utc(self, monkeypatch):
        _, context, _ = self._check(
            monkeypatch,
            [previous_run(data_interval_end=self.PREVIOUS_RUN_AFTER.isoformat())],
            previous_xcoms={self.RUN_ID: {DATA_INTERVAL_END: self.PREVIOUS_SLOT.replace(tzinfo=None)}},
        )

        assert pushed(context)[DATA_INTERVAL_START] == self.PREVIOUS_SLOT

    @pytest.mark.parametrize(
        "xcom",
        [
            pytest.param(None, id="no-xcom"),
            pytest.param(RuntimeError("XCom backend unavailable"), id="unreadable-xcom"),
            pytest.param("not-a-date", id="not-a-date"),
            pytest.param(at(2026, 7, 25, 6), id="not-before-the-scheduled-date"),
        ],
    )
    def test_without_a_usable_value_the_data_interval_end_starts_the_interval(self, monkeypatch, xcom):
        """A manual run skips the check and pushes nothing: when no recent run
        pushed a usable value, the most recent run's data_interval_end starts
        the interval, as before, and the run goes on."""
        verdict, context, _ = self._check(
            monkeypatch,
            [previous_run(data_interval_end=self.PREVIOUS_RUN_AFTER.isoformat())],
            previous_xcoms={self.RUN_ID: {DATA_INTERVAL_END: xcom}},
        )

        assert verdict is True
        assert pushed(context)[DATA_INTERVAL_START] == self.PREVIOUS_RUN_AFTER

    def test_an_offset_less_iso_string_is_read_as_utc(self, monkeypatch):
        """Never as the worker's local time."""
        _, context, _ = self._check(
            monkeypatch,
            [previous_run(data_interval_end=self.PREVIOUS_RUN_AFTER.isoformat())],
            previous_xcoms={self.RUN_ID: {DATA_INTERVAL_END: "2026-07-24T06:00:00"}},
        )

        assert pushed(context)[DATA_INTERVAL_START] == self.PREVIOUS_SLOT

    def test_a_replay_triggered_last_does_not_move_the_interval_start_back(self, monkeypatch):
        """On Airflow 3 the previous runs come by trigger time: the replay of
        14 July, triggered after the run of 24 July, comes first. The greatest
        interval end pushed by the recent runs starts the interval."""
        replay = previous_run(run_id="manual__replay", data_interval_end=at(2026, 7, 24, 14).isoformat())
        regular = previous_run(data_interval_end=self.PREVIOUS_RUN_AFTER.isoformat())
        _, context, _ = self._check(
            monkeypatch,
            [replay, regular],
            previous_xcoms={"manual__replay": {DATA_INTERVAL_END: at(2026, 7, 14, 6)}, self.RUN_ID: {DATA_INTERVAL_END: self.PREVIOUS_SLOT}},
        )

        assert pushed(context)[DATA_INTERVAL_START] == self.PREVIOUS_SLOT

    def test_a_manual_run_triggered_last_is_passed_over(self, monkeypatch):
        """A manual recovery run skipped the check and pushed nothing: the run
        before it still starts the interval, not the manual run's trigger
        time."""
        manual = previous_run(run_id="manual__recovery", data_interval_end=at(2026, 7, 24, 15, 31).isoformat())
        regular = previous_run(data_interval_end=self.PREVIOUS_RUN_AFTER.isoformat())
        _, context, _ = self._check(monkeypatch, [manual, regular], previous_xcoms={self.RUN_ID: {DATA_INTERVAL_END: self.PREVIOUS_SLOT}})

        assert pushed(context)[DATA_INTERVAL_START] == self.PREVIOUS_SLOT

    def test_only_the_most_recent_runs_are_read(self, monkeypatch):
        from ai.starlake.airflow.starlake_airflow_job import PREVIOUS_RUNS_CHECKED_LIMIT

        manual_runs = [
            previous_run(run_id=f"manual__{index}", data_interval_end=at(2026, 7, 24, 20, index).isoformat())
            for index in range(PREVIOUS_RUNS_CHECKED_LIMIT)
        ]
        regular = previous_run(data_interval_end=self.PREVIOUS_RUN_AFTER.isoformat())
        _, context, lookups = self._check(
            monkeypatch, manual_runs + [regular], previous_xcoms={self.RUN_ID: {DATA_INTERVAL_END: self.PREVIOUS_SLOT}}
        )

        # the regular run comes eleventh: it is not read, and the most recent
        # run's data interval end starts the interval
        assert len(lookups.lookups("xcom_pull_from_run")) == PREVIOUS_RUNS_CHECKED_LIMIT
        assert pushed(context)[DATA_INTERVAL_START] == at(2026, 7, 24, 20, 0)

    def test_a_failing_read_is_not_repeated_for_every_run(self, monkeypatch):
        older = previous_run(run_id="asset_triggered__older", data_interval_end=at(2026, 7, 23, 6, 4).isoformat())
        _, context, lookups = self._check(
            monkeypatch,
            [previous_run(data_interval_end=self.PREVIOUS_RUN_AFTER.isoformat()), older],
            previous_xcoms={self.RUN_ID: {DATA_INTERVAL_END: RuntimeError("XCom backend unavailable")}},
        )

        assert len(lookups.lookups("xcom_pull_from_run")) == 1
        assert pushed(context)[DATA_INTERVAL_START] == self.PREVIOUS_RUN_AFTER

    def test_airflow2_without_metadata_database_reads_no_xcom(self, monkeypatch):
        """The client fell back to the REST API: the XComs are not read, and
        the previous run's data interval end, a logical date on Airflow 2,
        starts the interval."""
        from ai.starlake.airflow import starlake_airflow_job as job_module

        monkeypatch.setattr(job_module, "supports_assets", lambda: False)
        lookups = FakeLookups(
            previous_runs=[previous_run(data_interval_end=self.PREVIOUS_SLOT.isoformat())],
            previous_xcoms={self.RUN_ID: {DATA_INTERVAL_END: at(2026, 7, 23, 6)}},
            db_available=False,
        ).install(monkeypatch)
        should_continue = start_callable(most_frequent=[declared(SINK_A, cron=DAILY_06)])
        context = dataset_triggered_context(
            transform_dag(),
            {URI_A: starlake_extra(URI_A, SINK_A, cron=DAILY_06, scheduled_date=self.SLOT)},
            dag_run=SimpleNamespace(execution_date=at(2026, 7, 25, 6, 10)),
        )

        assert should_continue(start_date=at(2026, 7, 25, 6, 11).isoformat(), **context) is True
        assert lookups.lookups("xcom_pull_from_run") == []
        assert pushed(context)[DATA_INTERVAL_START] == self.PREVIOUS_SLOT

    def test_a_run_without_run_id_is_not_read(self, monkeypatch):
        _, context, lookups = self._check(
            monkeypatch, [previous_run(run_id=None, data_interval_end=self.PREVIOUS_SLOT.isoformat())]
        )

        assert lookups.lookups("xcom_pull_from_run") == []
        assert pushed(context)[DATA_INTERVAL_START] == self.PREVIOUS_SLOT

    def test_a_previous_run_without_data_interval_falls_back_to_the_dag_start_date(self, monkeypatch):
        verdict, context, _ = self._check(monkeypatch, [previous_run(data_interval_end=None)])

        assert verdict is True
        assert pushed(context)[DATA_INTERVAL_START] == DAG_START_DATE

    def test_no_previous_run_starts_the_interval_at_the_dag_start_date(self, monkeypatch):
        verdict, context, lookups = self._check(monkeypatch, [])

        assert verdict is True
        assert pushed(context)[DATA_INTERVAL_START] == DAG_START_DATE
        assert lookups.lookups("xcom_pull_from_run") == []

    def test_the_previous_interval_end_opens_the_window_of_a_cron_less_dependency(self, monkeypatch):
        """A cron-less dependency scheduled by the data cycle is admitted from
        the end of what the previous run accepted, when that is later than the
        start of the cycle period."""
        lookups = FakeLookups(
            previous_runs=[previous_run(data_interval_end=self.PREVIOUS_RUN_AFTER.isoformat())],
            published={URI_B: [scheduled_event(7, URI_B, at(2026, 7, 25))]},
            previous_xcoms={self.RUN_ID: {DATA_INTERVAL_END: self.PREVIOUS_SLOT}},
        ).install(monkeypatch)
        should_continue = start_callable(
            most_frequent=[declared(SINK_A, cron=DAILY_06)],
            not_scheduled=[declared(SINK_B)],
            options={"data_cycle_enabled": "true", "data_cycle": "0 0 * * *"},
        )
        context = asset_triggered_context(
            transform_dag(),
            {URI_A: starlake_extra(URI_A, SINK_A, cron=DAILY_06, scheduled_date=self.SLOT)},
            dag_run=SimpleNamespace(run_after=at(2026, 7, 25, 6, 10)),
        )

        assert should_continue(start_date=at(2026, 7, 25, 6, 11).isoformat(), **context) is True
        assert lookups.event_lookups() == [scheduled_lookup(URI_B, at(2026, 7, 25, 6, 10), self.PREVIOUS_SLOT, at(2026, 7, 25))]


# ---------------------------------------------------------------------------
# compat.xcom_pull_from_run — another run's XCom on both majors
# ---------------------------------------------------------------------------

class TestXcomPullFromRun:

    def test_the_airflow3_task_instance_pulls_by_run_id(self):
        """The task SDK's RuntimeTaskInstance.xcom_pull takes the run_id of
        another run (task SDK 1.0.0, Airflow 3.0.0, onwards)."""
        import inspect

        from ai.starlake.airflow.compat import supports_assets

        if not supports_assets():
            pytest.skip("the task SDK ships with Airflow 3")
        from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

        parameters = inspect.signature(RuntimeTaskInstance.xcom_pull).parameters
        assert {"task_ids", "dag_id", "key", "run_id"} <= set(parameters)
        assert parameters["run_id"].kind is inspect.Parameter.KEYWORD_ONLY

    def test_airflow3_pulls_through_the_task_instance(self, monkeypatch):
        from unittest.mock import MagicMock
        from ai.starlake.airflow import compat

        monkeypatch.setattr(compat, "supports_assets", lambda: True)
        ti = MagicMock()
        ti.xcom_pull.return_value = at(2026, 7, 24, 6)

        assert compat.xcom_pull_from_run({"task_instance": ti}, "my_transform", "run_1", "start", DATA_INTERVAL_END) == at(2026, 7, 24, 6)
        ti.xcom_pull.assert_called_once_with(task_ids="start", dag_id="my_transform", key=DATA_INTERVAL_END, run_id="run_1")

    def test_airflow2_reads_the_metadata_database(self, monkeypatch):
        import sys
        import types
        from ai.starlake.airflow import compat

        calls = []
        fake = types.ModuleType("airflow.models.xcom")
        fake.XCom = SimpleNamespace(get_one=lambda **kwargs: calls.append(kwargs) or at(2026, 7, 24, 6))
        monkeypatch.setitem(sys.modules, "airflow.models.xcom", fake)
        monkeypatch.setattr(compat, "supports_assets", lambda: False)

        assert compat.xcom_pull_from_run({"ti": object()}, "my_transform", "run_1", "start", DATA_INTERVAL_END) == at(2026, 7, 24, 6)
        assert calls == [{"run_id": "run_1", "dag_id": "my_transform", "task_id": "start", "key": DATA_INTERVAL_END}]
