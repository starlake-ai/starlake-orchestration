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
"""Issue #151 — the accuracy contract of ``sl_scheduled_date``.

A load or transform task renders two templates: the ``--scheduledDate``
argument of its Starlake command, and the ``sl_scheduled_date`` its event
publishes. The start task of a downstream DAG correlates a scheduled
dependency on the events' ``sl_scheduled_date`` alone, so that date must be
the one the command ran with.

Pinned here: for every run type, on the run shapes of Airflow 2 and of
Airflow 3, both templates render the same date, the tick of the task's cron at
or before the run's data interval end (its trigger instant when the run has
none), or the interval end pushed by the start task of a transform:

- Airflow 2 gives every run a data interval and has no ``run_after``: a
  scheduled or backfilled run carries its slot, a manual run (with or without
  logical date, the trigger instant then) the interval its cron timetable
  infers;
- Airflow 3 gives a manual run without logical date and an asset-triggered run
  no logical date and no data interval: the context then has no
  ``data_interval_end`` and both templates fall back to ``run_after``; a
  backfilled run keeps its slot whatever its ``run_after``;
- a re-execution renders the same dates: they come from the run, never from
  the moment the task runs.

An explicit ``scheduled_date`` given to ``sl_load`` or ``sl_transform`` (a
per-run file date pulled from an XCom) dates both the command and the event.
Every engine renders the same templates: the bash job is rendered here, the
cloud engines (Cloud Run, Dataproc, Fargate), whose providers CI does not
install, are pinned on their source.

The command argument carries no fraction of a second: the dates are compared
to the second.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import Optional

import pytest
import pytz
from dateutil import parser

from ai.starlake.common import StarlakeParameters

from tests.airflow.conftest import _AIRFLOW_TEST_MODULE_NAME, AIRFLOW_AVAILABLE

pytestmark = pytest.mark.skipif(not AIRFLOW_AVAILABLE, reason="Requires Apache Airflow")

UTC = pytz.UTC
CRON = "0 6 * * *"


def at(*args) -> datetime:
    return datetime(*args, tzinfo=UTC)


TICK = at(2026, 12, 2, 6)
PREVIOUS_TICK = at(2026, 12, 1, 6)
BACKFILLED_SLOT = at(2026, 11, 15, 6)
MANUAL_TRIGGER = at(2026, 12, 2, 7, 4, 31, 250000)
DEADLINE_TRIGGER = at(2026, 12, 2, 18, 0, 4, 125000)
EARLY_TRIGGER = at(2026, 12, 2, 5, 30, 12)
BACKFILL_LAUNCH = at(2026, 12, 10, 9, 12, 45)

# the --scheduledDate argument of the bash job, single-quoted for its shell
SCHEDULED_DATE_ARGUMENT = re.compile(r"--scheduledDate '([^']*(?:'[^']*'[^']*)*?)'(?: |$)")


class FakeTaskInstance:
    """The task instance of the rendering context: the macros pull the
    interval end pushed by the start task."""

    def __init__(self, interval_end: Optional[datetime] = None, start_date: Optional[datetime] = None, try_number: int = 1, xcoms: Optional[dict] = None):
        self.interval_end = interval_end
        self.start_date = start_date
        self.try_number = try_number
        self.xcoms = xcoms or {}

    def xcom_pull(self, task_ids=None, key=None, **kwargs):
        if task_ids == "start" and key == StarlakeParameters.DATA_INTERVAL_END_PARAMETER.value:
            return self.interval_end
        return self.xcoms.get((task_ids, key))


def _job():
    from ai.starlake.airflow.bash import StarlakeAirflowBashJob

    return StarlakeAirflowBashJob(filename="test_airflow.py", module_name=_AIRFLOW_TEST_MODULE_NAME, options={})


def load_task(cron: Optional[str] = CRON, **kwargs):
    from ai.starlake.airflow import AirflowOrchestration
    from ai.starlake.orchestration import StarlakeDomain, StarlakeSchedule, StarlakeTable

    schedule = StarlakeSchedule(
        name=None,
        cron=cron,
        domains=[StarlakeDomain(name="finance", final_name="finance", tables=[StarlakeTable(name="balances")])],
    )
    pipeline = AirflowOrchestration(job=_job()).sl_create_pipeline(schedule=schedule)
    with pipeline:
        return pipeline.sl_load(task_id="load_finance_balances", domain="finance", table="balances", **kwargs).task


def transform_task(**kwargs):
    from ai.starlake.airflow import AirflowOrchestration
    from ai.starlake.orchestration import StarlakeDependencies, StarlakeDependency, StarlakeDependencyType

    pipeline = AirflowOrchestration(job=_job()).sl_create_pipeline(
        dependencies=StarlakeDependencies([
            StarlakeDependency(
                name="finance.monthly_balances",
                dependency_type=StarlakeDependencyType.TASK,
                dependencies=[
                    StarlakeDependency(name="finance.balances", dependency_type=StarlakeDependencyType.TABLE, cron=CRON),
                    StarlakeDependency(name="finance.accounts", dependency_type=StarlakeDependencyType.TABLE, cron=CRON),
                ],
            ),
        ])
    )
    with pipeline:
        return pipeline.sl_transform(task_id="finance_monthly_balances", transform_name="finance.monthly_balances", **kwargs).task


def airflow2_run(data_interval_end: datetime) -> dict:
    """An Airflow 2 run: always a data interval, no run_after."""
    return {"dag_run": SimpleNamespace(data_interval_end=data_interval_end), "data_interval_end": data_interval_end}


def airflow3_run(run_after: datetime, logical_date: Optional[datetime] = None, data_interval_end: Optional[datetime] = None) -> dict:
    """An Airflow 3 run: the context has a data_interval_end only when the run
    has a logical date."""
    dag_run = SimpleNamespace(run_after=run_after, logical_date=logical_date, data_interval_end=data_interval_end)
    context = {"dag_run": dag_run}
    if logical_date is not None:
        context["data_interval_end"] = data_interval_end
    return context


def airflow2_manual_interval_end(triggered_at: datetime) -> datetime:
    """The data interval end Airflow 2 infers for a manual run of a cron DAG."""
    from airflow.timetables.interval import CronDataIntervalTimetable

    return CronDataIntervalTimetable(CRON, "UTC").infer_manual_data_interval(run_after=triggered_at).end


def airflow3_manual_interval_end(logical_date: datetime) -> datetime:
    """The data interval end Airflow 3 infers for a manual run of a cron DAG
    given a logical date."""
    from airflow.timetables.trigger import CronTriggerTimetable

    return CronTriggerTimetable(CRON, timezone="UTC").infer_manual_data_interval(run_after=logical_date).end


def render(task, run: dict, task_instance: Optional[FakeTaskInstance] = None) -> tuple:
    """The (command argument, event date) the task renders for `run`."""
    task_instance = task_instance or FakeTaskInstance()
    context = {"task_instance": task_instance, "ti": task_instance, "params": task.params, **run}
    argument = SCHEDULED_DATE_ARGUMENT.search(task.bash_command)
    assert argument, task.bash_command
    command_date = task.render_template(argument.group(1), context)
    event_date = task.render_template(task.scheduled_date, context)
    return command_date, event_date


def as_datetime(value: str) -> datetime:
    return parser.parse(value).astimezone(UTC)


def to_the_second(value: datetime) -> datetime:
    return value.replace(microsecond=0)


RUN_TYPES = [
    pytest.param(lambda: airflow2_run(TICK), TICK, id="airflow2-scheduled"),
    pytest.param(lambda: airflow2_run(BACKFILLED_SLOT), BACKFILLED_SLOT, id="airflow2-backfill"),
    pytest.param(
        lambda: airflow2_run(airflow2_manual_interval_end(MANUAL_TRIGGER)), TICK,
        id="airflow2-manual-at-the-trigger-instant",
    ),
    pytest.param(
        lambda: airflow2_run(airflow2_manual_interval_end(at(2026, 12, 1, 13))), PREVIOUS_TICK,
        id="airflow2-manual-with-a-past-logical-date",
    ),
    pytest.param(
        lambda: airflow2_run(airflow2_manual_interval_end(DEADLINE_TRIGGER)), TICK,
        id="airflow2-deadline-run-at-18h",
    ),
    pytest.param(
        lambda: airflow2_run(airflow2_manual_interval_end(EARLY_TRIGGER)), PREVIOUS_TICK,
        id="airflow2-manual-before-the-first-tick-of-the-day",
    ),
    pytest.param(lambda: airflow3_run(TICK, logical_date=TICK, data_interval_end=TICK), TICK, id="airflow3-scheduled"),
    pytest.param(
        lambda: airflow3_run(BACKFILL_LAUNCH, logical_date=BACKFILLED_SLOT, data_interval_end=BACKFILLED_SLOT),
        BACKFILLED_SLOT,
        id="airflow3-backfill",
    ),
    pytest.param(
        lambda: airflow3_run(
            MANUAL_TRIGGER, logical_date=at(2026, 12, 1, 13), data_interval_end=airflow3_manual_interval_end(at(2026, 12, 1, 13))
        ),
        PREVIOUS_TICK,
        id="airflow3-manual-with-a-logical-date",
    ),
    pytest.param(
        lambda: airflow3_run(
            MANUAL_TRIGGER, logical_date=at(2026, 12, 5, 13), data_interval_end=airflow3_manual_interval_end(at(2026, 12, 5, 13))
        ),
        at(2026, 12, 5, 6),
        id="airflow3-manual-with-a-future-logical-date",
    ),
    pytest.param(lambda: airflow3_run(MANUAL_TRIGGER), TICK, id="airflow3-manual-without-logical-date"),
    pytest.param(lambda: airflow3_run(at(2026, 12, 2, 6, 7, 18, 431000)), TICK, id="airflow3-asset-triggered"),
    pytest.param(lambda: airflow3_run(DEADLINE_TRIGGER), TICK, id="airflow3-deadline-run-at-18h"),
    pytest.param(lambda: airflow3_run(EARLY_TRIGGER), PREVIOUS_TICK, id="airflow3-before-the-first-tick-of-the-day"),
    pytest.param(lambda: airflow3_run(TICK), TICK, id="airflow3-triggered-on-the-tick"),
]


class TestLoadScheduledDate:

    def test_the_task_renders_the_cron_of_its_schedule(self):
        assert load_task().params["cron"] == CRON

    @pytest.mark.parametrize("run, tick", RUN_TYPES)
    def test_the_event_carries_the_date_the_command_ran_with(self, run, tick):
        command_date, event_date = render(load_task(), run())

        assert as_datetime(command_date) == to_the_second(as_datetime(event_date))
        assert as_datetime(event_date) == tick

    @pytest.mark.parametrize("run, tick", RUN_TYPES)
    def test_a_re_execution_renders_the_same_dates(self, run, tick):
        task = load_task()
        first = render(task, run(), FakeTaskInstance(start_date=at(2026, 12, 2, 7, 5)))
        cleared = render(task, run(), FakeTaskInstance(start_date=at(2026, 12, 9, 22, 41), try_number=3))

        assert cleared == first

    @pytest.mark.parametrize(
        "run",
        [
            pytest.param(lambda: airflow2_run(MANUAL_TRIGGER), id="airflow2-manual"),
            pytest.param(lambda: airflow3_run(MANUAL_TRIGGER), id="airflow3-manual-without-logical-date"),
        ],
    )
    def test_a_load_without_cron_publishes_its_run_instant(self, run):
        """Without cron, the date is the run's interval end (Airflow 2 infers
        the trigger instant for a manual run of an unscheduled DAG), or its
        trigger instant: to the second on the command line."""
        command_date, event_date = render(load_task(cron=None), run())

        assert as_datetime(event_date) == MANUAL_TRIGGER
        assert as_datetime(command_date) == to_the_second(MANUAL_TRIGGER)

    @pytest.mark.parametrize("run", [
        pytest.param(lambda: airflow2_run(TICK), id="airflow2"),
        pytest.param(lambda: airflow3_run(MANUAL_TRIGGER), id="airflow3"),
    ])
    def test_an_explicit_scheduled_date_dates_the_command_and_the_event(self, run):
        """A per-run file date pulled from an XCom, given to sl_load: the event
        carries the date the command loads, not the run's tick."""
        task = load_task(scheduled_date="{{ ti.xcom_pull(task_ids='pick_file', key='file_date') }}")
        picked = FakeTaskInstance(xcoms={("pick_file", "file_date"): "2026-11-30T00:00:00+0000"})

        command_date, event_date = render(task, run(), picked)

        assert command_date == event_date == "2026-11-30T00:00:00+0000"

    def test_an_explicit_scheduled_date_does_not_leak_through_shared_params(self):
        """Two loads given the same params dict: only the one given an explicit
        scheduled date carries it."""
        params = {"owner_note": "kept"}

        overridden = load_task(scheduled_date="2026-11-30T00:00:00+0000", params=params)
        regular = load_task(params=params)

        assert render(overridden, airflow3_run(MANUAL_TRIGGER))[1] == "2026-11-30T00:00:00+0000"
        assert as_datetime(render(regular, airflow3_run(MANUAL_TRIGGER))[1]) == TICK


class TestTransformScheduledDate:

    def test_the_interval_end_pushed_by_the_start_task_dates_both(self):
        """A triggered transform: both templates read the interval end pushed
        by the start task, whatever the run carries."""
        task = transform_task()
        pushed = FakeTaskInstance(interval_end=TICK)

        for run in (airflow3_run(at(2026, 12, 2, 6, 9, 3)), airflow2_run(at(2026, 12, 3, 6))):
            command_date, event_date = render(task, run, pushed)

            assert as_datetime(command_date) == as_datetime(event_date) == TICK

    @pytest.mark.parametrize("run, tick", RUN_TYPES)
    def test_without_interval_pushed_the_run_dates_both(self, run, tick):
        """A transform run the start task does not check (a manual run): both
        templates fall back on the run."""
        task = transform_task()

        command_date, event_date = render(task, run())

        assert as_datetime(command_date) == to_the_second(as_datetime(event_date))
        assert as_datetime(event_date) == tick


    def test_an_explicit_scheduled_date_dates_the_transform_event_too(self):
        task = transform_task(scheduled_date="2026-11-30T00:00:00+0000")

        command_date, event_date = render(task, airflow3_run(MANUAL_TRIGGER), FakeTaskInstance(interval_end=TICK))

        assert command_date == event_date == "2026-11-30T00:00:00+0000"


class TestEveryEngineRendersTheSameDate:
    """The cloud engines build their own --scheduledDate argument (unquoted:
    no shell consumes it, issue #99): it must stay the bash job's template, and
    each engine must hand an explicit scheduled date over to the event."""

    COMMAND_TEMPLATE = (
        "{{sl_scheduled_date(params.cron, ts_as_datetime((data_interval_end | default(dag_run.run_after, true)) | ts))"
        ".strftime('%Y-%m-%dT%H:%M:%S%z')}}"
    )
    EVENT_TEMPLATE = "{{sl_scheduled_date(params.cron, ts_as_datetime((dag_run.data_interval_end | default(dag_run.run_after, true)) | ts))}}"

    @staticmethod
    def _source(*relparts):
        import os

        import ai.starlake.airflow as package

        with open(os.path.join(os.path.dirname(package.__file__), *relparts)) as source:
            # the bash job escapes its shell quotes: \' and ' compare equal
            return source.read().replace("\\'", "'")

    @pytest.mark.parametrize("relparts", [
        ("bash", "starlake_airflow_bash_job.py"),
        ("gcp", "starlake_airflow_cloud_run_job.py"),
        ("gcp", "starlake_airflow_dataproc_job.py"),
        ("aws", "starlake_airflow_fargate_job.py"),
    ])
    def test_the_engine_renders_the_command_date_of_the_contract(self, relparts):
        source = self._source(*relparts)

        assert source.count(self.COMMAND_TEMPLATE) == 1, relparts
        # the Dataproc task is built by the cluster, which is not a StarlakeAirflowJob
        owner = "StarlakeAirflowJob" if "dataproc" in relparts[-1] else "self"
        assert f"kwargs.update({{'params': {owner}.scheduled_date_params(params, scheduled_date)}})" in source, relparts

    def test_the_event_template_falls_back_like_the_command_template(self):
        """Both read the interval end pushed by the start task first
        (ts_as_datetime), then the run's data interval end, then its
        run_after: the event reads them on dag_run, as the context has no
        data_interval_end on an Airflow 3 run without logical date."""
        source = self._source("starlake_airflow_job.py")

        assert source.count(f'scheduled_date_override or "{self.EVENT_TEMPLATE}"') == 2
