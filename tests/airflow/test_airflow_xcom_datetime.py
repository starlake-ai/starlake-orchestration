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
"""Issue #171 — the interval the start task pushes as XComs.

Airflow 2.5's XCom backend JSON-encodes a value and rejects a datetime unless
XCom pickling is enabled: the start task of a dataset-triggered DAG failed as
soon as all its datasets were found, on pushing its interval. From 2.6 the
encoder delegates to serde, which serializes datetimes.

Pinned here:

- the start task pushes its interval as datetimes where the XCom backend
  stores them, as ISO 8601 strings otherwise;
- the values it pushes go through the installed Airflow 2's own XCom
  serializer, and read back to the interval it checked;
- the ``sl_dates`` and ``ts_as_datetime`` macros read both shapes.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import airflow
import pytest

from ai.starlake.airflow import compat
from ai.starlake.common import StarlakeParameters

from tests.airflow.dataset_compat import AIRFLOW_VERSION, SUPPORTS_ASSETS
from tests.airflow.test_airflow_scheduled_dataset_correlation import (
    MONTHLY_DELIVERY,
    URI_A,
    URI_B,
    at,
    check,
    found_options_key,
    scheduled_event,
    with_options,
)

DATA_INTERVAL_START = StarlakeParameters.DATA_INTERVAL_START_PARAMETER.value
DATA_INTERVAL_END = StarlakeParameters.DATA_INTERVAL_END_PARAMETER.value
PICKLING = "AIRFLOW__CORE__ENABLE_XCOM_PICKLING"


# ---------------------------------------------------------------------------
# The version gate
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "version, pickling, stores",
    [
        ("2.5.3", None, False),
        ("2.5.3", "False", False),
        ("2.5.3", "True", True),
        ("2.6.0", None, True),
        ("2.10.5", None, True),
        ("3.0.2", None, True),
    ],
)
def test_the_xcom_backend_stores_datetimes_from_airflow_2_6_or_with_pickling(monkeypatch, version, pickling, stores):
    monkeypatch.setattr(airflow, "__version__", version)
    if pickling is None:
        monkeypatch.delenv(PICKLING, raising=False)
    else:
        monkeypatch.setenv(PICKLING, pickling)

    assert compat.xcom_stores_datetimes() is stores


TICK = datetime(2026, 12, 1, 6, tzinfo=timezone.utc)


@pytest.mark.parametrize("version, expected", [("2.5.3", TICK.isoformat()), ("2.10.5", TICK), ("3.0.2", TICK)])
def test_a_datetime_is_pushed_as_an_iso_string_only_where_it_cannot_be_stored(monkeypatch, version, expected):
    monkeypatch.setattr(airflow, "__version__", version)
    monkeypatch.delenv(PICKLING, raising=False)

    assert compat.xcom_datetime(TICK) == expected
    assert type(compat.xcom_datetime(TICK)) is type(expected)


def test_an_offset_less_datetime_is_pushed_as_utc(monkeypatch):
    """The readers read an offset-less value as UTC (previous_run_checked_end)
    or as the worker's local time (ts_as_datetime): it is written with an
    explicit UTC offset."""
    monkeypatch.setattr(airflow, "__version__", "2.5.3")
    monkeypatch.delenv(PICKLING, raising=False)

    assert compat.xcom_datetime(datetime(2026, 12, 1, 6)) == TICK.isoformat()


@pytest.mark.parametrize("value", [None, "2026-12-01T06:00:00+00:00", {"uri": URI_A}, 3])
def test_any_other_value_is_pushed_unchanged(monkeypatch, value):
    monkeypatch.setattr(airflow, "__version__", "2.5.3")
    monkeypatch.delenv(PICKLING, raising=False)

    assert compat.xcom_datetime(value) == value


@pytest.mark.parametrize("value, expected", [(TICK, TICK), ("2026-12-01T06:00:00+00:00", TICK), (None, None)])
def test_the_readers_get_a_datetime_back(value, expected):
    assert compat.datetime_from_xcom(value) == expected


def test_an_iso_string_keeps_the_offset_it_was_written_with():
    """sl_dates formats the value as it reads it: the string of a datetime
    renders as that datetime did."""
    written = datetime(2026, 12, 1, 7, tzinfo=timezone(timedelta(hours=1)))

    read = compat.datetime_from_xcom(written.isoformat())

    assert read == written
    assert read.strftime("%Y-%m-%dT%H:%M:%S%z") == written.strftime("%Y-%m-%dT%H:%M:%S%z")


# ---------------------------------------------------------------------------
# The start task's pushes through the installed Airflow's XCom serializer
# ---------------------------------------------------------------------------

def _start_task_pushes(monkeypatch):
    """The raw values the start task pushes for a dataset-triggered run whose
    datasets are all found: the run triggered by B's load finds A's event on
    the same monthly tick (the reproduction of issue #151), and relays the run
    variables A's load published."""
    b_published = at(2026, 12, 1, 6, 9, 2)
    published = {
        URI_A: [with_options(scheduled_event(1, URI_A, TICK, published_at=at(2026, 12, 1, 6, 3, 10)), {"all": {"a_file_date": "2026-12-01"}})],
        URI_B: [scheduled_event(2, URI_B, TICK, published_at=b_published)],
    }
    verdict, context, _ = check(
        monkeypatch,
        {URI_B: TICK},
        {URI_A: MONTHLY_DELIVERY, URI_B: MONTHLY_DELIVERY},
        published=published,
        triggered_at=b_published + timedelta(milliseconds=500),
        airflow2=True,
    )
    assert verdict is True
    return context["dag"].start_date, {call.kwargs["key"]: call.kwargs["value"] for call in context["task_instance"].xcom_push.call_args_list}


@pytest.mark.skipif(SUPPORTS_ASSETS, reason="Airflow 3's task SDK serializes the XComs itself; issue #171 is an Airflow 2.5 bug")
def test_every_value_the_start_task_pushes_goes_through_the_installed_xcom_serializer(monkeypatch):
    """On the installed Airflow 2 without XCom pickling (2.5.3 on its CI leg),
    every value the start task pushes is stored by the XCom backend's own
    serializer, which rejects a datetime before 2.6, and its interval reads
    back to the dates it checked."""
    from airflow.models.xcom import XCom

    monkeypatch.delenv(PICKLING, raising=False)
    serde = AIRFLOW_VERSION >= (2, 6)
    if serde:
        XCom.serialize_value(TICK)
    else:
        with pytest.raises((AttributeError, TypeError)):
            XCom.serialize_value(TICK)

    dag_start_date, pushes = _start_task_pushes(monkeypatch)

    assert found_options_key() in pushes
    for value in pushes.values():
        XCom.serialize_value(value)
    for key, date in {DATA_INTERVAL_START: dag_start_date, DATA_INTERVAL_END: TICK}.items():
        assert isinstance(pushes[key], datetime if serde else str), (key, pushes[key])
        stored = XCom.serialize_value(pushes[key])
        assert compat.datetime_from_xcom(XCom.deserialize_value(SimpleNamespace(value=stored))) == date


def test_where_datetimes_cannot_be_stored_the_interval_is_pushed_as_iso_strings(monkeypatch):
    """The shape pushed on Airflow 2.5 without XCom pickling, whatever Airflow
    runs the test (the gate alone is forced: the other version gates keep the
    installed Airflow's behaviour)."""
    monkeypatch.setattr(compat, "xcom_stores_datetimes", lambda: False)

    dag_start_date, pushes = _start_task_pushes(monkeypatch)

    assert pushes[DATA_INTERVAL_START] == dag_start_date.isoformat()
    assert pushes[DATA_INTERVAL_END] == TICK.isoformat()


# ---------------------------------------------------------------------------
# The macros read both shapes
# ---------------------------------------------------------------------------

def _macros(airflow_job):
    from ai.starlake.airflow import AirflowOrchestration
    from ai.starlake.orchestration import StarlakeSchedule

    pipeline = AirflowOrchestration(job=airflow_job).sl_create_pipeline(schedule=StarlakeSchedule(name=None, cron="0 6 * * *", domains=[]))
    with pipeline:
        pipeline.start_task() >> pipeline.end_task()
    return pipeline.dag.user_defined_macros


def _context(xcoms):
    return {"task_instance": SimpleNamespace(xcom_pull=lambda task_ids, key: xcoms.get(key))}


START = datetime(2026, 11, 1, 6, tzinfo=timezone.utc)


@pytest.mark.parametrize("shape", [lambda d: d, lambda d: d.isoformat()], ids=["datetime", "iso_string"])
def test_sl_dates_renders_the_pushed_interval_in_either_shape(airflow_job, shape):
    sl_dates = _macros(airflow_job)["sl_dates"]

    rendered = sl_dates(_context({DATA_INTERVAL_START: shape(START), DATA_INTERVAL_END: shape(TICK)}), "0 6 1-3 * *", TICK)

    assert rendered == f"{DATA_INTERVAL_START}='2026-11-01T06:00:00+0000',{DATA_INTERVAL_END}='2026-12-01T06:00:00+0000'"


@pytest.mark.parametrize("shape", [lambda d: d, lambda d: d.isoformat()], ids=["datetime", "iso_string"])
def test_ts_as_datetime_reads_the_pushed_interval_end_in_either_shape(airflow_job, shape):
    ts_as_datetime = _macros(airflow_job)["ts_as_datetime"]

    assert ts_as_datetime(_context({DATA_INTERVAL_END: shape(TICK)}), "2026-12-10T10:00:00+00:00") == TICK
