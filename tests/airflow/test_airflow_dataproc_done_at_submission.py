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

"""Issue #176 — a Dataproc pre-load job already done when submitted.

In deferrable mode, the provider reads the job right after submitting it, and
returns its id without deferring when the job is already DONE. The pre-load
returned that id as its verdict: skip_or_start reads anything but a boolean as
a failure, so the loads were skipped, and the not-ready marker was never read.
The verdict that execute_complete applies on resume is now applied there too.
A transient error on that first read waits for the same job (issue #175).

The tests drive the provider's own execute with a fake Dataproc hook.
"""

from __future__ import annotations

from datetime import timedelta
from types import SimpleNamespace

import pytest

from tests.airflow.conftest import AIRFLOW_AVAILABLE

pytestmark = pytest.mark.skipif(
    not AIRFLOW_AVAILABLE,
    reason="Requires Apache Airflow",
)

try:
    import airflow.providers.google.cloud.operators.dataproc  # noqa: F401
    GOOGLE_AVAILABLE = True
except Exception:
    GOOGLE_AVAILABLE = False

google_only = pytest.mark.skipif(
    not GOOGLE_AVAILABLE, reason="Requires apache-airflow-providers-google"
)

from ai.starlake.sentinel import SENTINEL_SCOPE_TOKEN, sanitize_scope  # noqa: E402

RUN_ID = "scheduled__2026-07-18T00:00:00+00:00"
SENTINEL = f"gs://bucket/sentinels/starbake/{SENTINEL_SCOPE_TOKEN}.notready"


def _dag():
    from datetime import datetime
    from airflow import DAG
    return DAG(dag_id="test_dataproc_dag", start_date=datetime(2024, 1, 1), schedule=None)


def _context(task, try_number=1, max_tries=4):
    return {
        "ti": SimpleNamespace(
            dag_id="test_dataproc_dag",
            task_id=task.task_id,
            try_number=try_number,
            max_tries=max_tries,
            xcom_push=lambda *args, **kwargs: None,
        ),
        "run_id": RUN_ID,
    }


def _operator(sentinel_path=None, soft_fail=True):
    from ai.starlake.airflow import PreLoadWait
    from ai.starlake.airflow.gcp.starlake_airflow_dataproc_job import DataprocJobOperator
    with _dag():
        return DataprocJobOperator(
            task_id="check_starbake", dataset=None, source=None, project_id="p", region="r",
            job={"reference": {"project_id": "p"}, "placement": {"cluster_name": "c"}, "spark_job": {"args": []}},
            preload=True, deferrable=True, sentinel_path=sentinel_path,
            pre_load_wait=PreLoadWait("deferrable", 30, 120, soft_fail, 4, timedelta(seconds=30)),
        )


@pytest.fixture
def dataproc(monkeypatch):
    """The provider's execute with a fake Dataproc API: `state["job"]` is the
    state of the job the provider reads right after submitting it."""
    from airflow.providers.google.cloud.operators import dataproc as provider
    state = {"job": provider.JobStatus.State.DONE, "submitted": []}

    class FakeDataprocHook:
        project_id = "p"

        def __init__(self, **kwargs):
            pass

        def submit_job(self, job, **kwargs):
            state["submitted"].append(job)
            return SimpleNamespace(reference=SimpleNamespace(job_id=job["reference"]["job_id"]))

        def get_job(self, job_id, **kwargs):
            state["read"] = job_id
            if isinstance(state["job"], Exception):
                raise state["job"]
            return SimpleNamespace(status=SimpleNamespace(state=state["job"]))

    monkeypatch.setattr(provider, "DataprocHook", FakeDataprocHook)
    monkeypatch.setattr(provider, "DataprocJobLink", SimpleNamespace(persist=lambda *args, **kwargs: None))
    return state


def _store(monkeypatch, task, markers):
    store = set(markers)
    monkeypatch.setattr(
        type(task), "_sl_sentinel_hook_handlers",
        lambda self: ((lambda p: p in store), (lambda p: store.discard(p))),
    )
    return store


def _marker(task):
    return f"gs://bucket/sentinels/starbake/{sanitize_scope(f'test_dataproc_dag__{task.task_id}__{RUN_ID}')}.notready"


@google_only
class TestJobDoneAtSubmission:

    def test_the_verdict_is_a_success_not_the_job_id(self, dataproc):
        task = _operator()
        assert task.execute(_context(task)) is True
        assert len(dataproc["submitted"]) == 1

    def test_the_marker_is_read_and_consumed(self, monkeypatch, dataproc):
        from airflow.exceptions import AirflowException, AirflowFailException
        from ai.starlake.airflow.compat import AirflowSkipException
        task = _operator(sentinel_path=SENTINEL)
        # the job found nothing to load: not ready, the next attempt waits again
        store = _store(monkeypatch, task, {_marker(task)})
        with pytest.raises(AirflowException) as exc_info:
            task.execute(_context(task))
        assert not isinstance(exc_info.value, (AirflowFailException, AirflowSkipException))
        assert store == set()
        # on the last attempt, soft_fail skips the loads
        store = _store(monkeypatch, task, {_marker(task)})
        with pytest.raises(AirflowSkipException):
            task.execute(_context(task, try_number=5))
        assert store == set()

    def test_without_the_marker_the_files_are_ready(self, monkeypatch, dataproc):
        task = _operator(sentinel_path=SENTINEL)
        _store(monkeypatch, task, set())
        assert task.execute(_context(task)) is True

    def test_a_running_job_still_defers(self, monkeypatch, dataproc):
        from airflow.providers.google.cloud.operators import dataproc as provider
        from airflow.exceptions import TaskDeferred
        from ai.starlake.airflow.gcp.starlake_airflow_dataproc_job import StarlakeDataprocSubmitTrigger
        dataproc["job"] = provider.JobStatus.State.RUNNING
        task = _operator(sentinel_path=SENTINEL)
        _store(monkeypatch, task, {_marker(task)})
        with pytest.raises(TaskDeferred) as exc_info:
            task.execute(_context(task))
        # the verdict waits for the resume (issue #175: through the
        # resilient trigger)
        assert isinstance(exc_info.value.trigger, StarlakeDataprocSubmitTrigger)
        assert exc_info.value.method_name == "execute_complete"

    def test_a_failed_job_is_still_a_failure(self, dataproc):
        from airflow.exceptions import AirflowFailException
        from airflow.providers.google.cloud.operators import dataproc as provider
        dataproc["job"] = provider.JobStatus.State.ERROR
        task = _operator(sentinel_path=SENTINEL)
        with pytest.raises(AirflowFailException):
            task.execute(_context(task))


def _api_error(qualified_name, message):
    """An instance of a class that bears the name of a provider's exception."""
    module, _, qualname = qualified_name.rpartition(".")
    return type(qualname, (Exception,), {"__module__": module})(message)


@google_only
class TestErrorOnTheFirstRead:
    """Issue #175 — the provider reads the job once right after submitting
    it, before it defers: a transient error there says nothing about the job,
    which was accepted, so the same job is waited for, never submitted again."""

    @pytest.mark.parametrize("sentinel_path", [None, SENTINEL])
    def test_a_transient_error_waits_for_the_same_job(self, monkeypatch, dataproc, sentinel_path):
        from airflow.exceptions import TaskDeferred
        from ai.starlake.airflow.gcp.starlake_airflow_dataproc_job import StarlakeDataprocSubmitTrigger
        dataproc["job"] = _api_error("google.api_core.exceptions.ServiceUnavailable", "503 unavailable")
        task = _operator(sentinel_path=sentinel_path)
        if sentinel_path:
            _store(monkeypatch, task, {_marker(task)})
        with pytest.raises(TaskDeferred) as exc_info:
            task.execute(_context(task))
        trigger = exc_info.value.trigger
        assert type(trigger) is StarlakeDataprocSubmitTrigger
        assert exc_info.value.method_name == "execute_complete"
        (submitted,) = dataproc["submitted"]
        assert trigger.job_id == submitted["reference"]["job_id"] == dataproc["read"]
        assert (trigger.project_id, trigger.region) == ("p", "r")

    def test_another_error_is_still_a_failure(self, dataproc):
        from airflow.exceptions import AirflowFailException
        dataproc["job"] = _api_error("google.api_core.exceptions.PermissionDenied", "403 denied")
        task = _operator(sentinel_path=SENTINEL)
        with pytest.raises(AirflowFailException, match="403"):
            task.execute(_context(task))
