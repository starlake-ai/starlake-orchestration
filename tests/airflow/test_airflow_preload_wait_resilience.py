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

"""Issue #175 — an error while waiting for an execution the API accepted.

A transient cloud API error met while a pre-load waits for its execution says
nothing about the execution, which runs, or ran. Failing the attempt made the
next one submit another execution, and with the ack strategy the first one
had deleted the ack file: the second one reported "not ready" and the delivery
was lost. The same execution is now waited for again:

- the deferrable pre-load waits through a trigger that runs the provider's
  trigger again after a transient error, and turns a lasting or other error
  into an event, which execute_complete turns into a verdict;
- the poke sensor waits again for the execution the API accepted.

Two layers: provider-free tests of the helpers and of the trigger mixin (CI
installs no cloud provider), and provider-guarded tests of each engine.
"""

from __future__ import annotations

import asyncio
import importlib
import logging
from datetime import timedelta
from types import SimpleNamespace

import pytest

from tests.airflow.conftest import _AIRFLOW_TEST_MODULE_NAME, AIRFLOW_AVAILABLE

pytestmark = pytest.mark.skipif(
    not AIRFLOW_AVAILABLE,
    reason="Requires Apache Airflow",
)

try:
    import airflow.providers.amazon.aws.operators.ecs  # noqa: F401
    import botocore.exceptions  # noqa: F401
    AMAZON_AVAILABLE = True
except Exception:
    AMAZON_AVAILABLE = False

try:
    import airflow.providers.google.cloud.operators.cloud_run  # noqa: F401
    import airflow.providers.google.cloud.operators.dataproc  # noqa: F401
    import google.cloud.run_v2  # noqa: F401
    GOOGLE_AVAILABLE = True
except Exception:
    GOOGLE_AVAILABLE = False

amazon_only = pytest.mark.skipif(
    not AMAZON_AVAILABLE, reason="Requires apache-airflow-providers-amazon"
)
google_only = pytest.mark.skipif(
    not GOOGLE_AVAILABLE, reason="Requires apache-airflow-providers-google"
)

from ai.starlake.sentinel import SENTINEL_OPTION  # noqa: E402

RUN_ID = "scheduled__2026-07-18T00:00:00+00:00"


def _api_error(qualified_name, message="boom", **attributes):
    """An instance of a class that bears the name of a provider's exception:
    CI installs no cloud provider."""
    module, _, qualname = qualified_name.rpartition(".")
    error = type(qualname, (Exception,), {"__module__": module})(message)
    for key, value in attributes.items():
        setattr(error, key, value)
    return error


def _transient_error():
    return _api_error("google.api_core.exceptions.ServiceUnavailable", "503 The service is currently unavailable.")


def _waiter_error(code, status=400):
    """A botocore WaiterError met on an error response, as the waiter of the
    AWS SDK raises it."""
    response = {"Error": {"Code": code, "Message": "Rate exceeded"}, "ResponseMetadata": {"HTTPStatusCode": status}}
    return _api_error(
        "botocore.exceptions.WaiterError",
        f"Waiter TasksStopped failed: An error occurred ({code}): Rate exceeded",
        last_response=response,
    )


def _context(task_id="check_starbake", try_number=1, max_tries=4):
    return {
        "ti": SimpleNamespace(
            dag_id="test_dag", task_id=task_id, try_number=try_number, max_tries=max_tries,
            xcom_push=lambda *args, **kwargs: None,
        ),
        "run_id": RUN_ID,
    }


def _wait(soft_fail=True):
    from ai.starlake.airflow import PreLoadWait
    return PreLoadWait("deferrable", 30, 120, soft_fail, 4, timedelta(seconds=30))


@pytest.fixture
def slept(monkeypatch):
    """The delays the waits slept, without sleeping."""
    import ai.starlake.airflow.starlake_airflow_job as module
    delays = []
    monkeypatch.setattr(module.time, "sleep", lambda delay: delays.append(delay))

    async def asleep(delay):
        delays.append(delay)

    monkeypatch.setattr(asyncio, "sleep", asleep)
    return delays


# ---------------------------------------------------------------------------
# 1. Provider-free — the budget of errors in a row
# ---------------------------------------------------------------------------

class TestWaitRetryBudget:

    def test_the_delays_grow_then_the_wait_ends(self):
        from ai.starlake.airflow import StarlakeAirflowJob
        failures, delays = 0, []
        while True:
            retry = StarlakeAirflowJob._sl_next_wait_retry(failures, waited=0)
            if retry is None:
                break
            delay, failures = retry
            delays.append(delay)
        assert delays == list(StarlakeAirflowJob._SL_WAIT_RETRY_DELAYS)

    def test_a_long_wait_starts_the_count_again(self):
        from ai.starlake.airflow import StarlakeAirflowJob
        exhausted = len(StarlakeAirflowJob._SL_WAIT_RETRY_DELAYS)
        assert StarlakeAirflowJob._sl_next_wait_retry(exhausted, waited=299) is None
        assert StarlakeAirflowJob._sl_next_wait_retry(exhausted, waited=300) == (10, 1)


class TestWaitForAcceptedExecution:

    @staticmethod
    def _wait(errors, result="done"):
        errors = list(errors)
        calls = []

        def wait():
            calls.append(1)
            if errors:
                raise errors.pop(0)
            return result
        return wait, calls

    def test_the_same_execution_is_waited_for_again(self, slept):
        from ai.starlake.airflow import StarlakeAirflowJob
        wait, calls = self._wait([_transient_error(), _waiter_error("ThrottlingException")])
        assert StarlakeAirflowJob._sl_wait_for_accepted_execution(wait) == "done"
        assert len(calls) == 3
        assert slept == [10, 30]

    def test_any_other_error_is_raised_at_once(self, slept):
        from ai.starlake.airflow import StarlakeAirflowJob
        error = RuntimeError("the execution failed")
        wait, calls = self._wait([error])
        with pytest.raises(RuntimeError) as exc_info:
            StarlakeAirflowJob._sl_wait_for_accepted_execution(wait)
        assert exc_info.value is error
        assert len(calls) == 1 and slept == []

    def test_errors_in_a_row_end_the_wait(self, slept):
        from ai.starlake.airflow import StarlakeAirflowJob
        wait, calls = self._wait([_transient_error()] * 10)
        with pytest.raises(Exception, match="503"):
            StarlakeAirflowJob._sl_wait_for_accepted_execution(wait)
        assert slept == list(StarlakeAirflowJob._SL_WAIT_RETRY_DELAYS)
        assert len(calls) == len(StarlakeAirflowJob._SL_WAIT_RETRY_DELAYS) + 1

    def test_errors_far_apart_do_not_end_the_wait(self, monkeypatch, slept):
        """Each wait read the state for a while before its error."""
        import ai.starlake.airflow.starlake_airflow_job as module
        from ai.starlake.airflow import StarlakeAirflowJob
        clock = iter(range(0, 100_000, 600))
        monkeypatch.setattr(module.time, "monotonic", lambda: next(clock))
        wait, calls = self._wait([_transient_error()] * 10)
        assert StarlakeAirflowJob._sl_wait_for_accepted_execution(wait) == "done"
        assert len(calls) == 11
        assert slept == [10] * 10


# ---------------------------------------------------------------------------
# 2. Provider-free — which errors are transient
# ---------------------------------------------------------------------------

class TestTransientWaitErrors:

    @pytest.mark.parametrize("code, status, transient", [
        ("ThrottlingException", 400, True),
        ("RequestLimitExceeded", 400, True),
        ("InternalError", 500, True),
        ("AccessDeniedException", 400, False),
    ])
    def test_a_waiter_error_on_an_error_response(self, code, status, transient):
        from ai.starlake.airflow import StarlakeAirflowJob
        assert StarlakeAirflowJob._sl_is_transient_api_error(_waiter_error(code, status)) is transient

    def test_a_waiter_error_on_a_failed_task_is_not_transient(self):
        from ai.starlake.airflow import StarlakeAirflowJob
        error = _api_error(
            "botocore.exceptions.WaiterError", "Waiter encountered a terminal failure state",
            last_response={"tasks": [{"lastStatus": "STOPPED"}], "ResponseMetadata": {"HTTPStatusCode": 200}},
        )
        assert StarlakeAirflowJob._sl_is_transient_api_error(error) is False

    @staticmethod
    def _raised_while_handling(cause, error):
        try:
            try:
                raise cause
            except Exception:
                raise error
        except Exception as raised:
            return raised

    def test_a_lookup_error_while_handling_a_transient_error(self):
        """The ECS trigger reads the tasks of a throttled response."""
        from ai.starlake.airflow import StarlakeAirflowJob
        error = self._raised_while_handling(_waiter_error("ThrottlingException"), KeyError("tasks"))
        assert StarlakeAirflowJob._sl_is_transient_wait_error(error) is True

    @pytest.mark.parametrize("cause, error", [
        (None, KeyError("tasks")),
        (RuntimeError("the task failed"), KeyError("tasks")),
        (_transient_error(), ValueError("bad value")),
    ], ids=["alone", "while handling another error", "another error type"])
    def test_other_errors_are_not_transient(self, cause, error):
        from ai.starlake.airflow import StarlakeAirflowJob
        if cause is not None:
            error = self._raised_while_handling(cause, error)
        assert StarlakeAirflowJob._sl_is_transient_wait_error(error) is False


# ---------------------------------------------------------------------------
# 3. Provider-free — the resilient trigger
# ---------------------------------------------------------------------------

class _ProviderTrigger:
    """The provider's trigger: each run reads the next item of `script`, an
    error to raise or an event to fire."""

    log = logging.getLogger("provider-trigger")

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.runs = 0

    def serialize(self):
        return "provider.triggers.ProviderTrigger", dict(self.kwargs)

    async def run(self):
        self.runs += 1
        item = self.kwargs["script"][self.runs - 1]
        if callable(item):
            item = item()
        if isinstance(item, Exception):
            raise item
        yield item
        after = self.kwargs.get("after")
        if after is not None:
            raise after


def _resilient():
    from ai.starlake.airflow.starlake_airflow_job import StarlakeResilientTriggerMixin

    class ResilientTrigger(StarlakeResilientTriggerMixin, _ProviderTrigger):
        pass

    return ResilientTrigger


def _events(trigger):
    async def collect():
        return [event async for event in trigger.run()]
    return asyncio.run(collect())


class TestResilientTrigger:

    def test_it_is_serialized_under_its_own_path_with_the_provider_arguments(self):
        trigger = _resilient().sl_from(_ProviderTrigger(job_id="j", script=[]))
        path, kwargs = trigger.serialize()
        assert path == f"{type(trigger).__module__}.{type(trigger).__qualname__}"
        assert kwargs == {"job_id": "j", "script": []}

    def test_a_transient_error_runs_the_provider_trigger_again(self, slept):
        from airflow.triggers.base import TriggerEvent
        event = TriggerEvent({"status": "success"})
        trigger = _resilient()(script=[_transient_error(), _waiter_error("ThrottlingException"), event])
        assert [e.payload for e in _events(trigger)] == [{"status": "success"}]
        assert trigger.runs == 3
        assert slept == [10, 30]

    def test_another_error_is_an_event(self, slept):
        from ai.starlake.airflow import StarlakeAirflowJob
        trigger = _resilient()(script=[RuntimeError("permission denied")])
        (event,) = _events(trigger)
        assert event.payload["status"] == "error"
        assert StarlakeAirflowJob._sl_wait_error_event(event.payload) == "RuntimeError: permission denied"
        assert trigger.runs == 1 and slept == []

    def test_errors_in_a_row_are_an_event(self, slept):
        from ai.starlake.airflow import StarlakeAirflowJob
        trigger = _resilient()(script=[_transient_error()] * 10)
        (event,) = _events(trigger)
        assert "503" in StarlakeAirflowJob._sl_wait_error_event(event.payload)
        assert slept == list(StarlakeAirflowJob._SL_WAIT_RETRY_DELAYS)

    def test_an_error_after_the_event_changes_nothing(self, slept):
        from airflow.triggers.base import TriggerEvent
        trigger = _resilient()(script=[TriggerEvent({"status": "success"})], after=_transient_error())
        assert [e.payload for e in _events(trigger)] == [{"status": "success"}]
        assert trigger.runs == 1

    def test_the_time_spent_is_handed_over_before_each_new_run(self, slept):
        from airflow.triggers.base import TriggerEvent
        spent = []

        class Trigger(_resilient()):
            def _sl_before_rerun(self, seconds):
                spent.append(seconds)

        trigger = Trigger(script=[_transient_error(), _transient_error(), TriggerEvent({"status": "success"})])
        assert [e.payload for e in _events(trigger)] == [{"status": "success"}]
        assert len(spent) == 2 and all(seconds >= 0 for seconds in spent)

    @staticmethod
    def _cleaned_up():
        """A resilient trigger that records the cleanups of a cancellation."""
        class Trigger(_resilient()):
            cleanups = []

            async def _sl_cancelled(self):
                self.cleanups.append(self.runs)

        Trigger.cleanups = []
        return Trigger

    def test_a_cancellation_during_the_back_off_cleans_up(self, monkeypatch):
        async def cancelled(delay):
            raise asyncio.CancelledError()

        monkeypatch.setattr(asyncio, "sleep", cancelled)
        trigger = self._cleaned_up()(script=[_transient_error(), _transient_error()])
        with pytest.raises(asyncio.CancelledError):
            _events(trigger)
        assert trigger.cleanups == [1]
        assert trigger.runs == 1

    def test_an_error_a_client_converted_from_a_cancellation_is_raised(self, slept):
        def converted():
            # as a client does that turns the cancellation of its call into
            # an API error
            try:
                raise asyncio.CancelledError()
            except asyncio.CancelledError:
                try:
                    raise _transient_error()
                except Exception as error:
                    return error

        trigger = self._cleaned_up()(script=[converted, _transient_error()])
        with pytest.raises(Exception, match="503"):
            _events(trigger)
        assert trigger.cleanups == [1]
        assert trigger.runs == 1 and slept == []

    @pytest.mark.skipif(not hasattr(asyncio.Task, "cancelling"), reason="Task.cancelling() needs Python 3.11")
    def test_an_error_met_while_the_trigger_is_cancelling_is_raised(self, slept):
        def cancelling():
            asyncio.current_task().cancel()
            return _transient_error()

        trigger = self._cleaned_up()(script=[cancelling, _transient_error()])
        with pytest.raises(Exception, match="503"):
            _events(trigger)
        assert trigger.cleanups == [1]
        assert trigger.runs == 1 and slept == []


class TestWaitErrorVerdict:

    def test_the_event(self):
        from ai.starlake.airflow import StarlakeAirflowJob
        key = StarlakeAirflowJob.SL_WAIT_ERROR_EVENT_KEY
        assert StarlakeAirflowJob._sl_wait_error_event({"status": "error", key: "boom"}) == "boom"
        assert StarlakeAirflowJob._sl_wait_error_event({"status": "success"}) is None
        assert StarlakeAirflowJob._sl_wait_error_event(None) is None

    def test_with_the_sentinel_the_task_fails_without_a_retry(self):
        from airflow.exceptions import AirflowFailException
        from ai.starlake.airflow import StarlakeAirflowJob
        with pytest.raises(AirflowFailException):
            StarlakeAirflowJob._sl_wait_error_verdict(_context(), _wait(), "check_starbake", True, "boom")

    def test_without_the_sentinel_it_is_a_failed_wait(self):
        from airflow.exceptions import AirflowException, AirflowFailException
        from ai.starlake.airflow import StarlakeAirflowJob
        from ai.starlake.airflow.compat import AirflowSkipException
        with pytest.raises(AirflowException) as exc_info:
            StarlakeAirflowJob._sl_wait_error_verdict(_context(), _wait(), "check_starbake", False, "boom")
        assert not isinstance(exc_info.value, (AirflowFailException, AirflowSkipException))
        with pytest.raises(AirflowSkipException):
            StarlakeAirflowJob._sl_wait_error_verdict(
                _context(try_number=5), _wait(soft_fail=True), "check_starbake", False, "boom"
            )


# ---------------------------------------------------------------------------
# 4. Provider-guarded — the deferrable operators
# ---------------------------------------------------------------------------

def _cloud_run_operator(preload=True, sentinel_path=None):
    from ai.starlake.airflow.gcp.starlake_airflow_cloud_run_job import CloudRunJobOperator, CloudRunMode
    return CloudRunJobOperator(
        task_id="check_starbake", dataset=None, source=None, project_id="p", region="r", job_name="j",
        overrides={}, mode=CloudRunMode.SYNC, preload=preload, deferrable=True,
        pre_load_wait=_wait() if preload else None, sentinel_path=sentinel_path,
    )


def _cloud_run_trigger():
    from airflow.providers.google.cloud.triggers.cloud_run import CloudRunJobFinishedTrigger
    return CloudRunJobFinishedTrigger(operation_name="operations/1", job_name="j", project_id="p", location="r")


def _dataproc_operator(preload=True, sentinel_path=None):
    from ai.starlake.airflow.gcp.starlake_airflow_dataproc_job import DataprocJobOperator
    return DataprocJobOperator(
        task_id="check_starbake", dataset=None, source=None, project_id="p", region="r",
        job={"reference": {"project_id": "p"}, "placement": {"cluster_name": "c"}, "spark_job": {}},
        preload=preload, deferrable=True, pre_load_wait=_wait() if preload else None, sentinel_path=sentinel_path,
    )


def _dataproc_trigger():
    from airflow.providers.google.cloud.triggers.dataproc import DataprocSubmitTrigger
    return DataprocSubmitTrigger(job_id="j", project_id="p", region="r", polling_interval_seconds=10)


def _fargate_operator(preload=True, sentinel_path=None):
    from ai.starlake.airflow.aws.starlake_airflow_fargate_job import FargateTaskOperator
    return FargateTaskOperator(
        task_id="check_starbake", dataset=None, source=None, task_definition="d", cluster="c", overrides={},
        wait_for_completion=True, deferrable=True, preload=preload,
        pre_load_wait=_wait() if preload else None, sentinel_path=sentinel_path,
    )


def _fargate_trigger(**kwargs):
    from airflow.providers.amazon.aws.triggers.ecs import TaskDoneTrigger
    return TaskDoneTrigger(
        cluster="c", task_arn="arn:aws:ecs:r:a:task/c/t", waiter_delay=6, waiter_max_attempts=100,
        aws_conn_id="aws_default", region="eu-west-1", **kwargs,
    )


ENGINES = [
    pytest.param(_cloud_run_operator, _cloud_run_trigger, "StarlakeCloudRunJobFinishedTrigger",
                 "gs://bucket/sentinels/x.notready", id="cloud_run", marks=google_only),
    pytest.param(_dataproc_operator, _dataproc_trigger, "StarlakeDataprocSubmitTrigger",
                 "gs://bucket/sentinels/x.notready", id="dataproc", marks=google_only),
    pytest.param(_fargate_operator, _fargate_trigger, "StarlakeEcsTaskDoneTrigger",
                 "s3://bucket/sentinels/x.notready", id="fargate", marks=amazon_only),
]


@pytest.mark.parametrize("operator, trigger, resilient, sentinel", ENGINES)
class TestDeferrableOperators:

    def test_the_pre_load_defers_to_the_resilient_trigger(self, operator, trigger, resilient, sentinel):
        from airflow.exceptions import TaskDeferred
        provider_trigger = trigger()
        with pytest.raises(TaskDeferred) as exc_info:
            operator().defer(trigger=provider_trigger, method_name="execute_complete")
        deferred = exc_info.value.trigger
        assert type(deferred).__name__ == resilient
        assert isinstance(deferred, type(provider_trigger))
        assert exc_info.value.method_name == "execute_complete"
        # the triggerer builds it again from its serialized form
        path, kwargs = deferred.serialize()
        assert kwargs == provider_trigger.serialize()[1]
        module, _, name = path.rpartition(".")
        rebuilt = getattr(importlib.import_module(module), name)(**kwargs)
        assert type(rebuilt) is type(deferred)

    def test_another_task_keeps_the_provider_trigger(self, operator, trigger, resilient, sentinel):
        from airflow.exceptions import TaskDeferred
        provider_trigger = trigger()
        with pytest.raises(TaskDeferred) as exc_info:
            operator(preload=False).defer(trigger=provider_trigger, method_name="execute_complete")
        assert exc_info.value.trigger is provider_trigger

    def test_the_wait_error_event_with_the_sentinel(self, operator, trigger, resilient, sentinel):
        from airflow.exceptions import AirflowFailException
        from ai.starlake.airflow import StarlakeAirflowJob
        event = {"status": "error", StarlakeAirflowJob.SL_WAIT_ERROR_EVENT_KEY: "ServiceUnavailable: 503"}
        with pytest.raises(AirflowFailException, match="503"):
            operator(sentinel_path=sentinel).execute_complete(_context(), event=event)

    def test_the_wait_error_event_without_the_sentinel(self, operator, trigger, resilient, sentinel):
        from airflow.exceptions import AirflowException, AirflowFailException
        from ai.starlake.airflow import StarlakeAirflowJob
        from ai.starlake.airflow.compat import AirflowSkipException
        event = {"status": "error", StarlakeAirflowJob.SL_WAIT_ERROR_EVENT_KEY: "ServiceUnavailable: 503"}
        with pytest.raises(AirflowException) as exc_info:
            operator().execute_complete(_context(), event=event)
        assert not isinstance(exc_info.value, (AirflowFailException, AirflowSkipException))
        with pytest.raises(AirflowSkipException):
            operator().execute_complete(_context(try_number=5), event=event)


@amazon_only
class TestEcsTriggerThroughAThrottledDescribe:
    """The provider's ECS trigger, run with a waiter that meets a throttled
    DescribeTasks: it raises a KeyError while it reads the response."""

    @staticmethod
    def _fake_hooks(monkeypatch, outcomes, log_calls=None):
        from airflow.providers.amazon.aws.triggers import ecs as triggers
        outcomes = list(outcomes)
        calls = []
        log_calls = [] if log_calls is None else log_calls

        class Waiter:
            async def wait(self, **kwargs):
                calls.append(kwargs)
                outcome = outcomes.pop(0)
                if outcome is not None:
                    raise outcome

        class Client:
            def get_waiter(self, name):
                return Waiter()

            async def get_log_events(self, **kwargs):
                log_calls.append(kwargs)
                return {"events": [], "nextForwardToken": f"token-{len(log_calls)}"}

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

        class Hook:
            def __init__(self, **kwargs):
                pass

            # recent providers await get_async_conn(), older ones read the
            # async_conn property
            async def get_async_conn(self):
                return Client()

            @property
            def async_conn(self):
                return Client()

        monkeypatch.setattr(triggers, "EcsHook", Hook)
        monkeypatch.setattr(triggers, "AwsLogsHook", Hook)
        return calls

    @staticmethod
    def _throttled():
        from botocore.exceptions import WaiterError
        return WaiterError(
            name="TasksStopped",
            reason="An error occurred (ThrottlingException): Rate exceeded",
            last_response={"Error": {"Code": "ThrottlingException", "Message": "Rate exceeded"},
                           "ResponseMetadata": {"HTTPStatusCode": 400}},
        )

    def test_the_provider_trigger_fails(self, monkeypatch, slept):
        self._fake_hooks(monkeypatch, [self._throttled(), None])
        with pytest.raises(KeyError):
            _events(_fargate_trigger())

    def test_the_resilient_trigger_polls_the_same_task_again(self, monkeypatch, slept):
        from ai.starlake.airflow.aws.starlake_airflow_fargate_job import StarlakeEcsTaskDoneTrigger
        calls = self._fake_hooks(monkeypatch, [self._throttled(), None])
        (event,) = _events(StarlakeEcsTaskDoneTrigger.sl_from(_fargate_trigger()))
        assert event.payload["status"] == "success"
        assert [call["tasks"] for call in calls] == [["arn:aws:ecs:r:a:task/c/t"]] * 2

    def test_a_task_that_failed_is_an_event(self, monkeypatch, slept):
        from botocore.exceptions import WaiterError
        from ai.starlake.airflow import StarlakeAirflowJob
        from ai.starlake.airflow.aws.starlake_airflow_fargate_job import StarlakeEcsTaskDoneTrigger
        failed = WaiterError(
            name="TasksStopped", reason="Waiter encountered a terminal failure state",
            last_response={"tasks": [{"lastStatus": "STOPPED"}], "ResponseMetadata": {"HTTPStatusCode": 200}},
        )
        calls = self._fake_hooks(monkeypatch, [failed])
        (event,) = _events(StarlakeEcsTaskDoneTrigger.sl_from(_fargate_trigger()))
        assert "terminal failure" in StarlakeAirflowJob._sl_wait_error_event(event.payload)
        assert len(calls) == 1

    def test_the_logs_go_on_from_where_the_previous_run_stopped(self, monkeypatch, slept):
        from ai.starlake.airflow.aws.starlake_airflow_fargate_job import StarlakeEcsTaskDoneTrigger
        log_calls = []
        self._fake_hooks(monkeypatch, [self._throttled(), None], log_calls)
        trigger = StarlakeEcsTaskDoneTrigger.sl_from(_fargate_trigger(log_group="group", log_stream="stream"))
        (event,) = _events(trigger)
        assert event.payload["status"] == "success"
        # the provider's run forwards them from the head of the stream
        assert [call.get("nextToken") for call in log_calls] == [None, "token-1"]


@google_only
class TestCloudRunTriggerTimeout:
    """The provider's Cloud Run trigger counts its timeout in its run: a run
    after a transient error waits for what remains of it."""

    @staticmethod
    def _trigger(timeout):
        from airflow.providers.google.cloud.triggers.cloud_run import CloudRunJobFinishedTrigger
        from ai.starlake.airflow.gcp.starlake_airflow_cloud_run_job import StarlakeCloudRunJobFinishedTrigger
        return StarlakeCloudRunJobFinishedTrigger.sl_from(CloudRunJobFinishedTrigger(
            operation_name="operations/1", job_name="j", project_id="p", location="r",
            polling_period_seconds=10, timeout=timeout,
        ))

    def test_a_new_run_waits_for_what_remains_of_the_timeout(self, monkeypatch, slept):
        from airflow.providers.google.cloud.triggers.cloud_run import RunJobStatus
        import ai.starlake.airflow.starlake_airflow_job as module
        trigger = self._trigger(30)
        reads = []

        class Hook:
            async def get_operation(self, *args, **kwargs):
                reads.append(1)
                if len(reads) == 1:
                    raise _transient_error()
                return SimpleNamespace(done=False, error=SimpleNamespace(code=0, message=""))

        monkeypatch.setattr(trigger, "_get_async_hook", lambda: Hook())
        # the first run failed after 20 s, and the back-off lasted 5 s more
        ticks = iter([0, 20, 25, 25])
        monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=lambda: next(ticks, 30), sleep=lambda delay: None))
        (event,) = _events(trigger)
        assert trigger.timeout == 5
        assert event.payload["status"] == RunJobStatus.TIMEOUT.value
        assert len(reads) == 2

    def test_without_a_timeout_nothing_is_carried_over(self):
        trigger = self._trigger(None)
        trigger._sl_before_rerun(25)
        assert trigger.timeout is None
        trigger = self._trigger(30)
        trigger._sl_before_rerun(45)
        assert trigger.timeout == 0


@google_only
class TestDataprocTrigger:
    """The provider's Dataproc trigger, run with a fake asynchronous hook."""

    @staticmethod
    def _trigger(monkeypatch, outcomes, cancelled=None, safe=True):
        from google.cloud.dataproc_v1 import Job, JobStatus
        from ai.starlake.airflow.gcp.starlake_airflow_dataproc_job import StarlakeDataprocSubmitTrigger
        trigger = StarlakeDataprocSubmitTrigger.sl_from(_dataproc_trigger())
        outcomes = list(outcomes)
        reads = []

        class Hook:
            async def get_job_client(self, **kwargs):
                return None

            async def get_job(self, project_id, region, job_id):
                reads.append(job_id)
                outcome = outcomes.pop(0)
                if isinstance(outcome, Exception):
                    raise outcome
                return Job(status=JobStatus(state=outcome))

        async def safe_to_cancel():
            return safe

        monkeypatch.setattr(trigger, "get_async_hook", lambda: Hook())
        # the provider has safe_to_cancel before Airflow 3.3 only
        monkeypatch.setattr(trigger, "safe_to_cancel", safe_to_cancel, raising=False)
        monkeypatch.setattr(
            trigger, "get_sync_hook",
            lambda: SimpleNamespace(cancel_job=lambda **kwargs: (cancelled if cancelled is not None else []).append(kwargs)),
        )
        return trigger, reads

    def test_a_transient_error_polls_the_same_job_again(self, monkeypatch, slept):
        from google.cloud.dataproc_v1 import JobStatus
        trigger, reads = self._trigger(monkeypatch, [_transient_error(), JobStatus.State.RUNNING, JobStatus.State.DONE])
        (event,) = _events(trigger)
        assert event.payload["job_state"] == "DONE"
        assert reads == ["j", "j", "j"]
        assert slept == [10, 10]  # the back-off, then the provider's polling interval

    def test_a_cancellation_during_the_back_off_cancels_the_job(self, monkeypatch):
        cancelled = []
        trigger, reads = self._trigger(monkeypatch, [_transient_error()], cancelled)

        async def sleep(delay):
            raise asyncio.CancelledError()

        monkeypatch.setattr(asyncio, "sleep", sleep)
        with pytest.raises(asyncio.CancelledError):
            _events(trigger)
        assert cancelled == [{"job_id": "j", "project_id": "p", "region": "r"}]

    @pytest.mark.parametrize("change", ["unsafe", "no_cancel_on_kill", "on_kill"])
    def test_the_job_is_cancelled_only_as_the_provider_would(self, monkeypatch, change):
        cancelled = []
        trigger, _ = self._trigger(monkeypatch, [], cancelled, safe=change != "unsafe")
        if change == "no_cancel_on_kill":
            trigger.cancel_on_kill = False
        if change == "on_kill":
            # Airflow 3.3+: the triggerer calls the trigger's on_kill
            monkeypatch.setattr(trigger, "safe_to_cancel", None)
        asyncio.run(trigger._sl_cancelled())
        assert cancelled == []


# ---------------------------------------------------------------------------
# 5. Provider-guarded — the poke sensors
# ---------------------------------------------------------------------------

SENSOR_OPTIONS = {
    "pre_load_sensor": "true",
    "pre_load_poke_interval": "30",
    "pre_load_timeout": "120",
    "pre_load_deferrable": "false",
}


class _Operation:
    """A Cloud Run operation: `states` are the outcomes of done(), an error to
    raise or a boolean."""

    def __init__(self, states, failure=None, execution=None):
        self.states = list(states)
        self.failure = failure
        self.execution = execution or SimpleNamespace(task_count=1, succeeded_count=1, failed_count=0, cancelled_count=0)
        self.reads = 0

    def done(self):
        self.reads += 1
        state = self.states.pop(0)
        if isinstance(state, Exception):
            raise state
        return state

    def exception(self):
        return self.failure

    def result(self):
        return self.execution


@google_only
class TestCloudRunPokeSensor:

    @staticmethod
    def _sensor(**options):
        from ai.starlake.airflow.gcp import StarlakeAirflowCloudRunJob
        job = StarlakeAirflowCloudRunJob(
            filename="test_airflow_preload_wait_resilience.py",
            module_name=_AIRFLOW_TEST_MODULE_NAME,
            options=dict({
                "cloud_run_job_name": "test-job",
                "cloud_run_project_id": "test-project",
                "cloud_run_job_region": "europe-west1",
                "pre_load_strategy": "imported",
                "use_gcloud": "false",
            }, **SENSOR_OPTIONS, **options),
        )
        return job.sl_pre_load(domain="starbake", tables={"customers"})

    @staticmethod
    def _provider(monkeypatch, operation, error, timeout_seconds=None, waited=0):
        """The provider accepts the execution, then raises `error` while it
        waits for it, `waited` seconds later on the clock of the module."""
        from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
        from ai.starlake.airflow.gcp import starlake_airflow_cloud_run_job as cloud_run
        submissions = []
        clock = SimpleNamespace(now=0.0)

        def sleep(delay):
            clock.now += delay

        def execute(self, context):
            submissions.append(1)
            self.operation = operation
            self.timeout_seconds = timeout_seconds
            sleep(waited)
            raise error

        monkeypatch.setattr(CloudRunExecuteJobOperator, "execute", execute)
        monkeypatch.setattr(cloud_run, "time", SimpleNamespace(monotonic=lambda: clock.now, sleep=sleep))
        return submissions

    def test_the_same_execution_is_read_again(self, monkeypatch, slept):
        from airflow.exceptions import AirflowException
        # the provider wraps a polling error, with None when the execution
        # then succeeded
        operation = _Operation([_transient_error(), False, True])
        submissions = self._provider(monkeypatch, operation, AirflowException(None))
        verdict = self._sensor().poke(_context())
        assert verdict.is_done is True and verdict.xcom_value is True
        assert submissions == [1]
        assert operation.states == []

    def test_a_failed_execution_is_a_failure(self, monkeypatch, slept):
        from airflow.exceptions import AirflowException
        operation = _Operation([True], execution=SimpleNamespace(task_count=1, succeeded_count=0, failed_count=1, cancelled_count=0))
        self._provider(monkeypatch, operation, _transient_error())
        verdict = self._sensor().poke(_context())
        assert not verdict  # no files yet: pokes again
        operation = _Operation([True], failure=RuntimeError("the job failed"))
        self._provider(monkeypatch, operation, AirflowException("the job failed"))
        assert not self._sensor().poke(_context())

    def test_with_the_sentinel_a_failed_execution_fails_fast(self, monkeypatch, slept):
        from airflow.exceptions import AirflowException, AirflowFailException
        operation = _Operation([True], failure=RuntimeError("the job failed"))
        self._provider(monkeypatch, operation, AirflowException("the job failed"))
        sensor = self._sensor(**{SENTINEL_OPTION: "gs://bucket/sentinels"})
        with pytest.raises(AirflowFailException, match="the job failed"):
            sensor.poke(_context())

    def test_the_provider_timeout_still_ends_the_wait(self, monkeypatch, slept):
        operation = _Operation([])
        self._provider(monkeypatch, operation, TimeoutError("timed out"), timeout_seconds=60, waited=60)
        assert not self._sensor().poke(_context())
        assert operation.reads == 0

    @pytest.mark.parametrize("timeout_seconds", [None, 600])
    def test_a_client_timeout_reads_the_operation_again(self, monkeypatch, slept, timeout_seconds):
        # the client reports a polling outage as a TimeoutError, even without
        # a timeout
        operation = _Operation([False, True])
        submissions = self._provider(monkeypatch, operation, TimeoutError("timed out"), timeout_seconds, waited=30)
        verdict = self._sensor().poke(_context())
        assert verdict.is_done is True and verdict.xcom_value is True
        assert submissions == [1] and operation.reads == 2

    def test_the_operation_is_not_waited_for_past_the_timeout(self, monkeypatch, slept):
        from airflow.exceptions import AirflowException
        operation = _Operation([False] * 10)
        self._provider(monkeypatch, operation, AirflowException(None), timeout_seconds=60)
        assert not self._sensor().poke(_context())
        # read at 0, 10, ..., 60 s: polling period of 10 s
        assert operation.reads == 7


@amazon_only
class TestFargatePokeSensor:

    @staticmethod
    def _sensor(**options):
        from ai.starlake.airflow.aws import StarlakeAirflowFargateJob
        job = StarlakeAirflowFargateJob(
            filename="test_airflow_preload_wait_resilience.py",
            module_name=_AIRFLOW_TEST_MODULE_NAME,
            options=dict({
                "aws_cluster_name": "test-cluster",
                "aws_task_definition_name": "test-task-def",
                "aws_task_definition_container_name": "test-container",
                "pre_load_strategy": "imported",
            }, **SENSOR_OPTIONS, **options),
        )
        return job.sl_pre_load(domain="starbake", tables={"customers"})

    @staticmethod
    def _provider(monkeypatch, waits, check=None, logs=False, stop_task_on_failure=False):
        from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
        from botocore.exceptions import WaiterError
        waits = list(waits)
        calls = {"started": 0, "waits": 0, "checks": 0, "logs": [], "stopped": []}

        def execute(self, context):
            calls["started"] += 1
            assert self.wait_for_completion is False
            self.arn = "arn:aws:ecs:r:a:task/c/t"
            # recent providers only
            self.stop_task_on_failure = stop_task_on_failure

        class Fetcher:
            def start(self):
                calls["logs"].append("start")

            def stop(self):
                calls["logs"].append("stop")

            def join(self):
                calls["logs"].append("join")

        def wait_for_task_ended(self):
            calls["waits"] += 1
            outcome = waits.pop(0)
            if outcome == "throttled":
                raise WaiterError(
                    name="TasksStopped", reason="An error occurred (ThrottlingException): Rate exceeded",
                    last_response={"Error": {"Code": "ThrottlingException"}, "ResponseMetadata": {"HTTPStatusCode": 400}},
                )
            if outcome == "too long":
                raise WaiterError(
                    name="TasksStopped", reason="Max attempts exceeded",
                    last_response={"tasks": [{"lastStatus": "RUNNING"}], "ResponseMetadata": {"HTTPStatusCode": 200}},
                )

        def check_success_task(self):
            calls["checks"] += 1
            if check is not None:
                raise check

        monkeypatch.setattr(EcsRunTaskOperator, "execute", execute)
        monkeypatch.setattr(EcsRunTaskOperator, "_wait_for_task_ended", wait_for_task_ended)
        monkeypatch.setattr(EcsRunTaskOperator, "_check_success_task", check_success_task)
        monkeypatch.setattr(EcsRunTaskOperator, "_aws_logs_enabled", lambda self: logs)
        monkeypatch.setattr(EcsRunTaskOperator, "_get_task_log_fetcher", lambda self: Fetcher())
        monkeypatch.setattr(EcsRunTaskOperator, "client", property(
            lambda self: SimpleNamespace(stop_task=lambda **kwargs: calls["stopped"].append(kwargs))
        ))
        return calls

    def test_the_same_task_is_waited_for_again(self, monkeypatch, slept):
        calls = self._provider(monkeypatch, ["throttled", "throttled", None])
        verdict = self._sensor().poke(_context())
        assert verdict.is_done is True and verdict.xcom_value is True
        assert calls == {"started": 1, "waits": 3, "checks": 1, "logs": [], "stopped": []}
        assert slept == [10, 30]

    def test_the_logs_of_the_task_are_forwarded_while_it_runs(self, monkeypatch, slept):
        calls = self._provider(monkeypatch, ["throttled", None], logs=True)
        verdict = self._sensor().poke(_context())
        assert verdict.is_done is True
        assert calls["logs"] == ["start", "stop", "join"]
        assert calls["waits"] == 2 and calls["checks"] == 1

    @pytest.mark.parametrize("stop_task_on_failure", [True, False])
    def test_a_task_whose_wait_failed_is_stopped_when_asked(self, monkeypatch, slept, stop_task_on_failure):
        calls = self._provider(monkeypatch, ["too long"], logs=True, stop_task_on_failure=stop_task_on_failure)
        assert not self._sensor().poke(_context())
        if stop_task_on_failure:
            (stopped,) = calls["stopped"]
            assert (stopped["cluster"], stopped["task"]) == ("test-cluster", "arn:aws:ecs:r:a:task/c/t")
        else:
            assert calls["stopped"] == []
        assert calls["logs"] == ["start", "stop", "join"]
        assert calls["checks"] == 0

    def test_a_failed_task_is_a_failure(self, monkeypatch, slept):
        from airflow.exceptions import AirflowException, AirflowFailException
        self._provider(monkeypatch, [None], check=AirflowException("exit code 1"))
        assert not self._sensor().poke(_context())
        self._provider(monkeypatch, [None], check=AirflowException("exit code 1"))
        with pytest.raises(AirflowFailException, match="exit code 1"):
            self._sensor(**{SENTINEL_OPTION: "s3://bucket/sentinels"}).poke(_context())

    def test_ecs_returned_no_task(self, monkeypatch, slept):
        from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
        monkeypatch.setattr(EcsRunTaskOperator, "execute", lambda self, context: None)
        monkeypatch.setattr(EcsRunTaskOperator, "_wait_for_task_ended", lambda self: pytest.fail("no task to wait for"))
        assert not self._sensor().poke(_context())
