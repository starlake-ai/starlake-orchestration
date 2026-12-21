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

"""Issue #181 — the not-ready sentinel of an asynchronous pre-load.

The submission task of an asynchronous Cloud Run or Fargate pre-load hands
the CLI a marker path under its own scope (dag id, task id, run id), and the
completion task, a different task, read the marker under its own. A delivery
that was not ready was then reported ready and loaded. The completion task now
reads the marker under the scope of the submission.

Every test runs each task with the context of that task, as Airflow does.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
from types import SimpleNamespace

import pytest

from tests.airflow.conftest import _AIRFLOW_TEST_MODULE_NAME, AIRFLOW_AVAILABLE

pytestmark = pytest.mark.skipif(
    not AIRFLOW_AVAILABLE,
    reason="Requires Apache Airflow",
)

try:
    import airflow.providers.amazon.aws.operators.ecs  # noqa: F401
    AMAZON_AVAILABLE = True
except Exception:
    AMAZON_AVAILABLE = False

try:
    import airflow.providers.google.cloud.operators.cloud_run  # noqa: F401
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

from ai.starlake.sentinel import SENTINEL_OPTION, SENTINEL_SCOPE_TOKEN, sanitize_scope  # noqa: E402

RUN_ID = "scheduled__2026-07-18T00:00:00+00:00"
DAG_ID = "test_scope_dag"


def _dag():
    from datetime import datetime
    from airflow import DAG
    return DAG(dag_id=DAG_ID, start_date=datetime(2024, 1, 1), schedule=None)


def _context(task, xcoms=None):
    """The context Airflow hands `task`: its own task instance."""
    xcoms = xcoms or {}
    return {
        "ti": SimpleNamespace(
            dag_id=DAG_ID,
            task_id=task.task_id,
            try_number=1,
            max_tries=0,
            xcom_push=lambda **kwargs: None,
            xcom_pull=lambda task_ids=None, key=None, **kwargs: xcoms.get(task_ids),
        ),
        "run_id": RUN_ID,
        "dag": task.dag,
    }


def _marker(prefix, task):
    return f"{prefix}/starbake/{sanitize_scope(f'{DAG_ID}__{task.task_id}__{RUN_ID}')}.notready"


def _written_marker(overrides_args):
    return overrides_args[overrides_args.index("--notReadySentinel") + 1]


# ---------------------------------------------------------------------------
# 1. Provider-free — the scope helpers
# ---------------------------------------------------------------------------

class TestScopeOfAnotherTask:

    def test_the_task_id_replaces_the_one_of_the_context(self):
        from ai.starlake.airflow import StarlakeAirflowJob
        context = {"ti": SimpleNamespace(dag_id="d", task_id="load_wait.check_completion"), "run_id": "r"}
        assert StarlakeAirflowJob._sl_sentinel_scope_parts(context) == ("d", "load_wait.check_completion", "r")
        assert StarlakeAirflowJob._sl_sentinel_scope_parts(context, "load_wait.submit") == ("d", "load_wait.submit", "r")

    def test_the_marker_is_read_under_the_given_task(self):
        from ai.starlake.airflow import StarlakeAirflowJob
        context = {"ti": SimpleNamespace(dag_id="d", task_id="load_wait.check_completion"), "run_id": "r"}
        path = f"/tmp/sentinels/{SENTINEL_SCOPE_TOKEN}.notready"
        store = {f"/tmp/sentinels/{sanitize_scope('d__load_wait.submit__r')}.notready"}
        exists, delete = (lambda p: p in store), (lambda p: store.discard(p))
        # under its own scope, the completion task finds nothing: READY
        assert StarlakeAirflowJob._sl_sentinel_ready(path, context, exists, delete) is True
        assert len(store) == 1
        # under the scope of the submission, it finds the marker and consumes it
        assert StarlakeAirflowJob._sl_sentinel_ready(
            path, context, exists, delete, scope_task_id="load_wait.submit"
        ) is False
        assert store == set()

    def test_the_jinja_scope_of_another_task(self):
        from jinja2 import Environment
        from ai.starlake.airflow import StarlakeAirflowJob
        assert StarlakeAirflowJob._sl_sentinel_scope_jinja() == StarlakeAirflowJob._SL_SENTINEL_SCOPE_JINJA
        jinja = StarlakeAirflowJob._sl_sentinel_scope_jinja("load_wait.submit")
        rendered = Environment().from_string(jinja).render(
            ti=SimpleNamespace(dag_id="d", task_id="load_wait.get_completion_status"), run_id="r"
        )
        assert rendered == "d__load_wait.submit__r"


# ---------------------------------------------------------------------------
# 2. Provider-guarded — Cloud Run
# ---------------------------------------------------------------------------

CLOUD_RUN_OPTIONS = {
    "cloud_run_job_name": "test-job",
    "cloud_run_project_id": "test-project",
    "cloud_run_job_region": "europe-west1",
    "pre_load_strategy": "imported",
    SENTINEL_OPTION: "gs://bucket/sentinels",
    "cloud_run_async": "true",
}


def _cloud_run_group(**options):
    from ai.starlake.airflow.gcp import StarlakeAirflowCloudRunJob
    job = StarlakeAirflowCloudRunJob(
        filename="test_airflow_async_sentinel_scope.py",
        module_name=_AIRFLOW_TEST_MODULE_NAME,
        options=dict(CLOUD_RUN_OPTIONS, **options),
    )
    with _dag():
        group = job.sl_pre_load(domain="starbake", tables={"customers"})
    return {task.task_id.split(".")[-1]: task for task in group}


@google_only
class TestCloudRunAsyncScope:

    def test_the_completion_sensor_reads_the_marker_the_execution_wrote(self, monkeypatch):
        from ai.starlake.airflow import StarlakeAirflowJob
        from ai.starlake.airflow.compat import PokeReturnValue
        from ai.starlake.airflow.gcp import starlake_airflow_cloud_run_job as cloud_run
        tasks = _cloud_run_group(use_gcloud="false")
        submit, check = tasks["submit"], tasks["check_completion"]
        submitted = {}

        class FakeCloudRunHook:
            def __init__(self, **kwargs):
                pass

            def execute_job(self, region, project_id, job_name, overrides):
                submitted["overrides"] = overrides
                return SimpleNamespace(operation=SimpleNamespace(
                    name="operations/1", metadata=SimpleNamespace(value=b""),
                ))

            def get_conn(self):
                return SimpleNamespace(get_operation=lambda request: SimpleNamespace(
                    done=True, error=SimpleNamespace(SerializeToString=lambda: b""),
                ))

        monkeypatch.setattr(cloud_run, "CloudRunHook", FakeCloudRunHook)
        monkeypatch.setattr(cloud_run, "Execution", SimpleNamespace(
            deserialize=lambda value: SimpleNamespace(name="executions/1", log_uri="uri"),
        ))
        context = _context(submit)
        submit.render_template_fields(context)
        assert submit.execute(context) == "operations/1"
        written = _written_marker(submitted["overrides"]["container_overrides"][0]["args"])
        assert written == _marker("gs://bucket/sentinels", submit)

        # the execution found nothing to load and wrote the marker
        store = {written}
        monkeypatch.setattr(
            StarlakeAirflowJob, "_sl_gcs_sentinel_hook_handlers",
            classmethod(lambda cls, **kwargs: (lambda: ((lambda p: p in store), (lambda p: store.discard(p))))),
        )
        context = _context(check, xcoms={submit.task_id: "operations/1"})
        check.render_template_fields(context)
        verdict = check.poke(context)
        assert isinstance(verdict, PokeReturnValue)
        assert verdict.is_done is True
        assert verdict.xcom_value is False  # not ready: the loads are skipped
        assert store == set()               # and the marker is consumed

    def test_the_gcloud_status_task_reads_the_scope_of_the_submission(self):
        from ai.starlake.airflow import StarlakeAirflowJob
        tasks = _cloud_run_group(use_gcloud="true")
        submit, status = tasks["submit"], tasks["get_completion_status"]
        # the marker the execution writes, and the one the status task reads
        written = re.search(r'--notReadySentinel (\S+?)"', submit.bash_command).group(1)
        read = re.search(r'gcloud storage ls "([^"]+)"', status.bash_command).group(1)
        scopes, paths = {}, {}
        for task, path in ((submit, written), (status, read)):
            env = task.render_template(task.env, _context(task))
            # the scope each bash task hands its own sanitizer line, and the
            # marker path it expands with it
            result = subprocess.run(
                ["bash", "-c", f'{StarlakeAirflowJob._SL_SENTINEL_SANITIZE_LINE}\n'
                               f'printf "%s\\n" "$SL_SENTINEL_SCOPE_SAFE" "{path}"'],
                env=dict(os.environ, **env), capture_output=True, text=True, check=True,
            )
            scopes[task.task_id], paths[task.task_id] = result.stdout.splitlines()
        assert scopes[status.task_id] == scopes[submit.task_id] == sanitize_scope(f"{DAG_ID}__{submit.task_id}__{RUN_ID}")
        assert paths[status.task_id] == paths[submit.task_id] == _marker("gs://bucket/sentinels", submit)
        # and the rest of its env is the submission's
        assert {k: v for k, v in status.env.items() if k != "SL_SENTINEL_SCOPE"} == \
            {k: v for k, v in submit.env.items() if k != "SL_SENTINEL_SCOPE"}
        assert status.append_env is True

    def test_without_the_sentinel_the_status_task_has_no_scope(self):
        tasks = _cloud_run_group(use_gcloud="true", **{SENTINEL_OPTION: ""})
        assert "SL_SENTINEL_SCOPE" not in (tasks["get_completion_status"].env or {})


# ---------------------------------------------------------------------------
# 3. Provider-guarded — Fargate
# ---------------------------------------------------------------------------

FARGATE_OPTIONS = {
    "aws_cluster_name": "test-cluster",
    "aws_task_definition_name": "test-task-def",
    "aws_task_definition_container_name": "test-container",
    "pre_load_strategy": "imported",
    SENTINEL_OPTION: "s3://bucket/sentinels",
    "fargate_async": "true",
}


@amazon_only
class TestFargateAsyncScope:

    def _group(self, **options):
        from ai.starlake.airflow.aws import StarlakeAirflowFargateJob
        job = StarlakeAirflowFargateJob(
            filename="test_airflow_async_sentinel_scope.py",
            module_name=_AIRFLOW_TEST_MODULE_NAME,
            options=dict(FARGATE_OPTIONS, **options),
        )
        with _dag():
            group = job.sl_pre_load(domain="starbake", tables={"customers"})
        return {task.task_id.split(".")[-1]: task for task in group}

    def test_the_completion_sensor_reads_the_marker_the_task_wrote(self, monkeypatch):
        from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
        from ai.starlake.airflow import StarlakeAirflowJob
        from ai.starlake.airflow.compat import PokeReturnValue
        tasks = self._group()
        submit, check = tasks["submit"], tasks["check_completion"]
        assert check.sentinel_scope_task_id == submit.task_id
        submitted = {}

        def execute(self, context):
            submitted["overrides"] = self.overrides
            self.arn = "arn:aws:ecs:eu-west-1:123456789012:task/cluster/abc"

        monkeypatch.setattr(EcsRunTaskOperator, "execute", execute)
        context = _context(submit)
        submit.render_template_fields(context)
        submit.execute(context)
        written = _written_marker(submitted["overrides"]["containerOverrides"][0]["command"])
        assert written == _marker("s3://bucket/sentinels", submit)

        store = {written}
        monkeypatch.setattr(
            StarlakeAirflowJob, "_sl_s3_sentinel_hook_handlers",
            classmethod(lambda cls, aws_conn_id='aws_default': (
                lambda: ((lambda p: p in store), (lambda p: store.discard(p)))
            )),
        )
        fake_hook = SimpleNamespace(conn=SimpleNamespace(describe_tasks=lambda cluster, tasks: {
            "tasks": [{"lastStatus": "STOPPED", "containers": [{"exitCode": 0}]}]
        }))
        monkeypatch.setattr(type(check), "hook", property(lambda self: fake_hook))
        check.task = "arn:aws:ecs:eu-west-1:123456789012:task/cluster/abc"
        verdict = check.poke(_context(check))
        assert isinstance(verdict, PokeReturnValue)
        assert verdict.xcom_value is False  # not ready: the loads are skipped
        assert store == set()               # and the marker is consumed

    def test_a_sensor_built_alone_reads_its_own_scope(self):
        from ai.starlake.airflow.aws.starlake_airflow_fargate_job import FargateTaskStateSensor
        sensor = FargateTaskStateSensor(
            task_id="preload_check", dataset=None, source=None, cluster="c", task="arn:task",
            preload=True, sentinel_path=f"s3://bucket/sentinels/starbake/{SENTINEL_SCOPE_TOKEN}.notready",
        )
        assert sensor.sentinel_scope_task_id is None
