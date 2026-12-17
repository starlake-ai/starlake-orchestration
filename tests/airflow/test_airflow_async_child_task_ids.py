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
"""Issue #179 — the children of an asynchronous job's group are named by role.

An asynchronous Cloud Run or Fargate job is a ``<task_id>_wait`` group holding
the submission and its completion sensor, plus, on the gcloud path without
``retry_on_failure``, a status task. Each child used to repeat the job's task
id after the group's prefix, which already carries it. With a long table name
inside the two groups of the load template, the sensor's id had 194
characters, and its ``ti.finish.<dag_id>.<task_id>.up_for_reschedule`` stat
name, emitted by Airflow 3.2, had 254: over Airflow's 250-character limit.
Cloud Composer then failed the sensor although the job had succeeded. The
children are now ``submit``, ``check_completion`` and
``get_completion_status``.
"""

from __future__ import annotations

import os
import re

import pytest

from tests.airflow.conftest import _AIRFLOW_TEST_MODULE_NAME, AIRFLOW_AVAILABLE

pytestmark = pytest.mark.skipif(
    not AIRFLOW_AVAILABLE,
    reason="Requires Apache Airflow",
)

try:
    import airflow.providers.google.cloud.operators.cloud_run  # noqa: F401
    import google.cloud.run_v2  # noqa: F401
    GOOGLE_AVAILABLE = True
except Exception:
    GOOGLE_AVAILABLE = False

try:
    import airflow.providers.amazon.aws.operators.ecs  # noqa: F401
    AMAZON_AVAILABLE = True
except Exception:
    AMAZON_AVAILABLE = False

google_only = pytest.mark.skipif(
    not GOOGLE_AVAILABLE,
    reason="Requires apache-airflow-providers-google",
)
amazon_only = pytest.mark.skipif(
    not AMAZON_AVAILABLE,
    reason="Requires apache-airflow-providers-amazon",
)

CLOUD_RUN_OPTIONS = {
    "cloud_run_job_name": "test-job",
    "cloud_run_project_id": "test-project",
    "cloud_run_job_region": "europe-west1",
    "pre_load_strategy": "imported",
    "cloud_run_async": "true",
}

FARGATE_OPTIONS = {
    "aws_cluster_name": "test-cluster",
    "aws_task_definition_name": "test-task-def",
    "aws_task_definition_container_name": "test-container",
    "pre_load_strategy": "imported",
    "fargate_async": "true",
}

TASK_ID = "load_customers"

# The example of the issue: the load template nests each load in a
# <domain>_<schedule> group and a load_<domain>_<schedule> group.
ISSUE_DAG_ID = "supply_chain_load_business_days"
ISSUE_GROUPS = ("supply_chain_business_days", "load_supply_chain_business_days")
ISSUE_TASK_ID = "load_supply_chain_warehouse_shipment_line_status_history"
ISSUE_SENSOR_ID = (
    "supply_chain_business_days.load_supply_chain_business_days."
    "load_supply_chain_warehouse_shipment_line_status_history_wait.check_completion"
)

# Airflow rejects a task id, or a stat name, longer than 250 characters
# (validate_key and stat_name_default_handler: len > 250).
AIRFLOW_NAME_LIMIT = 250


def _dag(dag_id="test_async_child_task_ids"):
    from datetime import datetime

    from airflow import DAG
    return DAG(dag_id=dag_id, start_date=datetime(2024, 1, 1), schedule=None)


def _cloud_run_job(**extra_options):
    from ai.starlake.airflow.gcp import StarlakeAirflowCloudRunJob
    return StarlakeAirflowCloudRunJob(
        filename="test_airflow_async_child_task_ids.py",
        module_name=_AIRFLOW_TEST_MODULE_NAME,
        options=dict(CLOUD_RUN_OPTIONS, **extra_options),
    )


def _fargate_job(**extra_options):
    from ai.starlake.airflow.aws import StarlakeAirflowFargateJob
    return StarlakeAirflowFargateJob(
        filename="test_airflow_async_child_task_ids.py",
        module_name=_AIRFLOW_TEST_MODULE_NAME,
        options=dict(FARGATE_OPTIONS, **extra_options),
    )


def _task_instance_states():
    """Every state: Airflow 2 initializes a ti.finish.<dag_id>.<task_id>.<state>
    counter for each of them when any task starts."""
    from airflow.utils.state import TaskInstanceState
    return [state.value for state in TaskInstanceState]


# ---------------------------------------------------------------------------
# Provider-free — CI installs neither the google nor the amazon provider
# ---------------------------------------------------------------------------

def test_role_names():
    from ai.starlake.airflow.starlake_airflow_job import (
        ASYNC_CHECK_COMPLETION_TASK_ID,
        ASYNC_COMPLETION_STATUS_TASK_ID,
        ASYNC_SUBMIT_TASK_ID,
    )
    assert (ASYNC_SUBMIT_TASK_ID, ASYNC_CHECK_COMPLETION_TASK_ID, ASYNC_COMPLETION_STATUS_TASK_ID) == (
        "submit", "check_completion", "get_completion_status"
    )


@pytest.mark.parametrize("module, groups", [
    ("gcp/starlake_airflow_cloud_run_job.py", 1),
    ("aws/starlake_airflow_fargate_job.py", 1),
])
def test_no_child_of_the_async_group_derives_its_id_from_the_task_id(module, groups):
    import ai.starlake.airflow as pkg
    with open(os.path.join(os.path.dirname(pkg.__file__), module), encoding="utf-8") as f:
        source = f.read()
    blocks = re.findall(
        r"with TaskGroup\(group_id=f['\"]\{task_id\}_wait['\"]\) as \w+:(.*?)return task_completion_sensors",
        source, re.S,
    )
    assert len(blocks) == groups
    for block in blocks:
        ids = re.findall(r"\btask_id=([^,\n]+)", block)
        assert ids, block
        # every child is named by a role constant, never from the job's task id
        assert all(value.startswith("ASYNC_") or value.endswith("_id") for value in ids), ids
        assert "task_id +" not in block
        assert "{task_id}" not in block


# ---------------------------------------------------------------------------
# Cloud Run
# ---------------------------------------------------------------------------

@google_only
class TestCloudRunAsyncChildTaskIds:

    def test_gcloud_children(self):
        with _dag() as dag:
            _cloud_run_job(use_gcloud="true").sl_load(
                task_id=TASK_ID, domain="starbake", table="customers"
            )
        assert set(dag.task_ids) == {
            "load_customers_wait.submit",
            "load_customers_wait.check_completion",
            "load_customers_wait.get_completion_status",
        }
        sensor = dag.get_task("load_customers_wait.check_completion")
        assert sensor.upstream_task_ids == {"load_customers_wait.submit"}
        # both read the execution name from the submission's XCom
        assert "task_ids='load_customers_wait.submit'" in sensor.bash_command
        status = dag.get_task("load_customers_wait.get_completion_status")
        assert status.upstream_task_ids == {"load_customers_wait.check_completion"}
        assert "task_ids='load_customers_wait.submit'" in status.bash_command

    def test_gcloud_retry_on_failure_children(self):
        with _dag() as dag:
            _cloud_run_job(use_gcloud="true", retry_on_failure="true").sl_load(
                task_id=TASK_ID, domain="starbake", table="customers"
            )
        assert set(dag.task_ids) == {
            "load_customers_wait.submit",
            "load_customers_wait.check_completion",
        }

    def test_operator_children(self):
        with _dag() as dag:
            _cloud_run_job(use_gcloud="false").sl_load(
                task_id=TASK_ID, domain="starbake", table="customers"
            )
        assert set(dag.task_ids) == {
            "load_customers_wait.submit",
            "load_customers_wait.check_completion",
        }
        sensor = dag.get_task("load_customers_wait.check_completion")
        assert sensor.source_task_id == "load_customers_wait.submit"

    @pytest.mark.parametrize("use_gcloud", ["true", "false"])
    def test_two_jobs_of_one_dag_keep_distinct_ids(self, use_gcloud):
        job = _cloud_run_job(use_gcloud=use_gcloud)
        with _dag() as dag:
            job.sl_load(task_id="load_customers", domain="starbake", table="customers")
            job.sl_load(task_id="load_orders", domain="starbake", table="orders")
        for name in ("load_customers", "load_orders"):
            assert f"{name}_wait.submit" in dag.task_ids
            assert f"{name}_wait.check_completion" in dag.task_ids
        assert dag.get_task("load_orders_wait.check_completion").upstream_task_ids == {
            "load_orders_wait.submit"
        }

    @pytest.mark.parametrize("use_gcloud", ["true", "false"])
    def test_issue_example_stays_within_airflow_limits(self, use_gcloud):
        _assert_within_airflow_limits(_cloud_run_job(use_gcloud=use_gcloud))


# ---------------------------------------------------------------------------
# Fargate
# ---------------------------------------------------------------------------

@amazon_only
class TestFargateAsyncChildTaskIds:

    def test_children(self):
        with _dag() as dag:
            _fargate_job().sl_load(task_id=TASK_ID, domain="starbake", table="customers")
        assert set(dag.task_ids) == {
            "load_customers_wait.submit",
            "load_customers_wait.check_completion",
        }
        sensor = dag.get_task("load_customers_wait.check_completion")
        assert sensor.upstream_task_ids == {"load_customers_wait.submit"}

    def test_issue_example_stays_within_airflow_limits(self):
        _assert_within_airflow_limits(_fargate_job())


def _assert_within_airflow_limits(job):
    from ai.starlake.airflow.compat import TaskGroup

    with _dag(ISSUE_DAG_ID) as dag:
        with TaskGroup(group_id=ISSUE_GROUPS[0]):
            with TaskGroup(group_id=ISSUE_GROUPS[1]):
                job.sl_load(
                    task_id=ISSUE_TASK_ID,
                    domain="supply_chain",
                    table="warehouse_shipment_line_status_history",
                )
    assert ISSUE_SENSOR_ID in dag.task_ids
    states = _task_instance_states()
    assert "up_for_reschedule" in states
    for task_id in dag.task_ids:
        # the job's task id appears once, in the group's prefix
        assert task_id.count(ISSUE_TASK_ID) == 1, task_id
        assert len(task_id) <= AIRFLOW_NAME_LIMIT, task_id
        for state in states:
            stat_name = f"ti.finish.{ISSUE_DAG_ID}.{task_id}.{state}"
            assert len(stat_name) <= AIRFLOW_NAME_LIMIT, stat_name
    # the issue's figures: the sensor's id, and its stat name at up_for_reschedule
    assert len(ISSUE_SENSOR_ID) == 137
    assert len(f"ti.finish.{ISSUE_DAG_ID}.{ISSUE_SENSOR_ID}.up_for_reschedule") == 197
