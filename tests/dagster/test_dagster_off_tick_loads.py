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

"""Issue #172 — a load launched off its cron tick.

A load that has no partition is dated by the tick of its cron at or before its
date, whatever launched it, as on Airflow (#151) and Snowflake: its
materialization and its --scheduledDate carry that tick, and the pipelines that
depend on it find it. The loads below are real runs (execute_in_process), only
the starlake command is stubbed; the sensor is the one of a transform pipeline
on a real local instance (dagster_check_harness).
"""

from __future__ import annotations

from datetime import datetime

import pytest

from ai.starlake.common import sl_timestamp_format

from tests.dagster.conftest import _DAGSTER_TEST_MODULE_NAME
from tests.dagster.dagster_check_harness import UTC, at, harness  # noqa: F401  (fixture)

ORDERS = "sales_orders"
PRODUCTS = "sales_products"
DAILY = "0 6 * * *"
TWO_DAILY = {ORDERS: DAILY, PRODUCTS: DAILY}

# the dates lie in the past: a partitioned run only accepts the keys of the
# windows already closed
TICK = "2025-12-02T06:00:00+0000"
PREVIOUS_TICK = "2025-12-01T06:00:00+0000"


@pytest.fixture
def commands(monkeypatch):
    """The starlake commands run by the shell loads, which all succeed."""
    import ai.starlake.dagster.shell.starlake_dagster_shell_job as module

    seen = []

    def execute(shell_command, **kwargs):
        seen.append(shell_command)
        return "", 0

    monkeypatch.setattr(module, "execute_shell_command", execute)
    return seen


@pytest.fixture
def launch_at(monkeypatch):
    """Sets the launch time of the runs (in process, Dagster records none: a
    run is dated by the current time)."""
    import ai.starlake.dagster.starlake_dagster_job as module

    def launch(date: datetime):
        class Frozen(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime.fromtimestamp(date.timestamp(), tz)

        monkeypatch.setattr(module, "datetime", Frozen)

    return launch


def load_pipeline(uri: str = ORDERS, cron=DAILY, options=None):
    """The scheduled pipeline that loads the table of `uri`."""
    from ai.starlake.dagster import DagsterOrchestration
    from ai.starlake.dagster.shell import StarlakeDagsterShellJob
    from ai.starlake.orchestration import StarlakeSchedule

    domain, table = uri.split("_")
    job = StarlakeDagsterShellJob(
        filename="test_dagster_off_tick_loads.py",
        module_name=_DAGSTER_TEST_MODULE_NAME,
        options=dict({"start_date": "2025-01-01", "retries": "0"}, **(options or {})),
    )
    with DagsterOrchestration(job=job) as orchestration:
        pipeline = orchestration.sl_create_pipeline(schedule=StarlakeSchedule(name=None, cron=cron, domains=[]))
        with pipeline:
            start = pipeline.start_task()
            load = pipeline.sl_load(task_id=f"load_{uri}", domain=domain, table=table)
            end = pipeline.end_task()
            start >> load >> end
    return pipeline


def transform_pipeline(cron=DAILY):
    """A scheduled pipeline that runs the transform sales.revenue."""
    from ai.starlake.dagster import DagsterOrchestration
    from ai.starlake.dagster.shell import StarlakeDagsterShellJob
    from ai.starlake.orchestration import StarlakeSchedule

    job = StarlakeDagsterShellJob(
        filename="test_dagster_off_tick_loads.py",
        module_name=_DAGSTER_TEST_MODULE_NAME,
        options={"start_date": "2025-01-01", "retries": "0"},
    )
    with DagsterOrchestration(job=job) as orchestration:
        pipeline = orchestration.sl_create_pipeline(schedule=StarlakeSchedule(name=None, cron=cron, domains=[]))
        with pipeline:
            start = pipeline.start_task()
            transform = pipeline.sl_transform(task_id="transform_sales_revenue", transform_name="sales.revenue")
            end = pipeline.end_task()
            start >> transform >> end
    return pipeline


def run_load(instance, pipeline, logical_datetime=None, **kwargs):
    """Run a load pipeline; `kwargs` are those of execute_in_process. A
    partitioned run takes its run config from its partition."""
    if "partition_key" not in kwargs:
        kwargs["run_config"] = pipeline._ops_config(logical_datetime)
    assert pipeline.dag.execute_in_process(instance=instance, **kwargs).success


def loaded_on(instance, commands, uri: str = ORDERS) -> str:
    """The partition of the last load of `uri`, after checking that its
    metadata and its command carry the same date."""
    from dagster import AssetKey

    record = instance.fetch_materializations(AssetKey(uri), limit=1).records[0]
    scheduled = record.asset_materialization.metadata["sl_scheduled_date"].value
    assert datetime.fromtimestamp(scheduled, UTC).strftime(sl_timestamp_format) == record.partition_key
    assert f"--scheduledDate '{record.partition_key}'" in commands[-1]
    return record.partition_key


@pytest.fixture
def instance():
    from dagster import DagsterInstance
    with DagsterInstance.ephemeral() as ephemeral:
        yield ephemeral


# ------------------------------------------------------------------
# the load — its date, by run shape
# ------------------------------------------------------------------

class TestLoadDate:

    @pytest.mark.parametrize("launched, expected", [
        (at(2025, 12, 2, 7, 30, 12), TICK),
        (at(2025, 12, 2, 6), TICK),
        (at(2025, 12, 2, 6, 0, 0, 400000), TICK),
        (at(2025, 12, 2, 5, 59, 59), PREVIOUS_TICK),
    ], ids=["after the tick", "on the tick", "just after the tick", "before the tick"])
    def test_without_partition(self, instance, commands, launch_at, launched, expected):
        """Launched from the UI, by another job or by a sensor."""
        launch_at(launched)
        run_load(instance, load_pipeline())
        assert loaded_on(instance, commands) == expected

    def test_launch_time_recorded_by_the_instance(self, instance, commands, launch_at, monkeypatch):
        """A run launched by the daemon or the UI has a launch time, later
        read back from the instance."""
        stats = type("Stats", (), {"_asdict": lambda self: {"launch_time": at(2025, 12, 2, 7, 30, 12).timestamp()}})()
        monkeypatch.setattr(instance, "get_run_stats", lambda run_id: stats)
        launch_at(at(2025, 12, 5, 9))
        run_load(instance, load_pipeline())
        assert loaded_on(instance, commands) == TICK

    @pytest.mark.parametrize("given, expected", [
        ("2025-12-02T13:00:00+0000", TICK),
        ("2025-12-02T06:00:00+0000", TICK),
        ("2025-12-02T06:30:00+01:00", PREVIOUS_TICK),
    ])
    def test_given_a_logical_datetime(self, instance, commands, given, expected):
        run_load(instance, load_pipeline(), logical_datetime=given)
        assert loaded_on(instance, commands) == expected

    def test_launched_by_the_schedule(self, instance, commands, launch_at):
        """A ScheduleDefinition launches a run without partition: it is dated
        by the tick it was launched for, however late it starts."""
        from dagster._core.storage.tags import SCHEDULED_EXECUTION_TIME_TAG
        launch_at(at(2025, 12, 5, 9))
        run_load(instance, load_pipeline(), tags={SCHEDULED_EXECUTION_TIME_TAG: "2025-12-02T06:00:00+00:00"})
        assert loaded_on(instance, commands) == TICK

    def test_a_given_logical_datetime_wins_over_the_schedule(self, instance, commands):
        from dagster._core.storage.tags import SCHEDULED_EXECUTION_TIME_TAG
        run_load(
            instance, load_pipeline(), logical_datetime="2025-11-28T13:00:00+0000",
            tags={SCHEDULED_EXECUTION_TIME_TAG: "2025-12-02T06:00:00+00:00"},
        )
        assert loaded_on(instance, commands) == "2025-11-28T06:00:00+0000"

    def test_a_partition_is_the_scheduled_date(self, instance, commands):
        """The run of the window [1 December 06:00, 2 December 06:00): its
        partition, the window start, is kept."""
        run_load(instance, load_pipeline(), partition_key=PREVIOUS_TICK)
        assert loaded_on(instance, commands) == PREVIOUS_TICK

    def test_an_off_tick_partition_is_kept(self, instance, commands):
        from dagster._core.definitions.partition import PARTITION_NAME_TAG
        partition = "2025-12-02T07:30:00+0000"
        run_load(instance, load_pipeline(), tags={PARTITION_NAME_TAG: partition})
        assert loaded_on(instance, commands) == partition

    def test_a_load_without_cron_keeps_its_date(self, instance, commands, launch_at):
        launch_at(at(2025, 12, 2, 7, 30, 12))
        run_load(instance, load_pipeline(cron=None))
        assert loaded_on(instance, commands) == "2025-12-02T07:30:12+0000"

    @pytest.mark.parametrize("launched, expected", [
        (at(2025, 12, 2, 6, 30), "2025-12-02T05:00:00+0000"),
        # 05:30 UTC is already past the tick in Paris, not in UTC
        (at(2025, 12, 2, 5, 30), "2025-12-02T05:00:00+0000"),
        (at(2025, 7, 2, 4, 30), "2025-07-02T04:00:00+0000"),
    ], ids=["winter", "winter, before the tick in UTC", "summer"])
    def test_the_ticks_are_those_of_the_job_timezone(self, instance, commands, launch_at, launched, expected):
        """As the ticks of its ScheduleDefinition: 06:00 in Paris."""
        launch_at(launched)
        run_load(instance, load_pipeline(options={"timezone": "Europe/Paris"}))
        assert loaded_on(instance, commands) == expected

    def test_launched_by_the_schedule_in_the_job_timezone(self, instance, commands):
        from dagster._core.storage.tags import SCHEDULED_EXECUTION_TIME_TAG
        run_load(
            instance, load_pipeline(options={"timezone": "Europe/Paris"}),
            tags={SCHEDULED_EXECUTION_TIME_TAG: "2025-12-02T05:00:00+00:00"},
        )
        assert loaded_on(instance, commands) == "2025-12-02T05:00:00+0000"


class TestTransformDate:
    """A scheduled transform: its command, its data interval and its
    materialization agree."""

    @pytest.mark.parametrize("tag, launched", [
        (None, at(2025, 12, 2, 7, 30, 12)),
        ("2025-12-02T06:00:00+00:00", at(2025, 12, 5, 9)),
    ], ids=["launched at 07:30", "launched by the schedule"])
    def test_a_scheduled_transform(self, instance, commands, launch_at, tag, launched):
        from dagster._core.storage.tags import SCHEDULED_EXECUTION_TIME_TAG
        launch_at(launched)
        run_load(instance, transform_pipeline(), tags={SCHEDULED_EXECUTION_TIME_TAG: tag} if tag else {})
        assert loaded_on(instance, commands, "sales_revenue") == TICK
        assert f"sl_data_interval_start='{PREVIOUS_TICK}',sl_data_interval_end='{TICK}'" in commands[-1]


class TestScheduleAsset:

    def test_the_asset_of_a_scheduled_run_names_its_tick(self, instance, commands, launch_at):
        """The url of the asset holds the tick strictly before the run's date,
        which is thus its launch time."""
        from dagster._core.storage.tags import SCHEDULED_EXECUTION_TIME_TAG
        launch_at(at(2025, 12, 2, 6, 0, 5))
        run_load(instance, load_pipeline(), tags={SCHEDULED_EXECUTION_TIME_TAG: "2025-12-02T06:00:00+00:00"})
        assets = {key.to_user_string() for key in instance.all_asset_keys()}
        assert f"{ORDERS}?sl_schedule=20251202T0600" in assets


class TestCloudEngines:
    """The command and the materialization of every engine carry the tick."""

    GIVEN = "2025-12-02T13:00:00+0000"

    def _run(self, instance, job):
        from dagster import AssetKey, GraphDefinition
        from ai.starlake.dataset import StarlakeDataset
        node = job.sl_load(
            task_id="load_orders", domain="sales", table="orders", retries=0,
            dataset=StarlakeDataset(name="sales.orders", sink="sales.orders", cron=DAILY),
        )
        config = {"ops": {"load_orders": {"config": {"logical_datetime": self.GIVEN}}}}
        assert GraphDefinition(name="load", node_defs=[node]).execute_in_process(run_config=config, instance=instance).success
        return instance.fetch_materializations(AssetKey(ORDERS), limit=1).records[0].partition_key

    def _options(self, options):
        return dict(filename="test_dagster_off_tick_loads.py", module_name=_DAGSTER_TEST_MODULE_NAME, options=options)

    def test_cloud_run(self, instance, monkeypatch):
        import ai.starlake.dagster.gcp.starlake_dagster_cloud_run_job as module
        from tests.dagster.test_dagster_sl_pre_load_cloud_sensor import CLOUD_RUN_OPTIONS
        seen = []
        monkeypatch.setattr(module, "execute_shell_command", lambda shell_command, **kwargs: (seen.append(shell_command), ("", 0))[1])
        assert self._run(instance, module.StarlakeDagsterCloudRunJob(**self._options(CLOUD_RUN_OPTIONS))) == TICK
        assert f"--scheduledDate {TICK}" in seen[0]

    def test_fargate(self, instance, monkeypatch):
        from ai.starlake.dagster.aws import StarlakeDagsterFargateJob
        from tests.dagster.test_dagster_retry_arguments import patch_fargate
        from tests.dagster.test_dagster_sl_pre_load_cloud_sensor import FARGATE_OPTIONS
        seam = patch_fargate(monkeypatch, [0])
        assert self._run(instance, StarlakeDagsterFargateJob(**self._options(FARGATE_OPTIONS))) == TICK
        arguments = seam.seen_arguments[0]
        assert arguments[arguments.index("--scheduledDate") + 1] == TICK

    def test_dataproc(self, instance, monkeypatch):
        pytest.importorskip("dagster_gcp")
        from ai.starlake.dagster.gcp import StarlakeDagsterDataprocJob
        from tests.dagster.test_dagster_dataproc_terminal_state import _patch_client
        from tests.dagster.test_dagster_sl_pre_load_cloud_sensor import DATAPROC_OPTIONS
        submitted, _ = _patch_client(monkeypatch)
        assert self._run(instance, StarlakeDagsterDataprocJob(**self._options(DATAPROC_OPTIONS))) == TICK
        arguments = submitted[0]["job"]["spark_job"]["args"]
        assert arguments[arguments.index("--scheduledDate") + 1] == TICK


# ------------------------------------------------------------------
# the pipeline sensor — the load is found
# ------------------------------------------------------------------

class TestSensorFindsTheLoad:

    @pytest.mark.parametrize("launched, logical_datetime", [
        (at(2025, 12, 2, 7, 30, 12), None),
        (at(2025, 12, 9, 10), "2025-12-02T13:00:00+0000"),
    ], ids=["launched at 07:30 without partition", "given a logical datetime of 13:00"])
    def test_through_the_run_of_the_other_dependency(self, harness, commands, launch_at, launched, logical_datetime):  # noqa: F811
        """Orders are loaded off their tick, products on it: the run of the
        delivery, then the one of a reload of products (orders are consumed by
        then: they are looked up in the event log), are both requested on the
        tick."""
        pipeline = harness(TWO_DAILY)
        launch_at(launched)
        run_load(pipeline.instance, load_pipeline(), logical_datetime=logical_datetime)
        assert "sales_products" in pipeline.tick().skip_message

        pipeline.materialize(PRODUCTS, at(2025, 12, 2, 6))
        delivery = pipeline.tick()
        assert [request.partition_key for request in delivery.run_requests] == [TICK]

        pipeline.materialize(PRODUCTS, at(2025, 12, 2, 6))
        reload = pipeline.tick()
        assert [request.partition_key for request in reload.run_requests] == [TICK]

    def test_recorded_off_the_tick_by_an_older_version(self, harness):  # noqa: F811
        """The materialization of orders is partitioned on its launch time.
        The run it triggers is requested on that date, as before; the reload
        of products finds it."""
        pipeline = harness(TWO_DAILY)
        pipeline.materialize(ORDERS, at(2025, 12, 2, 7, 30, 12))
        pipeline.materialize(PRODUCTS, at(2025, 12, 2, 6))
        assert [request.partition_key for request in pipeline.tick().run_requests] == ["2025-12-02T07:30:12+0000"]

        pipeline.materialize(PRODUCTS, at(2025, 12, 2, 6))
        assert [request.partition_key for request in pipeline.tick().run_requests] == [TICK]

    def test_the_load_of_the_day_before_is_refused(self, harness):  # noqa: F811
        """Off its tick, the load of 1 December lies in the window of 2
        December (1 December 06:00, 2 December 06:00]: it still stands for the
        tick of 1 December."""
        pipeline = harness(TWO_DAILY)
        pipeline.materialize(ORDERS, at(2025, 12, 1, 7, 30, 12))
        result = pipeline.check(at(2025, 12, 2, 6), [ORDERS])
        assert not result.checked
        assert [dataset.uri for dataset in result.missing] == [ORDERS]

    def test_the_last_load_of_the_tick_is_accepted(self, harness):  # noqa: F811
        """Off the tick or on it, the most recently recorded load is the one
        whose run variables are relayed (#168)."""
        pipeline = harness(TWO_DAILY)
        pipeline.materialize(ORDERS, at(2025, 12, 2, 6))
        off_tick = pipeline.materialize(ORDERS, at(2025, 12, 2, 7, 30, 12))
        result = pipeline.check(at(2025, 12, 2, 6), [ORDERS])
        assert [event.storage_id for event in result.accepted] == [off_tick]
        assert result.max_scheduled_date == at(2025, 12, 2, 6)

        on_tick = pipeline.materialize(ORDERS, at(2025, 12, 2, 6))
        result = pipeline.check(at(2025, 12, 2, 6), [ORDERS])
        assert [event.storage_id for event in result.accepted] == [on_tick]

    def test_a_load_on_its_tick_is_found_behind_the_latest_ones(self, harness):  # noqa: F811
        """The lookup by partition is not limited to the latest
        materializations."""
        pipeline = harness(TWO_DAILY)
        expected = pipeline.materialize(ORDERS, at(2025, 12, 2, 6))
        for day in range(3, 7):
            pipeline.materialize(ORDERS, at(2025, 12, day, 6))
        result = pipeline.check(at(2025, 12, 2, 6), [ORDERS], limit=2)
        assert [event.storage_id for event in result.accepted] == [expected]

    def test_the_ticks_are_those_of_the_job_timezone(self, harness):  # noqa: F811
        """Loads of 06:00 in Paris, 05:00 UTC in winter: the consumed one is
        looked up on that tick."""
        pipeline = harness(TWO_DAILY, {"timezone": "Europe/Paris"})
        orders = pipeline.materialize(ORDERS, at(2025, 12, 2, 5))
        result = pipeline.check(at(2025, 12, 2, 5), [ORDERS])
        assert [event.storage_id for event in result.accepted] == [orders]

        assert not pipeline.check(at(2025, 12, 3, 5), [ORDERS]).checked

    def test_a_load_after_the_tick_in_the_job_timezone(self, harness):  # noqa: F811
        """05:30 UTC on 1 December is 06:30 in Paris: the load stands for 1
        December, not for 2 December as it would with the ticks of UTC (06:00
        UTC is still to come)."""
        pipeline = harness(TWO_DAILY, {"timezone": "Europe/Paris"})
        orders = pipeline.materialize(ORDERS, at(2025, 12, 1, 5, 30))
        assert [event.storage_id for event in pipeline.check(at(2025, 12, 1, 5), [ORDERS]).accepted] == [orders]
        assert not pipeline.check(at(2025, 12, 2, 5), [ORDERS]).checked

    @pytest.mark.parametrize("scheduled, found", [
        ("2025-12-02T06:00:00+0000", True),
        ("yesterday", False),
        ("9999-12-31T23:59:59-1200", False),
    ])
    def test_a_text_scheduled_date_does_not_break_the_check(self, harness, scheduled, found):  # noqa: F811
        """Reported by something else than starlake, without partition."""
        from dagster import AssetKey, AssetMaterialization
        pipeline = harness(TWO_DAILY)
        pipeline.instance.report_runless_asset_event(
            AssetMaterialization(asset_key=AssetKey(ORDERS), metadata={"sl_scheduled_date": scheduled})
        )
        assert pipeline.check(at(2025, 12, 2, 6), [ORDERS]).checked is found

    def test_a_materialization_without_date_is_ignored(self, harness):  # noqa: F811
        """Recorded by something else than starlake, it has neither partition
        nor scheduled date. The dependency has no cron: the data cycle stands
        in for it."""
        from dagster import AssetKey, AssetMaterialization
        pipeline = harness({ORDERS: None, PRODUCTS: DAILY}, {"data_cycle_enabled": "true", "data_cycle": "daily"})
        pipeline.instance.report_runless_asset_event(AssetMaterialization(asset_key=AssetKey(ORDERS)))
        result = pipeline.check(at(2025, 12, 2, 6), [ORDERS])
        assert not result.checked
        assert [dataset.uri for dataset in result.missing] == [ORDERS]
