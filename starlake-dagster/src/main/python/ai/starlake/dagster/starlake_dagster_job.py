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

from typing import Callable, List, NamedTuple, Optional, Tuple, TypeVar, Union

from ai.starlake.job import StarlakePreLoadStrategy, IStarlakeJob, StarlakeSparkConfig, StarlakeOptions, StarlakeOrchestrator, TaskType

from ai.starlake.common import is_valid_cron, sl_cron_start_end_dates, sl_scheduled_date, sl_timestamp_format, StarlakeParameters

from ai.starlake.dataset import StarlakeDataset, AbstractEvent

# issue #158 — merge of the sl_options carried by several materializations (core, import-light)
from ai.starlake.sl_options import merge_sl_options

from dagster import AssetKey, Failure, Output, Out, op, AssetMaterialization, OpExecutionContext

from dagster._core.definitions import NodeDefinition

from dagster._core.definitions.partition import PARTITION_NAME_TAG

from dagster._core.storage.tags import SCHEDULED_EXECUTION_TIME_TAG

from datetime import datetime

import pytz

# used as time.monotonic()/time.sleep() (module-attribute calls) so tests can
# patch the poke-loop clock (stories 6.2/6.7)
import time

class DagsterDataset(AbstractEvent[AssetKey]):
    @classmethod
    def to_event(cls, dataset: StarlakeDataset, source: Optional[str] = None) -> AssetKey:
        return AssetKey(dataset.uri)

class PreLoadPoke(NamedTuple):
    """Resolved pre-load sensor configuration for the in-op wall-clock poke
    loop (story 6.2 shell, story 6.7 cloud variants — issue #94)."""
    poke_interval: int
    timeout: int
    soft_fail: bool

T = TypeVar("T")

class StarlakeDagsterJob(IStarlakeJob[NodeDefinition, AssetKey], StarlakeOptions, DagsterDataset):
    def __init__(self, filename: str=None, module_name: str=None, pre_load_strategy: Union[StarlakePreLoadStrategy, str, None]=None, options: dict=None, **kwargs) -> None:
        super().__init__(filename=filename, module_name=module_name, pre_load_strategy=pre_load_strategy, options=options, **kwargs)

    @classmethod
    def sl_orchestrator(cls) -> Union[StarlakeOrchestrator, str]:
         return StarlakeOrchestrator.DAGSTER

    def sl_pre_load(self, domain: str, tables: set=set(), pre_load_strategy: Union[StarlakePreLoadStrategy, str, None]=None, **kwargs) -> Optional[NodeDefinition]:
        """Overrides IStarlakeJob.sl_pre_load()
        Generate the Dagster node that will check if the conditions are met to load the specified domain according to the pre-load strategy choosen.

        Args:
            domain (str): The required domain to pre-load.
            tables (set): The optional tables to pre-load.
            pre_load_strategy (Union[StarlakePreLoadStrategy, str, None]): The optional pre-load strategy to use.
        
        Returns:
            Optional[NodeDefinition]: The Dagster node or None.
        """

        if isinstance(pre_load_strategy, str):
            pre_load_strategy = self.__class__.sl_resolve_pre_load_strategy(
                pre_load_strategy,
                default=self.pre_load_strategy,
                action="sl_pre_load(pre_load_strategy=...)",
            )

        pre_load_strategy = self.pre_load_strategy if not pre_load_strategy else pre_load_strategy

        if pre_load_strategy != StarlakePreLoadStrategy.NONE:
            kwargs.update({'skip_or_start': True,})
            kwargs.update({'retries': 0,})

        return super().sl_pre_load(domain=domain, tables=tables, pre_load_strategy=pre_load_strategy, **kwargs)

    @classmethod
    def _sl_resolve_pre_load_poke(cls, kwargs: dict) -> Optional[PreLoadPoke]:
        """Pop the four ``pre_load_*`` sensor kwargs and resolve the poke-loop
        configuration (story 6.7, issue #94 — supersedes the story 6.2 cloud
        rejection).

        Returns ``None`` when sensor mode is off — the kwargs are popped so the
        one-shot op construction is byte-identical to today (zero-change
        guarantee; a popped-but-false flag can never leak into an op).  The
        kwargs are popped FIRST (even an invalid value must not leak), then
        parsed strictly with the NFR11 core helpers: core ``sl_pre_load``
        already validates the pipeline path; the strict re-parse here covers
        direct ``sl_job`` calls (``bool('false')`` would otherwise silently
        turn sensor mode ON, and a zero/negative interval would hot-loop).
        """
        raw_sensor = kwargs.pop('pre_load_sensor', False)
        raw_poke_interval = kwargs.pop('pre_load_poke_interval', 300)
        raw_timeout = kwargs.pop('pre_load_timeout', 3600)
        raw_soft_fail = kwargs.pop('pre_load_sensor_soft_fail', False)
        pre_load_sensor = cls._sl_parse_strict_bool('pre_load_sensor', raw_sensor)
        if not pre_load_sensor:
            return None
        poke_interval = cls._sl_parse_strict_positive_int('pre_load_poke_interval', raw_poke_interval)
        timeout = cls._sl_parse_strict_positive_int('pre_load_timeout', raw_timeout)
        soft_fail = cls._sl_parse_strict_bool('pre_load_sensor_soft_fail', raw_soft_fail)
        if timeout < poke_interval:
            raise cls._sl_pre_load_option_error(
                'pre_load_timeout', raw_timeout,
                f"an integer number of seconds >= pre_load_poke_interval ({poke_interval})",
            )
        return PreLoadPoke(poke_interval=poke_interval, timeout=timeout, soft_fail=soft_fail)

    # -- story 6.12 (issue #122): pre-load not-ready sentinel seams ----------

    @classmethod
    def _sl_resolve_sentinel(cls, kwargs: dict, allowed_schemes: tuple, engine: str) -> Optional[str]:
        """Pop the ``sentinel_path`` kwarg (unconditionally — a leaked kwarg
        would corrupt the op construction) and validate its scheme against
        the engine (definition time). Returns ``None`` when the sentinel
        feature is off (byte-identical op construction)."""
        sentinel_path = kwargs.pop('sentinel_path', None)
        if not sentinel_path:
            return None
        from ai.starlake.sentinel import require_scheme
        require_scheme(sentinel_path, allowed_schemes, engine)
        return sentinel_path

    @classmethod
    def _sl_sentinel_scope_parts(cls, context) -> tuple:
        """Resolve the (job_name, op_name, run_id) scope parts (issue #142).

        The op name is REQUIRED in the scope: a multi-table domain has one
        preload op PER TABLE in the same run — without it they share one
        marker path and cross-consume each other's verdict under concurrent
        executors (a not-ready table then reads READY), the Dagster twin of
        the Airflow race fixed by #137."""
        op_def = getattr(context, "op_def", None)
        op_name = getattr(op_def, "name", None)
        if not op_name:
            op_name = getattr(getattr(context, "op", None), "name", None)
        if not op_name:
            raise ValueError(
                "cannot resolve the pre-load sentinel scope — no op name in "
                "the execution context"
            )
        return str(context.job_name), str(op_name), str(context.run_id)

    @classmethod
    def _sl_sentinel_substitute_args(cls, arguments: List[str], context) -> List[str]:
        """Run-time scope substitution over a per-attempt COPY of the command
        vector: the SENTINEL_SCOPE_TOKEN embedded in the --notReadySentinel
        value becomes the sanitized ``<job_name>__<op_name>__<run_id>`` scope.
        Never mutates the closure list (6.9/6.10 rule)."""
        from ai.starlake.sentinel import substitute_scope
        scope_parts = cls._sl_sentinel_scope_parts(context)
        return [
            substitute_scope(argument, *scope_parts)
            if isinstance(argument, str) else argument
            for argument in arguments
        ]

    @classmethod
    def _sl_sentinel_ready(cls, context, sentinel_path: str) -> bool:
        """Consume-then-signal verdict after a SUCCESSFUL preload run, using
        the core default handlers (``ai.starlake.gcp``/``ai.starlake.aws``
        for gs:// and s3://, stdlib for local paths). ``True`` = READY."""
        from ai.starlake.sentinel import (
            consume_sentinel,
            default_sentinel_handlers,
            substitute_scope,
        )
        path = substitute_scope(sentinel_path, *cls._sl_sentinel_scope_parts(context))
        exists_fn, delete_fn = default_sentinel_handlers(path)
        return consume_sentinel(path, exists_fn, delete_fn)

    @classmethod
    def _sl_pre_load_poke_loop(
        cls,
        context,
        run_once: Callable[[], T],
        is_success: Callable[[T], bool],
        poke: PreLoadPoke,
        command_label: str,
    ) -> Optional[T]:
        """In-op wall-clock poke loop shared by the shell and cloud variants
        (story 6.2 shape, extracted for story 6.7 / issue #94).

        Dagster has no reschedule primitive, so the op HOLDS ITS EXECUTOR SLOT
        while poking (up to ``poke.timeout`` seconds).  Each iteration calls
        ``run_once()`` — a full (re-)submission on the cloud variants — and
        interprets its result with ``is_success``.  ``time.monotonic()`` /
        ``time.sleep()`` are called through the ``time`` module so tests can
        patch the clock.

        Returns the successful ``run_once`` result, or ``None`` when the
        deadline is reached with ``poke.soft_fail`` — the caller must then
        bare-``return`` so the existing optional-output gating skips the
        downstream tasks.  The loop therefore presumes the PRELOAD op
        composition (``sl_pre_load`` forces ``skip_or_start=True`` → optional
        output): a direct ``sl_job`` call combining ``pre_load_sensor=True``
        with a required output or a ``failure=`` output is unsupported (the
        soft-fail bare-return would violate the required output, and the hard
        timeout raises instead of routing to the failure output).

        The deadline is only evaluated BETWEEN pokes: a single hung
        ``run_once`` submission can hold the executor slot past
        ``poke.timeout`` (engines should bound their own submission wait).

        Raises:
            Failure: on deadline without ``soft_fail`` — raised HERE so the
                forced ``skip_or_start`` bare-return branch of the callers
                cannot swallow the hard timeout.
        """
        deadline = time.monotonic() + poke.timeout
        while True:
            result = run_once()
            if is_success(result):
                return result
            # sleep only when another poke still fits in the window
            if time.monotonic() + poke.poke_interval >= deadline:
                timeout_message = (
                    f"Starlake command {command_label} timed out waiting "
                    f"for files after {poke.timeout}s"
                )
                if poke.soft_fail:
                    context.log.info(
                        f"{timeout_message} — skipping downstream tasks "
                        f"(pre_load_sensor_soft_fail=true)."
                    )
                    return None
                raise Failure(description=timeout_message)
            time.sleep(poke.poke_interval)

    def sl_import(self, task_id: str, domain: str, tables: set=set(), **kwargs) -> NodeDefinition:
        """Overrides IStarlakeJob.sl_import()
        Generate the Dagster node that will run the starlake `import` command.

        Args:
            task_id (str): The optional task id ({domain}_import by default).
            domain (str): The required domain to import.
            tables (set): The optional tables to import.

        Returns:
            NodeDefinition: The Dagster node.
        """
        kwargs.update({'description': f"Starlake domain '{domain}' imported"})
        return super().sl_import(task_id=task_id, domain=domain, tables=tables, **kwargs)

    def sl_load(self, task_id: str, domain: str, table: str, spark_config: StarlakeSparkConfig=None, dataset: Optional[Union[StarlakeDataset, str]]= None, **kwargs) -> NodeDefinition:
        """Overrides IStarlakeJob.sl_load()
        Generate the Dagster node that will run the starlake `load` command.

        Args:
            task_id (str): The optional task id ({domain}_{table}_load by default).
            domain (str): The required domain to load.
            table (str): The required table to load.
            spark_config (StarlakeSparkConfig): The optional spark configuration to use.
            dataset (Optional[Union[StarlakeDataset, str]], optional): The optional dataset to materialize. Defaults to None.

        Returns:
            NodeDefinition: The Dagster node.        
        """
        kwargs.update({'description': f"Starlake table '{domain}.{table}' loaded"})
        return super().sl_load(task_id=task_id, domain=domain, table=table, spark_config=spark_config, dataset=dataset, **kwargs)

    def sl_transform(self, task_id: str, transform_name: str, transform_options: str = None, spark_config: StarlakeSparkConfig = None, dataset: Optional[Union[StarlakeDataset, str]]= None, **kwargs) -> NodeDefinition:
        """Overrides IStarlakeJob.sl_transform()
        Generate the Dagster node that will run the starlake `transform` command.

        Args:
            task_id (str): The optional task id ({transform_name} by default).
            transform_name (str): The required transform name.
            transform_options (str, optional): The optional transform options. Defaults to None.
            spark_config (StarlakeSparkConfig, optional): The optional spark configuration. Defaults to None.
            dataset (Optional[Union[StarlakeDataset, str]], optional): The optional dataset to materialize. Defaults to None.

        Returns:
            NodeDefinition: The Dagster node.
        """
        kwargs.update({'description': f"Starlake transform '{transform_name}' executed"})
        return super().sl_transform(task_id=task_id, transform_name=transform_name, transform_options=transform_options, spark_config=spark_config, dataset=dataset, **kwargs)

    def sl_job(self, task_id: str, arguments: list, spark_config: StarlakeSparkConfig=None, dataset: Optional[Union[StarlakeDataset, str]]= None, task_type: Optional[TaskType]=None, **kwargs) -> NodeDefinition:
        """Overrides IStarlakeJob.sl_job()
        Generate the Dagster node that will run the starlake command.
        
        Args:
            task_id (str): The required task id.
            arguments (list): The required arguments of the starlake command to run.
            spark_config (StarlakeSparkConfig): The optional spark configuration to use.
            dataset (Optional[Union[StarlakeDataset, str]], optional): The optional dataset to materialize. Defaults to None.
            task_type (Optional[TaskType]): The optional task type to use.
        
        Returns:
            NodeDefinition: The Dagster node.
        """

    def dummy_op(self, task_id: str, events: Optional[List[AssetKey]] = None, task_type: Optional[TaskType] = TaskType.EMPTY, **kwargs) -> NodeDefinition:
        """Dummy op.
        Generate a Dagster dummy op.

        Args:
            task_id (str): The required task id.
            events (Optional[List[AssetKey]]): The optional events to materialize.
            task_type (Optional[TaskType]): The optional task type.

        Returns:
            NodeDefinition: The Dagster node.
        """

        out:str = kwargs.get("out", "result")

        assets: List[AssetKey] = kwargs.get("assets", [])
        if events:
            assets += events

        @op(
            name=task_id,
            required_resource_keys=set(),
            ins=kwargs.get("ins", {}),
            out={out: Out(dagster_type=str, is_required=True)}
        )
        def dummy(context: OpExecutionContext, config: DagsterLogicalDatetimeConfig, **kwargs):
            yield Output(value=task_id, output_name=out)

            for asset in assets:
                yield AssetMaterialization(asset_key=asset.path, description=kwargs.get("description", f"Dummy op {task_id} execution succeeded"))

        return dummy

from dagster import Config

class DagsterLogicalDatetimeConfig(Config):
    logical_datetime: Optional[str]
    previous_logical_datetime: Optional[str] = None
    dry_run: bool = False
    # Runtime starlake --options carried by the triggering asset materializations
    # (StarlakeParameters.OPTIONS_PARAMETER), JSON-encoded as a dict of sections:
    # {"all": {key: value}, "<domain.task>": {key: value}} — the "all" section
    # applies to every node of the run, a task-keyed section only to that node
    # (precedence: static options < "all" < task-specific). Populated by the
    # pipeline sensor's RunRequest, or manually at launch (recovery escape hatch).
    sl_options: Optional[str] = None
    # How the keys of sl_options merge (StarlakeParameters.OPTIONS_MERGE_PARAMETER),
    # JSON-encoded with the same sections: {"all": {key: {"policy": "union",
    # "separator": "|"}}} — relayed with sl_options on the run's materializations
    # so a downstream sensor merges them the same way (issue #158).
    sl_options_merge: Optional[str] = None

def _carries_options(options) -> bool:
    """Whether a sl_options payload carries at least one key in a section:
    merge_sl_options ignores anything else."""
    return isinstance(options, dict) and any(isinstance(entries, dict) and entries for entries in options.values())

def _carries_declarations(merge) -> bool:
    """Whether a sl_options_merge payload must take part in the merge: it
    declares at least one key, or it is malformed (not a dict of dicts), which
    merge_sl_options rejects, as it does for a triggering materialization."""
    if merge is None:
        return False
    if not isinstance(merge, dict):
        return True
    return any(not isinstance(entries, dict) or entries for entries in merge.values())

class StarlakeDagsterUtils:

    @classmethod
    def quote_datetime(cls, date_str: Optional[str]) -> Optional[str]:
        """Quote the datetime string.
        Args:
            date_str (str): The datetime string to quote.
        Returns:
            str: The quoted datetime string.
        """
        if not date_str:
            return None
        return date_str.replace(' ', 'T').replace(':', '.').replace('+', '_')

    @classmethod
    def unquote_datetime(cls, date_str: Optional[str]) -> Optional[str]:
        """Unquote the datetime string.
        Args:
            date_str (str): The datetime string to unquote.
        Returns:
            str: The unquoted datetime string.
        """
        if not date_str:
            return None
        return date_str.replace('T', ' ').replace('.', ':').replace('_', '+')

    @classmethod
    def get_scheduled_date(cls, cron: Optional[str], date: datetime, timezone: str = 'UTC') -> datetime:
        """The scheduled date of a run dated `date` (issue #172): the tick of
        `cron` at or before it, in UTC, or the date itself without a cron.

        Args:
            cron (Optional[str]): The optional cron expression.
            date (datetime): The date.
            timezone (str): The timezone in which the cron fires, the job's one
                (its ScheduleDefinition and its partitions fire in it). Defaults
                to 'UTC'.

        Returns:
            datetime: The scheduled date.
        """
        if not cron or not is_valid_cron(cron):
            return date
        return sl_scheduled_date(cron, date.astimezone(pytz.timezone(timezone))).astimezone(pytz.timezone('UTC'))

    @classmethod
    def get_logical_datetime(cls, context: OpExecutionContext, config: DagsterLogicalDatetimeConfig, dataset: Optional[Union[StarlakeDataset, str]] = None, timezone: str = 'UTC', schedule_tick: bool = True, **kwargs) -> datetime:
        """Get the logical datetime.
        Args:
            context (OpExecutionContext): The context.
            config (DagsterLogicalDatetimeConfig): The logical datetime config.
            dataset (Optional[Union[StarlakeDataset, str]]): The optional dataset that the run produces.
            timezone (str): The timezone in which the dataset's cron fires. Defaults to 'UTC'.
            schedule_tick (bool): Whether the run of a schedule is dated by its tick, rather than by its launch time. Defaults to True.

        If the partition key is set, it will be used to determine the logical datetime.
        If the partition key is not set, it will use the logical_datetime from the config.
        If neither is set, it will use the tick of the schedule that launched the run, if any,
        or the launch time of the run, or the current time if the launch time is not available.

        A date that does not come from a partition is rounded to the tick of the
        dataset's cron at or before it, as on Airflow and Snowflake, so that the
        pipelines that depend on the dataset find it (issue #172). A partition
        is the scheduled date itself: it is kept as is.

        Returns:
            datetime: The logical datetime.
        """
        context.log.info(f"config -> {config}")
        try:
            partition_key = context.partition_key
        except Exception as e:
            context.log.warning(e)
            partition_key = context.get_tag(PARTITION_NAME_TAG) or context.get_tag('logical_datetime')
        if partition_key:
            context.log.info(f"Partition key: {partition_key}")
            from dateutil import parser
            logical_datetime = parser.isoparse(partition_key).astimezone(pytz.timezone('UTC'))
        elif config.logical_datetime:
            from dateutil import parser
            logical_datetime = parser.isoparse(config.logical_datetime).astimezone(pytz.timezone('UTC'))
        elif schedule_tick and context.get_tag(SCHEDULED_EXECUTION_TIME_TAG):
            # the run of a ScheduleDefinition has no partition: Dagster tags it
            # with the tick it was launched for
            from dateutil import parser
            logical_datetime = parser.isoparse(context.get_tag(SCHEDULED_EXECUTION_TIME_TAG)).astimezone(pytz.timezone('UTC'))
        else:
            run_stats = context.instance.get_run_stats(context.dagster_run.run_id)._asdict()
            launch_time = run_stats.get('launch_time')
            if not launch_time:
                logical_datetime = datetime.now().astimezone(pytz.timezone('UTC'))
            else:
                logical_datetime = datetime.fromtimestamp(run_stats.get('launch_time')).astimezone(pytz.timezone('UTC'))
        if not partition_key and isinstance(dataset, StarlakeDataset):
            logical_datetime = cls.get_scheduled_date(dataset.cron, logical_datetime, timezone)
        context.log.info(f"logical datetime : {logical_datetime}")
        return logical_datetime

    @classmethod
    def get_asset(cls, context: OpExecutionContext, config: DagsterLogicalDatetimeConfig, dataset: Union[StarlakeDataset, str], **kwargs) -> AssetKey:
        """Get the asset.

        Args:
            context (OpExecutionContext): The context.
            config (DagsterLogicalDatetimeConfig): The logical datetime config.
            dataset (Union[StarlakeDataset, str): The dataset.

        Returns:
            AssetKey: The asset.
        """
        if isinstance(dataset, str):
            return AssetKey(dataset)
        # neither rounded nor dated by the tick of a schedule, unlike the
        # materialization: the url holds the tick strictly before the date, so
        # the tick itself would name the previous one
        return AssetKey(dataset.refresh(cls.get_logical_datetime(context, config, schedule_tick=False, **kwargs)).url)

    @classmethod
    def get_materialization(cls, context: OpExecutionContext, config: DagsterLogicalDatetimeConfig, dataset: Union[StarlakeDataset, str], timezone: str = 'UTC', **kwargs) -> AssetMaterialization:
        """Get the asset materialization.

        Args:
            context (OpExecutionContext): The context.
            config (DagsterLogicalDatetimeConfig): The logical datetime config.
            dataset (Union[StarlakeDataset, str]): The dataset.
            timezone (str): The timezone in which the dataset's cron fires. Defaults to 'UTC'.

        Returns:
            AssetMaterialization: The asset materialization.
        """
        from dagster._core.definitions.metadata import MetadataValue
        logical_datetime = cls.get_logical_datetime(context, config, dataset=dataset, timezone=timezone, **kwargs)
        partition_key = logical_datetime.strftime(sl_timestamp_format)
        if isinstance(dataset, str):
            metadata = {
                StarlakeParameters.URI_PARAMETER.value: dataset,
                StarlakeParameters.CRON_PARAMETER.value: None,
                StarlakeParameters.FRESHNESS_PARAMETER.value: MetadataValue.int(0),
            }
            asset_key = AssetKey(dataset)
        else:
            metadata = {
                StarlakeParameters.URI_PARAMETER.value: dataset.uri,
                StarlakeParameters.CRON_PARAMETER.value: dataset.cron,
                StarlakeParameters.FRESHNESS_PARAMETER.value: MetadataValue.int(dataset.freshness),
            }
            asset_key = AssetKey(dataset.uri)
        metadata.update({
            StarlakeParameters.SCHEDULED_DATE_PARAMETER.value: MetadataValue.timestamp(logical_datetime),
            StarlakeParameters.DRY_RUN_PARAMETER.value: MetadataValue.bool(config.dry_run),
        })
        # sl_options carried downstream: static sections passed by the caller via
        # the `extra` kwarg, overridden by the run-level sections (config.sl_options)
        # so a run relays the options it was itself triggered with. Their merge
        # declarations (sl_options_merge, issue #158) travel the same way.
        import json

        def overlay(sections: dict, payload) -> None:
            if isinstance(payload, dict):
                for section, opts in payload.items():
                    if isinstance(opts, dict):
                        sections.setdefault(section, {}).update(opts)

        def run_sections(raw: Optional[str]):
            if not raw:
                return None
            try:
                return json.loads(raw)
            except (TypeError, ValueError):
                return None

        extra = kwargs.get("extra", None) or {}
        if not isinstance(extra, dict):
            extra = {}
        event_options: dict = {}
        overlay(event_options, extra.get(StarlakeParameters.OPTIONS_PARAMETER.value, None))
        overlay(event_options, run_sections(config.sl_options))
        if event_options:
            metadata.update({
                StarlakeParameters.OPTIONS_PARAMETER.value: MetadataValue.json(event_options),
            })
            declarations: dict = {}
            overlay(declarations, extra.get(StarlakeParameters.OPTIONS_MERGE_PARAMETER.value, None))
            overlay(declarations, run_sections(config.sl_options_merge))
            # a declaration describes a value: only those of the carried keys travel
            event_merge = {
                section: {key: declaration for key, declaration in keys.items() if key in event_options.get(section, {})}
                for section, keys in declarations.items()
            }
            event_merge = {section: keys for section, keys in event_merge.items() if keys}
            if event_merge:
                metadata.update({
                    StarlakeParameters.OPTIONS_MERGE_PARAMETER.value: MetadataValue.json(event_merge),
                })
        tags = kwargs.get("tags", {})
        partition = cls.quote_datetime(partition_key)
        tags.update({
            StarlakeParameters.DATA_INTERVAL_END_PARAMETER.value: partition,
            PARTITION_NAME_TAG: partition,
        })
        if config.previous_logical_datetime:
            tags[StarlakeParameters.DATA_INTERVAL_START_PARAMETER.value] = cls.quote_datetime(config.previous_logical_datetime)
        return AssetMaterialization(
            asset_key=asset_key, 
            description=kwargs.get("description", f"Asset {asset_key.to_user_string()} materialized"),
            metadata=metadata,
            partition=partition_key,
            tags=tags
        )

    @classmethod
    def get_assets(cls, context: OpExecutionContext, config: DagsterLogicalDatetimeConfig, datasets: List[StarlakeDataset], **kwargs) -> List[AssetKey]:
        """Get the assets.

        Args:
            context (OpExecutionContext): The context.
            config (DagsterLogicalDatetimeConfig): The logical datetime config.
            datasets (List[StarlakeDataset]): The datasets.

        Returns:
            List[AssetKey]: The assets.
        """
        return [cls.get_asset(context, config, dataset, **kwargs) for dataset in datasets]

    @classmethod
    def get_materializations(cls, context: OpExecutionContext, config: DagsterLogicalDatetimeConfig, datasets: List[StarlakeDataset], **kwargs) -> List[AssetMaterialization]:
        """Get the asset materializations.

        Args:
            context (OpExecutionContext): The context.
            config (DagsterLogicalDatetimeConfig): The logical datetime config.
            datasets (List[StarlakeDataset]): The datasets.

        Returns:
            List[AssetMaterialization]: The asset materializations.
        """
        return [cls.get_materialization(context, config, dataset, **kwargs) for dataset in datasets]

    @classmethod
    def collect_sl_options(cls, materializations) -> dict:
        """Merge the sl_options sections carried by asset materializations
        (StarlakeParameters.OPTIONS_PARAMETER in their metadata).

        See collect_sl_options_with_merge.

        Returns:
            dict: The merged sections {"all": {...}, "<domain.task>": {...}}.
        """
        return cls.collect_sl_options_with_merge(materializations)[0]

    @classmethod
    def collect_sl_options_with_merge(cls, materializations, superseded=(), accepted=()) -> Tuple[dict, dict]:
        """Merge the sl_options sections carried by asset materializations
        (StarlakeParameters.OPTIONS_PARAMETER in their metadata).

        Merging is fail-loud: the same key carried with different values by two
        materializations raises (conflicting run variables must stop the run,
        not silently pick one), unless a producer declared the key a set of
        values (StarlakeParameters.OPTIONS_MERGE_PARAMETER, policy 'union'),
        which merges the values by union — see ai.starlake.sl_options (issue #158).

        A conflict among the triggering materializations alone keeps its
        message (run them one by one); a conflict that involves an accepted
        materialization names it and asks for a manual run instead (issue
        #168): nothing was coalesced, and the sensor would accept the same
        materialization again.

        Args:
            materializations: An iterable of AssetMaterialization (None entries
                are skipped) — the latest one of each triggering asset.
            superseded: The earlier unconsumed materializations of those
                assets (see superseded_materializations): they add their
                values to the keys declared union only — for any other key,
                the latest materialization of an asset replaces its earlier ones.
            accepted: The EventLogRecords that the sensor's check accepted from
                the event log for the monitored assets without an unconsumed
                materialization (see DagsterPipeline.check_datasets_freshness,
                issue #168): their run variables are merged with the triggering
                ones under the same rules. A record whose sections carry no key
                and that carries no merge declaration is ignored, so without
                run variables on the accepted materializations the result and
                the errors are the same as without them.

        Returns:
            Tuple[dict, dict]: The merged sections {"all": {...}, "<domain.task>": {...}},
            and the merge declarations of their keys, same sections.
        """
        import json

        def sections(metadata: dict, parameter: str):
            value = metadata.get(parameter, None)
            raw = getattr(value, "value", value)  # MetadataValue.json -> dict
            if isinstance(raw, str):
                try:
                    raw = json.loads(raw)
                except (TypeError, ValueError):
                    # left as is: ignored as sl_options, rejected as sl_options_merge
                    pass
            return raw

        def carrier(source, mat) -> tuple:
            metadata = getattr(mat, "metadata", None) or {}
            return (
                source,
                sections(metadata, StarlakeParameters.OPTIONS_PARAMETER.value),
                sections(metadata, StarlakeParameters.OPTIONS_MERGE_PARAMETER.value),
            )

        def carriers(mats) -> list:
            return [carrier(getattr(mat, "asset_key", None), mat) for mat in mats or [] if mat]

        def accepted_carriers(records) -> list:
            result = []
            for record in records or []:
                mat = getattr(record, "asset_materialization", None)
                if not mat:
                    continue
                asset_key = getattr(record, "asset_key", None) or getattr(mat, "asset_key", None)
                uri = asset_key.to_user_string() if hasattr(asset_key, "to_user_string") else asset_key
                storage_id = getattr(record, "storage_id", None)
                source = f"{uri} (materialization {storage_id} accepted by the sensor)" if storage_id is not None else f"{uri} (accepted by the sensor)"
                found = carrier(source, mat)
                if _carries_options(found[1]) or _carries_declarations(found[2]):
                    result.append(found)
            return result

        triggering_origin = "triggering materializations"
        triggering_recovery = (
            f"Conflicting run variables must be run one by one, passing "
            f"{StarlakeParameters.OPTIONS_PARAMETER.value} in the run config."
        )
        triggering = carriers(materializations)
        superseded_carriers = carriers(superseded)
        found_carriers = accepted_carriers(accepted)
        if not found_carriers:
            return merge_sl_options(
                triggering,
                origin=triggering_origin,
                recovery=triggering_recovery,
                superseded=superseded_carriers,
            )
        try:
            return merge_sl_options(
                triggering + found_carriers,
                origin=f"{triggering_origin} and the materializations accepted by the sensor",
                # nothing was coalesced, and the sensor would accept the same
                # materialization again for a run launched the same way
                recovery=f"The triggering materializations and the materializations accepted by the sensor carry "
                         f"different run variables — launch the run manually, passing "
                         f"{StarlakeParameters.OPTIONS_PARAMETER.value} in the run config (a manual run skips the check).",
                superseded=superseded_carriers,
            )
        except ValueError:
            # the triggering materializations may conflict on their own: they
            # keep their own origin and recovery
            merge_sl_options(
                triggering,
                origin=triggering_origin,
                recovery=triggering_recovery,
                superseded=superseded_carriers,
            )
            raise

    # Upper bound of the earlier materializations read per asset by
    # superseded_materializations (a consumer this far behind is past saving).
    SUPERSEDED_MATERIALIZATIONS_LIMIT = 10000

    @classmethod
    def superseded_materializations(cls, context, latest_records: dict, accepted=()) -> List[AssetMaterialization]:
        """The unconsumed materializations of each triggering asset that are
        older than its latest one.

        The pipeline sensor reads the latest materialization of each asset;
        when a producer ran several times since the consumer's last run, the
        earlier runs' values of a key declared union must join the union
        (issue #158). They are only read when a latest materialization, or a
        materialization accepted by the sensor's check (issue #168), carries
        merge declarations, so the sensors of pipelines that declare nothing
        do not query them.

        Args:
            context: The MultiAssetSensorEvaluationContext of the tick.
            latest_records: The latest unconsumed EventLogRecord (or None) per
                monitored AssetKey, as returned by
                context.latest_materialization_records_by_key().
            accepted: The EventLogRecords accepted by the sensor's check for
                the assets without an unconsumed materialization: a merge
                declaration they carry applies to the triggering
                materializations too.

        Returns:
            List[AssetMaterialization]: The earlier materializations, oldest first.
        """
        merge_parameter = StarlakeParameters.OPTIONS_MERGE_PARAMETER.value
        if not any(
            record and merge_parameter in (getattr(record.asset_materialization, "metadata", None) or {})
            for record in list(latest_records.values()) + list(accepted or [])
        ):
            return []
        superseded: List[AssetMaterialization] = []
        for asset_key, latest in latest_records.items():
            if not latest:
                continue
            records = list(context.materialization_records_for_key(asset_key, limit=cls.SUPERSEDED_MATERIALIZATIONS_LIMIT))
            if len(records) >= cls.SUPERSEDED_MATERIALIZATIONS_LIMIT:
                context.log.warning(
                    f"{asset_key.to_user_string()}: more than {cls.SUPERSEDED_MATERIALIZATIONS_LIMIT} unconsumed materializations, "
                    f"only the {cls.SUPERSEDED_MATERIALIZATIONS_LIMIT} oldest and the latest join the {merge_parameter} unions."
                )
            superseded.extend(
                record.asset_materialization for record in records
                if record.storage_id < latest.storage_id and record.asset_materialization
            )
        return superseded

    @classmethod
    def get_sl_options(cls, context: Optional[OpExecutionContext], config: DagsterLogicalDatetimeConfig, name: Optional[str] = None) -> dict:
        """Resolve the runtime starlake --options applying to a node.

        Reads the sections carried by the run (config.sl_options, set by the
        pipeline sensor or manually at launch — falling back to the run tag)
        and merges the 'all' section with the section keyed by the node name
        (precedence: 'all' < task-specific).

        Returns:
            dict: The options to append to the command's --options (appended
            last, they override the static ones — starlake keeps the last
            occurrence of a duplicate key).
        """
        import json
        raw = config.sl_options
        if not raw and context:
            try:
                raw = context.get_tag(StarlakeParameters.OPTIONS_PARAMETER.value)
            except Exception:
                raw = None
        if not raw:
            return {}
        sections = json.loads(raw) if isinstance(raw, str) else raw
        if not isinstance(sections, dict):
            return {}
        options = dict(sections.get("all", {}))
        if name and isinstance(sections.get(name), dict):
            options.update(sections.get(name))
        return options

    @classmethod
    def get_transform_options(cls, context: OpExecutionContext, config: DagsterLogicalDatetimeConfig, params: dict = dict(), **kwargs) -> str:
        """Get the transform options.

        Returns:
            str: The transform options.
        """
        previous_logical_datetime = config.previous_logical_datetime or context.get_tag('previous_logical_datetime')
        logical_datetime: datetime = cls.get_logical_datetime(context, config, **kwargs)
        if previous_logical_datetime and logical_datetime:
            # issue #118 — emit BOTH bounds in sl_timestamp_format (space-free
            # T-form, like the cron branch and the Airflow builder): on
            # cloud_run the argument vector is joined into gcloud's
            # space-separated --args fragment, which would split a
            # space-form value. Raw ISO first (the module's ingestion
            # convention — also keeps fractional seconds parseable, which the
            # tag decode would corrupt); the tag-encoded form
            # (quote_datetime: ' '->T, ':'->'.', '+'->'_') goes through
            # unquote_datetime + a STRICT parse, and anything else fails
            # loudly instead of shipping a corrupted SQL substitution value
            from dateutil import parser
            try:
                previous_datetime = parser.isoparse(previous_logical_datetime)
            except (ValueError, OverflowError):
                try:
                    previous_datetime = datetime.strptime(cls.unquote_datetime(previous_logical_datetime), '%Y-%m-%d %H:%M:%S%z')
                except ValueError as e:
                    raise ValueError(
                        f"get_transform_options: invalid previous_logical_datetime {previous_logical_datetime!r} — "
                        "expected an ISO datetime (e.g. 2026-07-17T00:00:00+0000) or its tag-encoded form"
                    ) from e
            # naive values follow the logical_datetime convention (local time
            # normalized to UTC) — and %z is thereby never empty
            previous_datetime = previous_datetime.astimezone(pytz.timezone('UTC'))
            return f"{StarlakeParameters.DATA_INTERVAL_START_PARAMETER.value}='{previous_datetime.strftime(sl_timestamp_format)}',{StarlakeParameters.DATA_INTERVAL_END_PARAMETER.value}='{logical_datetime.strftime(sl_timestamp_format)}'"
        cron = params.get(StarlakeParameters.CRON_PARAMETER.value, params.get('cron', params.get('cron_expr', None)))
        if cron and (cron.lower().strip() == 'none' or not is_valid_cron(cron)):
            cron = None
        if cron:
            return sl_cron_start_end_dates(cron, logical_datetime)
        else:
            return ''
