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

from __future__ import annotations

from datetime import timedelta, datetime

from typing import Any, Dict, NamedTuple, Optional, List, Union

from ai.starlake.job import StarlakePreLoadStrategy, IStarlakeJob, StarlakeSparkConfig, StarlakeOrchestrator, TaskType

from ai.starlake.airflow.starlake_airflow_options import StarlakeAirflowOptions

from ai.starlake.airflow.starlake_airflow_api import DotDict, StarlakeAirflowApiClient

from ai.starlake.common import MissingEnvironmentVariable, data_cycle_window, get_cron_frequency, is_valid_cron, StarlakeParameters, sl_timestamp_format, most_frequent_crons, scheduled_dates_range, sl_schedule_format

from ai.starlake.job.starlake_job import StarlakeOrchestrator

from ai.starlake.dataset import StarlakeDataset, AbstractEvent

# story 6.12 (issue #122) — pre-load not-ready sentinel pure helpers (core,
# import-light: no SDK / provider imports)
from ai.starlake.sentinel import (
    SENTINEL_SCOPE_TOKEN,
    consume_sentinel,
    substitute_scope,
)

# issue #158 — merge of the sl_options carried by coalesced events (core, import-light)
from ai.starlake.sl_options import merge_sl_options

from ai.starlake.airflow.compat import (
    AirflowSkipException,
    BaseOperator,
    BaseSensorOperator,
    Dataset,
    EmptyOperator,
    PokeReturnValue,
    ShortCircuitOperator,
    TaskGroup,
    get_current_context,
    supports_assets,
    supports_inlet_events,
    xcom_datetime,
    xcom_pull_from_run,
)

from airflow.exceptions import AirflowException

from airflow.models import DagRun, TaskInstance

from ai.starlake.airflow.compat import Context


import logging
import time

import pytz

DEFAULT_POOL:str ="default_pool"

DEFAULT_DAG_ARGS = {
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'max_active_runs': 1,
}

class PreLoadWait(NamedTuple):
    """Resolved pre-load waiting configuration for a cloud execution
    environment (story 6.5, issue #93).

    ``mode`` is ``'deferrable'`` (the native deferrable operator re-submits
    preload via Airflow ``retries``/``retry_delay``) or ``'sensor'`` (a
    reschedule-mode ``BaseSensorOperator`` submits one preload run per poke).
    The four ``pre_load_*`` values are resolved and validated by core
    ``sl_pre_load`` (story 6.2); ``retries``/``retry_delay`` are the deferrable
    mapping of ``timeout``/``poke_interval``.
    """
    mode: str
    poke_interval: int
    timeout: int
    soft_fail: bool
    retries: int
    retry_delay: timedelta

def triggering_datasets_from_events(triggering_dataset_events) -> List[Dataset]:
    """Normalize the triggering-events mapping into the most recent Dataset per
    URI — version-portable (issue #139):

    - Airflow 2 maps URI strings to ``DatasetEvent`` lists;
    - the Airflow 3 task SDK maps ``Asset``/``AssetAlias`` OBJECTS to
      ``AssetEventDagRunReference(Result)`` lists (same extra/timestamp shape).
    """
    triggering_uris = {}
    dataset_uris = {}
    for key, events in (triggering_dataset_events or {}).items():
        uri = getattr(key, "uri", key)
        if not isinstance(events, (list, tuple)):
            continue
        for event in events:
            if type(event).__name__ not in (
                "AssetEvent",
                "DatasetEvent",
                "AssetEventDagRunReference",
                "AssetEventDagRunReferenceResult",
            ):
                continue
            extra = dict(event.extra or {})
            if not extra.get("ts", None):
                extra.update({"ts": event.timestamp})
            ds = Dataset(uri=uri, extra=extra)
            if uri not in triggering_uris:
                triggering_uris[uri] = event
                dataset_uris.update({uri: ds})
            else:
                previous_event = triggering_uris[uri]
                if event.timestamp > previous_event.timestamp:
                    triggering_uris[uri] = event
                    dataset_uris.update({uri: ds})
    return list(dataset_uris.values())

# XCom key under which the start task relays the run variables of the events it
# accepted for the declared datasets that did NOT trigger the run: the tasks only
# receive the triggering events, so sl_options_from_events pulls this XCom and
# merges it with them.
SL_FOUND_OPTIONS_XCOM_KEY = "sl_found_options"

# Param under which an engine hands the explicit scheduled date given to sl_load
# or sl_transform over to the StarlakeDatasetMixin: the task's event is dated
# with it, as its command is (issue #151).
SL_SCHEDULED_DATE_OVERRIDE_PARAM = "sl_scheduled_date_override"

# The number of most recent successful runs before the scheduled date whose
# pushed sl_data_interval_end the start task reads (issue #151).
PREVIOUS_RUNS_CHECKED_LIMIT = 10

# The children of the <task_id>_wait group of an asynchronous Cloud Run or
# Fargate job, named by their role (issue #179): the group already carries the
# job's task id, and repeating it in each child pushed the stat names of long
# load task ids past Airflow's 250-character limit.
ASYNC_SUBMIT_TASK_ID = "submit"
ASYNC_CHECK_COMPLETION_TASK_ID = "check_completion"
ASYNC_COMPLETION_STATUS_TASK_ID = "get_completion_status"

def _carries_options(options: Any) -> bool:
    """Whether a sl_options payload carries at least one key in a section:
    merge_sl_options ignores anything else."""
    return isinstance(options, dict) and any(isinstance(entries, dict) and entries for entries in options.values())

def _carries_declarations(merge: Any) -> bool:
    """Whether a sl_options_merge payload must take part in the merge: it
    declares at least one key, or it is malformed (not a dict of dicts), which
    merge_sl_options rejects, as it does for a triggering event."""
    if merge is None:
        return False
    if not isinstance(merge, dict):
        return True
    return any(not isinstance(entries, dict) or entries for entries in merge.values())

def found_event_options(uri: str, event: Any) -> Optional[dict]:
    """The run variables carried by an event that the start task accepted for a
    declared dataset that did not trigger the run, as the XCom entry relayed to
    the tasks: {"uri": ..., "event_id": ..., "sl_options": {...},
    "sl_options_merge": {...}}. None when there is nothing to relay: no
    sl_options key in any section and no merge declaration, so that a run whose
    accepted events carry no run variables pushes the same XComs as before. The
    entry is converted to plain JSON values: the lookups return DotDict events,
    and the XCom backends of both Airflow majors expect plain dicts and lists."""
    extra = getattr(event, "extra", None) or {}
    if not isinstance(extra, dict):
        return None
    options = extra.get(StarlakeParameters.OPTIONS_PARAMETER.value)
    merge = extra.get(StarlakeParameters.OPTIONS_MERGE_PARAMETER.value)
    if not _carries_options(options) and not _carries_declarations(merge):
        return None
    import json
    return json.loads(json.dumps({
        "uri": uri,
        "event_id": getattr(event, "id", None),
        StarlakeParameters.OPTIONS_PARAMETER.value: options,
        StarlakeParameters.OPTIONS_MERGE_PARAMETER.value: merge,
    }))

def _found_options_carriers(task_instance) -> list:
    """The (source, sections, declarations) carriers of the events the start task
    accepted for the datasets that did not trigger the run, pulled from its
    SL_FOUND_OPTIONS_XCOM_KEY XCom. Empty without a task instance, or when the
    start task pushed nothing: a manual or scheduled run, a run whose datasets
    all triggered it, or accepted events that carry no run variables."""
    if task_instance is None:
        return []
    found = task_instance.xcom_pull(task_ids="start", key=SL_FOUND_OPTIONS_XCOM_KEY)
    carriers = []
    for entry in found or []:
        if not isinstance(entry, dict):
            continue
        uri = entry.get("uri")
        event_id = entry.get("event_id")
        source = f"{uri} (event {event_id} accepted by the start task)" if event_id is not None else f"{uri} (accepted by the start task)"
        carriers.append((
            source,
            entry.get(StarlakeParameters.OPTIONS_PARAMETER.value),
            entry.get(StarlakeParameters.OPTIONS_MERGE_PARAMETER.value),
        ))
    return carriers

def sl_options_from_events(triggering_dataset_events, dag_run=None, name: Optional[str] = None, task_instance=None) -> str:
    """Jinja macro rendering the runtime starlake --options fragment carried by the
    triggering dataset events (StarlakeParameters.OPTIONS_PARAMETER in the event
    extra, as a dict of sections: {"all": {key: value}, "<domain.task>": {key: value}}).
    The 'all' section applies to every transformation of the triggered pipeline; the
    section keyed by the transformation name only to that one. The fragment is
    appended last to the command's --options, whose duplicate keys are resolved
    last-wins by starlake — hence the precedence: static options < 'all' < task-specific.
    With a task_instance (the template passes `ti`), the events that the start
    task accepted for the declared datasets that did not trigger the run (its
    SL_FOUND_OPTIONS_XCOM_KEY XCom) carry their run variables too: under the ANY
    triggering strategy, the run triggered by the last dataset to arrive passes
    the start task thanks to the earlier events it finds, and its tasks need the
    variables of those events as well.
    Merging is fail-loud: the same key carried with different values by coalesced
    events, or by a triggering event and an accepted one, raises (conflicting run
    variables must stop the run, not silently pick one), unless a producer
    declared the key a set of values in the event extra
    (StarlakeParameters.OPTIONS_MERGE_PARAMETER, policy 'union'), which merges the
    values by union — see ai.starlake.sl_options (issue #158). A conflict among
    the coalesced triggering events alone keeps its message (re-trigger the runs
    one by one); a conflict that involves an accepted event asks for a manual run
    instead, since nothing was coalesced and clearing the run would accept the
    same event again.
    dag_run.conf[StarlakeParameters.OPTIONS_PARAMETER] overrides events — the
    manual-recovery escape hatch (a manual run skips the start task's check, so
    it relays no accepted event). Returns 'key=value[,key=value...]', or
    'sl_options_applied=0' when nothing applies (never empty, so the fragment is
    always a valid --options token)."""
    carriers = []
    for uri, events in (triggering_dataset_events or {}).items():
        for event in events or []:
            extra = getattr(event, "extra", None) or {}
            carriers.append((
                getattr(uri, "uri", uri),
                extra.get(StarlakeParameters.OPTIONS_PARAMETER.value),
                extra.get(StarlakeParameters.OPTIONS_MERGE_PARAMETER.value),
            ))
    triggering_origin = "triggering dataset events"
    triggering_recovery = (
        f"Coalesced events carry different run variables — re-trigger the runs one by one, "
        f"passing dag_run.conf['{StarlakeParameters.OPTIONS_PARAMETER.value}']."
    )
    found_carriers = _found_options_carriers(task_instance)
    try:
        if found_carriers:
            sections, _ = merge_sl_options(
                carriers + found_carriers,
                origin=f"{triggering_origin} and the events accepted by the start task",
                # nothing was coalesced, and clearing the run would accept
                # the same event again
                recovery=f"The triggering events and the events accepted by the start task carry different run "
                         f"variables — run the DAG manually, passing dag_run.conf"
                         f"['{StarlakeParameters.OPTIONS_PARAMETER.value}'] (a manual run skips the check).",
            )
        else:
            sections, _ = merge_sl_options(carriers, origin=triggering_origin, recovery=triggering_recovery)
    except ValueError as e:
        if found_carriers:
            # the coalesced triggering events may conflict on their own: they
            # keep their own origin and recovery
            try:
                merge_sl_options(carriers, origin=triggering_origin, recovery=triggering_recovery)
            except ValueError as triggering_error:
                raise AirflowException(str(triggering_error)) from triggering_error
        raise AirflowException(str(e)) from e
    conf = getattr(dag_run, "conf", None) or {}
    conf_sections = conf.get(StarlakeParameters.OPTIONS_PARAMETER.value) or {}
    if isinstance(conf_sections, dict):
        for section, opts in conf_sections.items():
            if isinstance(opts, dict):
                sections.setdefault(section, {}).update(opts)
    options = dict(sections.get("all", {}))
    if name:
        options.update(sections.get(name, {}))
    if not options:
        return "sl_options_applied=0"
    return ",".join(f"{key}={value}" for key, value in options.items())

class AirflowDataset(AbstractEvent[Dataset]):
    @classmethod
    def to_event(cls, dataset: StarlakeDataset, source: Optional[str] = None) -> Dataset:
        extra = {
            StarlakeParameters.URI_PARAMETER.value: dataset.uri,
            StarlakeParameters.CRON_PARAMETER.value: dataset.cron,
            StarlakeParameters.FRESHNESS_PARAMETER.value: dataset.freshness,
        }
        if source:
            extra["source"] = source
        return Dataset(uri=dataset.uri, extra=extra)

class StarlakeAirflowJob(IStarlakeJob[BaseOperator, Dataset], StarlakeAirflowOptions, AirflowDataset):
    """
    Starlake Airflow 3 Job Operator.

    This operator handles the execution of Starlake jobs within Airflow 3.
    It supports:
    - Automatic dataset/asset awareness: It can check if input datasets (Assets) are fresh enough before running.
    - Data Cycle management: Verification of data dependencies (acks/nacks).
    - Execution of Starlake commands (extract, load, transform).
    """
    ui_color = '#7c7287'
    def __init__(self, filename: Optional[str] = None, module_name: Optional[str] = None, pre_load_strategy: Union[StarlakePreLoadStrategy, str, None] = None, options: dict = {}, **kwargs) -> None:
        """Overrides IStarlakeJob.__init__()
        Args:
            pre_load_strategy (Union[StarlakePreLoadStrategy, str, None]): The pre-load strategy to use.
            options (dict): The options to use.
        """
        super().__init__(filename, module_name, pre_load_strategy=pre_load_strategy, options=options, **kwargs)
        self.pool = str(__class__.get_context_var(var_name='default_pool', default_value=DEFAULT_POOL, options=self.options))
        self.outlets: List[Dataset] = kwargs.get('outlets', [])
        # set end_date
        import re
        pattern = re.compile(r'\d{4}-\d{2}-\d{2}')
        try:
            ed = __class__.get_context_var(var_name='end_date', options=self.options)
        except MissingEnvironmentVariable:
            ed = ""
        if pattern.fullmatch(ed):
            self.__end_date = datetime.strptime(ed, '%Y-%m-%d').astimezone(pytz.timezone(self.timezone))
        else:
            self.__end_date = None
        # set max_active_runs
        self.__max_active_runs = int(__class__.get_context_var(var_name='max_active_runs', default_value="3", options=self.options))

    def __api_client_option(self, var_name: str, default: Optional[str] = None) -> Optional[str]:
        """An optional Airflow REST client setting: the instance to query, the
        connection holding its credentials, the way to authenticate against it.
        Unset means "let the client decide from airflow.cfg, the connection and
        the host".

        Resolved when the client is built — that is, in the worker running the
        start task — and never at DAG parse: the variable store answers over
        the execution API on Airflow 3, and no DAG needs regenerating for a
        deployment to change its mind. A default value would shadow that store
        entirely, since get_context_var stops at the first of options, default,
        variable, environment that answers.
        """
        try:
            return str(__class__.get_context_var(var_name=var_name, options=self.options)) or default
        except MissingEnvironmentVariable:
            return default

    @property
    def airflow_api_conn_id(self) -> str:
        return self.__api_client_option('airflow_api_conn_id', "airflow_api")

    @property
    def airflow_api_base_url(self) -> Optional[str]:
        return self.__api_client_option('airflow_api_base_url')

    @property
    def airflow_api_auth(self) -> Optional[str]:
        return self.__api_client_option('airflow_api_auth')

    @property
    def end_date(self) -> Optional[datetime]:
        """Get the end date value."""
        return self.__end_date

    @property
    def max_active_runs(self) -> int:
        """Get maximum active DAG execution runs"""
        return self.__max_active_runs

    @classmethod
    def sl_orchestrator(cls) -> Union[StarlakeOrchestrator, str]:
        return StarlakeOrchestrator.AIRFLOW

    @staticmethod
    def scheduled_date_params(params: dict, scheduled_date: Optional[str]) -> dict:
        """The params of a LOAD or TRANSFORM task given an explicit
        scheduled date (``sl_load``/``sl_transform(scheduled_date=...)``, e.g.
        a per-run file date pulled from an XCom): the StarlakeDatasetMixin
        dates the task's event with it, as its ``--scheduledDate`` is, so that
        the date a downstream start task correlates on is the date the command
        ran with (issue #151). A copy: the caller's params are left as they
        are."""
        if not scheduled_date:
            return params
        return {**params, SL_SCHEDULED_DATE_OVERRIDE_PARAM: scheduled_date}

    def sl_import(self, task_id: str, domain: str, tables: set=set(), **kwargs) -> BaseOperator:
        """Overrides IStarlakeJob.sl_import()
        Generate the Airflow task that will run the starlake `import` command.

        Args:
            task_id (str): The optional task id ({domain}_import by default).
            domain (str): The required domain to import.
            tables (set): The optional tables to import.

        Returns:
            BaseOperator: The Airflow task.
        """
        kwargs.update({'doc': kwargs.get('doc', f'Import tables {",".join(list(tables or []))} within {domain}.')})
        kwargs.update({'pool': kwargs.get('pool', self.pool)})
        return super().sl_import(task_id=task_id, domain=domain, tables=tables, **kwargs)

    def start_op(self, task_id: str, scheduled: bool, not_scheduled_datasets: Optional[List[StarlakeDataset]], least_frequent_datasets: Optional[List[StarlakeDataset]], most_frequent_datasets: Optional[List[StarlakeDataset]], **kwargs) -> Optional[BaseOperator]:
        """Overrides IStarlakeJob.start_op()
        It represents the first task of a pipeline, it will define the optional condition that may trigger the DAG.
        Args:
            task_id (str): The required task id.
            scheduled (bool): whether the dag is scheduled or not.
            not_scheduled_datasets (Optional[List[StarlakeDataset]]): The optional not scheduled datasets.
            least_frequent_datasets (Optional[List[StarlakeDataset]]): The optional least frequent datasets.
            most_frequent_datasets (Optional[List[StarlakeDataset]]): The optional most frequent datasets.
        Returns:
            Optional[BaseOperator]: The optional Airflow task.
        """
        if not scheduled:
            datasets: List[Dataset] = []
            datasets += list(map(lambda dataset: self.to_event(dataset=dataset), not_scheduled_datasets or []))
            datasets += list(map(lambda dataset: self.to_event(dataset=dataset), least_frequent_datasets or []))
            datasets += list(map(lambda dataset: self.to_event(dataset=dataset), most_frequent_datasets or []))

            dag_id = kwargs.get('dag_id', None)
            if not dag_id:
                dag_id = self.source

            # an AWARE minimum: comparing a naive datetime.min with an aware
            # scheduled date raises TypeError (issue #150)
            MIN_UTC = datetime.min.replace(tzinfo=pytz.UTC)

            def get_scheduled_datetime(dataset: Dataset, strict: bool = True) -> Optional[datetime]:
                extra = dataset.extra or {}
                scheduled_date = extra.get(StarlakeParameters.SCHEDULED_DATE_PARAMETER.value, extra.get('scheduled_date', None))
                if not scheduled_date:
                    # for backward compatibility
                    from urllib.parse import urlparse, parse_qs
                    parsed_url = urlparse(dataset.uri)
                    query_string = parsed_url.query
                    params = parse_qs(query_string)
                    scheduled_dates = params.get(StarlakeParameters.SCHEDULED_DATE_PARAMETER.value, params.get('sl_schedule', None))
                    if scheduled_dates:
                        try:
                            scheduled_date = scheduled_dates[-1]
                            return datetime.strptime(scheduled_date, sl_schedule_format).replace(tzinfo=pytz.timezone('UTC'))
                        except Exception:
                            scheduled_date = None
                if scheduled_date:
                    from dateutil import parser
                    try:
                        return parser.isoparse(scheduled_date).astimezone(pytz.timezone('UTC'))
                    except (ValueError, OverflowError, TypeError) as e:
                        if strict:
                            raise
                        # an event that belongs to no schedule is retained by
                        # its presence: a foreign producer's unreadable date
                        # must not fail the check (issue #150)
                        print(f"Dataset {dataset.uri} carries an unreadable {StarlakeParameters.SCHEDULED_DATE_PARAMETER.value} '{scheduled_date}' ({e}): it is treated as absent")
                        return None
                else:
                    print(f"Dataset {dataset.uri} has no scheduled date in its extra data. Please ensure that the dataset has a '{StarlakeParameters.SCHEDULED_DATE_PARAMETER.value}' key in its extra data.")
                    return None

            def get_triggering_datasets(context: Context = None) -> List[Dataset]:
                if not context:
                    context = get_current_context()

                ti = context["task_instance"]
                template_ctx = ti.get_template_context()

                # Airflow 3.x: triggering_asset_events / Airflow 2.4+: triggering_dataset_events
                triggering_dataset_events = []
                if "triggering_asset_events" in template_ctx:
                    triggering_dataset_events = template_ctx["triggering_asset_events"]
                elif "triggering_dataset_events" in template_ctx:
                    triggering_dataset_events = template_ctx["triggering_dataset_events"]

                if not triggering_dataset_events:
                    # No triggering assets
                    return []

                return triggering_datasets_from_events(triggering_dataset_events)

            def find_previous_dag_runs_api(
                    dag,
                    client: StarlakeAirflowApiClient,
                    scheduled_date: datetime,
                    at_scheduled_date: bool = False,
            ) -> List[DotDict]:
                """
                Find previous successful DagRuns for the current DAG, excluding runs
                where at least one leaf task is SKIPPED.

                Executed as a single anti-join query against the Airflow 2 metadata
                database, or composed from the paginated REST primitives otherwise
                (see StarlakeAirflowApiClient.find_previous_dag_runs).
                """
                leaf_task_ids = [task.task_id for task in dag.leaves]
                logging.info("Leaf tasks to check: [%s]", ",".join(leaf_task_ids))
                return client.find_previous_dag_runs(
                    dag_id,
                    scheduled_date,
                    leaf_task_ids,
                    at_scheduled_date=at_scheduled_date,
                )



            def find_scheduled_events_api(
                    client: StarlakeAirflowApiClient,
                    uri: str,
                    scheduled_date_gt: datetime,
                    scheduled_date_lte: datetime,
                    published_lte: datetime,
            ) -> List[tuple]:
                """
                The events for ``uri`` whose OWN sl_scheduled_date falls in
                (scheduled_date_gt, scheduled_date_lte], as (event, scheduled
                date) pairs sorted by (scheduled date, publication time, id)
                ascending: the last pair is the event to retain.

                The correlation key is the date the framework writes into
                every event, never the producing run's data interval (issue
                #151): a producer triggered without a logical date (a
                TriggerDagRunOperator, a manual run) has no data interval on
                Airflow 3 and its run_after follows the tick its event
                carries, and a scheduled producer may run on another schedule
                than the cron its events carry (a deadline run publishing the
                06:00 tick at 18:00).

                The events are fetched by publication time and their
                scheduled dates are compared here: neither the metadata
                database nor the REST APIs filter on an event's extra. The
                fetch ends at ``published_lte``, this run's trigger time, and
                starts one window length before the window: an event is
                normally published after its sl_scheduled_date, but one dated
                ahead of its publication (a manual run given a future logical
                date, clock skew between the scheduler and the API server) is
                compared too, and only events published well before the window
                are left out. Replaying an old date reads every event published
                since that date, with no "most recent events" cut.

                An event that carries Starlake's keys but an unreadable
                sl_scheduled_date fails the check, as it did before: it is
                not silently ignored. A foreign producer's unreadable date only
                removes its event from the candidates.
                """
                published_gt = scheduled_date_gt - (scheduled_date_lte - scheduled_date_gt)
                events = client.find_dataset_events_published(uri, published_lte, timestamp_gt=published_gt)
                candidates = []
                undated = 0
                for event in events:
                    extra = event.extra or (event.get("dataset") or {}).get("extra") or {}
                    starlake_event = StarlakeParameters.URI_PARAMETER.value in extra
                    try:
                        scheduled_datetime = get_scheduled_datetime(Dataset(uri=uri, extra=extra), strict=starlake_event)
                    except (ValueError, OverflowError, TypeError) as e:
                        raise AirflowException(
                            f"The dataset event {event.get('id')} of {uri} carries an unreadable "
                            f"{StarlakeParameters.SCHEDULED_DATE_PARAMETER.value} "
                            f"{extra.get(StarlakeParameters.SCHEDULED_DATE_PARAMETER.value)!r}: {e}"
                        ) from e
                    if scheduled_datetime is None:
                        undated += 1
                    elif scheduled_date_gt < scheduled_datetime <= scheduled_date_lte:
                        candidates.append((event, scheduled_datetime))
                candidates.sort(key=lambda candidate: (
                    candidate[1],
                    ts_as_datetime(candidate[0].get("timestamp")) or MIN_UTC,
                    candidate[0].get("id") or 0,
                ))
                print(
                    f"{len(events)} event(s) for {uri} published within ({published_gt}, {published_lte}], "
                    f"{len(candidates)} with a scheduled date within ({scheduled_date_gt}, {scheduled_date_lte}]"
                    + (f", {undated} without a readable scheduled date" if undated else "")
                )
                return candidates

            def find_dataset_events_published_api(
                    client: StarlakeAirflowApiClient,
                    uri: str,
                    timestamp_lte: datetime,
                    timestamp_gt: Optional[datetime] = None,
                    timestamp_gte: Optional[datetime] = None,
            ) -> List[DotDict]:
                """
                Dataset/asset events for ``uri`` PUBLISHED in the window —
                bounded on each event's own timestamp, never on its producing
                run — sorted by (timestamp, id) ascending, each with the dataset
                attached (see StarlakeAirflowApiClient.find_dataset_events_published).

                The lookup of the datasets that belong to no schedule: their
                producing runs may have no data interval (Airflow 3), while
                every event carries its publication time (issue #150).
                """
                lower = timestamp_gt if timestamp_gt is not None else timestamp_gte
                logging.info(
                    "Finding dataset events for %s published within %s%s, %s]",
                    uri,
                    "(" if timestamp_gt is not None else "[",
                    lower.isoformat() if lower is not None else "-inf",
                    timestamp_lte.isoformat(),
                )
                events = client.find_dataset_events_published(
                    uri,
                    timestamp_lte,
                    timestamp_gt=timestamp_gt,
                    timestamp_gte=timestamp_gte,
                )
                logging.info("Returning %d published events for uri=%s", len(events), uri)
                return events

            def ts_as_datetime(ts: Any) -> Optional[datetime]:
                if ts is None:
                    # a DagRun payload may carry no timestamp at all — an
                    # Airflow 2 metadata row predating data intervals, or a run
                    # whose start_date is not set. Returning None lets each
                    # caller apply its own fallback (the DAG start date for the
                    # previous run, skipping the min-interval guard for the last
                    # one) instead of failing on str(None) reaching the ISO
                    # parser (issue #145)
                    return None
                if isinstance(ts, datetime):
                    return ts
                else:
                    from dateutil import parser
                    import pytz
                    return parser.isoparse(str(ts)).astimezone(pytz.timezone('UTC'))

            def run_trigger_time(run: Any) -> Optional[datetime]:
                """The instant a run was triggered: run_after on Airflow 3 (an
                asset-triggered run's queue time, a manual run's trigger
                instant), the logical date on Airflow 2 (a dataset-triggered
                run's queue time). Non-nullable on both majors and never moved
                by a clear, unlike start_date (issue #150)."""
                if run is None:
                    return None
                return ts_as_datetime(
                    getattr(run, "run_after", None)          # Airflow 3 payload / task SDK DagRun
                    or getattr(run, "execution_date", None)  # Airflow 2 DagRun, database and v1 payloads
                    or getattr(run, "logical_date", None)
                )

            def previous_run_checked_end(run: Any, context: Context, scheduled_date: datetime) -> Optional[datetime]:
                """The sl_data_interval_end the start task of a previous run
                pushed: the greatest sl_scheduled_date of the events it
                accepted, or its own start date when none of them was dated.
                It is framework-owned data, unlike the run's data interval,
                which Airflow 3 asset-triggered and manual runs do not have
                (run_after, a trigger time, stands in for it) (issue #151).

                None when the run pushed none (a manual run skips the check),
                when the value is not a date, or when it is not before this
                run's scheduled date (the run would then not precede this one).
                Raises when the XCom cannot be read at all."""
                run_id = getattr(run, "run_id", None) or getattr(run, "dag_run_id", None)
                if not run_id:
                    return None
                key = StarlakeParameters.DATA_INTERVAL_END_PARAMETER.value
                value = xcom_pull_from_run(context, dag_id=getattr(run, "dag_id", None) or dag_id, run_id=run_id, task_id="start", key=key)
                if value is None:
                    return None
                if isinstance(value, datetime):
                    checked_end = value
                elif isinstance(value, str):
                    from dateutil import parser
                    try:
                        checked_end = parser.isoparse(value)
                    except (ValueError, OverflowError) as e:
                        logging.warning("The %s XCom of the previous run %s is not a date (%r, %s)", key, run_id, value, e)
                        return None
                else:
                    logging.warning("The %s XCom of the previous run %s is not a date (%r)", key, run_id, value)
                    return None
                # an offset-less value is read as UTC, never as the worker's
                # local time
                if checked_end.tzinfo is None:
                    checked_end = checked_end.replace(tzinfo=pytz.UTC)
                checked_end = checked_end.astimezone(pytz.UTC)
                if checked_end >= scheduled_date:
                    logging.warning("The previous run %s checked datasets up to %s, not before the scheduled date %s: it is ignored", run_id, checked_end, scheduled_date)
                    return None
                return checked_end

            def previous_runs_checked_end(runs: List[Any], context: Context, scheduled_date: datetime, client: Any) -> tuple:
                """The greatest sl_data_interval_end pushed by the start tasks
                of the most recent successful runs before the scheduled date
                (at most PREVIOUS_RUNS_CHECKED_LIMIT), with the run that
                pushed it; (None, None) when none of them pushed one.

                The most recent run alone is not enough (issue #151): the
                previous runs are ordered by data_interval_end, a trigger time
                on Airflow 3, so the most recently triggered run may be a
                replay of an old date, whose interval end would move the
                interval start back, or a manual run, which pushed none.

                On Airflow 2 the XComs are read from the metadata database:
                they are not read when the client found it unreachable, and the
                runs' data interval ends, logical dates there, stand in."""
                if not supports_assets() and not getattr(client, "db_available", True):
                    logging.info("The metadata database is not reachable: the XComs of the previous runs are not read")
                    return None, None
                greatest, greatest_run = None, None
                for run in runs[:PREVIOUS_RUNS_CHECKED_LIMIT]:
                    try:
                        checked_end = previous_run_checked_end(run, context, scheduled_date)
                    except Exception as e:
                        # a read that fails once fails for every run
                        logging.warning("The XComs of the previous runs cannot be read (%s): the data interval end is used instead", e)
                        return None, None
                    if checked_end is not None and (greatest is None or checked_end > greatest):
                        greatest, greatest_run = checked_end, run
                return greatest, greatest_run

            def check_datasets(scheduled_date: datetime, datasets: List[Dataset], ts: datetime, context: Context, triggering_uris: Optional[set] = None) -> bool:
                from croniter import croniter
                triggering_uris = set(triggering_uris or ())
                # the upper bound of every lookup by publication time (issues
                # #150, #151): this run's trigger — unlike its start date (ts),
                # a clear never moves it, and an event published after it has
                # queued the next run
                upper_published: datetime = run_trigger_time(context.get("dag_run")) or ts
                previous_published: Optional[datetime] = None
                # We start by initializing the result to True (datasets are present)
                # We will set it to False if any required dataset is missing.
                dataset_res = True

                # We also track if we found at least one dataset event if checked via API
                found_at_least_one = False

                # the run variables of the events accepted for the declared
                # datasets that did not trigger the run: the tasks only receive
                # the triggering events, so these are relayed to them through
                # an XCom that sl_options_from_events merges in
                found_options: List[dict] = []

                def accept_options(uri: str, event: Any) -> None:
                    if uri in triggering_uris:
                        # the options of a triggering dataset already reach
                        # the tasks through the triggering events
                        return
                    entry = found_event_options(uri, event)
                    if entry is not None:
                        found_options.append(entry)

                # Iterate over all datasets that this job depends on
                missing_datasets = []
                max_scheduled_date = scheduled_date

                previous_dag_checked: Optional[datetime] = None
                last_dag_checked: Optional[datetime] = None
                last_dag_ts: Optional[datetime] = None

                dag = context["dag"]
                client = StarlakeAirflowApiClient(
                    conn_id=self.airflow_api_conn_id,
                    base_url=self.airflow_api_base_url,
                    auth=self.airflow_api_auth,
                )

                # we look for the first succeeded dag run before the scheduled date
                __dag_runs = find_previous_dag_runs_api(dag=dag, client=client, scheduled_date=scheduled_date, at_scheduled_date=False)

                if __dag_runs and len(__dag_runs) > 0:
                    # we take the first dag run before the scheduled date
                    __dag_run = __dag_runs[0]
                    # what the start tasks of the recent runs accepted, else
                    # that run's data interval end (issue #151)
                    previous_dag_checked, checked_run = previous_runs_checked_end(__dag_runs, context, scheduled_date, client)
                    if previous_dag_checked is not None:
                        checked_run_id = getattr(checked_run, "run_id", None) or getattr(checked_run, "dag_run_id", None)
                        checked_source = f"the sl_data_interval_end the start task of {checked_run_id} pushed"
                    else:
                        previous_dag_checked = ts_as_datetime(__dag_run.data_interval_end)
                        checked_source = "its data interval end"
                    previous_published = run_trigger_time(__dag_run) or ts_as_datetime(getattr(__dag_run, "start_date", None))
                    print(f"Found previous succeeded dag run {__dag_run.dag_id} with scheduled date {previous_dag_checked} ({checked_source}), start date {__dag_run.start_date} and trigger time {previous_published}")

                __dag_runs = find_previous_dag_runs_api(dag=dag, client=client, scheduled_date=scheduled_date, at_scheduled_date=True)
                if __dag_runs and len(__dag_runs) > 0:
                    # we take the first dag run before the scheduled date
                    __dag_run = __dag_runs[0]
                    last_dag_checked = ts_as_datetime(__dag_run.data_interval_end)
                    last_dag_ts = ts_as_datetime(__dag_run.start_date)
                    print(f"Found last succeeded dag run {__dag_run.dag_id} with scheduled date {last_dag_checked} and start date {last_dag_ts}")

                if not previous_dag_checked:
                    # if the dag never run successfuly,
                    # we set the previous dag checked to the start date of the dag
                    # (falling back to the current start date if the dag has none,
                    # so the checked window stays a datetime)
                    previous_dag_checked = dag.start_date or ts
                    print(f"No previous succeeded dag run found, we set the previous dag checked to the start date of the dag {previous_dag_checked}")

                if not previous_published:
                    previous_published = previous_dag_checked
                print(f"Non-scheduled datasets that did not trigger this run are looked up by publication time within ({previous_published}, {upper_published}]")

                if last_dag_ts and last_dag_checked:
                    if last_dag_checked.strftime(sl_timestamp_format) == scheduled_date.strftime(sl_timestamp_format):
                        diff: timedelta = ts - last_dag_ts
                        if diff.total_seconds() <= self.min_timedelta_between_runs:
                            # we just run successfuly this dag, we should skip the current execution
                            print(f"The last succeeded dag run with scheduled date {last_dag_checked} started less than {self.min_timedelta_between_runs} seconds ago ({diff.seconds} seconds)... The current DAG execution at {ts.strftime(sl_timestamp_format)} will be skipped")
                            return False
                        else:
                            print(f"The last succeeded dag run with scheduled date {last_dag_checked} started more than {self.min_timedelta_between_runs} seconds ago ({diff.seconds} seconds)...")
                    else:
                        print(f"The last succeeded dag run with scheduled date {last_dag_checked} started at {last_dag_ts.strftime(sl_timestamp_format)}...")
                elif __dag_runs:
                    # a run without a scheduled date or a start date cannot be
                    # compared: say so rather than silently dropping the
                    # min_timedelta_between_runs guard
                    logging.warning("The last succeeded dag run has no scheduled date or no start date; the minimum delay between runs is not enforced for this execution")

                data_cycle_freshness = None
                if self.data_cycle:
                    # the freshness of the data cycle is the time delta between 2 iterations of its schedule,
                    # measured around the anchor, never from the wall clock (issue #183)
                    data_cycle_freshness = get_cron_frequency(self.data_cycle, scheduled_date)

                print(f"Start date is {ts.strftime(sl_timestamp_format)} and scheduled date is {scheduled_date.strftime(sl_timestamp_format)}")

                # we retrieve the most frequent cron(s), measured around the
                # anchor: from the wall clock, a weekday schedule was most
                # frequent or not depending on when the start task ran, and so
                # was the window of its events (issue #183)
                all_crons = set()
                most_frequent = set()
                for dataset in datasets:
                    extra = dataset.extra or {}
                    cron = extra.get(StarlakeParameters.CRON_PARAMETER.value, None)
                    if cron:
                        all_crons.add(cron)
                if all_crons and len(all_crons) > 0:
                    most_frequent = set(most_frequent_crons(all_crons, scheduled_date))

                # we check the datasets
                for dataset in datasets:
                    extra = dataset.extra or {}
                    original_cron = extra.get(StarlakeParameters.CRON_PARAMETER.value, None)
                    if dataset.uri in triggering_uris and not (original_cron and is_valid_cron(original_cron)):
                        # the triggering event declares no schedule: it
                        # correlates with no cron boundary — nor with the data
                        # cycle — and its presence among the triggering events
                        # is the whole test (issue #150)
                        scheduled_datetime = get_scheduled_datetime(dataset, strict=False)
                        print(f"Triggering dataset {dataset.uri} declares no schedule: its triggering event (scheduled date {scheduled_datetime}) is retained")
                        if scheduled_datetime and scheduled_datetime > max_scheduled_date:
                            max_scheduled_date = scheduled_datetime
                        continue
                    cron = original_cron or self.data_cycle
                    scheduled = cron and is_valid_cron(cron)
                    freshness = int(extra.get(StarlakeParameters.FRESHNESS_PARAMETER.value, 0))
                    optional = False
                    beyond_data_cycle_allowed = False
                    # issue #167 — data-cycle mode: with a declared data cycle,
                    # a dependency that fires in every period of it delivers
                    # its data over the period; its events are admitted from
                    # the start of the period that holds the anchor, never
                    # earlier, so neither optional nor beyond_data_cycle apply
                    # to it. Any other dependency keeps its own schedule window
                    # (dataset mode)
                    data_cycle_mode = self.data_cycle_mode(original_cron)
                    if data_cycle_freshness and not data_cycle_mode:
                        original_scheduled = original_cron and is_valid_cron(original_cron)
                        if self.optional_dataset_enabled:
                            # we check if the dataset is optional by comparing its freshness with that of the data cycle
                            # the freshness of a scheduled dataset is the time delta between 2 iterations of its schedule
                            # the freshness of a non scheduled dataset is defined by its freshness parameter
                            optional = (original_scheduled and abs(data_cycle_freshness.total_seconds()) < abs(get_cron_frequency(original_cron, scheduled_date).total_seconds())) or (not original_scheduled and abs(data_cycle_freshness.total_seconds()) < freshness)
                        if self.beyond_data_cycle_enabled:
                            # we check if the dataset scheduled date is allowed to be beyond the data cycle by comparing its freshness with that of the data cycle
                            beyond_data_cycle_allowed = (original_scheduled and abs(data_cycle_freshness.total_seconds()) < abs(get_cron_frequency(original_cron, scheduled_date).total_seconds() + freshness)) or (not original_scheduled and abs(data_cycle_freshness.total_seconds()) < freshness)
                    found = False
                    if optional:
                        print(f"Dataset {dataset.uri} is optional, we skip it")
                        continue
                    elif scheduled:
                        if data_cycle_mode:
                            # the window ends at the anchor, which no triggering
                            # event exceeds; freshness widens it on neither side
                            scheduled_date_to_check_min, scheduled_date_to_check_max = data_cycle_window(self.data_cycle, scheduled_date)
                            print(f"Dataset {dataset.uri} fires in every period of the data cycle {self.data_cycle}: its events are admitted within ({scheduled_date_to_check_min}, {scheduled_date_to_check_max}]")
                        else:
                            if not cron in most_frequent or cron.startswith('0 0') or get_cron_frequency(cron, scheduled_date).days == 0:
                                dates_range = scheduled_dates_range(cron, scheduled_date)
                            else:
                                # a most frequent cron waits for its tick of
                                # the anchor's day, even a later one; without a
                                # tick that day (a weekday schedule on a
                                # weekend), its window runs from the period of
                                # its latest tick up to the anchor, instead of
                                # ending at a tick whose event does not exist
                                # yet (issue #177). It ends at the anchor, not
                                # at that tick: an event dated off the ticks,
                                # by an override or by its publication for a
                                # dataset scheduled by the data cycle, still
                                # counts on the day off
                                anchor_day = scheduled_date.replace(hour=0, minute=0, second=0, microsecond=0)
                                tick_of_the_day = croniter(cron, anchor_day).get_next(datetime)
                                if tick_of_the_day < anchor_day + timedelta(days=1):
                                    dates_range = scheduled_dates_range(cron, tick_of_the_day)
                                else:
                                    dates_range = (scheduled_dates_range(cron, scheduled_date)[0], scheduled_date)
                            scheduled_date_to_check_min = dates_range[0]
                            scheduled_date_to_check_max = dates_range[1]
                            if not original_cron and previous_dag_checked > scheduled_date_to_check_min:
                                scheduled_date_to_check_min = previous_dag_checked
                            if beyond_data_cycle_allowed:
                                scheduled_date_to_check_min = scheduled_date_to_check_min - timedelta(seconds=freshness)
                                scheduled_date_to_check_max = scheduled_date_to_check_max + timedelta(seconds=freshness)
                        scheduled_datetime = get_scheduled_datetime(dataset)
                        if scheduled_datetime:
                            # we check if the scheduled datetime is between the scheduled date to check min and max
                            if scheduled_date_to_check_min >= scheduled_datetime or scheduled_datetime > scheduled_date_to_check_max:
                                # we will check within the inlet events
                                print(f"Triggering dataset {dataset.uri} with scheduled datetime {scheduled_datetime} not between {scheduled_date_to_check_min} and {scheduled_date_to_check_max}")
                            else:
                                found = True
                                print(f"Found trigerring dataset {dataset.uri} with scheduled datetime {scheduled_datetime} between {scheduled_date_to_check_min} and {scheduled_date_to_check_max}")
                                if scheduled_datetime > max_scheduled_date:
                                    max_scheduled_date = scheduled_datetime
                        if not found:
                            # the events correlated on their own scheduled
                            # date (issue #151); the greatest one is retained,
                            # its latest publication on a tie
                            candidates = find_scheduled_events_api(
                                client=client,
                                uri=dataset.uri,
                                scheduled_date_gt=scheduled_date_to_check_min,
                                scheduled_date_lte=scheduled_date_to_check_max,
                                published_lte=upper_published,
                            )
                            if candidates:
                                event, scheduled_datetime = candidates[-1]
                                found = True
                                print(f"Dataset event {event.id} for {dataset.uri} with scheduled datetime {scheduled_datetime} between {scheduled_date_to_check_min} and {scheduled_date_to_check_max} found (published at {event.timestamp})")
                                accept_options(dataset.uri, event)
                                if scheduled_datetime > max_scheduled_date:
                                    max_scheduled_date = scheduled_datetime
                            else:
                                missing_datasets.append(dataset)
                    else:
                        # a dependency that did not trigger the run and belongs
                        # to no schedule: its producing run may have no data
                        # interval (Airflow 3) and its event no logical date
                        # worth reasoning about — the only ordering is its
                        # publication. Retain the most recently published
                        # event since the previous successful run's trigger, up
                        # to this run's trigger (issue #150)
                        events = find_dataset_events_published_api(client=client, uri=dataset.uri, timestamp_lte=upper_published, timestamp_gt=previous_published)
                        if events:
                            event = events[-1]
                            event_extra = event.extra or (event.get("dataset") or {}).get("extra") or dataset.extra or {}
                            scheduled_datetime = get_scheduled_datetime(Dataset(uri=dataset.uri, extra=event_extra), strict=False)
                            print(f"Found dataset event {event.id} for {dataset.uri} published at {event.timestamp} (scheduled date {scheduled_datetime}), within ({previous_published}, {upper_published}]")
                            accept_options(dataset.uri, event)
                            if scheduled_datetime and scheduled_datetime > max_scheduled_date:
                                max_scheduled_date = scheduled_datetime
                        else:
                            missing_datasets.append(dataset)
                            print(f"No dataset event for {dataset.uri} published within ({previous_published}, {upper_published}]")
                # if all the required datasets have been found, we can continue the dag
                checked = not missing_datasets
                if checked:
                    print(f"All datasets checked: {', '.join([dataset.uri for dataset in datasets])}")
                    print(f"Starlake start date will be set to {previous_dag_checked}")
                    # an ISO 8601 string where the XCom backend cannot store a
                    # datetime (Airflow 2.5 without XCom pickling, issue #171)
                    context['task_instance'].xcom_push(key=StarlakeParameters.DATA_INTERVAL_START_PARAMETER.value, value=xcom_datetime(previous_dag_checked))
                    print(f"Starlake end date will be set to {max_scheduled_date}")
                    context['task_instance'].xcom_push(key=StarlakeParameters.DATA_INTERVAL_END_PARAMETER.value, value=xcom_datetime(max_scheduled_date))
                    if found_options:
                        # pushed only when there is something to relay: a run
                        # whose accepted events carry no run variables pushes
                        # the same XComs as before
                        print(f"Run variables of the events accepted for the datasets that did not trigger the run: {found_options}")
                        context['task_instance'].xcom_push(key=SL_FOUND_OPTIONS_XCOM_KEY, value=found_options)
                return checked

            def should_continue(start_date: str = None, **context) -> bool:
                triggering_datasets = get_triggering_datasets(context)
                if not triggering_datasets:
                    print("No triggering datasets found. Manually triggered.")
                    return True
                else:
                    from dateutil import parser
                    import pytz
                    ts = parser.isoparse(start_date).astimezone(pytz.timezone('UTC'))
                    triggering_uris = {dataset.uri: dataset for dataset in triggering_datasets}
                    datasets_uris = {dataset.uri: dataset for dataset in datasets}
                    # we first retrieve the scheduled datetime of all the triggering datasets
                    # (non-strict: a foreign event's unreadable date must not fail the run)
                    triggering_scheduled = {dataset.uri: get_scheduled_datetime(dataset, strict=False) for dataset in triggering_datasets}
                    # then we retrieve the triggering dataset with the greatest scheduled datetime
                    # (an aware minimum for the events without one, issue #150)
                    greatest_triggering_dataset: tuple = max(triggering_scheduled.items(), key=lambda x: x[1] or MIN_UTC, default=(None, None))
                    greatest_triggering_dataset_datetime = greatest_triggering_dataset[1]
                    # every declared dataset is checked, the anchor included: the
                    # triggering ones carry their event (one that declares no
                    # schedule is retained by its presence), the others are
                    # looked up; the anchor only lends its scheduled date to the
                    # cron ranges (the former set(<anchor uri>) subtracted the
                    # URI's characters, never the anchor itself)
                    checking_uris = set(datasets_uris.keys())
                    checking_triggering_datasets = [dataset for dataset in triggering_datasets if dataset.uri in checking_uris]
                    checking_missing_datasets = [dataset for dataset in datasets if dataset.uri in checking_uris - set(triggering_uris.keys())]
                    checking_datasets = checking_triggering_datasets + checking_missing_datasets
                    return check_datasets(
                        greatest_triggering_dataset_datetime or ts,
                        checking_datasets,
                        ts,
                        context,
                        triggering_uris={dataset.uri for dataset in checking_triggering_datasets},
                    )

            inlets: list = kwargs.get("inlets", [])
            inlets += datasets
            kwargs.update({'inlets': inlets})
            kwargs.update({'doc': kwargs.get('doc', f'Check if the DAG should be started.')})
            kwargs.update({'pool': kwargs.get('pool', self.pool)})
            kwargs.update({'do_xcom_push': True})

            if len(datasets) > 0:
                return ShortCircuitOperator(
                        task_id = "start",
                        python_callable = should_continue,
                        op_args=[
                            "{{ dag_run.start_date }}"
                        ],
                        op_kwargs=kwargs,
                        trigger_rule = 'all_done',
                        max_active_tis_per_dag = 1,
                        **kwargs
                    )
            else:
                return super().start_op(task_id, scheduled, not_scheduled_datasets, least_frequent_datasets, most_frequent_datasets, **kwargs)
        else:
            return super().start_op(task_id, scheduled, not_scheduled_datasets, least_frequent_datasets, most_frequent_datasets, **kwargs)

    def sl_pre_load(self, domain: str, tables: set=set(), pre_load_strategy: Union[StarlakePreLoadStrategy, str, None] = None, **kwargs) -> Optional[BaseOperator]:
        """Overrides IStarlakeJob.sl_pre_load()
        Generate the Airflow group of tasks that will check if the conditions are met to load the specified domain according to the pre-load strategy choosen.

        Args:
            domain (str): The required domain to pre-load.
            tables (set): The optional tables to pre-load.
            pre_load_strategy (Union[StarlakePreLoadStrategy, str, None]): The optional pre-load strategy to use.
        
        Returns:
            Optional[BaseOperator]: The Airflow task or None.
        """
        pre_load_strategy = self.__class__.sl_resolve_pre_load_strategy(
            pre_load_strategy,
            default=self.pre_load_strategy,
            action="sl_pre_load(pre_load_strategy=...)",
        )
        kwargs.update({'pool': kwargs.get('pool', self.pool)})
        kwargs.update({'do_xcom_push': True})
        kwargs.update({'doc': kwargs.get('doc', f'Pre-load for tables {",".join(list(tables or []))} within {domain} using {pre_load_strategy.value} strategy.')})
        return super().sl_pre_load(domain=domain, tables=tables, pre_load_strategy=pre_load_strategy, **kwargs)

    # -- story 6.5 (issue #93): pre-load waiting on cloud execution ----------
    # environments. The four ``pre_load_*`` sensor kwargs (resolved + validated
    # by core ``sl_pre_load``, story 6.2) are now HONORED on cloud engines, not
    # rejected. All the decision logic (capability detection, mode selection,
    # option→retry mapping, terminal-state verdicts) lives here in the
    # provider-free base module so it is unit-testable in CI, which installs no
    # google/amazon provider packages; the per-engine operator/sensor subclasses
    # in the gcp/aws modules stay thin and provider-guarded.

    @classmethod
    def _sl_operator_supports_deferrable(cls, operator_cls) -> bool:
        """Definition-time detection of deferrable support.

        Returns whether the operator class's ``__init__`` accepts a
        ``deferrable`` parameter (the primary, version-independent signal;
        callers may layer a provider-version heuristic on top). A running
        triggerer cannot be verified at parse time — the ``pre_load_deferrable``
        opt-out forces the sensor-flavor fallback when none is available.

        Never raises: an unintrospectable class yields ``False`` (→ sensor).
        """
        import inspect
        try:
            signature = inspect.signature(operator_cls.__init__)
        except (TypeError, ValueError):
            return False
        return 'deferrable' in signature.parameters

    @classmethod
    def _sl_select_pre_load_wait_mode(cls, supports_deferrable: bool, deferrable_enabled: bool) -> str:
        """Pick the waiting implementation: ``'deferrable'`` iff the operator
        supports it AND ``pre_load_deferrable`` is enabled, else ``'sensor'``."""
        return 'deferrable' if (supports_deferrable and deferrable_enabled) else 'sensor'

    @classmethod
    def _sl_deferrable_retry_params(cls, poke_interval: int, timeout: int):
        """Map the sensor option surface onto Airflow retry semantics for the
        deferrable path: ``retries = max(1, timeout // poke_interval)`` and
        ``retry_delay = timedelta(seconds=poke_interval)``, so ``retries``
        re-submit preload naturally within (a floor of) the wall-clock window.

        Known trade-off (documented): each empty poke is a recorded task
        failure — an attempt-count window rather than pure wall-clock.
        """
        # max(1, ...) on the interval guards against a ZeroDivisionError at DAG
        # parse (core validates positivity, but this helper is independently
        # callable and the resolver re-reads the raw kwarg).
        poke_interval = max(1, int(poke_interval))
        timeout = int(timeout)
        retries = max(1, timeout // poke_interval)
        return retries, timedelta(seconds=poke_interval)

    @classmethod
    def _sl_is_last_attempt(cls, try_number: int, max_tries: int) -> bool:
        """Whether the current attempt is the terminal one (no retry left).

        ``max_tries`` equals the operator ``retries``; Airflow runs attempts
        ``try_number`` ``1..max_tries+1`` and the last is ``try_number > max_tries``.
        Isolated here because the ``try_number``/``max_tries`` semantics are
        version-fragile — read them at the call site, test the pure rule.
        """
        return try_number > max_tries

    @classmethod
    def _sl_resolve_cloud_pre_load_wait(cls, kwargs: dict, options: dict, operator_cls) -> Optional['PreLoadWait']:
        """Pop the four ``pre_load_*`` sensor kwargs and resolve the cloud
        waiting configuration (story 6.5, issue #93).

        Returns ``None`` when sensor mode is off — the kwargs are popped so the
        one-shot operator construction is byte-identical to today (zero-change
        guarantee). When on: resolves the cloud-Airflow-only ``pre_load_deferrable``
        opt-out (default true, strict NFR11 bool) from ``options``, detects
        deferrable support on ``operator_cls`` and selects the mode.

        ``operator_cls`` is passed in by the (provider-importing) cloud module
        so this resolver stays provider-free and unit-testable with fakes. Pass
        ``None`` when the engine has no deferrable operator (e.g. the cloud_run
        gcloud/bash path) to force the sensor-flavor.
        """
        # pop the four kwargs FIRST (even an invalid value must not leak into a
        # provider operator ctor), then parse strictly. Core sl_pre_load already
        # validates the pipeline path; the strict re-parse here covers direct
        # sl_job/submit_starlake_job calls with the same NFR11 error shape
        # (bool('false') would otherwise silently turn sensor mode ON, and a
        # zero/negative interval would hot-loop the sensor flavor).
        raw_sensor = kwargs.pop('pre_load_sensor', False)
        raw_poke_interval = kwargs.pop('pre_load_poke_interval', 300)
        raw_timeout = kwargs.pop('pre_load_timeout', 3600)
        raw_soft_fail = kwargs.pop('pre_load_sensor_soft_fail', False)
        # pre_load_deferrable is a cloud-Airflow-only option core knows nothing
        # about — pop it UNCONDITIONALLY (even when sensor mode is off) so it can
        # never leak into a provider operator constructor as an unexpected kwarg.
        # A per-call kwarg wins over the option (consistent with the four sensor
        # kwargs, which core resolves kwarg > option).
        deferrable_kwarg = kwargs.pop('pre_load_deferrable', None)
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
        deferrable_enabled = cls._sl_parse_strict_bool(
            'pre_load_deferrable',
            deferrable_kwarg if deferrable_kwarg is not None
            else cls.get_context_var(
                var_name='pre_load_deferrable',
                default_value='true',
                options=options or {},
            ),
        )
        supports_deferrable = operator_cls is not None and cls._sl_operator_supports_deferrable(operator_cls)
        mode = cls._sl_select_pre_load_wait_mode(supports_deferrable, deferrable_enabled)
        retries, retry_delay = cls._sl_deferrable_retry_params(poke_interval, timeout)
        return PreLoadWait(
            mode=mode,
            poke_interval=poke_interval,
            timeout=timeout,
            soft_fail=soft_fail,
            retries=retries,
            retry_delay=retry_delay,
        )

    @classmethod
    def _sl_pre_load_poke_verdict(cls, succeeded: bool) -> Optional[PokeReturnValue]:
        """Sensor-flavor poke verdict for a preload submission (story 6.5).

        Success → ``PokeReturnValue(True, True)`` (done; truthy ``return_value``
        XCom → ``skip_or_start`` proceeds). No files yet → ``None`` (poke again
        after ``poke_interval``). Never raises: the wall-clock ``timeout`` /
        ``soft_fail`` window is ``BaseSensorOperator``'s own concern. This is
        DISTINCT from the #92 one-shot swallow, which does not distinguish
        no-files-yet from terminal — do not route waiting through it.
        """
        if succeeded:
            return PokeReturnValue(True, True)
        return None

    @classmethod
    def _sl_deferrable_pre_load_verdict(cls, succeeded: bool, is_last_attempt: bool, soft_fail: bool, message: str) -> bool:
        """Deferrable-path terminal-state verdict for a preload attempt (story 6.5).

        Success → ``True`` (truthy ``return_value`` XCom → ``skip_or_start``
        proceeds). A non-terminal failure raises ``AirflowException`` so Airflow
        re-submits preload on the next attempt (retry = poke). The terminal
        attempt maps to a ``AirflowSkipException`` (green skip, no XCom →
        downstream skipped) when ``soft_fail`` else ``AirflowException`` (red).

        Raises:
            AirflowSkipException | AirflowException: on failure (see above).
        """
        if succeeded:
            return True
        if is_last_attempt and soft_fail:
            raise AirflowSkipException(message)
        raise AirflowException(message)

    @classmethod
    def _sl_deferrable_wait_failure(cls, context, pre_load_wait: 'PreLoadWait', task_id: str, error: BaseException) -> bool:
        """Single failure verdict for a deferrable pre-load waiting attempt,
        shared by BOTH phases of the three cloud operators: the submission
        phase (``execute`` — cloud API error before the defer) and the resume
        phase (``execute_complete`` — the provider raises on a failed run).

        Routing the submission phase through the same verdict keeps
        ``pre_load_sensor_soft_fail`` honored whichever phase the terminal
        attempt fails in (previously a terminal submission error ended the
        task FAILED even with soft_fail=true). Residual gap (documented): a
        deferral-trigger timeout fails the task without re-entering operator
        code, so it cannot map to a skip.
        """
        ti = context["ti"]
        last = cls._sl_is_last_attempt(ti.try_number, ti.max_tries)
        return cls._sl_deferrable_pre_load_verdict(
            False,
            last,
            pre_load_wait.soft_fail,
            f"Preload for task {task_id} did not succeed on attempt {ti.try_number} "
            f"(no files yet, or a submission error): {error}",
        )

    @classmethod
    def _sl_pop_engine_kwargs(cls, kwargs: dict, operator_cls) -> dict:
        """Pop and return the kwargs explicitly declared by
        ``operator_cls.__init__`` (engine kwargs, e.g. ``gcp_conn_id`` or
        ``capacity_provider_strategy``).

        In waiting mode the real task is a sensor whose ``BaseSensorOperator``
        ctor would reject engine kwargs with a TypeError at DAG parse; they
        belong on the per-poke submission operator built inside the closure
        (and on the deferrable operator, where they also pre-empt a duplicate
        keyword against the engine's own defaults). Provider ctors forward
        BaseOperator kwargs via ``**kwargs`` so their explicitly-declared
        parameters are exactly the engine surface. Provider-free and
        never-raising like ``_sl_operator_supports_deferrable``.
        """
        import inspect
        if operator_cls is None:
            return {}
        try:
            params = inspect.signature(operator_cls.__init__).parameters
        except (TypeError, ValueError):
            return {}
        engine_kwargs = {}
        for name, param in params.items():
            if name in ('self', 'task_id'):
                continue
            if param.kind not in (param.POSITIONAL_OR_KEYWORD, param.KEYWORD_ONLY):
                continue
            if name in kwargs:
                engine_kwargs[name] = kwargs.pop(name)
        return engine_kwargs

    @classmethod
    def _sl_xcom_wrapped_command(cls, command: str, preload: bool) -> str:
        """Wrap a bash command in the echo/XCom wrapper (story 6.3, issue #92).

        Single source for the wrapper previously duplicated across the bash
        and cloud_run gcloud paths. Two variants, selected by the task type
        (never by ``do_xcom_push``, which defaults to True and is forced for
        structural XCom plumbing):

        - ``preload=True``: the exit code is SWALLOWED — echoed to XCom for
          the downstream ``skip_or_start`` ShortCircuitOperator (``0`` →
          proceed, non-zero → skip); the task itself ends green. This is the
          one task type designed around XCom gating.
        - ``preload=False`` (load/transform/stage): the exit code is echoed
          AND re-raised via the active ``exit $return_code`` trailer — a
          failed job must fail the task.

        The wrapper owns the quoting contract (story 6.4, issue #95): it is
        a FLAT script — no nested ``bash -c '...'`` — so the command's own
        quotes (``--scheduledDate '...'``, apostrophes in ``--options``
        values, gcloud ``--format='...'``) are parsed exactly once, by the
        same bash that runs the raw unwrapped command. Call sites must pass
        the command untouched (no escaping, no quote substitution). No
        ``set -e`` either: it would abort a failing command before
        ``return_code=$?`` captures it. The echo stays the LAST line of the
        preload variant — BashOperator pushes the last stdout line as the
        ``return_value`` XCom that ``f_skip_or_start`` int-parses.

        Lives in this provider-free base module so the contract stays
        testable without the google/amazon provider packages.
        """
        if preload:
            return f"""
{command}
return_code=$?

# Push the return code to XCom
echo $return_code
"""
        else:
            return f"""
{command}
return_code=$?

# Push the return code to XCom
echo $return_code

# Exit with the captured return code if non-zero
if [ $return_code -ne 0 ]; then
    exit $return_code
fi
"""

    @classmethod
    def _sl_cloud_failure_swallowed(cls, preload: bool, retry_on_failure: bool) -> bool:
        """Whether a cloud operator may swallow a failed job (story 6.3, issue #92).

        Only PRELOAD with ``retry_on_failure=false`` swallows (its failure is
        gated through the ``skip_or_start`` XCom composition); every other
        combination must propagate — a failed load/transform/stage reports a
        failed task, and ``retry_on_failure=true`` re-raises even for preload
        (the retries-as-poke workaround documented in #91).
        """
        return preload and not retry_on_failure

    @classmethod
    def _sl_cloud_poke_failure(cls, preload: bool, message: str) -> PokeReturnValue:
        """Failure verdict for a cloud completion sensor poke (story 6.3, issue #92).

        For PRELOAD the sensor completes with a falsy XCom
        (``PokeReturnValue(True, False)``) so ``skip_or_start`` skips the
        downstream loads — the swallow is the gating design. For every other
        task type the sensor must FAIL the chain: ``PokeReturnValue`` truthiness
        is ``is_done``, so returning it would end the sensor green.

        Raises:
            AirflowException: when ``preload`` is False.
        """
        if preload:
            return PokeReturnValue(True, False)
        raise AirflowException(message)

    # -- story 6.12 (issue #122): pre-load not-ready sentinel seams ----------
    # (provider-free — the per-engine modules supply Hook-based handlers).
    # The resolved sentinel path embeds the literal SENTINEL_SCOPE_TOKEN;
    # substitution is ALWAYS runtime data substitution from the task context
    # (never Jinja over shell code or nested payloads).

    #: Jinja template for the SL_SENTINEL_SCOPE env VALUE on the bash paths —
    #: the ids render into data (an env var), never into shell code; the
    #: wrapper's tr whitelist then applies the same [A-Za-z0-9_.+:=-]
    #: whitelist as ai.starlake.sentinel.sanitize_scope.
    #: task_id is part of the scope (issue #137): the sensors of a multi-table
    #: domain poke concurrently under non-sequential executors, and a
    #: dag+run-only scope makes them share (and cross-consume) one marker.
    _SL_SENTINEL_SCOPE_JINJA = "{{ ti.dag_id }}__{{ ti.task_id }}__{{ run_id }}"

    @classmethod
    def _sl_sentinel_scope_jinja(cls, task_id: Optional[str] = None) -> str:
        """The SL_SENTINEL_SCOPE env value of a bash task: the scope of the
        task itself, or with `task_id` the scope of that task (issue #181).
        The status task of an asynchronous job reads the marker the
        submission's execution wrote, under the submission's scope. A task id
        holds only [A-Za-z0-9_.-] (and letters), never Jinja markup."""
        if not task_id:
            return cls._SL_SENTINEL_SCOPE_JINJA
        return "{{ ti.dag_id }}__" + task_id + "__{{ run_id }}"

    #: Flat-wrapper sanitizer line (story 6.4 rules: no nested bash -c, no
    #: set -e). Same whitelist as sanitize_scope, but tr is BYTE-wise while
    #: the python sanitizer is CHARACTER-wise: a multi-byte (non-ASCII)
    #: dag_id/run_id character maps to several '_' here vs one in python.
    #: Each consumption path uses ONE mechanism for BOTH the CLI arg and the
    #: probe (this tr var, or python-side substitution), so writer and
    #: reader always agree — never mix a tr-sanitized writer with a
    #: python-sanitized reader.
    _SL_SENTINEL_SANITIZE_LINE = (
        "SL_SENTINEL_SCOPE_SAFE=$(printf '%s' \"$SL_SENTINEL_SCOPE\" "
        "| tr -c 'A-Za-z0-9_.+:=-' '_')"
    )

    @classmethod
    def _sl_sentinel_scope_parts(cls, context, task_id: Optional[str] = None) -> tuple:
        """Resolve the (dag_id, task_id, run_id) scope parts from the context.

        `task_id`, when given, replaces the task id of the context: the
        completion sensor of an asynchronous job reads the marker under the
        scope of the submission whose execution wrote it (issue #181).

        dag_id is REQUIRED in the scope: run_id is only unique WITHIN one
        DAG — two generated DAGs covering the same domain on the same
        schedule tick share identical ``scheduled__...`` run_ids.
        task_id is REQUIRED too (issue #137): a multi-table domain has one
        preload sensor PER TABLE in the same run — without it they share one
        marker path and cross-consume each other's verdict under concurrent
        executors (a not-ready table then reads READY).
        """
        ti = context.get("ti", None)
        dag_id = getattr(ti, "dag_id", None)
        if not dag_id:
            dag_id = getattr(context.get("dag", None), "dag_id", None)
        if not task_id:
            task_id = getattr(ti, "task_id", None)
        if not task_id:
            task_id = getattr(context.get("task", None), "task_id", None)
        run_id = context.get("run_id", None)
        if not run_id:
            run_id = getattr(context.get("dag_run", None), "run_id", None)
        if not dag_id or not task_id or not run_id:
            raise AirflowException(
                "cannot resolve the pre-load sentinel scope — "
                "dag_id/task_id/run_id missing from the task context"
            )
        return str(dag_id), str(task_id), str(run_id)

    @classmethod
    def _sl_sentinel_substitute_payload(cls, payload, context):
        """Deep-substitute SENTINEL_SCOPE_TOKEN in a submission payload
        (dict/list/tuple/str), NON-mutating — returns a new structure.

        Applied at execute/poke time so the ``--notReadySentinel`` argument
        embedded in cloud payloads carries the sanitized run scope; a
        token-leak test pins that the token never reaches a submitted
        payload."""
        scope_parts = cls._sl_sentinel_scope_parts(context)

        def walk(value):
            if isinstance(value, str):
                return substitute_scope(value, *scope_parts)
            if isinstance(value, dict):
                return {key: walk(item) for key, item in value.items()}
            if isinstance(value, (list, tuple)):
                return type(value)(walk(item) for item in value)
            return value

        return walk(payload)

    @classmethod
    def _sl_sentinel_ready(cls, sentinel_path: str, context, exists_fn, delete_fn, scope_task_id: Optional[str] = None) -> bool:
        """Consume-then-signal verdict after a SUCCESSFUL preload run:
        substitute the run scope into the polled path, then check-and-consume
        the marker. ``True`` = READY (proceed), ``False`` = NOT READY (the
        marker was deleted FIRST — no stale positives on the next check).

        `scope_task_id` is the task that submitted the execution, when it is
        not the task that reads the verdict (issue #181)."""
        scope_parts = cls._sl_sentinel_scope_parts(context, scope_task_id)
        path = substitute_scope(sentinel_path, *scope_parts)
        return consume_sentinel(
            path,
            lambda p: cls._sl_retry_transient(lambda: exists_fn(p)),
            lambda p: cls._sl_retry_transient(lambda: delete_fn(p)),
        )

    @classmethod
    def _sl_sentinel_engine_failure(cls, task_id: str, error: BaseException):
        """Fail-fast verdict for an engine-level failure while the sentinel
        is configured: in sentinel mode "not ready" exits 0, so any failure
        is REAL — fail now instead of poking/retrying until timeout.
        AirflowFailException fails without consuming the retries-as-poke
        budget."""
        from airflow.exceptions import AirflowFailException
        raise AirflowFailException(
            f"Preload for task {task_id} failed at the engine level while "
            f"the not-ready sentinel is configured — 'not ready' exits 0 in "
            f"sentinel mode, so this is a real failure: {error}"
        )

    #: Transient cloud API errors (issue #173): unavailability, throttling,
    #: internal error, deadline. They are matched by qualified name along the
    #: error's MRO (DeadlineExceeded is a GatewayTimeout, ResourceExhausted a
    #: TooManyRequests), so that this module stays provider-free.
    _SL_TRANSIENT_API_ERRORS = frozenset({
        "google.api_core.exceptions.ServiceUnavailable",
        "google.api_core.exceptions.TooManyRequests",
        "google.api_core.exceptions.InternalServerError",
        "google.api_core.exceptions.BadGateway",
        "google.api_core.exceptions.GatewayTimeout",
        # the client gave up retrying one of the errors above
        "google.api_core.exceptions.RetryError",
        # the token endpoint could not be reached
        "google.auth.exceptions.TransportError",
        # no answer from the AWS endpoint
        "botocore.exceptions.ConnectionError",
        "botocore.exceptions.HTTPClientError",
    })

    #: Codes of a botocore ClientError that are transient whatever their HTTP
    #: status: AWS throttling errors are mostly 400s.
    _SL_TRANSIENT_AWS_CODES = frozenset({
        "Throttling",
        "ThrottlingException",
        "ThrottledException",
        "RequestThrottled",
        "RequestThrottledException",
        "RequestLimitExceeded",
        "TooManyRequestsException",
        "BandwidthLimitExceeded",
        "PriorRequestNotComplete",
        "RequestTimeout",
        "RequestTimeoutException",
    })

    #: Reasons for which ECS RunTask places no task: no capacity for now
    #: (RESOURCE:CPU, RESOURCE:MEMORY, RESOURCE:ENI...).
    _SL_TRANSIENT_ECS_REASONS = ("RESOURCE:", "Capacity is unavailable")

    #: Over gRPC (Cloud Run, Dataproc), credentials that cannot be obtained
    #: (revoked key, denied impersonation) surface as a ServiceUnavailable.
    _SL_GRPC_CREDENTIALS_FAILURE = "Getting metadata from plugin failed"

    #: Seconds slept between two reads of the verdict of an execution that ran,
    #: on a transient cloud API error.
    _SL_TRANSIENT_RETRY_DELAYS = (2, 5, 10)

    @classmethod
    def _sl_is_transient_api_error(cls, error: BaseException) -> bool:
        """Whether `error` is a transient cloud API error (issue #173).

        Only the error itself is looked at, never the ones it wraps: the
        providers report an execution that ran and failed as an
        AirflowException, which may wrap the operation's own error (INTERNAL,
        UNAVAILABLE...) — that one is a real failure.
        """
        names = {f"{base.__module__}.{base.__qualname__}" for base in type(error).__mro__}
        if not names.isdisjoint(cls._SL_TRANSIENT_API_ERRORS):
            return cls._SL_GRPC_CREDENTIALS_FAILURE not in str(error)
        if "botocore.exceptions.ClientError" in names or "botocore.exceptions.WaiterError" in names:
            # a waiter that met an error response raises a WaiterError that
            # carries it as its last response (issue #175)
            response = getattr(error, "response", None) or getattr(error, "last_response", None) or {}
            code = (response.get("Error") or {}).get("Code")
            status = (response.get("ResponseMetadata") or {}).get("HTTPStatusCode")
            return code in cls._SL_TRANSIENT_AWS_CODES or status == 429 or (isinstance(status, int) and status >= 500)
        if any(name.endswith(".EcsOperatorError") for name in names):
            return any(
                reason in str((failure or {}).get("reason") or "")
                for failure in getattr(error, "failures", None) or []
                for reason in cls._SL_TRANSIENT_ECS_REASONS
            )
        return False

    @classmethod
    def _sl_sentinel_submission_failure(cls, task_id: str, error: BaseException, accepted: bool = False):
        """Verdict for an exception of the submission of a deferrable pre-load
        while the sentinel is configured — always raises (issue #173).

        A transient cloud API error that refuses the submission says nothing
        about the files, as no execution exists: it raises an ordinary
        AirflowException, so that Airflow spends one attempt of the waiting
        budget. On the last attempt the task fails, even with
        ``pre_load_sensor_soft_fail``: only "not ready" is skipped. Anything
        else is a real failure: fail fast. So is any error once the API has
        `accepted` the submission: the execution runs, or ran, and another one
        could lose its verdict (with the ack strategy, the first one deletes
        the ack file).
        """
        if not accepted and cls._sl_is_transient_api_error(error):
            raise AirflowException(
                f"Preload for task {task_id} could not be submitted because of a transient cloud API error, "
                f"which says nothing about the files; the next attempt, if any, submits it again: {error}"
            ) from error
        cls._sl_sentinel_engine_failure(task_id, error)

    @classmethod
    def _sl_retry_transient(cls, call):
        """The result of `call`, which reads or consumes the verdict of an
        execution that ran, called again a few times on a transient cloud API
        error (issue #173): the execution must not be submitted again."""
        for delay in cls._SL_TRANSIENT_RETRY_DELAYS:
            try:
                return call()
            except Exception as e:
                if not cls._sl_is_transient_api_error(e):
                    raise
                logging.getLogger(__name__).warning(f"Transient cloud API error, next try in {delay}s: {e}")
                time.sleep(delay)
        return call()

    #: Seconds waited before reading again the state of an execution the cloud
    #: API accepted, after a transient error met while waiting for it (issue
    #: #175). Errors in a row over about nine minutes end the wait.
    _SL_WAIT_RETRY_DELAYS = (10, 30, 60, 120, 300)

    #: The key of the event that a pre-load trigger fires when waiting for
    #: the execution failed (issue #175).
    SL_WAIT_ERROR_EVENT_KEY = "sl_wait_error"

    @classmethod
    def _sl_next_wait_retry(cls, failures: int, waited: float) -> Optional[tuple]:
        """After an error while waiting for an accepted execution (issue
        #175): `(delay, failures)`, the seconds to wait before waiting for it
        again and the count of errors in a row, or None when they have lasted
        too long. `failures` counts the errors in a row before this one, and
        `waited` is how long the failed wait lasted: a wait longer than the
        longest delay read the state without error for a while, so the count
        starts again."""
        if waited >= cls._SL_WAIT_RETRY_DELAYS[-1]:
            failures = 0
        if failures >= len(cls._SL_WAIT_RETRY_DELAYS):
            return None
        return cls._SL_WAIT_RETRY_DELAYS[failures], failures + 1

    @classmethod
    def _sl_wait_for_accepted_execution(cls, wait):
        """The result of `wait`, which waits for an execution the cloud API
        accepted and reads its state, called again on a transient cloud API
        error (issue #175). Such an error says nothing about the execution: it
        runs, or ran, and another one could lose its verdict, so the same one
        is waited for again. The last error is raised when it is not
        transient, or when transient errors in a row have lasted too long."""
        failures = 0
        while True:
            started = time.monotonic()
            try:
                return wait()
            except Exception as e:
                retry = cls._sl_next_wait_retry(failures, time.monotonic() - started) if cls._sl_is_transient_api_error(e) else None
                if retry is None:
                    raise
                delay, failures = retry
                logging.getLogger(__name__).warning(
                    f"Transient cloud API error while waiting for the execution, waiting for the same one again in {delay}s: {e}"
                )
                time.sleep(delay)

    @classmethod
    def _sl_is_transient_wait_error(cls, error: BaseException) -> bool:
        """Whether an error that the trigger of a provider raised while it read
        the state of an execution is transient (issue #175): a transient cloud
        API error, or an error raised while handling one. The ECS trigger reads
        the tasks of the response of a throttled DescribeTasks, which has
        none, and raises a KeyError."""
        if cls._sl_is_transient_api_error(error):
            return True
        context = error.__context__
        return isinstance(error, (KeyError, IndexError, TypeError)) and context is not None and cls._sl_is_transient_api_error(context)

    @classmethod
    def _sl_wait_error_event(cls, event) -> Optional[str]:
        """The message of the event that a pre-load trigger fired because
        waiting for the execution failed (issue #175), else None."""
        if isinstance(event, dict) and event.get(cls.SL_WAIT_ERROR_EVENT_KEY):
            return str(event[cls.SL_WAIT_ERROR_EVENT_KEY])
        return None

    @classmethod
    def _sl_wait_error_verdict(cls, context, pre_load_wait: 'PreLoadWait', task_id: str, sentinel: bool, message: str):
        """The verdict of a deferrable pre-load whose trigger failed while it
        waited for the execution (issue #175): a lasting transient error, or
        any other error of the provider's trigger. With the sentinel, it fails
        the task without a retry, as another attempt would submit another
        execution, which could lose the verdict of this one; without it, an
        error means "not ready" (story 6.5), so the attempt fails like one
        whose job failed."""
        error = AirflowException(
            f"Preload for task {task_id}: waiting for the execution failed: {message}"
        )
        if sentinel:
            from airflow.exceptions import AirflowFailException
            raise AirflowFailException(
                f"Preload for task {task_id}: waiting for the execution failed, and another "
                f"execution could lose the verdict of this one while the not-ready sentinel is configured: {message}"
            )
        return cls._sl_deferrable_wait_failure(context, pre_load_wait, task_id, error)

    @classmethod
    def _sl_sentinel_deferrable_success(cls, context, pre_load_wait: 'PreLoadWait', task_id: str, sentinel_path: str, exists_fn, delete_fn) -> bool:
        """Deferrable-path verdict after a SUCCESSFUL terminal state: consume
        the sentinel; READY → True (truthy XCom → skip_or_start proceeds),
        NOT READY → the existing keep-waiting primitive (the not-ready raise
        consumed by the retries-as-poke budget — story 6.5 mechanics).

        A sentinel that cannot be read or deleted is a real failure: another
        attempt would not read it again but submit another execution, which
        could lose the verdict of this one (issue #173)."""
        try:
            ready = cls._sl_sentinel_ready(sentinel_path, context, exists_fn, delete_fn)
        except Exception as e:
            cls._sl_sentinel_engine_failure(task_id, e)
        if ready:
            return True
        ti = context["ti"]
        last = cls._sl_is_last_attempt(ti.try_number, ti.max_tries)
        return cls._sl_deferrable_pre_load_verdict(
            False,
            last,
            pre_load_wait.soft_fail,
            f"Preload for task {task_id}: files not ready yet (sentinel "
            f"present, consumed) on attempt {ti.try_number}",
        )

    @classmethod
    def _sl_gcs_sentinel_hook_handlers(cls, gcp_conn_id: str = 'google_cloud_default', impersonation_chain=None):
        """Zero-arg factory returning GCSHook-based ``(exists_fn, delete_fn)``
        sentinel handlers. The provider import is LAZY (inside the factory,
        never at DAG parse) so this base module stays provider-free; hooks
        honor ``gcp_conn_id`` and the 6.6 once-per-call ``impersonation_chain``
        contract — which is why the Airflow cloud paths override the core
        ``default_sentinel_handlers``."""
        def factory():
            from airflow.providers.google.cloud.hooks.gcs import GCSHook
            from ai.starlake.sentinel import parse_uri
            hook = GCSHook(gcp_conn_id=gcp_conn_id, impersonation_chain=impersonation_chain)

            def exists(uri: str) -> bool:
                _, bucket, key = parse_uri(uri)
                return bool(hook.exists(bucket, key))

            def delete(uri: str) -> None:
                _, bucket, key = parse_uri(uri)
                try:
                    hook.delete(bucket, key)
                except Exception as error:
                    # already-gone marker = consumed (race/manual cleanup) —
                    # keeps GCS consistent with the idempotent S3/local
                    # handlers; matched structurally to stay provider-free
                    if type(error).__name__ == 'NotFound' or getattr(error, 'code', None) == 404:
                        return
                    raise

            return exists, delete
        return factory

    @classmethod
    def _sl_s3_sentinel_hook_handlers(cls, aws_conn_id: str = 'aws_default'):
        """Zero-arg factory returning S3Hook-based ``(exists_fn, delete_fn)``
        sentinel handlers (lazy provider import — see the GCS twin)."""
        def factory():
            from airflow.providers.amazon.aws.hooks.s3 import S3Hook
            from ai.starlake.sentinel import parse_uri
            hook = S3Hook(aws_conn_id=aws_conn_id)

            def exists(uri: str) -> bool:
                _, bucket, key = parse_uri(uri)
                return bool(hook.check_for_key(key, bucket))

            def delete(uri: str) -> None:
                _, bucket, key = parse_uri(uri)
                hook.delete_objects(bucket, [key])

            return exists, delete
        return factory

    @classmethod
    def _sl_sentinel_wrapped_command(cls, command: str, test_cmd: str, rm_cmd: str, sanitize_env: bool = True, probe_setup: Optional[str] = None) -> str:
        """One-shot preload wrapper, sentinel variant (flat script — story
        6.4 rules). Replaces the exit-code swallow: a non-zero CLI exit is a
        REAL failure and fails the task (``exit $return_code``); on exit 0
        the sentinel is consumed and the verdict echoed as the LAST stdout
        line for the ``skip_or_start`` XCom gate (``0`` proceed / ``1``
        skip).

        ``probe_setup`` (optional flat line) runs BEFORE the probe and must
        ``exit 1`` on probe INFRASTRUCTURE failure: a remote probe (gcloud)
        whose failure were indistinguishable from "marker absent" would
        silently disable the verdict channel (permanent false READY).
        ``rm_cmd`` must equally fail loudly (call sites append an explicit
        guard) — never a silent verdict."""
        sanitize_line = f"\n{cls._SL_SENTINEL_SANITIZE_LINE}" if sanitize_env else ""
        probe_line = f"\n{probe_setup}" if probe_setup else ""
        return f"""{sanitize_line}
{command}
return_code=$?

# sentinel mode: 'not ready' exits 0 — a non-zero exit is a REAL failure.
# 99 is remapped: BashOperator's default skip_on_exit_code=99 would turn a
# crash into a green skip — the swallow this wrapper removes
if [ $return_code -ne 0 ]; then
    if [ $return_code -eq 99 ]; then
        echo "starlake preload exited with code 99 (remapped to 1 — 99 is BashOperator's skip_on_exit_code)"
        exit 1
    fi
    exit $return_code
fi
{probe_line}
# consume-then-signal: delete the marker BEFORE signaling not-ready
if {test_cmd}; then
    {rm_cmd}
    echo 1
else
    echo 0
fi
"""

    @classmethod
    def _sl_sentinel_sensor_command(cls, command: str, test_cmd: str, rm_cmd: str, sanitize_env: bool = True, probe_setup: Optional[str] = None) -> str:
        """Sensor-mode preload wrapper, sentinel variant: re-encodes the
        verdict into the CLOSED ``{0, 1, 2}`` contract (pass
        ``retry_exit_code=2`` to the BashSensor). Collapsing every CLI
        failure to 1 means a CLI that happens to exit 2 can NEVER be
        mistaken for poke-again — only the wrapper's own codes reach the
        sensor. ``probe_setup``/``rm_cmd`` fail-loud rules as in
        ``_sl_sentinel_wrapped_command``."""
        sanitize_line = f"\n{cls._SL_SENTINEL_SANITIZE_LINE}" if sanitize_env else ""
        probe_line = f"\n{probe_setup}" if probe_setup else ""
        return f"""{sanitize_line}
{command}
return_code=$?

# sentinel mode: 'not ready' exits 0 — any non-zero exit is a REAL failure
if [ $return_code -ne 0 ]; then
    echo "starlake preload exited with code $return_code (real failure in sentinel mode)"
    exit 1
fi
{probe_line}
# consume-then-signal: delete the marker BEFORE signaling poke-again
if {test_cmd}; then
    {rm_cmd}
    exit 2
fi
exit 0
"""

    def skip_or_start_op(self, task_id: str, upstream_task: BaseOperator, **kwargs) -> Optional[BaseOperator]:
        """
        Args:
            task_id (str): The required task id.
            upstream_task (BaseOperator): The upstream task.
            **kwargs: The optional keyword arguments.

        Returns:
            Optional[BaseOperator]: The Airflow task or None.
        """
        def f_skip_or_start(upstream_task_id: str, **kwargs) -> bool:
            logger = logging.getLogger(__name__)

            return_value = kwargs['ti'].xcom_pull(task_ids=upstream_task_id, key='return_value')

            logger.warning(f"Upstream task {upstream_task_id} return value: {return_value}[{type(return_value)}]")

            if return_value is None:
                failed = True
                logger.error("No return value found in XCom.")
            elif isinstance(return_value, bool):
                failed = not return_value
            elif isinstance(return_value, int):
                failed = return_value
            elif isinstance(return_value, str):
                try:
                    import ast
                    parsed_return_value = ast.literal_eval(return_value)
                    if isinstance(parsed_return_value, bool):
                        failed = not parsed_return_value
                    elif isinstance(parsed_return_value, int):
                        failed = parsed_return_value
                    elif isinstance(parsed_return_value, str) and parsed_return_value:
                        failed = int(parsed_return_value.strip())
                    else:
                        failed = True
                        logger.error(f"Parsed return value {parsed_return_value}[{type(parsed_return_value)}] is not a valid bool, integer or is empty.")
                except (ValueError, SyntaxError) as e:
                    failed = True
                    logger.error(f"Error parsing return value: {e}")
            else:
                failed = True
                logger.error("Return value is not a valid bool, integer or string.")

            logger.warning(f"Failed: {failed}")

            return not failed

        kwargs.update({'pool': kwargs.get('pool', self.pool)})

        if not isinstance(upstream_task, BaseOperator):
            raise ValueError("The upstream task must be an instance of BaseOperator.")
        upstream_task_id = upstream_task.task_id
        task_id = task_id or f"validating_{upstream_task_id.split('.')[-1]}"
        kwargs.pop("task_id", None)

        return ShortCircuitOperator(
            task_id = task_id,
            python_callable = f_skip_or_start,
            op_args=[upstream_task_id],
            op_kwargs=kwargs,
            trigger_rule = 'all_done',
            **kwargs
        )

    def sl_load(self, task_id: str, domain: str, table: str, spark_config: Optional[StarlakeSparkConfig] = None, dataset: Optional[Union[StarlakeDataset, str]]= None, **kwargs) -> BaseOperator:
        """Overrides IStarlakeJob.sl_load()
        Generate the Airflow task that will run the starlake `load` command.

        Args:
            task_id (str): The optional task id ({domain}_{table}_load by default).
            domain (str): The required domain of the table to load.
            table (str): The required table to load.
            spark_config (StarlakeSparkConfig): The optional spark configuration to use.
            dataset (Optional[Union[StarlakeDataset, str]]): The optional dataset to materialize.
        
        Returns:
            BaseOperator: The Airflow task.
        """
        kwargs.update({'doc': kwargs.get('doc', f'Load table {table} within {domain} domain.')})
        kwargs.update({'pool': kwargs.get('pool', self.pool)})
        return super().sl_load(task_id=task_id, domain=domain, table=table, spark_config=spark_config, dataset=dataset, **kwargs)

    def sl_transform(self, task_id: str, transform_name: str, transform_options: str=None, spark_config: Optional[StarlakeSparkConfig] = None, dataset: Optional[Union[StarlakeDataset, str]]= None, **kwargs) -> BaseOperator:
        """Overrides IStarlakeJob.sl_transform()
        Generate the Airflow task that will run the starlake `transform` command.

        The transform options are extended at runtime with the sl_options carried
        by the triggering dataset events (StarlakeParameters.OPTIONS_PARAMETER in
        the event extra) and by the events the start task accepted for the
        declared datasets that did not trigger the run (pulled through `ti`): the
        'all' section applies to every transformation, the section keyed by the
        transformation name only to this one. See sl_options_from_events for the
        merge/precedence/fail-loud/union semantics.
        (The template context key is `triggering_dataset_events` since Airflow 2.5,
        renamed `triggering_asset_events` in Airflow 3.)

        Args:
            task_id (str): The optional task id ({transform_name} by default).
            transform_name (str): The transform to run.
            transform_options (str): The optional transform options to use.
            spark_config (StarlakeSparkConfig): The optional spark configuration to use.
            dataset (Optional[Union[StarlakeDataset, str]]): The optional dataset to materialize.

        Returns:
            BaseOperator: The Airflow task.
        """
        kwargs.update({'doc': kwargs.get('doc', f'Run {transform_name} transform.')})
        kwargs.update({'pool': kwargs.get('pool', self.pool)})
        events_context_key = "triggering_asset_events" if supports_assets() else "triggering_dataset_events"
        runtime_options = "{{sl_options_from_events(" + events_context_key + ", dag_run, '" + transform_name + "', ti)}}"
        transform_options = ",".join(filter(None, [transform_options, runtime_options]))
        return super().sl_transform(task_id=task_id, transform_name=transform_name, transform_options=transform_options, spark_config=spark_config, dataset=dataset,  **kwargs)

    def dummy_op(self, task_id, events: Optional[List[Dataset]] = None, task_type: Optional[TaskType] = TaskType.EMPTY, **kwargs) -> BaseOperator :
        """Dummy op.
        Generate a Airflow dummy op.

        Args:
            task_id (str): The required task id.
            events (Optional[List[Dataset]]): The optional events to materialize.
            task_type (Optional[TaskType]): The optional task type.

        Returns:
            BaseOperator: The Airflow task.
        """

        kwargs.update({'pool': kwargs.get('pool', self.pool)})
        outlets: List[Dataset] = kwargs.get("outlets", [])
        if events:
            outlets += events
        kwargs.update({'outlets': outlets})
        return EmptyOperator(task_id=task_id, **kwargs)

    def default_dag_args(self) -> dict:
        import json
        from json.decoder import JSONDecodeError
        # Precedence contract (issue #87):
        #   DEFAULT_DAG_ARGS (framework constants)
        #     < default_dag_args JSON option
        #     < explicitly provided retries / retry_delay options
        # start_date is always framework-derived (computed from the DAG file).
        # copy: the shared module constant must never be mutated — the Airflow
        # scheduler parses many DAG modules in one interpreter.
        dag_args = dict(DEFAULT_DAG_ARGS)
        try:
            dag_args.update(json.loads(__class__.get_context_var(var_name="default_dag_args", options=self.options)))
        except (MissingEnvironmentVariable, JSONDecodeError):
            pass
        dag_args.update({'start_date': self.start_date})
        # only an explicitly provided option may override the JSON option —
        # the core fallbacks (retries=1, retry_delay=300) must not clobber it
        try:
            dag_args.update({'retries': int(__class__.get_context_var(var_name='retries', options=self.options))})
        except (MissingEnvironmentVariable, ValueError):
            pass
        try:
            dag_args.update({'retry_delay': timedelta(seconds=int(__class__.get_context_var(var_name='retry_delay', options=self.options)))})
        except (MissingEnvironmentVariable, ValueError):
            pass
        return dag_args

import jinja2

class StarlakeDatasetMixin:
    """Mixin to update Airflow outlets with Starlake datasets."""
    def __init__(self, 
                 task_id: str, 
                 dataset: Optional[Union[str, StarlakeDataset]] = None, 
                 source: Optional[str] = None, 
                 **kwargs
                 ) -> None:
        self.task_id = task_id
        params: dict = kwargs.get("params", dict())
        # the explicit scheduled date the engine ran the command with, if any
        # (StarlakeAirflowJob.scheduled_date_params): the event carries it too
        # (issue #151)
        scheduled_date_override = params.get(SL_SCHEDULED_DATE_OVERRIDE_PARAM)
        # cron: Optional[str] = params.get('cron', None)
        inlets: list = kwargs.get("inlets", [])
        if inlets:
            # Airflow 2's lineage hook JSON-serializes inlets to XCom in post_execute;
            # raw StarlakeDataset objects are not serializable (Dataset, an attrs class, is)
            kwargs["inlets"] = [
                AirflowDataset.to_event(inlet) if isinstance(inlet, StarlakeDataset) else inlet
                for inlet in inlets
            ]
        outlets: list = kwargs.get("outlets", [])
        # popped: BaseOperator would reject the unknown kwarg. extra is a template
        # field (see below) so Jinja/XCom values inside it (e.g. runtime sl_options)
        # are rendered before pre_execute copies it onto the outlet events.
        extra = kwargs.pop("extra", dict())
        extra.update({"source": source})
        if dataset:
            if isinstance(dataset, StarlakeDataset):
                params.update({
                    'uri': dataset.uri,
                    'cron': dataset.cron, # cron or dataset.cron
                    'sl_schedule_parameter_name': dataset.sl_schedule_parameter_name, 
                    'sl_schedule_format': dataset.sl_schedule_format
                })
                kwargs['params'] = params
                extra.update({
                    StarlakeParameters.URI_PARAMETER.value: dataset.uri,
                    StarlakeParameters.SINK_PARAMETER.value: dataset.sink,
                    StarlakeParameters.CRON_PARAMETER.value: dataset.cron, # cron or dataset.cron
                    StarlakeParameters.FRESHNESS_PARAMETER.value: dataset.freshness,
                })
                if dataset.cron: # if the dataset is scheduled
                    self.scheduled_dataset = "{{sl_scheduled_dataset(params.uri, params.cron, ts_as_datetime((dag_run.data_interval_end | default(dag_run.run_after, true)) | ts), params.sl_schedule_parameter_name, params.sl_schedule_format)}}"
                else:
                    self.scheduled_dataset = None
                self.scheduled_date = scheduled_date_override or "{{sl_scheduled_date(params.cron, ts_as_datetime((dag_run.data_interval_end | default(dag_run.run_after, true)) | ts))}}"
                uri = dataset.uri
            else:
                self.scheduled_dataset = None
                uri = dataset
                params.update({
                    'uri': uri,
                    'cron': None,
                    'sl_schedule_parameter_name': None,
                    'sl_schedule_format': None
                })
                kwargs['params'] = params
                self.scheduled_date = scheduled_date_override or "{{sl_scheduled_date(params.cron, ts_as_datetime((dag_run.data_interval_end | default(dag_run.run_after, true)) | ts))}}"
            outlets.append(Dataset(uri=uri, extra=extra))
            kwargs["outlets"] = outlets
            self.template_fields = getattr(self, "template_fields", tuple()) + ("scheduled_dataset", "scheduled_date", "extra",)
        else:
            self.scheduled_dataset = None
            self.scheduled_date = None
        self.extra = extra
        super().__init__(task_id=task_id, **kwargs)  # Appelle l'init de l'opérateur principal

    def render_template_fields(
            self,
            context: Context,
            jinja_env: jinja2.Environment | None = None,
        ) -> None:
        dag = context.get('dag')
        __ts_as_datetime = dag.user_defined_macros.get('ts_as_datetime', None) if dag.user_defined_macros else None
        if not __ts_as_datetime:
            def ts_as_datetime(ts, context: Context = None):
                from datetime import datetime
                if not context:
                    context = get_current_context()
                ti: TaskInstance = context["task_instance"]
                sl_logical_date = ti.xcom_pull(task_ids="start", key=StarlakeParameters.DATA_INTERVAL_END_PARAMETER.value)
                if sl_logical_date:
                    ts = sl_logical_date
                if isinstance(ts, str):
                    from dateutil import parser
                    import pytz
                    return parser.isoparse(ts).astimezone(pytz.timezone('UTC'))
                elif isinstance(ts, datetime):
                    return ts

            print(f"add 'ts_as_datetime' to context")
            context['ts_as_datetime'] = ts_as_datetime

        __sl_scheduled_dataset = dag.user_defined_macros.get('sl_scheduled_dataset', None) if dag.user_defined_macros else None
        if not __sl_scheduled_dataset:
            print(f"add 'sl_scheduled_dataset' to context")
            from ai.starlake.common import sl_scheduled_dataset
            context['sl_scheduled_dataset'] = sl_scheduled_dataset

        __sl_scheduled_date = dag.user_defined_macros.get('sl_scheduled_date', None) if dag.user_defined_macros else None
        if not __sl_scheduled_date:
            print(f"add 'sl_scheduled_date' to context")
            from ai.starlake.common import sl_scheduled_date
            context['sl_scheduled_date'] = sl_scheduled_date

        __sl_options_from_events = dag.user_defined_macros.get('sl_options_from_events', None) if dag.user_defined_macros else None
        if not __sl_options_from_events:
            print(f"add 'sl_options_from_events' to context")
            context['sl_options_from_events'] = sl_options_from_events

        return super().render_template_fields(context, jinja_env)

    
    def pre_execute(self, context: Context):
        if not context:
            context = get_current_context()

        ti: TaskInstance = context.get('ti')
        ts: datetime = ti.start_date or datetime.fromtimestamp(datetime.now().timestamp()).astimezone(pytz.timezone('UTC'))

        self.extra.update({"ts": ts.strftime(sl_timestamp_format)})
        if self.scheduled_date:
            self.extra.update({StarlakeParameters.SCHEDULED_DATE_PARAMETER.value: self.scheduled_date})
        if self.scheduled_dataset:
            dataset = Dataset(uri=self.scheduled_dataset, extra=self.extra)
            self.outlets.append(dataset)
        if supports_inlet_events():
            # Airflow 2.10+: the runtime outlet_events accessor carries extra
            # onto the emitted DatasetEvent (register_dataset_change(extra=...)).
            for outlet in self.outlets:
                outlet_event = context["outlet_events"][outlet]
                self.log.info(f"updating outlet event {outlet_event} with extra {self.extra}")
                outlet_event.extra = self.extra
        else:
            # Airflow < 2.10: no outlet_events accessor and the default emission
            # path calls register_dataset_change without an extra. Re-sync the
            # rendered extra onto each outlet Dataset itself — render_template_fields
            # replaced self.extra with a new dict, breaking the by-reference link
            # established in __init__. The register_dataset_change wrapper installed
            # in compat.py then forwards this extra onto the DatasetEvent.
            for outlet in self.outlets:
                if isinstance(outlet, Dataset):
                    outlet.extra = self.extra  # attrs Dataset is not frozen
                    self.log.info(f"updating outlet {outlet} with extra {self.extra}")
        return super().pre_execute(context)

class StarlakeResilientTriggerMixin:
    """Mixin for the trigger of a provider that waits for the execution of a
    deferrable pre-load (issue #175): Cloud Run, Dataproc, Fargate.

    The provider triggers do not survive an API error that outlasts the
    client's own retries. Airflow then fails the attempt, and the next one
    submits another execution, possibly while the first one still runs: with
    the ack strategy, the first one has deleted the ack file, so the second
    one reports "not ready" and the delivery is lost. This mixin runs the
    provider's trigger again after a transient error, so that it polls the
    same execution, and turns a lasting or non-transient error into an event
    that execute_complete turns into a verdict (StarlakeAirflowJob.
    _sl_wait_error_verdict), instead of a trigger failure.

    A cancellation of the trigger is never turned into a re-run: the error of
    a provider whose client converted it is raised again, and a cancellation
    met during the back-off between two runs, where the provider's own
    cleanup cannot run, calls `_sl_cancelled` first.

    The triggerer imports the subclass by its path, so starlake-airflow must
    be installed where the triggerer runs, as the providers are.
    """

    def serialize(self):
        _, kwargs = super().serialize()
        return f"{type(self).__module__}.{type(self).__qualname__}", kwargs

    @classmethod
    def sl_from(cls, trigger):
        """This class's trigger with the arguments of the provider's
        `trigger`, built as the triggerer builds a trigger from its
        serialized form."""
        return cls(**trigger.serialize()[1])

    def _sl_before_rerun(self, spent: float) -> None:
        """Called before the provider's trigger runs again, `spent` seconds
        after its previous run started: a subclass carries over what the
        provider's run counts locally, such as a timeout."""

    async def _sl_cancelled(self) -> None:
        """Called when the trigger is cancelled while the provider's run,
        which cleans up on a cancellation, is not running: a subclass does
        that cleanup."""

    @staticmethod
    def _sl_is_cancelling(error: BaseException) -> bool:
        """Whether `error` was raised because the trigger is being cancelled:
        a cancellation that a client converted into another error, or met
        while the task of the trigger is cancelling."""
        import asyncio
        pending, seen = [error], set()
        while pending:
            current = pending.pop()
            if current is None or id(current) in seen:
                continue
            if isinstance(current, asyncio.CancelledError):
                return True
            seen.add(id(current))
            pending.extend((current.__cause__, current.__context__))
        try:
            task = asyncio.current_task()
        except RuntimeError:
            return False
        cancelling = getattr(task, "cancelling", None)
        return bool(cancelling and cancelling())

    async def run(self):
        import asyncio
        from airflow.triggers.base import TriggerEvent
        failures = 0
        while True:
            started = time.monotonic()
            fired = False
            try:
                async for event in super().run():
                    fired = True
                    yield event
                return
            except Exception as error:
                if fired:
                    # the verdict has been delivered already
                    return
                if self._sl_is_cancelling(error):
                    # a client converted the cancellation of the trigger, so
                    # the provider's cleanup on a cancellation did not run
                    await self._sl_cancelled()
                    raise
                transient = StarlakeAirflowJob._sl_is_transient_wait_error(error)
                retry = StarlakeAirflowJob._sl_next_wait_retry(failures, time.monotonic() - started) if transient else None
                if retry is None:
                    self.log.error("Waiting for the execution failed: %s", error, exc_info=error)
                    yield TriggerEvent({
                        "status": "error",
                        StarlakeAirflowJob.SL_WAIT_ERROR_EVENT_KEY: f"{type(error).__name__}: {error}",
                    })
                    return
                delay, failures = retry
                self.log.warning(
                    "Transient error while reading the state of the execution, reading it again in %ss: %s", delay, error
                )
                try:
                    await asyncio.sleep(delay)
                except asyncio.CancelledError:
                    await self._sl_cancelled()
                    raise
                self._sl_before_rerun(time.monotonic() - started)


class StarlakeCloudPreloadSensor(StarlakeDatasetMixin, BaseSensorOperator):
    """Sensor-flavor cloud pre-load waiting (story 6.5, issue #93).

    The reschedule-mode fallback used when the engine's run operator does not
    support ``deferrable`` (old provider) or the user opted out via
    ``pre_load_deferrable=false`` (e.g. no triggerer running). Each ``poke``
    submits ONE preload run through the engine-supplied ``submit_and_wait``
    closure and interprets the terminal state via
    ``StarlakeAirflowJob._sl_pre_load_poke_verdict``:

    - success → ``PokeReturnValue(True, True)`` — done; the truthy ``return_value``
      XCom lets the downstream ``skip_or_start`` ShortCircuit proceed;
    - no files yet / submission error → ``None`` — poke again after
      ``poke_interval``.

    ``BaseSensorOperator`` owns the wall-clock ``timeout`` + ``soft_fail`` +
    reschedule window: on timeout, ``soft_fail=True`` → SKIPPED (no XCom →
    downstream skipped), else FAILED. The per-poke job-submission overhead is
    accepted against the 300 s default interval. ``submit_and_wait`` is a
    closure so this sensor stays provider-free and unit-testable; the gcp/aws
    modules supply the provider-specific submission.

    ``payload`` is the engine submission payload (ECS/Cloud Run overrides,
    the Dataproc job dict). On the real provider operators it is a template
    field, rendered per attempt — but the ad-hoc per-poke operator built
    inside the closure is never a live task instance, so any Jinja in it
    (e.g. an ack-strategy ``{{ds}}`` file path) would reach the container as
    a literal. The sensor IS a live task instance: ``payload`` is declared a
    template field here, rendered fresh on every poke, and handed to the
    closure as its second argument.
    """
    def __init__(
        self,
        *,
        task_id: str,
        dataset: Optional[Union[str, StarlakeDataset]],
        source: Optional[str],
        submit_and_wait,
        payload=None,
        sentinel_path=None,
        sentinel_handlers=None,
        **kwargs
    ) -> None:
        kwargs.setdefault('mode', 'reschedule')
        super().__init__(
            task_id=task_id,
            dataset=dataset,
            source=source,
            **kwargs
        )
        self._submit_and_wait = submit_and_wait
        self.sl_payload = payload
        # story 6.12 (issue #122) — opt-in sentinel verdict: the token-bearing
        # path plus a zero-arg factory returning (exists_fn, delete_fn)
        # (Hook-based on the Airflow engines, lazy provider import inside).
        self._sentinel_path = sentinel_path
        self._sentinel_handlers = sentinel_handlers
        self.template_fields = tuple(getattr(self, "template_fields", ()) or ()) + ("sl_payload",)
        if sentinel_path:
            # issue #162 — the polled path is rendered like the payload that
            # carries it as --notReadySentinel: with a templated prefix, the
            # CLI would write the marker at the rendered path and the probe
            # read the raw one (never found → false READY)
            self.template_fields += ("_sentinel_path",)

    def poke(self, context) -> Optional[PokeReturnValue]:
        payload = self.sl_payload
        if self._sentinel_path:
            # runtime scope substitution into the submitted payload (the
            # --notReadySentinel arg travels inside it) — never Jinja
            payload = StarlakeAirflowJob._sl_sentinel_substitute_payload(payload, context)
        try:
            succeeded = bool(self._submit_and_wait(context, payload))
        except Exception as e:
            if self._sentinel_path and not StarlakeAirflowJob._sl_is_transient_api_error(e):
                # story 6.12 — sentinel mode: 'not ready' exits 0, so a failed
                # submission/run is a REAL failure → fail fast instead of
                # poking until timeout. A transient cloud API error that
                # refuses the submission is not: it pokes again (issue #173)
                StarlakeAirflowJob._sl_sentinel_engine_failure(self.task_id, e)
            # A failed submission (no files yet, or a transient error) pokes
            # again — the wall-clock timeout/soft_fail window is the terminal
            # concern, exactly like the shell sensor's retry_exit_code=None.
            logging.getLogger(__name__).info(
                f"Preload poke for {self.task_id}: no files yet or submission error "
                f"({e}); will poke again"
            )
            succeeded = False
        if succeeded and self._sentinel_path:
            exists_fn, delete_fn = self._sentinel_handlers()
            succeeded = StarlakeAirflowJob._sl_sentinel_ready(
                self._sentinel_path, context, exists_fn, delete_fn
            )
            if not succeeded:
                logging.getLogger(__name__).info(
                    f"Preload poke for {self.task_id}: not-ready sentinel "
                    f"present (consumed); will poke again"
                )
        return StarlakeAirflowJob._sl_pre_load_poke_verdict(succeeded)

class StarlakeEmptyOperator(StarlakeDatasetMixin, EmptyOperator):
    """StarlakeEmptyOperator."""
    def __init__(self, 
                 task_id: str, 
                 dataset: Optional[Union[str, StarlakeDataset]] = None, 
                 source: Optional[str] = None, 
                 **kwargs
        ) -> None:
        super().__init__(
            task_id=task_id, 
            dataset=dataset,
            source=source,
            **kwargs
        )
