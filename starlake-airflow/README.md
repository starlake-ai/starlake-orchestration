# starlake-airflow

**starlake-airflow** is the **[Starlake](https://starlake.ai)** Python Distribution for **Apache Airflow**.

It is recommended to use it in combination with **[starlake dag generation](https://docs.starlake.ai/guides/orchestrate/customization)**, but can be used directly as is in your **DAGs**.

For deep architectural details, see [ARCHITECTURE.md](https://github.com/starlake-ai/starlake-orchestration/blob/main/starlake-airflow/ARCHITECTURE.md).

## Prerequisites

Before installing starlake-airflow, ensure the following minimum versions are installed on your system:

- starlake: 1.5.7 or higher
- Python: 3.8 or higher
- Apache Airflow: 2.5.0 or higher (3.x supported). Airflow 2.5–2.9 are supported for the full data-aware round-trip, with some advanced features gated to higher versions — see [Airflow version compatibility](#airflow-version-compatibility).

### Airflow API Configuration

Starlake reads the Airflow metadata (datasets/assets, events, DAG runs) through `StarlakeAirflowApiClient`. On Airflow 2 that is the metadata database, with the REST API as a fallback; on Airflow 3 the Task SDK removed database access from tasks, so every lookup is a REST call and the client has to authenticate.

**A self-hosted instance mints the token itself.** Define these on the instance:

- `AIRFLOW__API__SECRET_KEY`
- `AIRFLOW__API_AUTH__JWT_SECRET`

and give the client an `airflow_api` connection carrying a login and a password: it POSTs them to `/auth/token` on Airflow 3, and uses them as basic auth on the Airflow 2 REST fallback.

**A Google-managed instance authenticates no login of its own.** Cloud Composer — on `*.composer.googleusercontent.com` or `*.composer.cloud.google.com` — runs no auth manager: there is no user database, so `/auth/token` has nothing to authenticate and an `airflow_api` connection has no object. Its API takes an OAuth 2.0 access token instead, which the client obtains from Application Default Credentials — on Composer, the service account the task already runs as — and refreshes per request. Nothing to configure and no credential to store anywhere: the client recognises those hosts. Two conditions on the environment: `google-auth` must be importable (it ships with `apache-airflow-providers-google`), and the account must hold the role Composer designates for API access, `roles/composer.user` — `roles/composer.worker` alone does not carry its `composer.dags.*` permissions.

Three options override that deduction (see [Options](#options)): `airflow_api_auth`, `airflow_api_base_url` and `airflow_api_conn_id`. They are read when the start task builds the client, never at DAG parse, so an **Airflow variable** of the same name settles the question for a whole instance without regenerating a single DAG.

## Installation

```bash
pip install starlake-orchestration[airflow] --upgrade
```

or

```bash
pip install starlake-airflow --upgrade
```

## StarlakeAirflowJob

`ai.starlake.airflow.StarlakeAirflowJob` is a factory class that extends the generic factory interface `ai.starlake.job.IStarlakeJob[BaseOperator, Dataset]`, `StarlakeAirflowOptions`, and `AirflowDataset`. It is responsible for **generating** the **Airflow tasks** that will run the [import](https://docs.starlake.ai/cli/import), [load](https://docs.starlake.ai/category/load) and [transform](https://docs.starlake.ai/category/transform) starlake commands.

### sl_import

Generates the Airflow task that will run the starlake [import](https://docs.starlake.ai/cli/stage) command.

```python
def sl_import(
    self,
    task_id: str,
    domain: str,
    tables: set=set(),
    **kwargs) -> BaseOperator:
    #...
```

| name    | type | description                                         |
| ------- | ---- | --------------------------------------------------- |
| task_id | str  | the optional task id (`{domain}_import` by default) |
| domain  | str  | the required domain to import                       |
| tables  | set  | the optional tables to import                       |

### sl_load

Generates the Airflow task that will run the starlake [load](https://docs.starlake.ai/cli/load) command.

```python
def sl_load(
    self,
    task_id: str,
    domain: str,
    table: str,
    spark_config: StarlakeSparkConfig=None,
    dataset: Optional[Union[StarlakeDataset, str]]=None,
    **kwargs) -> BaseOperator:
    #...
```

| name         | type                              | description                                                 |
| ------------ | --------------------------------- | ----------------------------------------------------------- |
| task_id      | str                               | the optional task id (`{domain}_{table}_load` by default) |
| domain       | str                               | the required domain of the table to load                    |
| table        | str                               | the required table to load                                  |
| spark_config | StarlakeSparkConfig               | the optional `ai.starlake.job.StarlakeSparkConfig`        |
| dataset      | Optional[Union[StarlakeDataset, str]] | the optional dataset to materialize                     |

### sl_transform

Generates the Airflow task that will run the starlake [transform](https://docs.starlake.ai/cli/transform) command.

```python
def sl_transform(
    self,
    task_id: str,
    transform_name: str,
    transform_options: str=None,
    spark_config: StarlakeSparkConfig=None,
    dataset: Optional[Union[StarlakeDataset, str]]=None,
    **kwargs) -> BaseOperator:
    #...
```

| name              | type                              | description                                            |
| ----------------- | --------------------------------- | ------------------------------------------------------ |
| task_id           | str                               | the optional task id (`{transform_name}` by default) |
| transform_name    | str                               | the transform to run                                   |
| transform_options | str                               | the optional transform options                         |
| spark_config      | StarlakeSparkConfig               | the optional `ai.starlake.job.StarlakeSparkConfig`   |
| dataset           | Optional[Union[StarlakeDataset, str]] | the optional dataset to materialize                |

### sl_job

Ultimately, all of these methods will call the `sl_job` method that needs to be **implemented** in all **concrete** factory classes.

```python
def sl_job(
    self,
    task_id: str,
    arguments: list,
    spark_config: StarlakeSparkConfig=None,
    dataset: Optional[Union[StarlakeDataset, str]]=None,
    task_type: Optional[TaskType]=None,
    **kwargs) -> BaseOperator:
    #...
```

| name         | type                              | description                                           |
| ------------ | --------------------------------- | ----------------------------------------------------- |
| task_id      | str                               | the required task id                                  |
| arguments    | list                              | the required arguments of the starlake command to run |
| spark_config | StarlakeSparkConfig               | the optional `ai.starlake.job.StarlakeSparkConfig`  |
| dataset      | Optional[Union[StarlakeDataset, str]] | the optional dataset to materialize               |
| task_type    | Optional[TaskType]                | the optional task type                                |

### Init

To initialize this class, you may specify the optional **pre load strategy** and **options** to use.

```python
def __init__(
    self,
    filename: Optional[str] = None,
    module_name: Optional[str] = None,
    pre_load_strategy: Union[StarlakePreLoadStrategy, str, None] = None,
    options: dict = {},
    **kwargs) -> None:
    #...
```

#### StarlakePreLoadStrategy

`ai.starlake.job.StarlakePreLoadStrategy` is an enum that defines the different **pre load strategies** that can be used to conditionally load tables within a domain.

The pre-load strategy is implemented by the `sl_pre_load` method that will generate the Airflow group of tasks corresponding to the chosen strategy.

```python
def sl_pre_load(
    self,
    domain: str,
    tables: set=set(),
    pre_load_strategy: Union[StarlakePreLoadStrategy, str, None]=None,
    **kwargs) -> BaseOperator:
    #...
```

| name              | type | description                                                        |
| ----------------- | ---- | ------------------------------------------------------------------ |
| domain            | str  | the domain to load                                                 |
| tables            | set  | the optional tables to pre-load                                    |
| tables            | set  | the optional tables to pre-load                                    |
| pre_load_strategy | str  | the optional pre load strategy (self.pre_load_strategy by default) |

##### NONE

The load of the domain will not be conditioned and no pre-load tasks will be executed.

![none strategy example](https://raw.githubusercontent.com/starlake-ai/starlake-orchestration/main/images/none.png)

##### IMPORTED

This strategy implies that at least one file is present in the landing area (`SL_ROOT/datasets/importing/{domain}` by default). If there is one or more files to load, the method `sl_import` will be called to import the domain before loading it, otherwise the loading of the domain will be skipped.

![imported strategy example](https://raw.githubusercontent.com/starlake-ai/starlake-orchestration/main/images/imported.png)

##### PENDING

This strategy implies that at least one file is present in the pending datasets area of the domain (`SL_ROOT/datasets/pending/{domain}` by default), otherwise the loading of the domain will be skipped.

![pending strategy example](https://raw.githubusercontent.com/starlake-ai/starlake-orchestration/main/images/pending.png)

##### ACK

This strategy implies that an **ack file** is present at the specified path (option `global_ack_file_path`), otherwise the loading of the domain will be skipped.

![ack strategy example](https://raw.githubusercontent.com/starlake-ai/starlake-orchestration/main/images/ack.png)

#### Options

The following options can be specified in all concrete factory classes. Options are resolved with the following priority: options dict, default value, Airflow Variable, environment variable.

| name                               | type | description                                                                                 |
| ---------------------------------- | ---- | ------------------------------------------------------------------------------------------- |
| **default_pool**                   | str  | pool of slots to use (`default_pool` by default)                                          |
| **tags**                           | str  | a list of tags to be applied to the dag                                                     |
| **start_date**                     | str  | optional start date of the dag                                                              |
| **end_date**                       | str  | optional end date of the dag                                                                |
| **catchup**                        | str  | whether to catch up the missed runs or not (`False` by default)                             |
| **sl_env_var**                     | str  | optional starlake environment variables passed as an encoded json string                    |
| **retries**                        | int  | optional number of retries to attempt before failing a task (`1` by default)                |
| **retry_delay**                    | int  | optional delay between retries in seconds (`300` by default)                                |
| **pre_load_strategy**              | str  | one of `none` (default), `imported`, `pending` or `ack`                                     |
| **global_ack_file_path**           | str  | path to the ack file (`{SL_DATASETS}/pending/{domain}/{{{{ds}}}}.ack` by default)          |
| **ack_wait_timeout**               | int  | timeout in seconds to wait for the ack file (`1 hour` by default); ignored in sensor mode   |
| **pre_load_sensor**                | bool | `true`/`false` (default `false`) — make the pre-load task WAIT, polling `starlake preload` until files arrive within `pre_load_timeout`. On the SHELL environment it is a `BashSensor` (reschedule mode). Since 0.6.7 (issue #93) it is also supported on the CLOUD environments (cloud_run, dataproc, fargate): the engine builds a **deferrable** operator when the provider operator supports it (a running **triggerer** is REQUIRED but cannot be verified at DAG-parse time — force the sensor fallback with `pre_load_deferrable=false` if none runs) (`retries`/`retry_delay` are derived from `pre_load_timeout`/`pre_load_poke_interval`, so each empty poke is a recorded task failure), or a **reschedule sensor** that submits one preload run per poke otherwise (see `pre_load_deferrable`) |
| **pre_load_deferrable**            | bool | `true`/`false` (default `true`) — CLOUD environments only: when `true`, prefer a deferrable operator (requires a running **triggerer**, which cannot be verified at DAG-parse time) if the provider operator supports it; set `false` to force the reschedule sensor fallback. The cloud_run `use_gcloud=true` path has no deferrable operator and always uses the sensor |
| **pre_load_poke_interval**         | int  | seconds between two pokes while waiting (`300` by default)                                  |
| **pre_load_timeout**               | int  | wall-clock timeout in seconds for the pre-load wait (`3600` by default); on timeout the task fails (or is skipped with `pre_load_sensor_soft_fail`) and the downstream loads are skipped |
| **pre_load_sensor_soft_fail**      | bool | `true`/`false` (default `false`) — on wait timeout mark the task SKIPPED instead of FAILED (run stays green) |
| **pre_load_not_ready_sentinel_path** | str | opt-in (absent/blank = off, zero change) — parent prefix for the CLI's `--notReadySentinel` marker (requires starlake CLI **1.5.15+**), resolved to `<prefix>/<domain>/<dag_id>__<task_id>__<run_id>.notready` (sanitized; task-scoped since 0.6.13, #137). Scheme is engine-gated at DAG-parse time: absolute local/`file://` on the shell (bash) engine, `gs://` on cloud_run/dataproc, `s3://` on fargate. See "Pre-load not-ready sentinel" below |
| **dataset_triggering_strategy**    | str  | the dataset triggering strategy to use                                                      |
| **max_active_runs**                | int  | maximum number of active DAG runs (`3` by default)                                          |
| **airflow_api_auth**               | str  | how the start task authenticates against the Airflow REST API: `jwt` (the instance mints the token, `POST /auth/token` on Airflow 3, basic auth on the Airflow 2 fallback) or `google` (an OAuth 2.0 access token from Application Default Credentials, the only way into a Google-managed instance). Unset: the `auth` key of the connection extra decides, then the instance host |
| **airflow_api_base_url**           | str  | the Airflow instance the start task queries (unset: `[api] base_url` from `airflow.cfg`)    |
| **airflow_api_conn_id**            | str  | the connection holding the REST API credentials (`airflow_api` by default)                  |

### Pre-load not-ready sentinel

Starlake CLI **1.5.15+** writes a zero-byte marker at `--notReadySentinel <uri>` on a "not ready" decision and exits **0** — a genuine crash still exits non-zero and never writes the marker. With `pre_load_not_ready_sentinel_path` set (strictly opt-in), the pre-load verdict becomes deterministic on every engine:

- **exit 0 + marker absent** → READY → proceed (`skip_or_start` proceeds — the bash wrappers echo the int-coded verdict `0`, the python cloud paths return a truthy `return_value`);
- **exit 0 + marker present** → the marker is **consumed (deleted first)**, then NOT READY is signaled through the existing primitive: falsy XCom → `skip_or_start` skips (one-shot), `exit 2`/poke-again (sensor mode, `retry_exit_code=2`), the retries-as-poke raise (deferrable waiting), poke-again (cloud sensor waiting);
- **non-zero exit / engine failure** → REAL FAILURE → the task fails NOW. This removes two documented deficiencies (opt-in only): the one-shot wrapper no longer swallows a crashed CLI as "nothing to load", and the waiting paths no longer poke a broken invocation until timeout. **Sentinel semantics win over `retry_on_failure`** for preload.
- **transient cloud API error that refuses a waiting pre-load's submission** → no execution exists, so it says nothing about the files: not a real failure (since 0.6.23, [#173](https://github.com/starlake-ai/starlake-orchestration/issues/173)). Applies to the python cloud paths with `pre_load_sensor=true` (on Cloud Run, with `use_gcloud=false`). The deferrable waiting spends one attempt of its budget; if the last attempt ends so, the task FAILS even with `pre_load_sensor_soft_fail=true`, as soft fail skips a "not ready", not an error. The poke sensor pokes again until its timeout. Transient means an unavailable service, throttling or quota, an internal error, an expired deadline or an unreachable endpoint (Google API 429/500/502/503/504; AWS throttling codes, HTTP 429 and 5xx, connection errors, and an ECS `RunTask` that finds no capacity). Anything else still fails NOW: another API error (`PermissionDenied`, `NotFound`, credentials that cannot be obtained), an execution that ran and failed, and any error once the execution has been accepted, but for a transient one met while waiting for it (next item), as a second execution could lose the verdict of the first one (with the `ack` strategy, the first one has deleted the ack file). Reading that verdict (the execution's state on resume, the marker) is itself tried again for a few seconds on a transient error.
- **transient cloud API error met while waiting for an accepted execution** → the execution runs, or ran: the **same** execution is waited for again, never submitted twice (since 0.6.26, [#175](https://github.com/starlake-ai/starlake-orchestration/issues/175)). The deferrable waiting defers to a trigger of starlake-airflow (`StarlakeCloudRunJobFinishedTrigger`, `StarlakeDataprocSubmitTrigger`, `StarlakeEcsTaskDoneTrigger`), which runs the provider's trigger again after a transient error (on ECS, the provider's trigger fails on a throttled `DescribeTasks`), carrying over what remains of the Cloud Run trigger's timeout and where the ECS trigger's log forwarding stopped; Dataproc's waiting defers to that trigger too when its first read of the job, right after the submission, meets a transient error. The poke sensor of Cloud Run (`use_gcloud=false`) reads the operation again after any error that follows its acceptance, as the provider's error does not tell a failed execution from a polling outage, and takes the verdict from the execution, within the operator's `timeout_seconds`; the one of Fargate waits for the ECS task itself, by its `arn`, with the provider's log forwarding, and stops it when the wait fails, as recent amazon providers do (`stop_task_on_failure`). Transient errors in a row end the wait after about nine minutes (waits of 10, 30, 60, 120 and 300 s; a wait that read the state without error for five minutes starts the count again), and so does any other error: the task then FAILS without a retry, as another attempt would submit another execution. Without the sentinel, such an error means "not ready" like any error: the attempt fails as one whose execution failed. **The triggerer imports these triggers by their module path: starlake-airflow must be installed where the triggerer runs**, as the cloud providers are (on Cloud Composer, the environment's PyPI packages are).
- **Dataproc job already done when the provider reads it right after its submission** (deferrable waiting) → the provider returns without deferring, and the pre-load now applies the verdict of the resume: READY, or the marker consumed (since 0.6.26, [#176](https://github.com/starlake-ai/starlake-orchestration/issues/176)). It returned the job id, which became the `return_value` XCom: `skip_or_start` read it as a failure and skipped the loads, with or without the sentinel, and the marker was left unread.

The run scope (`<dag_id>__<task_id>__<run_id>`, whitelist-sanitized — a manual-trigger run_id is user-controlled free text; the task_id is part of the scope since 0.6.13, #137: the per-table preload sensors of a multi-table domain poke concurrently under non-sequential executors, and a dag+run-only scope made them share and cross-consume one marker) is substituted at RUN time as data: on the bash paths it travels as the `SL_SENTINEL_SCOPE` env VALUE (Jinja renders the ids into the templated `env` field, never into shell code) and is re-sanitized in the flat wrapper via `tr`; on the python cloud paths it is substituted python-side at execute/poke time into both the submitted payload and the polled path; on the gcloud waiting sensor the sanitized scope is exported python-side around the poke (BashSensor has no `append_env`). On the asynchronous topologies (Cloud Run `cloud_run_async=true`, Fargate `fargate_async=true`), the completion task reads the marker under the scope of the submission task, whose execution wrote it (since 0.6.26, [#181](https://github.com/starlake-ai/starlake-orchestration/issues/181)): it read it under its own task id, never found it, and the delivery was loaded although it was not ready.

Per-engine consumption (inside the task that ran the CLI, or on the asynchronous topologies inside the task that waits for it): bash = `[ -f ]`/`rm -f`; cloud_run/dataproc python paths = `GCSHook` (honoring `gcp_conn_id` and `impersonation_chain`); cloud_run gcloud paths = `gcloud storage ls`/`rm` with the same impersonation CLI fragment as the other probes; fargate = `S3Hook` (honoring `aws_conn_id`). One combination is rejected loudly at DAG-parse time: `use_gcloud=true` + `cloud_run_async=true` + `retry_on_failure=true` + sentinel (that topology's completion sensor cannot carry a consume-then-signal verdict).

**Best-effort-write caveat** (CLI design): a failed marker write still exits 0 with no marker. For IMPORTED/PENDING this yields a no-op load; for **ACK** it can trigger a **premature load of un-acked data** — keep the sentinel prefix on reliable storage with the ACK strategy.

Known residuals (documented, by design):

- the gcloud paths of Cloud Run (`use_gcloud=true`) see the exit code of `gcloud`, not the error: a transient API error there still fails the task NOW;
- a submission that the API accepts but answers with a transient error (a deadline that expires on the way back) cannot be told from a refused one: the pre-load is submitted twice;
- with `pre_load_sensor_soft_fail=true`, a REAL failure on a waiting sensor surfaces as SKIPPED instead of FAILED (Airflow's sensors convert the fail-fast exception under `soft_fail`) — the downstream loads still never run and the failure still never pokes until timeout; soft fail explicitly trades alerting for green runs;
- on the python ASYNC one-shot topologies (cloud_run `use_gcloud=false`, `fargate_async=true`), the completion sensor consumes the marker while describing an already-finished execution: manually CLEARING that sensor (or a worker death in the tiny window between the delete and the poke verdict) re-reads the same execution with the marker gone → READY. Prefer `pre_load_sensor=true` waiting (which re-runs the CLI per attempt) when using the sentinel on those engines;
- the gcloud async status task's execution-describe probe keeps its pre-existing shape (an empty describe output reads as success); the sentinel STORAGE probe itself is three-state (present / absent / loud probe failure);
- `pre_load_not_ready_sentinel_path` is resolved from the options dict only (like the other `pre_load_*` options) — it is not read from Airflow Variables or environment variables.

### Default DAG Args

The following default DAG arguments are applied when no custom arguments are provided:

| arg               | value             |
| ----------------- | ----------------- |
| depends_on_past   | False             |
| start_date        | 2023-01-01        |
| email_on_failure  | False             |
| email_on_retry    | False             |
| retries           | 1                 |
| retry_delay       | 5 minutes         |
| max_active_runs   | 1                 |

## Data-aware scheduling

`StarlakeAirflowJob` is also responsible for recording the `outlets` related to the execution of each starlake command, useful for scheduling DAGs using **data-aware scheduling**.

The class extends `AirflowDataset` (which extends `AbstractEvent[Dataset]`), converting `StarlakeDataset` instances to Airflow `Dataset` objects with extras (URI, cron, freshness).

All the outlets that have been recorded are available in the `outlets` property of the instance of the concrete class.

```python
def __init__(
    self,
    pre_load_strategy: Union[StarlakePreLoadStrategy, str, None],
    options: dict=None,
    **kwargs) -> None:
    #...
    self.outlets: List[Dataset] = kwargs.get('outlets', [])

def sl_import(self, task_id: str, domain: str, tables: set=set(), **kwargs) -> BaseOperator:
    #...
    outlets = self.sl_outlets(domain, **kwargs)
    self.outlets += outlets
    kwargs.update({'outlets': outlets})
    #...

def sl_load(
    self,
    task_id: str,
    domain: str,
    table: str,
    spark_config: StarlakeSparkConfig=None,
    **kwargs) -> BaseOperator:
    #...
    outlets = self.sl_outlets(domain, **kwargs)
    self.outlets += outlets
    kwargs.update({'outlets': outlets})
    #...

def sl_transform(
    self,
    task_id: str,
    transform_name: str,
    transform_options: str=None,
    spark_config: StarlakeSparkConfig=None,
    **kwargs) -> BaseOperator:
    #...
    outlets = self.sl_outlets(domain, **kwargs)
    self.outlets += outlets
    kwargs.update({'outlets': outlets})
    #...
```

In conjunction with the starlake dag generation, the `outlets` property can be used to schedule **effortless** DAGs that will run the **transform** commands.

### Airflow version compatibility

The library supports **Apache Airflow 2.5.0 → 3.x** from a single codebase. It detects the installed Airflow version at runtime and adapts its behavior, so the full data-aware round-trip (a load DAG emits dataset outlets carrying Starlake's runtime metadata; a transform DAG is triggered by them and reads that metadata) works across the whole range. Some capabilities that depend on newer Airflow APIs are gated by version and degrade gracefully below their floor:

| Capability | Airflow floor | Below the floor |
| --- | --- | --- |
| Datasets (outlets / triggering) | 2.4 (2.5 for `triggering_dataset_events`) | n/a — 2.5 is the supported floor |
| Outlet `extra` carried onto the emitted event (`supports_inlet_events()`) | 2.10 (native `outlet_events` accessor) | forwarded by a thin `DatasetManager.register_dataset_change` wrapper so the runtime `extra` is not dropped (issue #125) |
| Conditional dataset scheduling — `DatasetAny`/`DatasetAll` via `\|`/`&` (`supports_dataset_conditions()`) | 2.9 | `ALL` uses a native flat-list schedule; `ANY` degrades to `ALL` (flat list) with a logged warning, since OR is not expressible (issue #127) |
| `retry_exit_code` on `BashOperator`/`BashSensor` (`supports_bash_retry_exit_code()`) | 2.10 | the pre-load sentinel drops `retry_exit_code` so the sensor still constructs; the closed {0,1,2} exit-code contract is a 2.10+ feature (issue #128) |
| Datetime XCom values (`xcom_stores_datetimes()`) | 2.6 (serde) | the `start` task pushes its interval as ISO 8601 strings, unless XCom pickling is enabled; the `sl_dates`/`ts_as_datetime` macros read both (issue #171) |
| Assets (replace datasets) (`supports_assets()`) | 3.0 | datasets are used instead |

Notes:

- **`supports_inlet_events()`** — `True` for Airflow >= 2.10.0: producers set the runtime `extra` through the native `outlet_events` accessor (older versions go through the forwarding wrapper above). The dataset-readiness check of `start_op()` (a `ShortCircuitOperator`) does not depend on it and runs on every supported version.
- **`supports_assets()`** — `True` for Airflow >= 3.0.0, enabling asset-based scheduling (`Asset`/`AssetAny`/`AssetAll`).
- The `scheduledDate` templating (`ts_as_datetime`/`sl_dates` macros) uses Jinja's `@pass_context` so it renders correctly during execution on every version, including Airflow 2.5–2.9 (issue #126).
- **Airflow 3 asset-triggered runs** are fully supported since 0.6.13 (issue #139): the task-SDK event shape (`Asset` keys mapped to `AssetEventDagRunReference` lists) is recognized by the `start` task's dataset checks, and the command templates are undefined-safe — an asset-triggered run carries **no data interval** and Airflow 3 omits `data_interval_end` from the Jinja context, so every call site renders `(data_interval_end | default(dag_run.run_after, true)) | ts` (the value is only a fallback: the macros prefer the `sl_data_interval_*` XComs pushed by `start`). Since 0.6.14 (issue #145) the same equivalence is applied to the DagRun payloads returned by the API client: a run with no data interval reports its non-nullable `run_after` as `data_interval_end`, so the `start` task can read the previous successful run's schedule date whatever triggered it.
- **Tables loaded by non-scheduled DAGs** (a manual, one-shot, bootstrap or replay load) no longer make a dataset-triggered transform end green having executed nothing — since 0.6.18 (issue #150), the `start` task no longer correlates them on the producing run's data interval, which such a run does not have on Airflow 3:
  - a triggering event whose dataset declares **no cron** is retained by its presence, with no lookup — whatever `data_cycle` says;
  - a cron-less dependency that did **not** trigger the run is found by **publication time**: its most recently published event after the previous successful run's trigger time, up to this run's trigger time (`run_after` on Airflow 3, the logical date on Airflow 2). Neither bound moves when a run is cleared, so re-executing `start` reproduces its verdict. `freshness` no longer caps such an event's `sl_scheduled_date`, and an event without `sl_scheduled_date` counts as present (a readable one still raises the `sl_data_interval_end` pushed by `start`).
  - a run that fails its check is still skipped silently; datasets produced by **scheduled** DAGs are correlated on their events' own scheduled date since 0.6.22 (issue #151, below).
- **Tables loaded by scheduled DAGs started between two ticks** no longer make a dataset-triggered transform end green having executed nothing — since 0.6.22 (issue #151), a scheduled dependency that did **not** trigger the run is no longer correlated on its producing run's data interval. A load started for the 06:00 tick by a `TriggerDagRunOperator` without logical date at 06:01 (no data interval on Airflow 3, so `run_after` stood in for it), or a deadline run publishing the 06:00 tick at 18:00, was admitted by no window:
  - the `start` task fetches the dependency's events published up to this run's trigger time (no longer its start date), from one window length before the window (an event dated ahead of its publication, such as a manual run given a future logical date, is still compared), and keeps those whose **own `sl_scheduled_date`** falls in the window. As for #150, a clear never moves these bounds, so re-executing `start` reproduces its verdict;
  - among them, the greatest `sl_scheduled_date` wins, the latest publication on a tie (a re-run of the same slot). **Behaviour change:** a replay of an earlier slot published last no longer wins over a later slot of the window. An event without a readable `sl_scheduled_date` is ignored when it comes from a foreign producer; one that carries Starlake's keys fails the check, as before;
  - the window of a later slot of the same frequency is no longer capped at the run's scheduled date: a run triggered by an earlier slot published late (a `0 3 * * *` file landing at 07:00) finds the `0 6 * * *` event of the day;
  - the interval start pushed as `sl_data_interval_start` is the greatest `sl_data_interval_end` pushed by the `start` tasks of the 10 most recent successful runs, the greatest scheduled date they accepted. A replay of an old date triggered last, or a manual run, which pushes none, no longer sets it. When none of them pushed one, the most recent run's data interval end is used, else the DAG start date;
  - this rests on a contract pinned by the tests: the `sl_scheduled_date` of a load or transform event equals the `--scheduledDate` its command ran with, for every run type (scheduled, backfill, manual with or without logical date, asset-triggered, re-executed after a clear) on Airflow 2 and 3, on every engine. **Behaviour change:** an explicit `scheduled_date` given to `sl_load`/`sl_transform` (a per-run file date pulled from an XCom) now dates the event too, not only the command.
- **A dependency without a tick on the run's day** (since 0.6.24, issue #177): a dependency whose cron skips the day of the run's scheduled date (a load from Monday to Saturday, for a Sunday run) is checked against its latest event: the window runs from the period of its latest tick up to the run's scheduled date. It used to wait for its next tick, a later day, so the DAG never ran for that day. On a day with a tick, the `start` task still waits for that tick, even a later one, when the dependency's cron is among the most frequent ones of the DAG (the crons with the shortest interval between two ticks).
- **The most frequent crons are measured around the run** (since 0.6.26, issue #183): whether a dependency's cron is among the most frequent ones (above) was measured from the wall clock, by the gap between its next two ticks. A load from Monday to Saturday checked after Friday's 06:00 tick was two days apart (Saturday, then Monday), not most frequent, and a Friday run accepted its Thursday event. The frequency of a cron is now the shortest gap between its latest tick at or before the run's scheduled date and its next two ticks, on the wall clock of the scheduled date's timezone: the same whenever the `start` task runs, a day for a load that fires every day but one, and a day for a daily load on the days clocks change. The data cycle's frequency and the optional and beyond-data-cycle comparisons are measured the same way.
- **A delivery spread over several ticks** (since 0.6.21, issue #167): with `data_cycle_enabled` and a **declared** `data_cycle`, a dependency whose cron fires in every period of the data cycle (e.g. `0 6 1-3 * *`, a monthly delivery whose files arrive on any of the first three days, with `data_cycle: monthly`) is checked from the start of the cycle period that holds the run's scheduled date up to that date: a file of 1 December is accepted in the run triggered on 2 December, the delivery of 2 November is refused in the run triggered on 1 December, and freshness no longer widens this window. Any other dependency keeps its own schedule window, and nothing changes without `data_cycle_enabled` or when `data_cycle` is not declared (the data cycle then defaults to the DAG's computed cron). **Behaviour change:** a DAG that already declares `data_cycle` with `data_cycle_enabled` sees its dependencies that fire in every period checked in the cycle window, without freshness widening. A dependency more frequent than the cycle is satisfied by any of its events since the start of the period (a daily table in a monthly cycle accepts its event of the 1st on the 20th). A dependency that fires only on the cycle ticks (`0 0 1 * *` in a monthly cycle) keeps its own window.
- The dataset-triggering strategy is set with the `dataset_triggering_strategy` option (`any` — default — or `all`). Below Airflow 2.9, `any` behaves as `all`; use Airflow >= 2.9 for true OR (`DatasetAny`) triggering.

Advanced opt-in features (deferrable cloud pre-load, the pre-load not-ready sentinel's forced exit-code contract, dataset aliases) remain 2.10+.

### StarlakeDatasetMixin

`StarlakeDatasetMixin` adds dataset outlet management and scheduled date rendering to operators. It is mixed into operators produced by the concrete job classes.

## On premise

### StarlakeAirflowBashJob

This class is a concrete implementation of `StarlakeAirflowJob` that generates tasks using `airflow.operators.bash.BashOperator`. Useful for **on premise** execution.

An additional `SL_STARLAKE_PATH` option is required to specify the **path** to the `starlake` **executable**.

#### StarlakeAirflowBashJob load Example

The following example shows how to use `StarlakeAirflowBashJob` to generate dynamically DAGs that **load** domains using `starlake` and record corresponding `outlets`.

```python
description="""example to load domain(s) using airflow starlake bash job"""

options = {
    # General options
    'sl_env_var':'{"SL_ROOT": "/starlake/samples/starbake"}',
    'pre_load_strategy':'imported',
    # Bash options
    'SL_STARLAKE_PATH':'/starlake/starlake.sh',
}

import sys

from ai.starlake.job import StarlakeSparkConfig
from ai.starlake.airflow import StarlakeAirflowOptions

def default_spark_config(*args, **kwargs) -> StarlakeSparkConfig:
    return StarlakeSparkConfig(
        memory=sys.modules[__name__].__dict__.get('spark_executor_memory', None),
        cores=sys.modules[__name__].__dict__.get('spark_executor_cores', None),
        instances=sys.modules[__name__].__dict__.get('spark_executor_instances', None),
        cls_options=StarlakeAirflowOptions(),
        options=options,
        **kwargs
    )
spark_config = getattr(sys.modules[__name__], "get_spark_config", default_spark_config)

from ai.starlake.airflow.bash import StarlakeAirflowBashJob

sl_job = StarlakeAirflowBashJob(options=options)

from ai.starlake.common import sanitize_id

import os

from airflow import DAG

from airflow.datasets import Dataset

from airflow.utils.task_group import TaskGroup

schedules= [{
    'schedule': 'None',
    'cron': None,
    'domains': [{
        'name':'starbake',
        'final_name':'starbake',
        'tables': [
            {
                'name': 'Customers',
                'final_name': 'Customers'
            },
            {
                'name': 'Ingredients',
                'final_name': 'Ingredients'
            },
            {
                'name': 'Orders',
                'final_name': 'Orders'
            },
            {
                'name': 'Products',
                'final_name': 'Products'
            }
        ]
    }]
}]

def generate_dag_name(schedule):
    dag_name = os.path.basename(__file__).replace(".py", "").replace(".pyc", "").lower()
    return (f"{dag_name}-{schedule['schedule']}" if len(schedules) > 1 else dag_name)

# [START instantiate_dag]
for schedule in schedules:
    tags = sl_job.get_context_var(var_name='tags', default_value="", options=options).split()
    for domain in schedule["domains"]:
        tags.append(domain["name"])
    _cron = schedule['cron']
    with DAG(dag_id=generate_dag_name(schedule),
             schedule=_cron,
             default_args=sys.modules[__name__].__dict__.get('default_dag_args', sl_job.default_dag_args()),
             catchup=False,
             tags=list(set([tag.upper() for tag in tags])),
             description=description,
             start_date=sl_job.start_date,
             end_date=sl_job.end_date) as dag:
        start = sl_job.dummy_op(task_id="start")

        post_tasks = sl_job.post_tasks(dag=dag)

        pre_load_tasks = sl_job.sl_pre_load(domain=domain["name"], tables=set([table['name'] for table in domain['tables']]), params={'cron':_cron}, dag=dag)

        def generate_task_group_for_domain(domain):
            with TaskGroup(group_id=sanitize_id(f'{domain["name"]}_load_tasks')) as domain_load_tasks:
                for table in domain["tables"]:
                    load_task_id = sanitize_id(f'{domain["name"]}_{table["name"]}_load')
                    spark_config_name=StarlakeAirflowOptions.get_context_var('spark_config_name', f'{domain["name"]}.{table["name"]}'.lower(), options)
                    sl_job.sl_load(
                        task_id=load_task_id,
                        domain=domain["name"],
                        task_id=load_task_id,
                        domain=domain["name"],
                        table=table["name"],
                        spark_config=spark_config(spark_config_name, **sys.modules[__name__].__dict__.get('spark_properties', {})),
                        params={'cron':_cron},
                        dag=dag
                    )
            return domain_load_tasks

        all_load_tasks = [generate_task_group_for_domain(domain) for domain in schedule["domains"]]

        if pre_load_tasks:
            start >> pre_load_tasks >> all_load_tasks
        else:
            start >> all_load_tasks

        end = sl_job.dummy_op(task_id="end", outlets=[Dataset(sl_job.sl_dataset(dag.dag_id, cron=_cron), {"source": dag.dag_id})])

        all_load_tasks >> end

        if post_tasks:
            all_done = sl_job.dummy_op(task_id="all_done")
            all_load_tasks >> all_done >> post_tasks >> end
```

![dag generated with StarlakeAirflowBashJob](https://raw.githubusercontent.com/starlake-ai/starlake-orchestration/main/images/dagsWithStarlakeAirflowBashJob.png)

#### StarlakeAirflowBashJob Transform Examples

The following example shows how to use `StarlakeAirflowBashJob` to generate dynamically **transform** Jobs using `starlake` and record corresponding `outlets`.

```python
options = {
    # General options
    'sl_env_var':'{"SL_ROOT": "/starlake/samples/starbake"}',
    'pre_load_strategy':'imported',
    # Bash options
    'SL_STARLAKE_PATH':'/starlake/starlake.sh',
}

import sys

from ai.starlake.job import StarlakeSparkConfig
from ai.starlake.airflow import StarlakeAirflowOptions

def default_spark_config(*args, **kwargs) -> StarlakeSparkConfig:
    return StarlakeSparkConfig(
        memory=sys.modules[__name__].__dict__.get('spark_executor_memory', None),
        cores=sys.modules[__name__].__dict__.get('spark_executor_cores', None),
        instances=sys.modules[__name__].__dict__.get('spark_executor_instances', None),
        cls_options=StarlakeAirflowOptions(),
        options=options,
        **kwargs
    )
spark_config = getattr(sys.modules[__name__], "get_spark_config", default_spark_config)

from ai.starlake.airflow.bash import StarlakeAirflowBashJob

#optional variable jobs as a dict of all options to apply by job
#eg jobs = {"task1 domain.task1 name": {"options": "task1 transform options"}, "task2 domain.task2 name": {"options": "task2 transform options"}}
sl_job = StarlakeAirflowBashJob(options=dict(options, **sys.modules[__name__].__dict__.get('jobs', {})))

from ai.starlake.common import sanitize_id, sort_crons_by_frequency, sl_cron_start_end_dates
from ai.starlake.job import StarlakeSparkConfig

import json
import os
import sys
from typing import Set

from airflow import DAG

from airflow.datasets import Dataset

from airflow.utils.task_group import TaskGroup

cron = "None"

_cron = None if cron == "None" else cron

task_deps=json.loads("""[ {
  "data" : {
    "name" : "Customers.HighValueCustomers",
    "typ" : "task",
    "parent" : "Customers.CustomerLifeTimeValue",
    "parentTyp" : "task",
    "parentRef" : "CustomerLifetimeValue",
    "sink" : "Customers.HighValueCustomers"
  },
  "children" : [ {
    "data" : {
      "name" : "Customers.CustomerLifeTimeValue",
      "typ" : "task",
      "parent" : "starbake.Customers",
      "parentTyp" : "table",
      "parentRef" : "starbake.Customers",
      "sink" : "Customers.CustomerLifeTimeValue"
    },
    "children" : [ {
      "data" : {
        "name" : "starbake.Customers",
        "typ" : "table",
        "parentTyp" : "unknown"
      },
      "task" : false
    }, {
      "data" : {
        "name" : "starbake.Orders",
        "typ" : "table",
        "parentTyp" : "unknown"
      },
      "task" : false
    } ],
    "task" : true
  } ],
  "task" : true
} ]""")

run_dependencies: bool = sl_job.get_context_var(var_name='run_dependencies', default_value='False', options=options).lower() == 'true'

datasets: Set[str] = set()

cronDatasets: dict = dict()

_filtered_datasets: Set[str] = set(sys.modules[__name__].__dict__.get('filtered_datasets', []))

from typing import List

first_level_tasks: set = set()

dependencies: set = set()

def load_task_dependencies(task):
    if 'children' in task:
        for subtask in task['children']:
            dependencies.add(subtask['data']['name'])
            load_task_dependencies(subtask)

for task in task_deps:
    task_id = task['data']['name']
    first_level_tasks.add(task_id)
    _filtered_datasets.add(sanitize_id(task_id).lower())
    load_task_dependencies(task)

def _load_datasets(task: dict):
    if 'children' in task:
        for child in task['children']:
            dataset = sanitize_id(child['data']['name']).lower()
            if dataset not in datasets and dataset not in _filtered_datasets:
                childCron = None if child['data'].get('cron') == 'None' else child['data'].get('cron')
                if childCron :
                    cronDataset = sl_job.sl_dataset(dataset, cron=childCron)
                    datasets.add(cronDataset)
                    cronDatasets[cronDataset] = childCron
                else :
                  datasets.add(dataset)

def _load_schedule():
    if _cron:
        schedule = _cron
    elif not run_dependencies : # the DAG will do not depend on any datasets because all the related dependencies will be executed
        for task in task_deps:
            _load_datasets(task)
        schedule = list(map(lambda dataset: Dataset(dataset), datasets))
    else:
        schedule = None
    return schedule

tags = sl_job.get_context_var(var_name='tags', default_value="", options=options).split()

def ts_as_datetime(ts):
  # Convert ts to a datetime object
  from datetime import datetime
  return datetime.fromisoformat(ts)

_user_defined_macros = sys.modules[__name__].__dict__.get('user_defined_macros', dict())
_user_defined_macros["sl_dates"] = sl_cron_start_end_dates
_user_defined_macros["ts_as_datetime"] = ts_as_datetime

catchup: bool = _cron is not None and sl_job.get_context_var(var_name='catchup', default_value='False', options=options).lower() == 'true'

# [START instantiate_dag]
with DAG(dag_id=os.path.basename(__file__).replace(".py", "").replace(".pyc", "").lower(),
         schedule=_load_schedule(),
         default_args=sys.modules[__name__].__dict__.get('default_dag_args', sl_job.default_dag_args()),
         catchup=catchup,
         user_defined_macros=_user_defined_macros,
         user_defined_filters=sys.modules[__name__].__dict__.get('user_defined_filters', None),
         tags=list(set([tag.upper() for tag in tags])),
         description=description,
         start_date=sl_job.start_date,
         end_date=sl_job.end_date) as dag:

    start = sl_job.dummy_op(task_id="start")

    pre_tasks = sl_job.pre_tasks(dag=dag)

    post_tasks = sl_job.post_tasks(dag=dag)

    if _cron:
        cron_expr = _cron
    elif datasets.__len__() == cronDatasets.__len__() and set(cronDatasets.values()).__len__() > 0:
        sorted_crons = sort_crons_by_frequency(set(cronDatasets.values()), period=sl_job.get_context_var(var_name='cron_period_frequency', default_value='week', options=options))
        cron_expr = sorted_crons[0][0]
    else:
        cron_expr = None

    if cron_expr:
        transform_options = "{{sl_dates(params.cron_expr, ts_as_datetime((data_interval_end | default(dag_run.run_after, true)) | ts))}}"
    else:
        transform_options = None

    def create_task(airflow_task_id: str, task_name: str, task_type: str):
        spark_config_name=StarlakeAirflowOptions.get_context_var('spark_config_name', task_name.lower(), options)
        if (task_type == 'task'):
            return sl_job.sl_transform(
                task_id=airflow_task_id,
                transform_name=task_name,
                transform_options=transform_options,
                spark_config=spark_config(spark_config_name, **sys.modules[__name__].__dict__.get('spark_properties', {})),
                params={'cron':_cron, 'cron_expr':cron_expr},
                dag=dag
            )
        else:
            load_domain_and_table = task_name.split(".",1)
            domain = load_domain_and_table[0]
            table = load_domain_and_table[1]
            return sl_job.sl_load(
                task_id=airflow_task_id,
                domain=domain,
                table=table,
                spark_config=spark_config(spark_config_name, **sys.modules[__name__].__dict__.get('spark_properties', {})),
                params={'cron':_cron},
                dag=dag
            )

    # build taskgroups recursively
    def generate_task_group_for_task(task):
        task_name = task['data']['name']
        airflow_task_group_id = sanitize_id(task_name)
        airflow_task_id = airflow_task_group_id
        task_type = task['data']['typ']
        if (task_type == 'task'):
            airflow_task_id = airflow_task_group_id + "_task"
        else:
            airflow_task_id = airflow_task_group_id + "_table"

        children = []
        if run_dependencies and 'children' in task:
            children = task['children']
        else:
            for child in task.get('children', []):
                if child['data']['name'] in first_level_tasks:
                    children.append(child)

        if children.__len__() > 0:
            with TaskGroup(group_id=airflow_task_group_id) as airflow_task_group:
                for transform_sub_task in children:
                    generate_task_group_for_task(transform_sub_task)
                upstream_tasks = list(airflow_task_group.children.values())
                airflow_task = create_task(airflow_task_id, task_name, task_type)
                airflow_task.set_upstream(upstream_tasks)
            return airflow_task_group
        else:
            airflow_task = create_task(airflow_task_id=airflow_task_id, task_name=task_name, task_type=task_type)
            return airflow_task

    all_transform_tasks = [generate_task_group_for_task(task) for task in task_deps if task['data']['name'] not in dependencies]

    if pre_tasks:
        start >> pre_tasks >> all_transform_tasks
    else:
        start >> all_transform_tasks

    extra: dict = {"source": dag.dag_id}
    outlets: List[Dataset] = [Dataset(sl_job.sl_dataset(dag.dag_id, cron=_cron), extra)]
    if set(cronDatasets.values()).__len__() > 1: # we have at least 2 distinct cron expressions
        # we sort the cron datasets by frequency (most frequent first)
        sorted_crons = sort_crons_by_frequency(set(cronDatasets.values()), period=sl_job.get_context_var(var_name='cron_period_frequency', default_value='week', options=options))
        # we exclude the most frequent cron dataset
        least_frequent_crons = set([expr for expr, _ in sorted_crons[1:sorted_crons.__len__()]])
        for dataset, cron in cronDatasets.items() :
            # we republish the least frequent scheduled datasets
            if cron in least_frequent_crons:
                outlets.append(Dataset(dataset, extra))

    end = sl_job.dummy_op(task_id="end", outlets=outlets)

    all_transform_tasks >> end

    if post_tasks:
        all_done = sl_job.dummy_op(task_id="all_done")
        all_transform_tasks >> all_done >> post_tasks >> end

```

![transform without dependencies](https://raw.githubusercontent.com/starlake-ai/starlake-orchestration/main/images/bashTransformWithoutDependencies.png)

If you want to load the dependencies, you just need to set the `run_dependencies` option to `True`:

![transform with dependencies](https://raw.githubusercontent.com/starlake-ai/starlake-orchestration/main/images/bashTransformWithDependencies.png)

## Google Cloud Platform

### StarlakeAirflowDataprocJob

This class is a concrete implementation of `StarlakeAirflowJob` that overrides the `sl_job` method to run starlake commands by submitting **Dataproc jobs** to a configured **Dataproc cluster**.

It manages the full cluster lifecycle (create, submit, delete) by delegating to an instance of the `ai.starlake.airflow.gcp.StarlakeAirflowDataprocCluster` class, which is responsible for:

- **create** the **Dataproc cluster** by instantiating `airflow.providers.google.cloud.operators.dataproc.DataprocCreateClusterOperator`
- **submit Dataproc job** to the latter by instantiating `airflow.providers.google.cloud.operators.dataproc.DataprocSubmitJobOperator`
- **delete** the **Dataproc cluster** by instantiating `airflow.providers.google.cloud.operators.dataproc.DataprocDeleteClusterOperator`

This instance is available in the `cluster` property of the `StarlakeAirflowDataprocJob` class and can be configured using the `ai.starlake.airflow.gcp.StarlakeAirflowDataprocClusterConfig` class.

The creation of the **Dataproc cluster** can be performed by calling the `create_cluster` method of the `cluster` property or by calling the `pre_tasks` method of the StarlakeAirflowDataprocJob (the call to the `pre_load` method will, behind the scene, call the `pre_tasks` method and add the optional resulting task to the group of Airflow tasks).

The deletion of the **Dataproc cluster** can be performed by calling the `delete_cluster` method of the `cluster` property or by calling the `post_tasks` method of the StarlakeAirflowDataprocJob.

#### Dataproc cluster configuration

Additional options may be specified to configure the **Dataproc cluster**.

| name                             | type | description                                                                                                                       |
| -------------------------------- | ---- | --------------------------------------------------------------------------------------------------------------------------------- |
| **cluster_id**                   | str  | the optional unique id of the cluster that will participate in the definition of the Dataproc cluster name (if not specified)     |
| **dataproc_name**                | str  | the optional dataproc name of the cluster that will participate in the definition of the Dataproc cluster name (if not specified) |
| **dataproc_project_id**          | str  | the optional dataproc project id (the project id on which the composer has been instantiated by default)                          |
| **dataproc_region**              | str  | the optional region (`europe-west1` by default)                                                                                 |
| **dataproc_subnet**              | str  | the optional subnet (the `default` subnet if not specified)                                                                     |
| **dataproc_service_account**     | str  | the optional service account (`service-{self.project_id}@dataproc-accounts.iam.gserviceaccount.com` by default)                 |
| **dataproc_image_version**       | str  | the image version of the dataproc cluster (`2.2-debian1` by default)                                                            |
| **dataproc_master_machine_type** | str  | the optional master machine type (`n1-standard-4` by default)                                                                   |
| **dataproc_master_disk_type**    | str  | the optional master disk type (`pd-standard` by default)                                                                        |
| **dataproc_master_disk_size**    | int  | the optional master disk size (`1024` by default)                                                                               |
| **dataproc_worker_machine_type** | str  | the optional worker machine type (`n1-standard-4` by default)                                                                   |
| **dataproc_worker_disk_type**    | str  | the optional worker disk type (`pd-standard` by default)                                                                        |
| **dataproc_worker_disk_size**    | int  | the optional worker disk size (`1024` by default)                                                                               |
| **dataproc_num_workers**         | int  | the optional number of workers (`4` by default)                                                                                 |
| **dataproc_cluster_metadata**    | str  | the metadata to add to the dataproc cluster specified as a map in json format                                                     |

All of these options will be used by default if no **StarlakeAirflowDataprocClusterConfig** was defined when instantiating **StarlakeAirflowDataprocCluster** or if the latter was not defined when instantiating **StarlakeAirflowDataprocJob**.

#### Dataproc Job configuration

Additional options may be specified to configure the **Dataproc job**.

| name                         | type | description                                                                  |
| ---------------------------- | ---- | ---------------------------------------------------------------------------- |
| **spark_jar_list**           | str  | the required list of spark jars to be used (using `,` as separator)          |
| **spark_bucket**             | str  | the required bucket to use for spark and bigquery temporary storage             |
| **spark_job_main_class**     | str  | the optional main class of the spark job (`ai.starlake.job.Main` by default) |
| **spark_executor_memory**    | str  | the optional amount of memory to use per executor process (`11g` by default) |
| **spark_executor_cores**     | int  | the optional number of cores to use on each executor (`4` by default)        |
| **spark_executor_instances** | int  | the optional number of executor instances (`1` by default)                   |

`spark_executor_memory`, `spark_executor_cores` and `spark_executor_instances` options will be used by default if no **StarlakeSparkConfig** was passed to the `sl_load` and `sl_transform` methods.

#### StarlakeAirflowDataprocJob load Example

The following example shows how to use `StarlakeAirflowDataprocJob` to generate dynamically DAGs that **load** domains using `starlake` and record corresponding `outlets`.

```python
description="""example to load domain(s) using airflow starlake dataproc job"""

options = {
    # General options
    'sl_env_var':'{"SL_ROOT": "gcs://starlake/samples/starbake"}',
    'pre_load_strategy':'pending',
    'sl_env_var':'{"SL_ROOT": "gcs://starlake/samples/starbake"}',
    'pre_load_strategy':'pending',
    # Dataproc cluster configuration
    'dataproc_project_id':'starbake',
    # Dataproc job configuration
    'spark_bucket':'my-bucket',
    'spark_jar_list':'gcs://artifacts/starlake.jar',
    # Dataproc job configuration
    'spark_bucket':'my-bucket',
    'spark_jar_list':'gcs://artifacts/starlake.jar',
}

from ai.starlake.airflow.gcp import StarlakeAirflowDataprocJob

sl_job = StarlakeAirflowDataprocJob(options=options)

# all the code following the instantiation of the starlake job is exactly the same as that defined for StarlakeAirflowBashJob
#...
```

![dag generated with StarlakeAirflowDataprocJob](https://raw.githubusercontent.com/starlake-ai/starlake-orchestration/main/images/dagsWithStarlakeAirflowDataprocJob.png)

### StarlakeAirflowCloudRunJob

This class is a concrete implementation of `StarlakeAirflowJob` that overrides the `sl_job` method to run starlake commands by executing a **Cloud Run job**.

Cloud Run supports three execution modes via the `CloudRunMode` enum:

- **SYNC** -- synchronous execution, the operator waits for the job to complete
- **ASYNC** -- asynchronous execution with a sensor that polls for completion
- **DEFER** -- deferrable execution using Airflow's async event loop

#### Cloud Run job configuration

Additional options may be specified to configure the **Cloud Run job**.

| name                                | type  | description                                                                                               |
| ----------------------------------- | ----- | --------------------------------------------------------------------------------------------------------- |
| **cloud_run_project_id**      | str   | the required cloud run project id (the project id on which the composer has been instantiated by default) |
| **cloud_run_job_name**        | str   | the required name of the cloud run job                                                                    |
| **cloud_run_job_region**      | str   | the optional region (defaults to `GCP_REGION` env var)                                                  |
| **cloud_run_service_account** | str   | the optional cloud run service account                                                                    |
| **cloud_run_async**           | bool  | the optional flag to run the cloud run job asynchronously (`True` by default)                           |
| **cloud_run_async_poke_interval** | float | the optional poke interval for async sensor in seconds (`30` by default)                            |
| **retry_on_failure**          | bool  | the optional flag governing the **pre-load** task on failure (`False` by default): `false` swallows a failed preload (the `skip_or_start` XCom gating skips downstream loads), `true` fails the task so `retries` re-run it (retries-as-poke); in async gcloud mode it also switches the completion topology (sensor with `retry_exit_code` instead of the status task). Since 0.6.4 (issue #92) a failed **load/transform/stage** job always fails the task, whatever this flag |
| **retry_delay_in_seconds**    | float | the optional delay in seconds to wait before retrying the cloud run job (`10` by default)               |
| **use_gcloud**                | bool  | whether to use the gcloud command or the google cloud run python operator (`True` by default)           |

If the execution has been parameterized to be **asynchronous**, an `airflow.sensors.base.BaseSensorOperator` will be instantiated to wait for the completion of the **Cloud Run job** execution.

The asynchronous job is a `<task_id>_wait` task group whose children are named by their role: `<task_id>_wait.submit` submits the execution, `<task_id>_wait.check_completion` waits for it to complete and, on the gcloud path without `retry_on_failure`, `<task_id>_wait.get_completion_status` checks its status.

**Behaviour change** (since 0.6.25, issue #179): the children used to repeat the task id (`<task_id>_wait.<task_id>`, `<task_id>_wait.<task_id>_check_completion`, `<task_id>_wait.<task_id>_get_completion_status`). With a long table name inside the two groups of the load template, their `ti.finish.<dag_id>.<task_id>.<state>` stat names went past Airflow's 250-character limit (254 characters for the sensor at `up_for_reschedule`, with a 38-character table name), and Cloud Composer failed the sensor although the job had succeeded. The task id now appears once in these ids, in the group's prefix. When upgrading:

- pause the DAGs that run asynchronous Cloud Run or Fargate jobs and let their runs finish first. In a run still in progress, Airflow can mark the tasks under the old ids as removed and run the new ones: the job is then submitted again (a second load) and its asset event is emitted again;
- update what refers to the old ids outside the DAG: an `ExternalTaskSensor` in another DAG, an `airflow tasks clear -t` pattern, alerts or dashboards on task ids or on `ti.finish.*` stat names;
- the runs made before the upgrade keep the old ids in their history. To run one of them again, clear its `<task_id>_wait` group too: a `skip_or_start` task cleared alone would not find the pre-load's verdict, recorded under the old id, and would skip the loads.

The following SVG diagrams illustrate key Cloud Run execution flows:

![Cloud Run execution paths](https://raw.githubusercontent.com/starlake-ai/starlake-orchestration/main/starlake-airflow/images/cloud-run-execution-paths.svg)

#### StarlakeAirflowCloudRunJob load Examples

The following examples show how to use `StarlakeAirflowCloudRunJob` to generate dynamically DAGs that **load** domains using `starlake` and record corresponding `outlets`.

##### Synchronous execution

```python
description="""example to load domain(s) using airflow starlake cloud run job synchronously"""

options = {
    # General options
    'sl_env_var':'{"SL_ROOT": "gs://my-bucket/starbake"}',
    'pre_load_strategy':'ack',
    'global_ack_file_path':'gs://my-bucket/starbake/pending/HighValueCustomers/2024-22-01.ack',
    'sl_env_var':'{"SL_ROOT": "gs://my-bucket/starbake"}',
    'pre_load_strategy':'ack',
    'global_ack_file_path':'gs://my-bucket/starbake/pending/HighValueCustomers/2024-22-01.ack',
    # Cloud run options
    'cloud_run_job_name':'starlake',
    'cloud_run_project_id':'starbake',
    'cloud_run_async':'False'
}

from ai.starlake.airflow.gcp import StarlakeAirflowCloudRunJob

sl_job = StarlakeAirflowCloudRunJob(options=options)
# all the code following the instantiation of the starlake job is exactly the same as that defined for StarlakeAirflowBashJob
#...
```

![dag generated with StarlakeAirflowCloudRunJob synchronously](https://raw.githubusercontent.com/starlake-ai/starlake-orchestration/main/images/dagsWithStarlakeAirflowCloudRunJobSynchronous.png)

##### Asynchronous execution

```python
description="""example to load domain(s) using airflow starlake cloud run job asynchronously"""

options = {
    # General options
    'sl_env_var':'{"SL_ROOT": "gs://my-bucket/starbake"}',
    'pre_load_strategy':'pending',
    'sl_env_var':'{"SL_ROOT": "gs://my-bucket/starbake"}',
    'pre_load_strategy':'pending',
    # Cloud run options
    'cloud_run_job_name':'starlake',
    'cloud_run_job_name':'starlake',
    'cloud_run_project_id':'starbake',
    'cloud_run_async':'True',
    'retry_on_failure':'True'
}

# all the code following the options is exactly the same as that defined above
#...
```

![dag generated with StarlakeAirflowCloudRunJob asynchronously](https://raw.githubusercontent.com/starlake-ai/starlake-orchestration/main/images/dagsWithStarlakeAirflowCloudRunJobAsynchronous.png)

## Amazon Web Services

### StarlakeAirflowFargateJob

This class is a concrete implementation of `StarlakeAirflowJob` that overrides the `sl_job` method to run starlake commands by executing tasks on **AWS Fargate** using `airflow.providers.amazon.aws.operators.ecs.EcsRunTaskOperator`.

Fargate supports two execution modes:

- **Synchronous** -- the operator waits for the ECS task to complete (`fargate_async=False`)
- **Asynchronous** -- the task is launched and an `EcsTaskStateSensor` polls for completion (`fargate_async=True`, default). They form a `<task_id>_wait` task group: `<task_id>_wait.submit` launches the task and `<task_id>_wait.check_completion` waits for it. Before 0.6.25 (issue #179), they were `<task_id>_wait.<task_id>` and `<task_id>_wait.<task_id>_check_completion`: see the Cloud Run section for the upgrade

#### Fargate job configuration

Additional options may be specified to configure the **Fargate job**.

| name                                       | type  | description                                                                                     |
| ------------------------------------------ | ----- | ----------------------------------------------------------------------------------------------- |
| **aws_conn_id**                      | str   | the optional AWS connection id (`aws_default` by default)                                     |
| **aws_profile**                      | str   | the optional AWS profile (`default` by default)                                               |
| **aws_region**                       | str   | the optional AWS region (`eu-west-3` by default)                                              |
| **aws_cluster_name**                 | str   | the required ECS cluster name                                                                   |
| **aws_task_definition_name**         | str   | the required ECS task definition name                                                           |
| **aws_task_definition_container_name** | str | the required container name within the task definition                                          |
| **aws_task_private_subnets**         | str   | the required private subnets for the Fargate task (comma-separated)                             |
| **aws_task_security_groups**         | str   | the required security groups for the Fargate task (comma-separated)                             |
| **cpu**                              | int   | the optional container CPU units (`1024` by default)                                          |
| **memory**                           | int   | the optional container memory in MiB (`2048` by default)                                      |
| **fargate_async**                    | bool  | the optional flag to run asynchronously (`True` by default)                                   |
| **fargate_async_poke_interval**      | float | the optional poke interval for async sensor in seconds (`30` by default)                      |
| **retry_on_failure**                 | bool  | the optional flag governing the **pre-load** task on failure (`False` by default): `false` swallows a failed preload (its `False` XCom lets `skip_or_start` skip downstream loads), `true` fails the task so `retries` re-run it (retries-as-poke, sync mode only). Since 0.6.4 (issue #92) a failed **load/transform/stage** job always fails the task, whatever this flag |

#### StarlakeAirflowFargateJob load Example

The following example shows how to use `StarlakeAirflowFargateJob` to generate dynamically DAGs that **load** domains using `starlake` on AWS Fargate.

```python
description="""example to load domain(s) using airflow starlake fargate job"""

options = {
    # General options
    'sl_env_var':'{"SL_ROOT": "s3://my-bucket/starbake"}',
    'pre_load_strategy':'imported',
    # Fargate options
    'aws_cluster_name':'my-ecs-cluster',
    'aws_task_definition_name':'starlake-task',
    'aws_task_definition_container_name':'starlake',
    'aws_task_private_subnets':'subnet-abc123,subnet-def456',
    'aws_task_security_groups':'sg-abc123',
    'fargate_async':'True',
}

from ai.starlake.airflow.aws import StarlakeAirflowFargateJob

sl_job = StarlakeAirflowFargateJob(options=options)

# all the code following the instantiation of the starlake job is exactly the same as that defined for StarlakeAirflowBashJob
#...
```

## Additional SVG Diagrams

The following SVG diagrams provide visual reference for key internal flows:

- [Start operation branching](https://raw.githubusercontent.com/starlake-ai/starlake-orchestration/main/starlake-airflow/images/start-op-branching.svg) -- how the `start_op()` uses `ShortCircuitOperator` with dataset readiness validation
- [Check datasets flow](https://raw.githubusercontent.com/starlake-ai/starlake-orchestration/main/starlake-airflow/images/check-datasets-flow.svg) -- the dataset readiness checking process
- [XCom data flow](https://raw.githubusercontent.com/starlake-ai/starlake-orchestration/main/starlake-airflow/images/xcom-data-flow.svg) -- how data flows through XCom between tasks

## Azure

Azure support is planned for a future release.
