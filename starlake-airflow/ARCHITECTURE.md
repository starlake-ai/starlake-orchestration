# Starlake Airflow — Architecture Reference

This document describes the internal architecture of the `starlake-airflow` module. It is intended for contributors, AI agents, and anyone extending the framework or migrating to Airflow 3.

For usage documentation, see [README.md](README.md).
For core module architecture, see [starlake-orchestration/ARCHITECTURE.md](../starlake-orchestration/ARCHITECTURE.md).

## Role Within the Framework

The Airflow module **concretizes** the core `starlake-orchestration` abstractions for Apache Airflow. It binds the four generic type variables:

| TypeVar | Airflow Concrete Type (resolved by `compat.py`) |
|---------|----------------------|
| `U` (pipeline) | `airflow.DAG` |
| `T` (task) | `BaseOperator` — `airflow.sdk.bases.operator` (3.x) / `airflow.models.baseoperator` (2.x) |
| `GT` (task group) | `TaskGroup` — `airflow.sdk` (3.x) / `airflow.utils.task_group` (2.x) |
| `E` (event) | `Dataset` — `airflow.sdk.Asset` (3.x) / `airflow.datasets.Dataset` (2.x) |

## Package Structure

```
ai.starlake.airflow/
├── compat.py                           Airflow 2/3 import fallbacks and version helpers
├── starlake_airflow_options.py         StarlakeAirflowOptions
├── starlake_airflow_api.py             StarlakeAirflowApiClient (metadata DB / REST v1 / REST v2),
│                                       DotDict, to_dotdict
├── starlake_airflow_job.py             StarlakeAirflowJob, AirflowDataset, StarlakeDatasetMixin,
│                                       StarlakeEmptyOperator, sl_options_from_events
├── starlake_airflow_orchestration.py   AirflowOrchestration, AirflowPipeline, AirflowTaskGroup
├── bash/
│   └── starlake_airflow_bash_job.py    StarlakeAirflowBashJob, StarlakeBashOperator, StarlakePythonOperator
├── gcp/
│   ├── starlake_airflow_cloud_run_job.py   StarlakeAirflowCloudRunJob, CloudRunJobOperator,
│   │                                       CloudRunJobCompletionSensor, GCloudRunJobCompletionSensor
│   └── starlake_airflow_dataproc_job.py    StarlakeAirflowDataprocJob, StarlakeAirflowDataprocCluster,
│                                           DataprocJobOperator, cluster config classes
└── aws/
    └── starlake_airflow_fargate_job.py     StarlakeAirflowFargateJob, FargateTaskOperator,
                                            FargateTaskStateSensor
```

## Airflow Version Compatibility

The module supports Airflow 2.5+ and Airflow 3.x from a single code base. All import fallbacks (`BaseHook`, `Dataset`/`Asset`, operators, sensors, `TaskGroup`, `get_current_context`, `TriggerRule`) and version helpers live in a single module, `compat.py`:

| Function | Condition | Impact |
|----------|-----------|--------|
| `supports_datasets()` | `>= 2.4.0` and `< 3.0.0` | Dataset-based APIs (metadata DB / REST v1) |
| `supports_inlet_events()` | `>= 2.10.0` | Producers set the runtime `extra` of their outlet events through the native `outlet_events` accessor (`StarlakeDatasetMixin.pre_execute`); below 2.10 it is forwarded by the `register_dataset_change` wrapper (issue #125) |
| `supports_assets()` | `>= 3.0.0` | Asset-based APIs (REST v2, JWT auth) |
| `api_prefix()` | version-derived | `/api/v1` vs `/api/v2` |

Metadata lookups (datasets/assets, events, DAG runs, task instances) go through `StarlakeAirflowApiClient`, which selects its transport internally: the metadata database on Airflow 2 (REST v1 as fallback), REST v2 on Airflow 3.

Authentication is chosen apart from the transport: either the instance's own credentials — basic auth on Airflow 2, a JWT minted by `POST /auth/token` on Airflow 3, both taken from the `airflow_api` connection — or a Google OAuth 2.0 access token from Application Default Credentials, refreshed per request. A Google-managed instance (`*.composer.googleusercontent.com`, `*.composer.cloud.google.com`) authenticates no login of its own, so it accepts only the latter and needs no connection at all. The mode is named by the `airflow_api_auth` DAG option, else the client's `auth` argument, else the `auth` key of the connection extra, else the instance's host. `airflow_api_conn_id` and `airflow_api_base_url` are the two other options of that group. All three are resolved as properties where the client is built — in the worker running the start task, never at DAG parse — and carry no default value into `get_context_var`, so an Airflow variable of the same name answers for a whole instance without regenerating a DAG. See **[COMPATIBILITY.md](COMPATIBILITY.md)** for the step-by-step reference, the parity analysis against the previous session-based implementation, and the per-version parameter translation tables.

## Class-by-Class Reference

### Configuration

#### `StarlakeAirflowOptions` (extends `StarlakeOptions`)

Overrides `get_context_var()` to add **Airflow Variable** as a resolution source:

```
Resolution order: options dict → default_value → Airflow Variable → environment variable
```

This allows DAG configuration via the Airflow UI Variables panel without code changes.

### Event/Dataset Layer

#### `AirflowDataset` (extends `AbstractEvent[Dataset]`)

Implements `to_event()` — converts a `StarlakeDataset` into an Airflow `Dataset` (2.x) / `Asset` (3.x, via `compat.Dataset`):

- Uses `dataset.uri` directly
- Populates `extra` with: `sl_uri`, `sl_cron`, `sl_freshness`, and optionally `source`

#### `StarlakeDatasetMixin`

A mixin applied as **first parent** to all Starlake-wrapped Airflow operators. This is the bridge between the Starlake dataset model and Airflow's native lineage/outlet system.

**`__init__()`**:
- Converts any `StarlakeDataset` **inlets** to Airflow `Dataset` events (issue #50 — Airflow 2 core JSON-serializes inlets to XCom in `post_execute`; only attrs classes survive)
- Pops the **`extra`** kwarg — free-form metadata published on the outlet events at runtime; this is where a DAG carries `sl_options` sections (see *Runtime options propagation* below). `extra` is a template field, so Jinja/XCom values inside it are rendered before publication
- If `dataset` is a `StarlakeDataset`: populates `params` with `uri`, `cron`, `sl_schedule_parameter_name`, `sl_schedule_format`; computes Jinja2 templates `scheduled_dataset` and `scheduled_date`; creates `Dataset` outlet with `extra` metadata
- If `dataset` is a string: creates outlet without scheduling metadata
- Adds `("scheduled_dataset", "scheduled_date", "extra")` to `template_fields` for Jinja2 rendering

**`render_template_fields()`**:
- Fallback injection: if the DAG's `user_defined_macros` don't include `ts_as_datetime`, `sl_scheduled_dataset`, `sl_scheduled_date`, or `sl_options_from_events`, injects them into the Jinja2 context. This handles operators that run outside a fully-configured SL pipeline.

**`pre_execute()`**:
- Updates `self.extra` with runtime `ts` timestamp
- Adds `scheduled_date` to extra if available
- Appends a `Dataset(uri=scheduled_dataset, extra=...)` outlet for time-aware dataset events
- Updates **all outlet events** with the computed extra metadata

(The previous implementation decorated `pre_execute` with `@prepare_lineage`; the decorator does not exist on Airflow 3 and is redundant on Airflow 2, where core `BaseOperator` already applies it.)

**Operators using this mixin:**
`StarlakeEmptyOperator`, `StarlakeBashOperator`, `StarlakePythonOperator`, `CloudRunJobOperator`, `CloudRunJobCompletionSensor`, `GCloudRunJobCompletionSensor`, `DataprocJobOperator`, `FargateTaskOperator`, `FargateTaskStateSensor`

#### Runtime options propagation (`sl_options`)

Run-scoped Starlake variables travel from a producing pipeline to the pipelines it triggers through the dataset/asset event `extra`, under the `StarlakeParameters.OPTIONS_PARAMETER` key (`sl_options`) as a dict of sections: `{"all": {key: value}, "<domain.task>": {key: value}}`.

**Writer side** — the producing task carries the sections in the mixin's `extra` template field; `pre_execute()` copies `self.extra` onto every outlet event, so the sections ride on the `DatasetEvent`/`AssetEvent` consumed by downstream DAGs. A key that holds a set of values (e.g. the business dates a load loaded) is declared in the same `extra`, under `StarlakeParameters.OPTIONS_MERGE_PARAMETER` (`sl_options_merge`): `{"all": {key: {"policy": "union", "separator": "|"}}}`.

**Reader side** — `sl_options_from_events(triggering_dataset_events, dag_run, name, ti)` (module-level Jinja macro, registered in `user_defined_macros`) merges the sections carried by all triggering events, and by the events the start task accepted for the declared datasets that did not trigger the run (see below), with the core `merge_sl_options` (issue #158 — rules in [starlake-orchestration/ARCHITECTURE.md](../starlake-orchestration/ARCHITECTURE.md#merge-of-coalesced-run-variables-aistarlakesl_options-issue-158)). Airflow coalesces asset events: one asset-triggered run receives every event emitted since the previous one, so a consumer that was running, paused or failed gets the events of several producer runs at once. Merging is **fail-loud**: the same key carried with different values by coalesced events raises `AirflowException` (conflicting run variables must stop the run), unless a producer declared the key `union`: its values then merge into their sorted, de-duplicated union. `dag_run.conf["sl_options"]` overrides events — the manual-recovery escape hatch. With a union, one run may rebuild the values of several producer runs: the consumer must be idempotent per value and guard against values a later producer run rejected. The rendered fragment (`key=value[,...]`, or `sl_options_applied=0` when nothing applies) is appended **last** to the transform command's `--options` by `sl_transform()`, so starlake's last-wins duplicate resolution yields the precedence: static options < `"all"` section < task-specific section.

**Events accepted by the start task** — the tasks of a run only receive its triggering events, while the start task may accept, for a declared dataset that did not trigger the run, an event it looks up (Phase 5, B step 5 and C). Under the `ANY` triggering strategy every declared dataset triggers its own run, and the run of the last dataset to arrive passes the start task thanks to the events it finds for the others: a transformation that reads `stg_a` (its SQL uses `{{a_file_date}}`, published by A's load) and `stg_b`, with A loaded on day D and B on day D+1, used to fail on the run triggered by B, since `a_file_date` was carried by A's event only. Since starlake-airflow 0.6.21 (issue #168), the start task relays the run variables (`sl_options`, `sl_options_merge`) of the events it accepted for the non-triggering datasets in the `sl_found_options` XCom (`SL_FOUND_OPTIONS_XCOM_KEY`, Phase 6): one entry per accepted event, only for an event whose sections carry at least one key or that carries a merge declaration. `sl_transform()` passes `ti` to the macro, which pulls the XCom and merges these events with the triggering ones under the same rules: the same key with different values fails loud, a union declaration carried by either side applies to both, and `dag_run.conf["sl_options"]` still overrides everything. A conflict among the coalesced triggering events alone keeps its message (re-trigger the runs one by one); a conflict that involves an accepted event asks instead to run the DAG manually with `dag_run.conf["sl_options"]`, since nothing was coalesced and clearing the run would accept the same event again (a manual run skips the check and relays nothing).

The idempotency note above extends to the accepted events, with these consequences:

- a run can now fail when a triggering event and an accepted one carry the same key, not declared `union`, with different values (e.g. both loads publish `file_date`): before 0.6.21 the tasks silently received the triggering event's value;
- an accepted event's value now overrides a static transform option of the same name, since the fragment is appended last to `--options`;
- a malformed `sl_options_merge` on the event of a non-triggering producer now fails the transforms, as it does on a triggering event;
- a dependency whose lookup window covers several consumer runs relays the same event to each of them: with a weekly B and a daily A, every daily run of the week accepts B's weekly event, and a `union` key of B (e.g. `b_file_dates`) is reprocessed by each of these runs, so the transformation must be idempotent per value.

A triggering dataset whose triggering event falls outside its window and whose lookup accepts another event contributes only its triggering events' run variables: relaying the accepted event as well would make the strict merge fail every run where the two events of the same dataset carry different values of the same key (two deliveries), which pass today. Residual case: when the triggering event is a replay that carries a different key set than the regular load (e.g. the replay publishes `a_file_dates` while the regular load publishes `a_file_date`) and the start task accepts the regular in-window event, a variable that only the accepted event carries does not reach the tasks; the recovery is a manual run with `dag_run.conf["sl_options"]`.

The template context key differs per version: `sl_transform()` builds the fragment with `triggering_asset_events` on Airflow 3 and `triggering_dataset_events` on Airflow 2 (issue #54).

### Base Job — `StarlakeAirflowJob`

**Extends:** `IStarlakeJob[BaseOperator, Dataset]`, `StarlakeAirflowOptions`, `AirflowDataset`

The Airflow-specific base job factory. All execution environment jobs extend this class.

**`sl_orchestrator()`** → `StarlakeOrchestrator.AIRFLOW`

**Constructor** — beyond parent initialization:
- Resolves `pool` from context var (default: `"default_pool"`)
- Parses `end_date` from context var (YYYY-MM-DD format or None)
- Resolves `max_active_runs` from context var (default: 3)

**`default_dag_args()`** — returns a **copy** (the shared `DEFAULT_DAG_ARGS` constant is never mutated — the Airflow scheduler parses many DAG modules in one interpreter, issue #87) built with this precedence (lowest to highest):

1. `DEFAULT_DAG_ARGS` (module constant: depends_on_past=False, start_date=2023-01-01, retries=1, retry_delay=5min, max_active_runs=1)
2. JSON from the `default_dag_args` context var (if present)
3. `start_date` (always framework-derived from the DAG file) and the `retries` / `retry_delay` context vars **only when explicitly provided** — the core fallbacks (retries=1, retry_delay=300s) never clobber a value set via the JSON option

At pipeline level, `AirflowPipeline.__init__` merges `{**job.caller_globals.get('default_dag_args', {}), **job.default_dag_args()}` — the options-derived args win over the caller-module `default_dag_args` snapshot; snapshot-only keys (e.g. `owner`) survive. Hand-written caller modules that need to override an options-derived key can mutate `pipeline.dag.default_args` after `sl_create_pipeline()`, before task construction. The stock orchestrator include computes the module snapshot as `dict(DEFAULT_DAG_ARGS, **__dag_args)`, so the user's `default_dag_args` JSON option wins over the framework constants there too.

**`sl_load()`, `sl_transform()`, `sl_import()`, `sl_pre_load()`** — add Airflow-specific kwargs (`doc`, `pool`, `do_xcom_push`) then delegate to parent. `sl_transform()` additionally appends the runtime `sl_options_from_events` fragment to the transform options (version-aware context key, and `ti` for the events accepted by the start task, see *Runtime options propagation*).

#### Pre-load sensor mode (story 6.2, issue #86)

With `pre_load_sensor=true` (option, or the `sensor=True` kwarg on `sl_pre_load`) the bash job builds a `StarlakePreloadBashSensor(StarlakeDatasetMixin, BashSensor)` instead of the one-shot `StarlakeBashOperator`:

- **Construction** — `mode='reschedule'` (worker slot freed between pokes), `poke_interval=pre_load_poke_interval`, `timeout=pre_load_timeout` (wall-clock, counted from the first poke), `soft_fail=pre_load_sensor_soft_fail`, `retries` defaulted to 0 (a retried sensor restarts the whole poke window; an explicit `retries` kwarg or explicitly provided `retries` option still wins per the story 6.1 precedence contract).
- **Command** — the RAW starlake command prefixed with `cd <sl_root> && ` (`BashSensor` has no `cwd` parameter, unlike `BashOperator`); the exit-code-swallowing xcom echo-wrapper is NOT applied — the sensor needs the true exit code: non-zero → poke again, 0 → done. `env` is passed through unchanged (`Popen(env=...)` REPLACES the process environment, same semantics as the BashOperator path). `retry_exit_code` stays `None`, so a genuinely broken CLI invocation also pokes until timeout instead of failing fast — an accepted trade-off, same behavior class as any bash sensor.
- **`skip_or_start` composition preserved** — `sl_pre_load` still forces `do_xcom_push=True`, and the sensor's `execute()` override returns `True` after `super().execute(context)` so a truthy `return_value` XCom is recorded on success and the downstream `ShortCircuitOperator` proceeds. On timeout the sensor is SKIPPED (`soft_fail=true`) or FAILED — in both cases no XCom exists, `f_skip_or_start` pulls `None` and the downstream loads are skipped. The stock `pre_load >> skip_or_start >> [import >>] load` template wiring is unchanged.
- **ACK strategy** — `--globalAckFilePath` is kept, but the historical `retry_delay=ack_wait_timeout` retry-as-wait injection is skipped in sensor mode (the sensor's `pre_load_timeout` IS the wall-clock window).
- **Cloud engines** — waiting is a first-class capability there too (see the next section); the story-6.2 shell-only rejection is superseded.
- **Zero change when off** — with the option unset/false and no `sensor` kwarg, `sl_pre_load` produces byte-identical arguments and kwargs to the pre-6.2 behavior.

#### Pre-load waiting on the cloud engines (story 6.5, issue #93)

On cloud_run, dataproc and fargate `pre_load_sensor=true` no longer raises — the same four options drive one of two implementations, chosen at DAG-definition time. All the decision logic lives in provider-free classmethods on `StarlakeAirflowJob` (CI installs no google/amazon providers), so it is unit-tested without the operators; the per-engine operator/sensor subclasses stay thin and provider-guarded.

- **Capability detection + mode selection** — `_sl_resolve_cloud_pre_load_wait(kwargs, options, operator_cls)` pops the four `pre_load_*` kwargs (returns `None` when off → byte-identical one-shot construction), resolves the cloud-only `pre_load_deferrable` opt-out (default `true`, strict NFR11 bool), and calls `_sl_operator_supports_deferrable(operator_cls)` (does `__init__` accept a `deferrable` parameter?) + `_sl_select_pre_load_wait_mode(supports, enabled)` to return a `PreLoadWait(mode, poke_interval, timeout, soft_fail, retries, retry_delay)`. The gcloud cloud_run path has no deferrable operator, so it passes `operator_cls=None` → always sensor.
- **Deferrable path** (preferred, when supported) — the engine's native deferrable operator (`EcsRunTaskOperator` / `CloudRunExecuteJobOperator` / `DataprocSubmitJobOperator`, all with `deferrable=True`) submits the preload job, defers to the **triggerer** (no worker slot held), resumes on completion and raises on failure. The operator subclass overrides `defer` to swap the provider's trigger for a subclass mixing in `StarlakeResilientTriggerMixin` (issue #175), built from the provider trigger's serialized kwargs and serialized under its own class path: it runs the provider's `run` again after a transient error (`_sl_is_transient_wait_error`: a transient cloud API error, or a `KeyError`/`IndexError`/`TypeError` raised while handling one, as the ECS trigger does on a throttled `DescribeTasks`), with the delays of `_SL_WAIT_RETRY_DELAYS`, and turns a lasting or other error into a `{"status": "error", "sl_wait_error": ...}` event that `execute_complete` maps through `_sl_wait_error_verdict` (fail fast with the sentinel, `_sl_deferrable_wait_failure` without). Before each new run, `_sl_before_rerun(spent)` carries over what the provider's run counts locally (the Cloud Run trigger's `timeout`); the ECS subclass keeps the log token of `_forward_logs`. A cancellation is never retried: an error whose chain holds a `CancelledError`, or met while the trigger's task is cancelling, is raised again, and `_sl_cancelled()` first does the provider's cleanup, which its `run` could not do (Dataproc's `cancel_on_kill` before Airflow 3.3, where the provider has `safe_to_cancel`; Airflow 3.3+ calls the trigger's `on_kill`); so does a cancellation met during the back-off. Dataproc's `execute` also defers to `StarlakeDataprocSubmitTrigger` when the provider's first read of the submitted job (`get_job`, before its own defer) meets a transient error. A provider trigger failure would otherwise resume the task with `__fail__`, outside `execute_complete`, and the next attempt would submit another execution. starlake-airflow must be importable by the triggerer. When Dataproc's provider finds the job DONE right after the submission, it returns without deferring: `execute` then applies the resume's success verdict, `_sl_pre_load_success_verdict` (issue #176). `_sl_deferrable_retry_params` maps the options onto `retries = max(1, pre_load_timeout // pre_load_poke_interval)` and `retry_delay = pre_load_poke_interval`, so Airflow `retries` re-submit preload — submission and failure-detection live in the same task (fixing the async `run_task >> completion_sensor` split, where retrying the sensor never re-submits). Known trade-off: each empty poke is a recorded task failure (attempt-count window, not pure wall-clock), and a running triggerer cannot be verified at parse time (hence the `pre_load_deferrable=false` opt-out). The operator subclass applies the shared failure verdict `_sl_deferrable_wait_failure` in BOTH phases — `execute_complete` (resume: the provider raises on a failed run) and `execute` (submission: a cloud API error before the defer) — so `soft_fail` is honored whichever phase the terminal attempt fails in: success → `True` (truthy XCom → `skip_or_start` proceeds), a within-window failure re-raises (Airflow retries = next poke), the terminal attempt (`_sl_is_last_attempt(ti.try_number, ti.max_tries)`) maps to `AirflowSkipException` when `soft_fail` else a hard raise. `TaskDeferred` is a `BaseException`, so the defer control flow passes through the verdict wrappers untouched (and the #92 one-shot swallow is bypassed). Residual gaps (accepted): a deferral-trigger *timeout* fails the task without re-entering operator code, so it cannot map to a skip; and a provider `execute_complete` that fails AFTER a successful preload (bookkeeping, e.g. a transient status-API error) is indistinguishable from a failed run and triggers a spurious re-submit. Dataproc mints a fresh uuid `job_id` per attempt at **execute time** (Dataproc rejects a re-submitted id with `AlreadyExists`; a Jinja-templated id was rejected because `ts_nodash` is absent on Airflow 3 runs without a `logical_date` and collides when a run is deleted and re-triggered for the same logical date).

  Attempt-window caveat: `_sl_is_last_attempt` assumes `ti.max_tries` equals the operator `retries` mapping. Manually **clearing** the waiting task raises `max_tries` (Airflow adds the prior tries), which stretches the terminal-attempt boundary — the soft-fail skip then fires later than the configured window. Inherent to mapping wait windows onto Airflow retries; clear the whole run rather than the task to keep the window exact.
- **Sensor-flavor fallback** (deferrable unsupported or opted out) — `StarlakeCloudPreloadSensor(StarlakeDatasetMixin, BaseSensorOperator)` (provider-free, in the base module) runs in reschedule mode; each `poke()` submits ONE preload run through an engine-supplied `submit_and_wait(context, payload)` closure (a fresh synchronous run operator that RAISES on a non-zero preload) and interprets it via `_sl_pre_load_poke_verdict`: success → `PokeReturnValue(True, True)` (done), no files / submission error → `None` (poke again). `BaseSensorOperator` owns the wall-clock `timeout` + `soft_fail` + reschedule window. The engine payload (ECS/Cloud Run overrides, the Dataproc job dict) is a **template field on the sensor** (`sl_payload`) — the sensor is the live task instance, so Airflow renders any Jinja in the payload (e.g. an ack-strategy `{{ds}}` path) before each poke and hands the rendered value to the closure; the ad-hoc per-poke operator inside the closure is never a live task instance and cannot render templates itself. Engine kwargs (explicitly declared provider-operator params such as `gcp_conn_id`) are split off by `_sl_pop_engine_kwargs` and routed to the per-poke submission — `BaseSensorOperator` would reject them at DAG parse. The cloud_run gcloud path reuses `StarlakePreloadBashSensor` poking `gcloud ... run jobs execute --wait` (the true exit code drives the poke — raw command, no echo-wrapper; `bash_command` is natively a template field there). Per-poke job-submission overhead is accepted against the 300 s default interval.
- **#92 swallow does not leak** — the waiting verdict helpers (`_sl_pre_load_poke_verdict`, `_sl_deferrable_pre_load_verdict`) are distinct from `_sl_cloud_failure_swallowed`: waiting must distinguish *no-files-yet* (poke again) from *terminal* (skip/fail), which the one-shot swallow does not. One-shot preload (`pre_load_sensor` off) keeps its 6.3 behavior byte-for-byte.

**`dummy_op()`** — creates `EmptyOperator` with optional `outlets` (Dataset list).

**`skip_or_start_op()`** — creates a `ShortCircuitOperator` that:
1. Pulls XCom `return_value` from the upstream task
2. Parses it as bool, int, or string (via `ast.literal_eval`)
3. Returns `not failed` — if True, downstream continues; if False, downstream is skipped

---

### `start_op()` — Dataset-Aware DAG Triggering

This is the most complex method in the module. It determines whether a dataset/asset-triggered DAG should actually execute, by validating that all required upstream dataset events have been produced within the expected time windows. It runs on both Airflow versions; all metadata lookups go through `StarlakeAirflowApiClient`.

#### Entry Point Branching

![start_op branching logic](images/start-op-branching.svg)

When the main path is taken (not cron-scheduled, at least one dataset — on every supported Airflow version, 2.5 → 3.x), all three dataset categories (`not_scheduled_datasets`, `least_frequent_datasets`, `most_frequent_datasets`) are combined into a single `datasets` list and added as `inlets` to the `ShortCircuitOperator`. The operator runs with `trigger_rule='all_done'` and `max_active_tis_per_dag=1`.

#### Main Path: `should_continue(start_date, **context)`

This is the Python callable passed to the `ShortCircuitOperator`. It receives the DAG run's `start_date` as a Jinja2-rendered string `"{{ dag_run.start_date }}"`.

##### Step 1: Get triggering datasets

`get_triggering_datasets(context)` reads `context['task_instance'].get_template_context()["triggering_asset_events"]` (Airflow 3) or `["triggering_dataset_events"]` (Airflow 2) — a dict of `{uri: List[AssetEvent|DatasetEvent]}`. It:
- Iterates all events, extracts `extra` metadata (including `ts` from event timestamp)
- Deduplicates by URI, keeping only the **latest event** per URI (by `event.timestamp`)
- Returns a list of `Dataset` objects with populated `extra`

If no triggering datasets are found → Return True (manual trigger — always proceed).

##### Step 2: Identify the anchor dataset

From the triggering datasets, find the one with the **greatest `scheduled_date`** in its extra metadata. This becomes the anchor — the scheduled_date that all other datasets will be validated against. When no triggering event carries a readable date, the run's start date (`ts`) is the anchor.

```python
triggering_scheduled = {dataset.uri: get_scheduled_datetime(dataset, strict=False) for dataset in triggering_datasets}
greatest_triggering_dataset = max(triggering_scheduled.items(), key=lambda x: x[1] or MIN_UTC)
```

The dates are read **non-strictly** — an absent or unreadable `sl_scheduled_date` (a foreign producer's event) counts as no date instead of failing the run — and compared against an **aware** minimum, `MIN_UTC = datetime.min.replace(tzinfo=pytz.UTC)`: a naive `datetime.min` raised `TypeError` as soon as an event without a date triggered the run together with a Starlake event (issue #150).

##### Step 3: Build checking set

The "checking datasets" = **every** dataset in the combined list, **the anchor included**. The list includes:
- The triggering datasets (they carry their event: one that declares no schedule is retained by its presence, see Phase 5)
- Missing datasets (in the combined list but not in the triggering events), which are looked up

The anchor only lends its scheduled date to the cron ranges: a Starlake cron anchor passes its own range by construction. (Up to 0.6.17 the code read `set(<declared uris>) - set(<anchor uri>)`, which subtracted the URI's *characters* — the anchor was already checked; the expression now says so explicitly.)

##### Step 4: Validate via `check_datasets()`

Call `check_datasets(greatest_scheduled_date, checking_datasets, ts, context, triggering_uris=...)` — this is the core validation engine. `triggering_uris` names the checking datasets that triggered the run.

#### `check_datasets()` — Core Validation Engine

This function answers: *"For a given `scheduled_date`, have all required upstream datasets been produced within their expected time windows?"*

**All lookups go through `StarlakeAirflowApiClient`** — a single SQL query per lookup on Airflow 2 (metadata database), a paginated REST composition on Airflow 3 (see [COMPATIBILITY.md](COMPATIBILITY.md)); only the previous run's `sl_data_interval_end` XCom is read through the task context (Phase 1).

![check_datasets flow](images/check-datasets-flow.svg)

##### Phase 1: Establish the baseline

`find_previous_dag_runs_api(dag, client, scheduled_date, at_scheduled_date)` → `client.find_previous_dag_runs(...)` finds the most recent **successful** runs of this DAG, **excluding runs where leaf tasks were SKIPPED** — only truly completed runs count as checkpoints (an anti-join subquery on Airflow 2; a paginated skipped-instances lookup on Airflow 3). Leaf tasks are identified via `dag.leaves`.

Two calls are made:
- `at_scheduled_date=False` → `previous_dag_checked`: last successful run **strictly before** the scheduled_date
- `at_scheduled_date=True` → `last_dag_checked`, `last_dag_ts`: last successful run **at or before** the scheduled_date

`previous_dag_checked` is computed by `previous_runs_checked_end()` (issue #151):
- **Source:** the greatest `sl_data_interval_end` XCom pushed by the start tasks of the `PREVIOUS_RUNS_CHECKED_LIMIT` (10) most recent runs that `at_scheduled_date=False` returns, read through `compat.xcom_pull_from_run()`. Each value is the greatest scheduled date that run accepted, or its own start date when none of its events was dated. This framework-owned value needs no data interval, which an Airflow 3 asset-triggered or manual run does not have.
- **Why not the most recent run alone:** the runs come ordered by `data_interval_end`, a trigger time on Airflow 3, so the most recent one may be a replay of an old date or a manual run that pushed nothing.
- **Values ignored:** a value that is not a date, or that is not before `scheduled_date`.
- **Reads stopped:** the first read that fails stops the reads. On Airflow 2 they are skipped altogether when the client found the metadata database unreachable.
- **Fallbacks:** when no usable value is found, the most recent run's `data_interval_end` is used (its `run_after` on Airflow 3 when it has none). If no previous successful run exists, `previous_dag_checked` falls back to `context["dag"].start_date`.

The same phase fixes the bounds of the **publication window** used for the non-scheduled datasets that did not trigger the run (Phase 5, C). Its upper bound `U` also caps the lookup of the scheduled datasets (Phase 5, B step 5). Both bounds are **trigger times**, i.e. `run_after` on Airflow 3 (an asset-triggered run's queue time, a manual run's trigger instant) and the logical date on Airflow 2 (a dataset-triggered run's queue time):
- `P_prev` = the trigger time of the previous successful run (the run the `at_scheduled_date=False` call selected), else its `start_date`, else `previous_dag_checked`
- `U` = this run's trigger time (`context["dag_run"]`), else `ts`

Consecutive successful runs thus check contiguous, disjoint publication windows — Airflow's own consumed-events rule restricted to successful runs: an event the previous successful run consumed is never re-accepted, and an event published after this run's trigger normally queues the next run instead. Airflow coalesces the queued triggers of one dataset, though: when a dataset publishes again before the scheduler has created the run its first event queued, the second event queues nothing and is published after the run's trigger, so that run does not see it, and the next run only comes with another event. Neither bound moves when a run is cleared (a clear resets `DagRun.start_date`, never `run_after` / the logical date), so re-executing the start task reproduces its verdict. Accepted caveats: on Airflow 2, a manual previous run triggered with an explicit *past* logical date yields a permissive `P_prev`; and since the previous run is selected by its `data_interval_end` / `run_after` before the anchor, a producer triggered before the previous consumer run was created can make that run look "not before" the anchor — an older run is then selected and `P_prev` is more permissive.

##### Phase 2: Guard against rapid re-execution

If `last_dag_checked == scheduled_date` (same scheduled slot) and the elapsed time since `last_dag_ts` is less than `min_timedelta_between_runs` → Return False. This prevents duplicate executions when multiple dataset events arrive for the same schedule slot.

##### Phase 3: Compute data cycle freshness

If `job.data_cycle` is set, compute `data_cycle_freshness = get_cron_frequency(job.data_cycle, scheduled_date)` — the timedelta between consecutive executions of the data cycle cron, around the run's scheduled date. This is used in Phase 5 to classify datasets.

The data cycle is set only when `data_cycle_enabled` is true (`data_cycle`, or by default the DAG's computed cron). Given a reference time (since 0.6.26, issue #183), `get_cron_frequency` measures the shortest of the gaps between the cron's latest tick at or before it and its next two ticks, on the wall clock of its timezone; without one, the gap between the next two ticks after the wall clock, so the start task gave a weekday schedule a frequency that depended on when it ran. It still varies with the month of the scheduled date for a monthly cron; the choice of the data-cycle mode (Phase 5, A) does not use it.

##### Phase 4: Identify most frequent crons

Collect all cron expressions from the datasets and compute `most_frequent = most_frequent_crons(all_crons, scheduled_date)` — the crons with the shortest interval, measured around the scheduled date (issue #183). From the wall clock, a load from Monday to Saturday was two days apart after Friday's tick (Saturday, then Monday): it left the most frequent crons, and its window (B, step 1) ended at Thursday's tick for a Friday anchor, depending on when the start task ran. Around the anchor, it is a day apart on every day it fires, and on Sunday too (Saturday to Monday is two days, Monday to Tuesday one), where its window runs up to the anchor (issue #177).

##### Phase 5: Validate each dataset

For **each** dataset in the checking list:

**Event first — a triggering dataset that declares no schedule:** when the dataset is one of the run's triggering datasets and its event declares **no valid `sl_cron`**, it is **retained by its presence** — before any classification, with no lookup and whatever `data_cycle` says: its event belongs to no schedule, so no cron boundary (nor the consumer's business cycle) can frame it, and its presence among the triggering events is Airflow's own proof of publication since the previous asset/dataset-triggered run (issue #150). A readable `sl_scheduled_date` feeds `max_scheduled_date`; an absent or unreadable one does not prevent the retention. Triggering datasets that declare a cron keep the cron-range comparison of B, step 4.

**A. Classify the dataset:**
- **Data-cycle mode** (since 0.6.21, only with a **declared** data cycle, issue #167): a dataset with a cron of its own that fires at least once in **every** period of the data cycle delivers its data over the period, its ticks being attempts of one delivery (e.g. `0 6 1-3 * *`, a monthly delivery whose files arrive on any of the first three days, in a DAG with `data_cycle: monthly`), or one delivery per period (a monthly table `0 6 2 * *` in the same DAG). It is checked with the data-cycle window of B, step 1, and neither *optional* nor *beyond-data-cycle* applies to it. The job decides (`data_cycle_mode(cron)`, starlake-orchestration): the data cycle must be declared by the `data_cycle` option (`data_cycle_declared`), and `fires_in_every_period(cron, data_cycle)` compares the crons over a fixed reference span (periods of the data cycle from 1 January 2001 UTC, within 28 years and at most 2,000 periods), so the result never depends on the wall clock; it is cached per process. A period is `(tick, next tick]`, like every window of the start task. Any other dataset is checked in **dataset mode**, as before: one that misses a period (a yearly table in a monthly cycle, weekdays in a daily cycle), one that fires only on the cycle ticks (`0 0 1 * *` in a monthly cycle, or the declared cycle itself: an event dated on a tick closes the period that ends there, so it would never fall in the window of an anchor that follows the tick), and every dataset when the data cycle is the default one, the DAG's computed cron, which carries the hour of one dependency's cron and delimits no delivery (daily loads at 06:00 and 07:00 would otherwise refuse each other's events of the same day). The cron alone cannot tell three attempts of one monthly delivery (`0 6 1-3 * *`) from five daily deliveries (`0 6 * * 1-5`): the DAG's declared data cycle does. A dependency more frequent than the cycle is satisfied by any of its events since the start of the period (a daily table in a monthly cycle accepts its event of the 1st on the 20th).
- **Optional** (`optional_dataset_enabled`, dataset mode): the dataset is skipped entirely when it refreshes less often than the data cycle, i.e. when its period (cron-based or freshness-based) exceeds the data cycle's.
- **Beyond-data-cycle** (`beyond_data_cycle_enabled`, dataset mode): if the dataset's period + freshness exceeds the data cycle's, the validation time window is extended by ±freshness seconds.

Both comparisons use `get_cron_frequency` around the scheduled date (since 0.6.26), so their outcome no longer depends on when the start task runs; for a monthly data cycle it can still change with the month of the scheduled date (31 days in December, 28 in February), which the data-cycle mode removes for the datasets it covers.

**B. Scheduled datasets (have a cron):**
1. **Data-cycle mode:** the window is `(start of the data-cycle period that holds the anchor, anchor]`, the anchor being `scheduled_date` (the greatest scheduled date among the triggering events). The period start is the latest data-cycle tick strictly before the anchor, so an anchor exactly on a tick belongs to the period that ends there. Freshness widens this window on neither side: the lower bound never reaches the previous period, and the upper bound is the anchor, which no triggering event exceeds. With `data_cycle: monthly` (`0 0 1 * *`) and `0 6 1-3 * *` dependencies, a run anchored on 2 December 06:00 admits `(1 December 00:00, 2 December 06:00]` (an attempt of 1 December is accepted), a run anchored on 1 December 06:00 admits `(1 December 00:00, 1 December 06:00]` (the delivery of 2 November is refused), and a reloaded October file anchors the run on 2 October, so the other table's October event is accepted (one table catching up under the `any` strategy). Steps 2 and 3 do not apply.
   **Dataset mode:** compute `(scheduled_date_to_check_min, scheduled_date_to_check_max)` via `scheduled_dates_range(cron, scheduled_date)`. A most frequent cron that does not start at midnight and is not sub-daily waits for its tick of the anchor's day, even a later one: the window ends at the first tick after the anchor's midnight. Without a tick that day (a weekday schedule on a weekend, a load off on Mondays), its window runs from the period of its latest tick at or before the anchor up to the anchor: `(tick before the latest tick, anchor]`, so an event dated off the ticks (an override, or the publication date of a dataset scheduled by the data cycle) still counts. Up to 0.6.23 it ended at the next tick, a later day whose event did not exist yet, while excluding the latest one, so the DAG never ran for that day (issue #177, fixed in 0.6.24).
2. If the dataset has no original cron and `previous_dag_checked > min`, use `previous_dag_checked` as min.
3. If beyond-data-cycle allowed, extend the window by ±freshness seconds.
4. First check: does the triggering dataset's `scheduled_datetime` fall within `[min, max]`? The `get_scheduled_datetime()` helper extracts this from `dataset.extra[sl_scheduled_date]` (with backward-compatible fallback to URL query parameters).
5. If not found via triggering events, `find_scheduled_events_api(...)` correlates the dataset on its events' **own `sl_scheduled_date`**, never on the producing run (issue #151). The data interval of the producing run said nothing reliable. A producer triggered without a logical date (a `TriggerDagRunOperator`, a manual run) has none on Airflow 3, and its `run_after` follows the tick its event carries: a load triggered at 06:01:32 for the 06:00 tick was admitted by the next window only, its event by the current one only. A scheduled producer may also run on another schedule than the cron its events carry, such as a deadline run publishing the 06:00 tick at 18:00.
   - Fetch: `client.find_dataset_events_published(uri, timestamp_lte=U, timestamp_gt=min - (max - min))` returns the events published up to this run's trigger time `U` (Phase 1), from one window length before the window. An event is normally published after its `sl_scheduled_date`, but one dated ahead of its publication (a manual run given a future logical date, clock skew) is compared too; only events published well before the window are left out. Like the bounds of C, neither moves when the run is cleared, so re-executing the start task reproduces its verdict.
   - Filter: only the events whose `sl_scheduled_date` lies in `(min, max]` are kept. Neither transport filters on an event's extra, so this comparison runs client-side. An event without a readable `sl_scheduled_date` is ignored when it comes from a foreign producer; one that carries Starlake's keys (`sl_uri`) fails the check, as it did before.
   - Pick: the greatest `sl_scheduled_date` wins, and on a tie the latest publication wins (a re-run of the same slot). A replay of an earlier slot published last therefore does not win over a later slot.
   - Replay: replaying an old date reads every event published since that date, with no "most recent events" cut.
   - Window end: the window of a later slot of the same frequency is no longer capped at the anchor, so a run triggered by an earlier slot published late finds the later slot already published.
6. If still not found → add to `missing_datasets`.

B also covers the non-triggering datasets without a cron of their own when a `data_cycle` is set: the cycle schedules them, in dataset mode, and step 2 opens their window at `previous_dag_checked`.

**C. Non-scheduled datasets that did not trigger the run (no cron, no data cycle):**
1. Window = `(P_prev, U]` (Phase 1) on each event's own publication `timestamp` — never on the producing run: a non-scheduled producer may have no data interval (Airflow 3 manual and asset-triggered runs), while every event carries its publication time, with microsecond precision (unlike the `ts` extra, the producing task's start at second precision).
2. Fetch the window's events via `find_dataset_events_published_api(...)` → `client.find_dataset_events_published(uri, timestamp_lte=U, timestamp_gt=P_prev)`.
3. Retain the **most recently published** event. A readable `sl_scheduled_date` raises `max_scheduled_date` — `freshness` no longer caps it at `scheduled_date + freshness` — and an event without one counts as present (publication is the only meaningful ordering of a non-scheduled event).
4. No event in the window → add to `missing_datasets`.

##### Phase 6: Push results to XCom

If `missing_datasets` is empty (all datasets validated):
- XCom push: `data_interval_start = previous_dag_checked`
- XCom push: `data_interval_end = max_scheduled_date` (greatest scheduled_datetime found across all datasets)
- XCom push `sl_found_options`, only when an event accepted for a declared dataset that did not trigger the run (B step 5 and C) carries run variables (a key in one of its `sl_options` sections, or a `sl_options_merge` declaration): one entry `{"uri", "event_id", "sl_options", "sl_options_merge"}` per such event, as plain JSON values, which `sl_options_from_events` merges with the triggering events (see *Runtime options propagation*)
- Return True (DAG execution proceeds)

Otherwise → Return False (ShortCircuitOperator skips all downstream tasks).

#### Metadata Lookups in `start_op()`

The `check_datasets()` function and its helpers resolve all metadata through `StarlakeAirflowApiClient`, except the XCom of the previous run, which is read through the task context:

| Function | Client method | Airflow 2 (database) | Airflow 3 (REST v2) |
|----------|---------------|----------------------|---------------------|
| `find_previous_dag_runs_api()` | `find_previous_dag_runs()` | 1 query with anti-join on skipped leaf task instances | dagRuns (`run_after` window) + skipped task instances, paginated |
| `find_scheduled_events_api()` (scheduled, non-triggering datasets) | `find_dataset_events_published()`, then the `sl_scheduled_date` window client-side | 1 query `DatasetEvent ⋈ DatasetModel`, window on `DatasetEvent.timestamp` | asset by `uri_pattern` → events (`timestamp_gte`/`timestamp_lte`), every bound re-applied client-side |
| `find_dataset_events_published_api()` (non-scheduled, non-triggering datasets) | `find_dataset_events_published()` | 1 query `DatasetEvent ⋈ DatasetModel`, window on `DatasetEvent.timestamp` | asset by `uri_pattern` → events (`timestamp_gte`/`timestamp_lte`), every bound re-applied client-side |
| `previous_runs_checked_end()` (Phase 1) | — (`compat.xcom_pull_from_run()`) | `XCom.get_one(dag_id, run_id, task_id="start", key)` | `ti.xcom_pull(dag_id, run_id, task_ids="start", key)` through the task SDK |
| `get_triggering_datasets()` | — | `context["triggering_dataset_events"]` | `context["triggering_asset_events"]` |

Both transports return the same normalized `DotDict` shape. Full details, the parity analysis against the previous session-based implementation, and the per-version parameter translation tables are in [COMPATIBILITY.md](COMPATIBILITY.md).

Remaining known limitation: `AssetOrTimeSchedule` (combining cron and asset-based scheduling) is noted as "not supported yet" in `AirflowPipeline.__init__`.

#### Data Flow Through XCom

![XCom data flow](images/xcom-data-flow.svg)

---

### Orchestration Layer

#### `AirflowPipeline` (extends `AbstractPipeline[DAG, BaseOperator, TaskGroup, Dataset]`, `AirflowDataset`)

**Constructor** — creates an Airflow `DAG` with:
- **Schedule computation**:
  - If `cron` exists → use cron string directly
  - Else if events exist → combine datasets/assets using `reduce` with `|` (ANY) or `&` (ALL) based on `job.dataset_triggering_strategy`. Sets `max_active_runs=1`.
  - Note: `AssetOrTimeSchedule` is explicitly marked as unsupported
- **Jinja2 macros**: Injects `sl_dates`, `ts_as_datetime`, `sl_scheduled_dataset`, `sl_scheduled_date`, `sl_options_from_events` as `user_defined_macros`. Both `sl_dates` and `ts_as_datetime` pull from XCom (pushed by `start_op`) before falling back to computed values.
- **Caller globals merging**: Pulls `description`, `user_defined_macros`, `user_defined_filters`, `access_control` from the calling module's globals (how generated DAG files inject config)
- **DAG dependency wiring**: The `add_dag_dependency` callback is `downstream.set_upstream(upstream)` — maps the abstract dependency model to Airflow's native API

**Context manager**:
- `__enter__`: calls `self.dag.__enter__()` (the DAG's own context-manager protocol — on Airflow 2 this pushes `DagContext` internally; on Airflow 3 it is the canonical SDK API) then calls parent `__enter__` (pushes Starlake's `TaskGroupContext`)
- `__exit__`: parent `__exit__` (registers the pipeline, wires dependencies, builds task lists), then `self.dag.__exit__()`

**`sl_transform_options()`** — returns a Jinja2 template: `"{{sl_dates(params.cron_expr, ts_as_datetime(data_interval_end | ts))}}"`. This computes `sl_data_interval_start` and `sl_data_interval_end` for transform tasks.

**`deploy()`** — copies the DAG file (`job.caller_globals['__file__']`) to `{AIRFLOW_HOME}/dags/{pipeline_id}.py`.

**`delete()`** — deletes the DAG through `StarlakeAirflowApiClient.delete_dag()` on the version-appropriate API (best-effort: prints a warning when the targeted instance is unreachable).

**`run()`** — three modes:
- `DRY_RUN`: loads the Airflow test config (`initialize_config().load_test_config()` on 2.x, `conf.load_test_config()` on 3.x), then `self.dag.test(execution_date, run_conf)`
- `RUN`: `StarlakeAirflowApiClient.trigger_dag_run()` with a unique `dag_run_id` (`manual_run_{uuid4()}`) on the version-appropriate API (`/api/v1` + basic auth on 2.x, `/api/v2` + JWT on 3.x — the v2 body carries the required nullable `logical_date`), then polls `client.get_dag_run()` with recursive `check_state()` (sleeps 5s between polls) until SUCCESS or FAILED
- `BACKFILL`: requires `logical_date`, sets `conf['backfill']=True`, then calls self with `mode=RUN`

The targeted instance and credentials come from `AIRFLOW_BASE_URL` / `AIRFLOW_USERNAME` / `AIRFLOW_PASSWORD` (kwargs or environment); an explicitly targeted instance never uses the local metadata database (issue #55).

#### `AirflowTaskGroup` (extends `AbstractTaskGroup[TaskGroup]`)

Wraps Airflow's native `TaskGroup`. The context manager calls `self.group.__enter__()`/`__exit__()` — the native TaskGroup's own context-manager protocol (which pushes/pops Airflow's `TaskGroupContext` internally on Airflow 2, and is the canonical API on Airflow 3) — in sync with Starlake's context (via `super()`).

#### `AirflowOrchestration` (extends `AbstractOrchestration[DAG, BaseOperator, TaskGroup, Dataset]`)

**`sl_orchestrator()`** → `StarlakeOrchestrator.AIRFLOW`

**`sl_create_pipeline()`** → returns `AirflowPipeline` instance

**`sl_create_task_group()`** → returns `AirflowTaskGroup` wrapping a new `TaskGroup(group_id=group_id)`

**`sl_create_task()`** — wraps native Airflow objects:
- If `None`: returns `None`
- Assigns `task.dag = pipeline.dag`
- If `TaskGroup`: creates `AirflowTaskGroup`, enters its context, recursively visits children via `visit()` function (tracking visited nodes to avoid re-processing), wires upstream dependencies via `task_group.set_dependency()`. The `visit()` function walks `t.upstream_list` and only processes upstreams that are within the current TaskGroup's `children`.
- If `BaseOperator`: wraps in `AbstractTask(task_id, task)`

**`from_native()`** — static converter: `TaskGroup` → `AirflowTaskGroup`, `BaseOperator` → `AbstractTask`, otherwise → `None`

### Execution Environment Jobs

Each concrete job implements `sl_execution_environment()` and `sl_job()`:

#### Cloud engine failure propagation (story 6.3, issue #92)

Contract: **a failed Starlake job fails the Airflow task chain for every task type except PRELOAD**, under default options, on every cloud engine/mode. PRELOAD is the one task type designed around swallowing — its failure surfaces as a falsy `return_value` XCom that the `skip_or_start` `ShortCircuitOperator` turns into a downstream skip.

Swallow-vs-propagate is keyed on `preload = task_type == TaskType.PRELOAD`, computed in each cloud `sl_job()` and threaded to operators/sensors as an explicit `preload` ctor flag — never on `do_xcom_push` (defaults to `True` on `BaseOperator`, and forced `True` for structural XCom plumbing) nor on `retry_on_failure` alone. Three provider-free seams on `StarlakeAirflowJob` pin the contract in CI (which installs no google/amazon providers):

- `_sl_xcom_wrapped_command(command, preload)` — the echo/XCom bash wrapper; the preload variant swallows the exit code, the non-preload variant keeps the active `exit $return_code` trailer. Used by the bash job and both cloud_run gcloud paths (the async `_get_completion_status` task previously shipped the exit block commented out — a failed execution ended the chain green). Since story 6.4 (issue #95) the wrapper also **owns the quoting contract**: it is a flat script — no nested `bash -c '...'`, no `set -e` — so the command's own quotes (`--scheduledDate '...'`, apostrophes in `--options` values, gcloud `--format='...'`) are parsed exactly once, by the same bash that would run the raw unwrapped command. Call sites pass the command untouched (the old blanket `.replace("'", '"')` on the gcloud paths mangled LOAD/TRANSFORM commands: the substituted double quotes terminated `--args "..."` early).
- `_sl_cloud_failure_swallowed(preload, retry_on_failure)` — `True` only for preload with `retry_on_failure=false`; `retry_on_failure=true` re-raises even for preload (the #91 retries-as-poke workaround).
- `_sl_cloud_poke_failure(preload, message)` — completion-sensor failure verdict: `PokeReturnValue(True, False)` for preload (`PokeReturnValue` truthiness is `is_done`, so returning it COMPLETES the sensor — the swallow), `AirflowException` otherwise. Used by `FargateTaskStateSensor.poke()` and `CloudRunJobCompletionSensor.poke()`.

Sensors never get the exit-swallowing wrapper: a `BashSensor`'s protocol needs the true exit code (0=done, `retry_exit_code`=poke again, other=fail) — the `GCloudRunJobCompletionSensor` `retry_on_failure` wrapper (which always exited 0) was removed.

#### `StarlakeAirflowBashJob` — Shell Execution

**`sl_execution_environment()`** → `StarlakeExecutionEnvironment.SHELL`

**`sl_job()`**:
1. Copies `sl_os_env_vars` (filtered by `sl_included_env_vars` list, default: `GOOGLE_APPLICATION_CREDENTIALS,AWS_KEY_ID,AWS_SECRET_KEY`) and merges with `sl_env_vars`
2. For LOAD/TRANSFORM tasks: prepends `--scheduledDate` with a Jinja2 template to the arguments
3. Merges `sl_env_vars` into the `--options` argument: if `--options` already exists in arguments, parses existing key=value pairs, merges with sl_env_vars, and rewrites. If not present, appends `--options` with all sl_env_vars. The value is **double-quoted** so env var values containing spaces survive bash word splitting (issue #49); since story 6.4 the `do_xcom_push` wrapper is a flat script, so these quotes — and apostrophes inside values — are parsed exactly once.
4. Builds the command: `{SL_STARLAKE_PATH} {arguments}` (SL_STARLAKE_PATH defaults to "starlake")
5. If `do_xcom_push=True`: wraps via the shared `StarlakeAirflowJob._sl_xcom_wrapped_command(command, preload)` builder (stories 6.3/6.4) — a flat script with return code capture (`echo $return_code`). For PRELOAD tasks the wrapper does NOT `exit $return_code` on non-zero — the return code signals skip/proceed to `skip_or_start_op()`; for every other task type the active `exit $return_code` trailer fails the task.
6. Returns `StarlakeBashOperator` with `cwd=self.sl_root` and merged env vars

#### `StarlakeAirflowCloudRunJob` — GCP Cloud Run Execution

**`sl_execution_environment()`** → `StarlakeExecutionEnvironment.CLOUD_RUN`

**Configuration:** `project_id`, `cloud_run_job_name`, `cloud_run_job_region`, `cloud_run_service_account` (for impersonation), `separator` (for arg joining, cannot be `,`), `use_gcloud` (CLI vs native provider)

![Cloud Run execution paths](images/cloud-run-execution-paths.svg)

Arguments are joined with the separator: `f'^{separator}^' + separator.join(arguments)` and env vars are passed via `--update-env-vars`.

The `CloudRunMode` enum is defined locally: `Enum("CloudRunMode", ["SYNC", "DEFER", "ASYNC"])`.

#### `StarlakeAirflowDataprocJob` — GCP Dataproc Execution

**`sl_execution_environment()`** → `StarlakeExecutionEnvironment.DATAPROC`

**`sl_job()`** → delegates to `self.cluster.submit_starlake_job()` which:
1. For LOAD/TRANSFORM: injects `--scheduledDate` Jinja2 template
2. Resolves `spark_jar_list` and `spark_job_main_class` from context vars (default main class: `ai.starlake.job.Main`)
3. Builds default Spark properties (GCS filesystem, BigQuery connector, dynamic allocation disabled)
4. Merges with user-provided `spark_config.spark_properties`
5. Returns `DataprocJobOperator` with a unique `job_id` (`{task_id}_{uuid4()[:8]}`)

**`pre_tasks()`** → `self.cluster.create_dataproc_cluster()`:
- Returns `DataprocCreateClusterOperator` with cluster config
- Caches the operator in `self.cluster.clusters` dict (reuses across tasks)
- Cluster naming: `{cluster_id}-{nb}-{TODAY}` truncated to 51 chars; trailing dash replaced with `Z`

**`post_tasks()`** → `self.cluster.delete_dataproc_cluster()`:
- Returns `DataprocDeleteClusterOperator` marked as **teardown** (`as_teardown(setups=cluster)` for Airflow >= 2.7.0)
- Trigger rule: `ALL_DONE` (runs even if tasks fail)

**`StarlakeAirflowDataprocClusterConfig`** — extends `StarlakeDataprocClusterConfig` (from `ai.starlake.gcp`) with `StarlakeAirflowOptions`. Factory method `from_module()` reads cluster config from calling module's globals.

Note: Dataproc is sync-only (the code explicitly pops `asynchronous` kwarg with a `TODO` comment).

#### `StarlakeAirflowFargateJob` — AWS Fargate Execution

**`sl_execution_environment()`** → `StarlakeExecutionEnvironment.FARGATE`

**Configuration:** `aws_conn_id` (default: `"aws_default"`), `fargate_async` (default: True), `fargate_async_poke_interval` (default: 30s), `retry_on_failure` (default: False)

**`sl_job()`**:
1. For LOAD/TRANSFORM: injects `--scheduledDate` Jinja2 template
2. Uses `StarlakeFargateHelper` (from `ai.starlake.aws`) to build ECS task `overrides` and network configuration (subnets, security groups, `assignPublicIp=DISABLED`)
3. If sync (`wait_for_completion=True`): returns `FargateTaskOperator`
4. If async: returns `TaskGroup` with `FargateTaskOperator(wait_for_completion=False)` >> `FargateTaskStateSensor`

**`FargateTaskOperator.execute()`** — wraps `EcsRunTaskOperator.execute()`. Returns `True` on success (sync) or `None` (async). On exception: re-raises for every task type except PRELOAD (story 6.3); a failed preload with `retry_on_failure=false` returns `False` (recorded as the `return_value` XCom via `do_xcom_push`, forced by `sl_pre_load` — returning it instead of an explicit `xcom_push` call keeps both Airflow majors happy), and `retry_on_failure=true` re-raises even for preload.

**`FargateTaskStateSensor.poke()`** — polls ECS via `describe_tasks`, checks `lastStatus` and container `exitCode`. Returns `PokeReturnValue(True, True)` on success (exit code 0); on failure the verdict comes from `_sl_cloud_poke_failure` (preload → sensor completes with a falsy XCom; anything else → `AirflowException`).

## Key Architectural Patterns

### 1. Dual Context Management

Both Airflow's native contexts AND Starlake's `TaskGroupContext` (the core-module class, unrelated to Airflow's internal class of the same name) are pushed/popped in sync. `AirflowPipeline` enters the `DAG` and `AirflowTaskGroup` enters the native `TaskGroup` **through their public context-manager protocol** (`__enter__`/`__exit__`) rather than by manipulating Airflow's internal `DagContext`/`TaskGroupContext` stacks directly — the internal classes moved between Airflow 2 and 3, while the protocol is stable on both. In both cases, the parent `__enter__` then pushes Starlake's own context. This keeps both systems consistent: tasks register with Airflow's DAG/TaskGroup automatically AND get tracked in Starlake's dependency graph.

### 2. StarlakeDatasetMixin as Universal Outlet Bridge

Every Starlake-wrapped operator inherits `StarlakeDatasetMixin` as first parent. This ensures:
- Dataset metadata flows from `StarlakeDataset` → Airflow `Dataset` outlets → `DatasetEvent.extra`
- Jinja2 templates for `scheduled_dataset` and `scheduled_date` are computed at init and rendered at runtime
- `pre_execute()` updates outlet events with runtime timestamps
- `render_template_fields()` provides fallback context injection

### 3. Async Execution Pattern

Cloud Run and Fargate both support async execution using the same pattern: a `TaskGroup` containing an execution operator (fire-and-forget) chained to a completion sensor (polls until done). Dataproc is sync-only (TODO in code for async support).

The group is `<task_id>_wait`, and its children are named by their role, since the group's prefix already carries the task id (issue #179): `submit` for the execution operator, `check_completion` for the sensor, `get_completion_status` for the status task of the Cloud Run gcloud path without `retry_on_failure` (`ASYNC_SUBMIT_TASK_ID`, `ASYNC_CHECK_COMPLETION_TASK_ID`, `ASYNC_COMPLETION_STATUS_TASK_ID` in `starlake_airflow_job.py`). The sensor and the status task read the execution from the XCom of `submit`. Repeating the task id in each child pushed the stat names of long load task ids past Airflow's 250-character limit: `ti.finish.<dag_id>.<task_id>.<state>`, which Airflow 2 initializes for every state when a task starts and Airflow 3.2 emits when it ends. The table name now appears once in each id. In a run still in progress at the upgrade, Airflow can run the new tasks again, the submission included: hence the README's advice to let the runs finish first.

### 4. Scheduled Date Injection

All execution environments inject `--scheduledDate` for LOAD and TRANSFORM tasks using the same Jinja2 template body:
```python
"{{sl_scheduled_date(params.cron, ts_as_datetime(data_interval_end | ts)).strftime('%Y-%m-%dT%H:%M:%S%z')}}"
```

The `ts_as_datetime` macro first checks XCom for a `data_interval_end` pushed by `start_op()`, falling back to Airflow's native `data_interval_end`.

**Quoting differs by engine (issues #99 / #101).** The bash job wraps the value in single quotes (`'{{...}}'`) — a real shell runs the command and consumes them. The cloud engines (Cloud Run, Dataproc, Fargate) pass the value **unquoted**: none of their consumption paths has a shell to consume the quotes — Cloud Run gcloud embeds it inside the double-quoted `--args "..."` (bash keeps single quotes there), the Cloud Run API / Dataproc `spark_job.args` / Fargate ECS `command` all hand the argument list to the container verbatim. Literal quotes used to reach the container CLI, where `LoadCmd` strips them but `TransformCmd` does not — so a TRANSFORM run saw a quoted scheduledDate in SQL substitution/audit.

### 5. Caller Globals Injection

Generated DAG files (from Jinja2 templates) define module-level variables (`description`, `options`, `schedules`, `default_dag_args`, `user_defined_macros`, etc.). The `AirflowPipeline` constructor and `StarlakeAirflowJob` read these via `job.caller_globals` — this is how template-generated configuration flows into the pipeline without modifying framework code. Note that for `default_dag_args` specifically, the options-derived dict returned by `job.default_dag_args()` takes precedence over the caller-module snapshot (issue #87); snapshot-only keys survive.

### 6. Pre-load Not-Ready Sentinel Verdict Seams (story 6.12, issue #122)

The opt-in `pre_load_not_ready_sentinel_path` option (CLI ≥ 1.5.15, `--notReadySentinel`) plugs a **verdict channel** into the EXISTING waiting/skip mechanisms — no new waiting machinery. Core `sl_pre_load` appends the flag (path embeds the literal `__SL_SENTINEL_SCOPE__` token, `ai.starlake.sentinel.SENTINEL_SCOPE_TOKEN`) and threads `kwargs['sentinel_path']` to `sl_job`; every engine pops it unconditionally and gates the scheme at DAG-parse time (`require_scheme`: local for bash, `gs://` for cloud_run/dataproc, `s3://` for fargate).

Provider-free seams on `StarlakeAirflowJob` (CI installs no providers):

- `_sl_sentinel_scope_parts(context, task_id=None)` — `(dag_id, task_id, run_id)` from the task context (dag_id is REQUIRED: run_id is only unique within one DAG); `task_id` replaces the context's for the completion task of an asynchronous job, which reads the marker under the scope of its submission (issue #181: `CloudRunJobCompletionSensor` passes its `source_task_id`, `FargateTaskStateSensor` its `sentinel_scope_task_id`, and the gcloud status task gets `SL_SENTINEL_SCOPE` from `_sl_sentinel_scope_jinja(submission task id)`);
- `_sl_sentinel_substitute_payload(payload, context)` — deep, NON-mutating token substitution over submitted payloads (token-leak pinned by tests: the token never reaches a submission);
- `_sl_sentinel_ready(path, context, exists_fn, delete_fn, scope_task_id=None)` — consume-then-signal (delete FIRST, then signal not-ready — the marker is re-derivable state, not a ledger);
- `_sl_sentinel_deferrable_success(...)` — maps NOT READY onto the 6.5 retries-as-poke raise; `_sl_sentinel_engine_failure(...)` — `AirflowFailException` fail-fast (in sentinel mode 'not ready' exits 0, so any engine failure is REAL and must not burn the poke budget);
- `_sl_sentinel_submission_failure(task_id, error, accepted=False)` — the verdict of an exception of the deferrable waiting's submission (issue #173): a transient cloud API error that refuses it raises an ordinary `AirflowException`, so Airflow spends one attempt of the retries-as-poke budget; anything else, and any error once the API has `accepted` it (the provider holds the Cloud Run operation, or the id of the Dataproc job or ECS task), goes to `_sl_sentinel_engine_failure`, as every exception of the resume phase does. `StarlakeCloudPreloadSensor` pokes again on a transient error; its submissions wrap an error that follows the acceptance in an `AirflowException`. `_sl_is_transient_api_error(error)` classifies by class name (no provider import) and by AWS error code, on the error itself and never on its causes: the providers report a failed execution as an `AirflowException` wrapping the operation's error. `_sl_retry_transient(call)` tries the reads and deletions that follow an execution again (`execute_complete` of Cloud Run and Fargate, the marker), never the execution. `_sl_wait_for_accepted_execution(wait)` waits again for an execution the API accepted after a transient error (issue #175), with the delays of `_SL_WAIT_RETRY_DELAYS` (10 to 300 s; `_sl_next_wait_retry` starts the count again after a wait that lasted the longest delay): the poke sensor's closures of Cloud Run (the operation, through `_sl_wait_for_accepted_cloud_run_execution`: after any error that follows the acceptance, a `TimeoutError` included unless `timeout_seconds` has elapsed since the operator started, the operation is read again until done or until `timeout_seconds`, and the verdict is the execution's) and Fargate (`_sl_wait_for_ecs_task`: the provider only starts the task, `wait_for_completion=False`, then `_wait_for_task_ended` with the provider's log fetcher, a `stop_task` when the wait fails and the operator has `stop_task_on_failure`, and `_after_execution`) use it;
- `_sl_sentinel_wrapped_command` / `_sl_sentinel_sensor_command` — the flat bash wrappers (6.4 rules): one-shot re-encodes the verdict into the `skip_or_start` echo (`0`/`1`, `exit $return_code` on crash — the 6.3 swallow is removed in sentinel mode), sensor mode into the CLOSED `{0,1,2}` exit contract consumed with `retry_exit_code=2` (CLI exit codes can never masquerade as poke-again);
- `_sl_gcs_sentinel_hook_handlers` / `_sl_s3_sentinel_hook_handlers` — lazy Hook-based handler factories (honor `gcp_conn_id`/`aws_conn_id` + the 6.6 `impersonation_chain` contract), overriding the core `default_sentinel_handlers`.

Scope substitution is ALWAYS runtime data substitution: bash paths carry `{{ ti.dag_id }}__{{ run_id }}` as an env VALUE (`env` is a template field on BashOperator AND BashSensor on both majors) re-sanitized by the wrapper's `tr` whitelist (same character set; tr is byte-wise, so each path uses ONE mechanism for both the CLI arg and the probe — writer and reader always agree); python cloud paths substitute at execute/poke time; the gcloud waiting sensor exports the python-sanitized scope around its poke (`StarlakePreloadBashSensor(sentinel_scope_in_environ=True)` — BashSensor has no `append_env` and gcloud needs the inherited environment).

The python cloud operators (`CloudRunJobOperator`, `FargateTaskOperator`, `DataprocJobOperator`) keep the pristine payload (`overrides`, `job`) captured at construction. Their `render_template_fields` resets the template field from it before Airflow renders it, so every attempt renders the pristine payload once — Airflow renders before every execution, so a re-execution of the same operator object never starts from a previous run's payload — and `execute` substitutes the scope into the payload Airflow rendered. The submission thus carries the rendered values (a templated `sl_env_var` value used to reach the container as raw Jinja: issue #162), the same values Airflow records as the task's rendered fields. With the sentinel configured, `sentinel_path` (`_sentinel_path` on `StarlakeCloudPreloadSensor`) is a template field of every task that polls it, the completion sensors included: it is rendered like the `--notReadySentinel` argument that carries it, so a templated prefix is written and polled at the same path.

## Module Constants

```python
DEFAULT_POOL = "default_pool"

DEFAULT_DAG_ARGS = {
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'max_active_runs': 1,
}
```

## Public API Exports

**`ai.starlake.airflow`**: `StarlakeAirflowJob`, `DEFAULT_DAG_ARGS`, `DEFAULT_POOL`, `AirflowDataset`, `StarlakeDatasetMixin`, `sl_options_from_events`, `StarlakeAirflowOptions`, `AirflowOrchestration`, `StarlakeAirflowApiClient`, `to_dotdict`, `DotDict`

**`ai.starlake.airflow.bash`**: `StarlakeAirflowBashJob`, `StarlakeBashOperator`, `StarlakePythonOperator`

**`ai.starlake.airflow.gcp`**: `StarlakeAirflowCloudRunJob`, `StarlakeAirflowDataprocJob`, `StarlakeAirflowDataprocCluster`, `StarlakeAirflowDataprocClusterConfig`, `StarlakeAirflowDataprocMasterConfig`, `StarlakeAirflowDataprocWorkerConfig`

**`ai.starlake.airflow.aws`**: `StarlakeAirflowFargateJob`
