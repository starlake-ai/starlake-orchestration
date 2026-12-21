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

"""Story 6.12 (issue #122) — Airflow pre-load not-ready sentinel.

Runs on BOTH Airflow majors. The bash wrappers are tested by EXECUTING them
with a stub ``starlake`` script on PATH (flat-wrapper rule 6.4: the wrapper
content is a bash contract, not a string). Cloud coverage is provider-free
where the seams allow (verdict helpers, token-leak pins, the generic cloud
sensor) and provider-guarded for the real per-engine constructions.
"""

from __future__ import annotations

import json
import os
import stat
import subprocess
from types import SimpleNamespace
from unittest.mock import MagicMock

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

from ai.starlake.sentinel import (  # noqa: E402  (import-light core module)
    SENTINEL_OPTION,
    SENTINEL_SCOPE_TOKEN,
    sanitize_scope,
)

HOSTILE_SCOPE = "manual run '; touch \"$PWD/pwned.canary\"; $(id)"

CLOUD_RUN_OPTIONS = {
    "cloud_run_job_name": "test-job",
    "cloud_run_project_id": "test-project",
    "cloud_run_job_region": "europe-west1",
    "pre_load_strategy": "imported",
}

FARGATE_OPTIONS = {
    "aws_cluster_name": "test-cluster",
    "aws_task_definition_name": "test-task-def",
    "aws_task_definition_container_name": "test-container",
    "pre_load_strategy": "imported",
}

DATAPROC_OPTIONS = {
    "pre_load_strategy": "imported",
    "dataproc_project_id": "test-project",
    "dataproc_region": "europe-west1",
    "spark_jar_list": "gs://bucket/starlake.jar",
    "spark_bucket": "test-bucket",
    "spark_job_main_class": "ai.starlake.job.Main",
}


def _make_bash_job(options: dict):
    from ai.starlake.airflow.bash import StarlakeAirflowBashJob
    return StarlakeAirflowBashJob(
        filename="test_airflow_sentinel.py",
        module_name=_AIRFLOW_TEST_MODULE_NAME,
        options=options,
    )


def _bash_sentinel_options(tmp_path, extra=None):
    options = {
        "pre_load_strategy": "imported",
        "sl_env_var": json.dumps({"SL_ROOT": str(tmp_path)}),
        SENTINEL_OPTION: str(tmp_path / "sentinels"),
    }
    options.update(extra or {})
    return options


def _write_stub_starlake(tmp_path) -> str:
    """Stub CLI honoring the --notReadySentinel contract via env knobs:
    STUB_TOUCH_SENTINEL=1 → write the marker; STUB_EXIT_CODE → exit code."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    stub = bin_dir / "starlake"
    stub.write_text(
        "#!/usr/bin/env bash\n"
        "sentinel=\"\"\n"
        "prev=\"\"\n"
        "for arg in \"$@\"; do\n"
        "  if [ \"$prev\" = \"--notReadySentinel\" ]; then sentinel=\"$arg\"; fi\n"
        "  prev=\"$arg\"\n"
        "done\n"
        "if [ -n \"$STUB_TOUCH_SENTINEL\" ] && [ -n \"$sentinel\" ]; then\n"
        "  mkdir -p \"$(dirname \"$sentinel\")\"\n"
        "  : > \"$sentinel\"\n"
        "fi\n"
        "exit \"${STUB_EXIT_CODE:-0}\"\n"
    )
    stub.chmod(stub.stat().st_mode | stat.S_IEXEC)
    return str(bin_dir)


def _run_wrapper(command: str, tmp_path, scope: str, touch_sentinel: bool, exit_code: int = 0):
    env = {
        "PATH": f"{_write_stub_starlake(tmp_path)}:/usr/bin:/bin",
        "SL_SENTINEL_SCOPE": scope,
        "STUB_EXIT_CODE": str(exit_code),
        "HOME": str(tmp_path),
    }
    if touch_sentinel:
        env["STUB_TOUCH_SENTINEL"] = "1"
    return subprocess.run(
        ["bash", "-c", command],
        cwd=str(tmp_path),
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )


def _fake_context(dag_id="my_dag", task_id="wait_for", run_id="scheduled__2026-07-18T00:00:00+00:00", try_number=1, max_tries=4):
    return {
        "ti": SimpleNamespace(
            dag_id=dag_id,
            task_id=task_id,
            try_number=try_number,
            max_tries=max_tries,
            xcom_push=lambda **kwargs: None,
        ),
        "run_id": run_id,
    }


def _dag():
    from datetime import datetime
    from airflow import DAG
    return DAG(dag_id="test_sentinel_dag", start_date=datetime(2024, 1, 1), schedule=None)


def _api_error(qualified_name, message="boom", bases=(), **attributes):
    """An instance of a class that bears the name of a provider's exception:
    CI installs no cloud provider (issue #173). `bases` lists the qualified
    names of its parents, the nearest first."""
    cls = Exception
    for name in reversed([qualified_name, *bases]):
        module, _, qualname = name.rpartition(".")
        cls = type(qualname, (cls,), {"__module__": module})
    error = cls(message)
    for key, value in attributes.items():
        setattr(error, key, value)
    return error


def _client_error(code, status):
    """A botocore ClientError, as the AWS SDK raises it."""
    return _api_error(
        "botocore.exceptions.ClientError",
        f"{code} ({status})",
        response={"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}},
    )


def _ecs_error(*reasons):
    return _api_error(
        "airflow.providers.amazon.aws.exceptions.EcsOperatorError",
        ", ".join(reasons),
        failures=[{"arn": "arn:aws:ecs:r:a:container-instance/i", "reason": reason} for reason in reasons],
    )


def _transient_error():
    return _api_error("google.api_core.exceptions.ServiceUnavailable", "503 The service is currently unavailable.")


def _assert_spends_one_attempt(attempt, error):
    """`attempt` ends in an ordinary failure: Airflow retries it while the
    waiting budget lasts. AirflowFailException (no retry at all) is a subclass
    of AirflowException, hence the exact check."""
    from airflow.exceptions import AirflowException, AirflowFailException
    from ai.starlake.airflow.compat import AirflowSkipException
    with pytest.raises(AirflowException) as exc_info:
        attempt()
    assert not isinstance(exc_info.value, (AirflowFailException, AirflowSkipException))
    assert exc_info.value.__cause__ is error


#: issue #162 — a templated value Airflow renders in the operator's payload
REJECT_MAX_RECORDS_JINJA = "{{ params.sl_reject_max_records | default(10000) }}"


def _render_and_execute(task, field, context):
    """Render the task's template fields like Airflow does before execute,
    then execute it; returns (rendered payload, execute's return value).
    StarlakeDatasetMixin.render_template_fields reads the DAG from the
    context, as Airflow provides it."""
    import copy
    context.setdefault("dag", task.dag)
    task.render_template_fields(context)
    rendered = copy.deepcopy(getattr(task, field))
    return rendered, task.execute(context)


# ---------------------------------------------------------------------------
# 1. Bash one-shot — construction contract
# ---------------------------------------------------------------------------

class TestBashOneShotConstruction:

    def test_off_mode_is_byte_identical(self, tmp_path):
        """Zero-change guarantee: unset and blank options build the exact
        same operator command as before the feature existed."""
        base_options = {"pre_load_strategy": "imported", "sl_env_var": json.dumps({"SL_ROOT": str(tmp_path)})}
        baseline = _make_bash_job(base_options).sl_pre_load(domain="starbake", tables={"customers"})
        for off_value in (None, "", "   "):
            options = dict(base_options)
            if off_value is not None:
                options[SENTINEL_OPTION] = off_value
            task = _make_bash_job(options).sl_pre_load(domain="starbake", tables={"customers"})
            assert task.bash_command == baseline.bash_command
            assert task.env == baseline.env
        assert "--notReadySentinel" not in baseline.bash_command
        assert "SL_SENTINEL_SCOPE" not in baseline.env

    def test_sentinel_command_shape(self, tmp_path):
        job = _make_bash_job(_bash_sentinel_options(tmp_path))
        task = job.sl_pre_load(domain="starbake", tables={"customers"})
        cmd = task.bash_command
        # flat wrapper rules (6.4)
        assert "bash -c" not in cmd
        assert "set -e" not in cmd
        # the CLI arg and the probe reference the shell variable, not the token
        assert SENTINEL_SCOPE_TOKEN not in cmd
        assert '--notReadySentinel "' in cmd
        assert "${SL_SENTINEL_SCOPE_SAFE}" in cmd
        # sanitizer line present (tr whitelist mirrors sanitize_scope)
        assert "tr -c 'A-Za-z0-9_.+:=-' '_'" in cmd
        # the swallow is REMOVED: a non-zero CLI exit fails the task
        assert "exit $return_code" in cmd
        # env carries the scope as DATA (Jinja renders ids into a value)
        assert task.env["SL_SENTINEL_SCOPE"] == "{{ ti.dag_id }}__{{ ti.task_id }}__{{ run_id }}"
        assert "env" in task.template_fields

    def test_scope_env_value_renders_ids(self, tmp_path):
        job = _make_bash_job(_bash_sentinel_options(tmp_path))
        task = job.sl_pre_load(domain="starbake", tables={"customers"})
        rendered = task.render_template(
            task.env,
            {"ti": SimpleNamespace(dag_id="my_dag", task_id="wait_for"), "run_id": "run_1"},
        )
        assert rendered["SL_SENTINEL_SCOPE"] == "my_dag__wait_for__run_1"

    def test_gs_prefix_rejected_on_shell(self, tmp_path):
        options = _bash_sentinel_options(tmp_path)
        options[SENTINEL_OPTION] = "gs://bucket/sentinels"
        job = _make_bash_job(options)
        with pytest.raises(ValueError) as exc_info:
            job.sl_pre_load(domain="starbake", tables={"customers"})
        assert "shell" in str(exc_info.value)

    def test_non_preload_tasks_untouched(self, tmp_path):
        job = _make_bash_job(_bash_sentinel_options(tmp_path))
        task = job.sl_load(task_id="load_starbake_customers", domain="starbake", table="customers")
        assert "notReadySentinel" not in task.bash_command
        assert "SL_SENTINEL_SCOPE" not in (task.env or {})


# ---------------------------------------------------------------------------
# 2. Bash one-shot — executed wrapper contract (stub CLI)
# ---------------------------------------------------------------------------

class TestBashOneShotWrapperExecution:

    def _one_shot_command(self, tmp_path):
        job = _make_bash_job(_bash_sentinel_options(tmp_path))
        return job.sl_pre_load(domain="starbake", tables={"customers"}).bash_command

    def test_ready_echoes_zero(self, tmp_path):
        result = _run_wrapper(self._one_shot_command(tmp_path), tmp_path, "dag__run1", touch_sentinel=False)
        assert result.returncode == 0
        assert result.stdout.strip().splitlines()[-1] == "0"

    def test_not_ready_consumes_and_echoes_one(self, tmp_path):
        result = _run_wrapper(self._one_shot_command(tmp_path), tmp_path, "dag__run1", touch_sentinel=True)
        assert result.returncode == 0
        assert result.stdout.strip().splitlines()[-1] == "1"
        # consume-then-signal: the marker was deleted by the wrapper
        assert not (tmp_path / "sentinels" / "starbake" / "dag__run1.notready").exists()

    def test_cli_crash_fails_the_task(self, tmp_path):
        """The 6.3 preload swallow is REMOVED in sentinel mode."""
        result = _run_wrapper(self._one_shot_command(tmp_path), tmp_path, "dag__run1", touch_sentinel=False, exit_code=7)
        assert result.returncode == 7

    def test_cli_exit_99_remapped_to_real_failure(self, tmp_path):
        """Review finding — BashOperator's default skip_on_exit_code=99
        would green-skip a crash; the wrapper remaps 99 → 1."""
        result = _run_wrapper(self._one_shot_command(tmp_path), tmp_path, "dag__run1", touch_sentinel=False, exit_code=99)
        assert result.returncode == 1
        assert "remapped" in result.stdout

    def test_cli_exit_2_is_not_special_in_one_shot(self, tmp_path):
        result = _run_wrapper(self._one_shot_command(tmp_path), tmp_path, "dag__run1", touch_sentinel=False, exit_code=2)
        assert result.returncode == 2

    def test_hostile_scope_is_sanitized_not_executed(self, tmp_path):
        result = _run_wrapper(self._one_shot_command(tmp_path), tmp_path, HOSTILE_SCOPE, touch_sentinel=True)
        assert result.returncode == 0
        assert result.stdout.strip().splitlines()[-1] == "1"
        # no injection: the canary was never created
        assert not (tmp_path / "pwned.canary").exists()
        # the marker landed (and was consumed) under the SANITIZED name
        expected = tmp_path / "sentinels" / "starbake" / f"{sanitize_scope(HOSTILE_SCOPE)}.notready"
        assert not expected.exists()
        # sanity: the sanitized scope carries no shell metacharacters
        for char in " '\"$();":
            assert char not in sanitize_scope(HOSTILE_SCOPE)


# ---------------------------------------------------------------------------
# 3. Bash sensor mode — closed {0,1,2} contract
# ---------------------------------------------------------------------------

class TestBashSensorMode:

    SENSOR_EXTRA = {
        "pre_load_sensor": "true",
        "pre_load_poke_interval": "42",
        "pre_load_timeout": "120",
    }

    def _sensor(self, tmp_path):
        job = _make_bash_job(_bash_sentinel_options(tmp_path, self.SENSOR_EXTRA))
        return job.sl_pre_load(domain="starbake", tables={"customers"})

    def test_sensor_construction(self, tmp_path):
        from ai.starlake.airflow.bash.starlake_airflow_bash_job import StarlakePreloadBashSensor
        from ai.starlake.airflow.compat import supports_bash_retry_exit_code
        sensor = self._sensor(tmp_path)
        assert isinstance(sensor, StarlakePreloadBashSensor)
        # 6.2 contracts intact
        assert sensor.poke_interval == 42
        assert sensor.timeout == 120
        assert sensor.mode == "reschedule"
        assert sensor.retries == 0
        # 6.12 — closed exit-code contract. retry_exit_code is an Airflow 2.10+
        # BashSensor parameter; below 2.10 it is dropped so the sensor still
        # constructs (issue #125).
        expected_rec = 2 if supports_bash_retry_exit_code() else None
        assert getattr(sensor, "retry_exit_code", None) == expected_rec
        assert sensor.env["SL_SENTINEL_SCOPE"] == "{{ ti.dag_id }}__{{ ti.task_id }}__{{ run_id }}"
        cmd = sensor.bash_command
        assert f'cd "{str(tmp_path)}" &&' in cmd
        assert "exit 2" in cmd and "exit 0" in cmd and "exit 1" in cmd
        assert SENTINEL_SCOPE_TOKEN not in cmd

    def test_caller_retry_exit_code_override_is_ignored(self, tmp_path):
        """Review finding — the closed {0,1,2} contract owns retry_exit_code:
        a caller override would invert real-failure vs poke-again."""
        from ai.starlake.airflow.compat import supports_bash_retry_exit_code
        job = _make_bash_job(_bash_sentinel_options(tmp_path, self.SENSOR_EXTRA))
        sensor = job.sl_pre_load(domain="starbake", tables={"customers"}, retry_exit_code=1)
        # Below 2.10 there is no retry_exit_code param at all, so the caller
        # value is dropped (not honoured either) — "ignored" holds on both.
        expected_rec = 2 if supports_bash_retry_exit_code() else None
        assert getattr(sensor, "retry_exit_code", None) == expected_rec

    def test_sensor_without_sentinel_unchanged(self, tmp_path):
        """6.2 regression pin — sensor mode without the sentinel option keeps
        the raw command and retry_exit_code=None."""
        options = {
            "pre_load_strategy": "imported",
            "sl_env_var": json.dumps({"SL_ROOT": str(tmp_path)}),
        }
        options.update(self.SENSOR_EXTRA)
        sensor = _make_bash_job(options).sl_pre_load(domain="starbake", tables={"customers"})
        # No sentinel → no forced exit-code contract. On 2.10+ the attribute is
        # present and None; below 2.10 the BashSensor has no such attribute.
        assert getattr(sensor, "retry_exit_code", None) is None
        assert "return_code=$?" not in sensor.bash_command

    def test_sensor_wrapper_exit_codes(self, tmp_path):
        cmd = self._sensor(tmp_path).bash_command
        # ready → 0 (done)
        assert _run_wrapper(cmd, tmp_path, "dag__run1", touch_sentinel=False).returncode == 0
        # not ready → 2 (poke again) + marker consumed
        not_ready = _run_wrapper(cmd, tmp_path, "dag__run1", touch_sentinel=True)
        assert not_ready.returncode == 2
        assert not (tmp_path / "sentinels" / "starbake" / "dag__run1.notready").exists()
        # CLI crash → 1 (real failure) — even a CLI exiting 2 maps to 1
        assert _run_wrapper(cmd, tmp_path, "dag__run1", touch_sentinel=False, exit_code=7).returncode == 1
        assert _run_wrapper(cmd, tmp_path, "dag__run1", touch_sentinel=False, exit_code=2).returncode == 1

    def test_sensor_hostile_scope(self, tmp_path):
        cmd = self._sensor(tmp_path).bash_command
        result = _run_wrapper(cmd, tmp_path, HOSTILE_SCOPE, touch_sentinel=True)
        assert result.returncode == 2
        assert not (tmp_path / "pwned.canary").exists()


# ---------------------------------------------------------------------------
# 4. skip_or_start composition — the echoed verdict drives the gate
# ---------------------------------------------------------------------------

class TestSkipOrStartComposition:

    def test_verdict_echo_drives_the_gate(self, tmp_path):
        job = _make_bash_job(_bash_sentinel_options(tmp_path))
        preload = job.sl_pre_load(domain="starbake", tables={"customers"})
        short_circuit = job.skip_or_start_op(
            task_id="skip_or_start_loading_starbake", upstream_task=preload
        )
        f_skip_or_start = short_circuit.python_callable
        ti = MagicMock()
        ti.xcom_pull.return_value = "0"  # ready
        assert f_skip_or_start(preload.task_id, ti=ti) is True
        ti.xcom_pull.return_value = "1"  # not ready
        assert f_skip_or_start(preload.task_id, ti=ti) is False


# ---------------------------------------------------------------------------
# 5. Provider-free cloud seams
# ---------------------------------------------------------------------------

class TestSentinelScopeParts:

    def test_scope_parts_from_context(self):
        from ai.starlake.airflow import StarlakeAirflowJob
        dag_id, task_id, run_id = StarlakeAirflowJob._sl_sentinel_scope_parts(_fake_context())
        assert dag_id == "my_dag"
        assert task_id == "wait_for"
        assert run_id == "scheduled__2026-07-18T00:00:00+00:00"

    def test_missing_run_id_raises(self):
        from airflow.exceptions import AirflowException
        from ai.starlake.airflow import StarlakeAirflowJob
        with pytest.raises(AirflowException):
            StarlakeAirflowJob._sl_sentinel_scope_parts(
                {"ti": SimpleNamespace(dag_id="d", task_id="t")}
            )

    def test_missing_task_id_raises(self):
        from airflow.exceptions import AirflowException
        from ai.starlake.airflow import StarlakeAirflowJob
        with pytest.raises(AirflowException):
            StarlakeAirflowJob._sl_sentinel_scope_parts(
                {"ti": SimpleNamespace(dag_id="d"), "run_id": "r"}
            )

    def test_scope_is_task_unique_within_one_run(self):
        """Issue #137 pin: the sensors of a multi-table domain belong to ONE
        dag run — their substituted sentinel paths MUST differ (a shared path
        lets one wrapper consume the other's not-ready marker under a
        concurrent executor, turning a not-ready table into a false READY)."""
        from ai.starlake.airflow import StarlakeAirflowJob
        from ai.starlake.sentinel import substitute_scope
        path = f"file:///sentinels/starbake/{SENTINEL_SCOPE_TOKEN}.notready"
        paths = {
            substitute_scope(
                path,
                *StarlakeAirflowJob._sl_sentinel_scope_parts(
                    _fake_context(task_id=task_id)
                ),
            )
            for task_id in (
                "starbake.stg_t_trs.wait_for",
                "starbake.stg_m_trs.wait_for",
            )
        }
        assert len(paths) == 2


class TestPayloadSubstitution:

    PAYLOAD = {
        "container_overrides": [
            {
                "args": ["preload", "--notReadySentinel", f"gs://b/d/{SENTINEL_SCOPE_TOKEN}.notready"],
                "env": [{"name": "K", "value": "V"}],
            }
        ]
    }

    def test_token_leak_pin_and_non_mutation(self):
        from ai.starlake.airflow import StarlakeAirflowJob
        substituted = StarlakeAirflowJob._sl_sentinel_substitute_payload(
            self.PAYLOAD, _fake_context(run_id="manual 'run'")
        )
        flattened = json.dumps(substituted)
        assert SENTINEL_SCOPE_TOKEN not in flattened
        expected_scope = sanitize_scope("my_dag__wait_for__manual 'run'")
        assert f"gs://b/d/{expected_scope}.notready" in flattened
        # the original payload is NOT mutated (per-attempt copies)
        assert SENTINEL_SCOPE_TOKEN in json.dumps(self.PAYLOAD)


class TestTemplatedSentinelPrefix:
    """Issue #162 — a templated sentinel prefix is rendered in the payload
    (a template field, so the CLI writes the marker at the rendered path)
    AND in the polled path, so the probe reads it there."""

    PREFIX = "gs://b/{{ params.env | default('prod') }}/d"

    def _sensor(self, store, captured, sentinel=True):
        from ai.starlake.airflow.starlake_airflow_job import StarlakeCloudPreloadSensor
        path = f"{self.PREFIX}/{SENTINEL_SCOPE_TOKEN}.notready"

        def submit_and_wait(context, payload):
            captured.append(payload)
            return True

        def handlers():
            return (lambda p: p in store), (lambda p: store.discard(p))

        with _dag():
            return StarlakeCloudPreloadSensor(
                task_id="preload_sensor",
                dataset=None,
                source=None,
                submit_and_wait=submit_and_wait,
                payload={"args": ["preload", "--notReadySentinel", path]},
                sentinel_path=path if sentinel else None,
                sentinel_handlers=handlers if sentinel else None,
                poke_interval=1,
                timeout=10,
            )

    def test_marker_is_polled_where_the_cli_writes_it(self):
        expected = "gs://b/dev/d/my_dag__wait_for__scheduled__2026-07-18T00:00:00+00:00.notready"
        store = {expected}
        captured = []
        sensor = self._sensor(store, captured)
        context = dict(_fake_context(), params={"env": "dev"}, dag=sensor.dag)
        sensor.render_template_fields(context)
        verdict = sensor.poke(context)
        assert captured[0]["args"][-1] == expected  # where the CLI writes it
        assert verdict is None                      # found there: NOT READY, poke again
        assert store == set()                       # and consumed

    def test_off_mode_template_fields_unchanged(self):
        sensor = self._sensor(set(), [], sentinel=False)
        assert "_sentinel_path" not in sensor.template_fields


class TestCloudOperatorsSourceContract:
    """Issue #162 — CI installs no google/amazon provider, so the operator
    tests further down are skipped there. Read from disk, not imported, this
    scan is the only layer pinning in CI that each cloud operator renders its
    payload from the pristine template, substitutes the scope into the
    RENDERED payload, and renders the sentinel path of every task polling it."""

    @pytest.mark.parametrize("module, field, template, pollers", [
        ("gcp/starlake_airflow_cloud_run_job.py", "overrides", "_sl_sentinel_overrides_template", 2),
        ("aws/starlake_airflow_fargate_job.py", "overrides", "_sl_sentinel_overrides_template", 2),
        ("gcp/starlake_airflow_dataproc_job.py", "job", "_sl_sentinel_job_template", 1),
    ])
    def test_operator_renders_the_template_and_submits_the_rendered_payload(self, module, field, template, pollers):
        import os
        import re
        import ai.starlake.airflow as pkg
        with open(os.path.join(os.path.dirname(pkg.__file__), module)) as f:
            source = f.read()
        assert re.search(
            rf"def render_template_fields\(.*?\n\s+if self\.{template} is not None:\n"
            rf"\s+self\.{field} = copy\.deepcopy\(self\.{template}\)\n"
            rf"\s+return super\(\)\.render_template_fields\(context, jinja_env\)",
            source, re.S,
        )
        assert re.search(
            rf"self\.{field} = StarlakeAirflowJob\._sl_sentinel_substitute_payload\(\s*self\.{field}, context\s*\)",
            source,
        )
        assert not re.search(rf"_sl_sentinel_substitute_payload\(\s*self\.{template}", source)
        # the operator plus, on cloud_run and fargate, the async completion sensor
        assert source.count('self.template_fields = tuple(self.template_fields) + ("sentinel_path",)') == pollers

    @pytest.mark.parametrize("module", [
        "gcp/starlake_airflow_cloud_run_job.py",
        "aws/starlake_airflow_fargate_job.py",
        "gcp/starlake_airflow_dataproc_job.py",
    ])
    def test_only_a_refused_submission_spends_one_attempt(self, module):
        """Issue #173 — of the two phases of the deferrable waiting, the
        submission classifies the error; the resume, whose execution ran,
        always fails fast. Issue #175 — Dataproc's submission first waits
        for the accepted job on a transient error of its first read."""
        import os
        import re
        import ai.starlake.airflow as pkg
        with open(os.path.join(os.path.dirname(pkg.__file__), module)) as f:
            source = f.read()
        first_read = (
            r"\s+if self\.job_id and StarlakeAirflowJob\._sl_is_transient_api_error\(e\):\n"
            r"(?:\s+#.*\n)+\s+self\._sl_wait_for_submitted_job\(\)\n"
        )
        assert len(re.findall(r"except Exception as e:\n" + first_read, source)) == (module.endswith("dataproc_job.py"))
        verdicts = re.findall(
            r"except Exception as e:\n(?:" + first_read + r")?\s+if self\.sentinel_path:\n(?:\s+#.*\n)+"
            r"\s+StarlakeAirflowJob\.(\w+)\(self\.task_id, e(, accepted=bool\(self\.\w+\))?\)\n"
            r"\s+return StarlakeAirflowJob\._sl_deferrable_wait_failure\(",
            source,
        )
        assert [name for name, _ in verdicts] == ["_sl_sentinel_submission_failure", "_sl_sentinel_engine_failure"]
        assert source.count("StarlakeAirflowJob._sl_deferrable_wait_failure(") == 2


class TestSentinelReadyHelper:

    def test_ready_and_consume(self, tmp_path):
        from ai.starlake.airflow import StarlakeAirflowJob
        deleted = []
        path = f"gs://b/d/{SENTINEL_SCOPE_TOKEN}.notready"
        ready = StarlakeAirflowJob._sl_sentinel_ready(
            path, _fake_context(), lambda p: True, deleted.append
        )
        assert ready is False
        assert deleted == ["gs://b/d/my_dag__wait_for__scheduled__2026-07-18T00:00:00+00:00.notready"]
        assert StarlakeAirflowJob._sl_sentinel_ready(
            path, _fake_context(), lambda p: False, deleted.append
        ) is True
        assert len(deleted) == 1


class TestDeferrableSentinelVerdicts:

    def _wait(self, soft_fail=False):
        from ai.starlake.airflow import PreLoadWait
        from datetime import timedelta
        return PreLoadWait(
            mode="deferrable", poke_interval=30, timeout=120,
            soft_fail=soft_fail, retries=4, retry_delay=timedelta(seconds=30),
        )

    def test_ready_returns_true(self):
        from ai.starlake.airflow import StarlakeAirflowJob
        assert StarlakeAirflowJob._sl_sentinel_deferrable_success(
            _fake_context(), self._wait(), "t", "gs://b/d/x", lambda p: False, lambda p: None
        ) is True

    def test_not_ready_within_window_raises_retryable(self):
        from airflow.exceptions import AirflowException
        from ai.starlake.airflow import StarlakeAirflowJob
        with pytest.raises(AirflowException):
            StarlakeAirflowJob._sl_sentinel_deferrable_success(
                _fake_context(try_number=1, max_tries=4),
                self._wait(), "t", "gs://b/d/x", lambda p: True, lambda p: None,
            )

    def test_not_ready_last_attempt_soft_fail_skips(self):
        from ai.starlake.airflow.compat import AirflowSkipException
        from ai.starlake.airflow import StarlakeAirflowJob
        with pytest.raises(AirflowSkipException):
            StarlakeAirflowJob._sl_sentinel_deferrable_success(
                _fake_context(try_number=5, max_tries=4),
                self._wait(soft_fail=True), "t", "gs://b/d/x", lambda p: True, lambda p: None,
            )

    @pytest.mark.parametrize("error", [PermissionError("403"), _transient_error()], ids=["denied", "unavailable"])
    @pytest.mark.parametrize("found", [False, True], ids=["read", "delete"])
    def test_unreadable_sentinel_fails_fast(self, monkeypatch, error, found):
        """Issue #173 — the execution ran: an attempt more would submit another
        one, which could lose its verdict."""
        from airflow.exceptions import AirflowFailException
        import ai.starlake.airflow.starlake_airflow_job as module
        monkeypatch.setattr(module.time, "sleep", lambda delay: None)

        def fails(path):
            raise error

        with pytest.raises(AirflowFailException):
            module.StarlakeAirflowJob._sl_sentinel_deferrable_success(
                _fake_context(try_number=1, max_tries=4), self._wait(soft_fail=True), "t", "gs://b/d/x",
                (lambda p: True) if found else fails, fails,
            )

    def test_engine_failure_fails_fast(self):
        from airflow.exceptions import AirflowFailException
        from ai.starlake.airflow import StarlakeAirflowJob
        with pytest.raises(AirflowFailException):
            StarlakeAirflowJob._sl_sentinel_engine_failure("t", RuntimeError("boom"))

    def test_transient_api_error_spends_one_attempt(self):
        from ai.starlake.airflow import StarlakeAirflowJob
        error = _transient_error()
        _assert_spends_one_attempt(lambda: StarlakeAirflowJob._sl_sentinel_submission_failure("t", error), error)

    @pytest.mark.parametrize("error, accepted", [
        (RuntimeError("boom"), False),
        # the execution runs, or ran: submitting another one could lose its verdict
        (_transient_error(), True),
    ], ids=["not transient", "submission accepted"])
    def test_any_other_failure_fails_fast(self, error, accepted):
        from airflow.exceptions import AirflowFailException
        from ai.starlake.airflow import StarlakeAirflowJob
        with pytest.raises(AirflowFailException):
            StarlakeAirflowJob._sl_sentinel_submission_failure("t", error, accepted=accepted)


class TestTransientRetry:
    """Issue #173 — reading the verdict of an execution that ran is tried
    again, on a transient error only."""

    @pytest.fixture(autouse=True)
    def slept(self, monkeypatch):
        import ai.starlake.airflow.starlake_airflow_job as module
        slept = []
        monkeypatch.setattr(module.time, "sleep", slept.append)
        return slept

    @staticmethod
    def _failing(errors, result="done"):
        errors = list(errors)
        def call(*args):
            if errors:
                raise errors.pop(0)
            return result
        return call

    def test_tries_again(self, slept):
        from ai.starlake.airflow import StarlakeAirflowJob
        assert StarlakeAirflowJob._sl_retry_transient(self._failing([_transient_error()] * 3)) == "done"
        assert tuple(slept) == StarlakeAirflowJob._SL_TRANSIENT_RETRY_DELAYS

    def test_gives_up(self, slept):
        from ai.starlake.airflow import StarlakeAirflowJob
        errors = [_transient_error() for _ in range(4)]
        with pytest.raises(type(errors[-1])) as exc_info:
            StarlakeAirflowJob._sl_retry_transient(self._failing(errors))
        assert exc_info.value is errors[-1]

    def test_any_other_error_is_raised_at_once(self, slept):
        from ai.starlake.airflow import StarlakeAirflowJob
        with pytest.raises(RuntimeError):
            StarlakeAirflowJob._sl_retry_transient(self._failing([RuntimeError("boom")]))
        assert slept == []

    def test_the_marker_is_consumed_in_spite_of_transient_errors(self):
        from ai.starlake.airflow import StarlakeAirflowJob
        deleted = []
        exists = self._failing([_transient_error()], result=True)
        refused = [_transient_error()]

        def delete(path):
            if refused:
                raise refused.pop()
            deleted.append(path)

        path = f"gs://b/d/{SENTINEL_SCOPE_TOKEN}.notready"
        assert StarlakeAirflowJob._sl_sentinel_ready(path, _fake_context(), exists, delete) is False
        assert deleted == ["gs://b/d/my_dag__wait_for__scheduled__2026-07-18T00:00:00+00:00.notready"]


class TestTransientApiErrors:
    """Issue #173 — which errors say nothing about the files. By name: CI
    installs no cloud provider. TestRealProviderErrors checks the names."""

    GOOGLE = "google.api_core.exceptions."
    BOTO = "botocore.exceptions."

    @pytest.mark.parametrize("error", [
        _api_error(GOOGLE + "ServiceUnavailable"),
        _api_error(GOOGLE + "TooManyRequests"),
        _api_error(GOOGLE + "ResourceExhausted", bases=[GOOGLE + "TooManyRequests"]),
        _api_error(GOOGLE + "InternalServerError"),
        _api_error(GOOGLE + "BadGateway"),
        _api_error(GOOGLE + "GatewayTimeout"),
        _api_error(GOOGLE + "DeadlineExceeded", bases=[GOOGLE + "GatewayTimeout"]),
        _api_error(GOOGLE + "RetryError"),
        _api_error("google.auth.exceptions.TransportError"),
        _api_error(BOTO + "EndpointConnectionError", bases=[BOTO + "ConnectionError"]),
        _api_error(BOTO + "ReadTimeoutError", bases=[BOTO + "HTTPClientError"]),
        _client_error("ThrottlingException", 400),
        _client_error("RequestLimitExceeded", 400),
        _client_error("Anything", 429),
        _client_error("ServerException", 500),
        _client_error("ServiceUnavailable", 503),
        _ecs_error("RESOURCE:MEMORY"),
        _ecs_error("RESOURCE:ENI"),
        _ecs_error("Capacity is unavailable at this time. Please try again later or in a different availability zone"),
    ], ids=repr)
    def test_transient(self, error):
        from ai.starlake.airflow import StarlakeAirflowJob
        assert StarlakeAirflowJob._sl_is_transient_api_error(error) is True

    @pytest.mark.parametrize("error", [
        RuntimeError("boom"),
        # not a cloud API error: a timeout of our own code proves nothing
        TimeoutError("timed out"),
        ConnectionError("connection refused"),
        _api_error(GOOGLE + "PermissionDenied", bases=[GOOGLE + "Forbidden"]),
        _api_error(GOOGLE + "NotFound"),
        _api_error(GOOGLE + "InvalidArgument", bases=[GOOGLE + "BadRequest"]),
        _api_error("google.auth.exceptions.RefreshError"),
        # the same, over gRPC
        _api_error(
            GOOGLE + "ServiceUnavailable",
            "503 Getting metadata from plugin failed with error: ('invalid_grant: Invalid JWT Signature.', {})",
        ),
        _api_error("some.other.library.ServiceUnavailable"),
        _api_error(BOTO + "NoCredentialsError"),
        _client_error("AccessDeniedException", 400),
        _client_error("ClusterNotFoundException", 400),
        _ecs_error("MISSING"),
        _ecs_error(),
        # the attributes the SDKs set are missing
        _api_error(BOTO + "ClientError"),
        _api_error(BOTO + "ClientError", response=None),
        _api_error("airflow.providers.amazon.aws.exceptions.EcsOperatorError"),
        _api_error("airflow.providers.amazon.aws.exceptions.EcsOperatorError", failures=[None, {}]),
    ], ids=repr)
    def test_not_transient(self, error):
        from ai.starlake.airflow import StarlakeAirflowJob
        assert StarlakeAirflowJob._sl_is_transient_api_error(error) is False

    def test_a_failed_execution_is_never_transient(self):
        """The providers report a failed execution as an AirflowException that
        wraps the operation's error: the execution ran, and failed."""
        from airflow.exceptions import AirflowException
        from ai.starlake.airflow import StarlakeAirflowJob
        operation_error = _api_error(self.GOOGLE + "InternalServerError", "500 The container exited with code 1")
        try:
            try:
                raise operation_error
            except Exception as e:
                raise AirflowException(e) from e
        except AirflowException as failure:
            assert StarlakeAirflowJob._sl_is_transient_api_error(failure) is False


@pytest.mark.skipif(not GOOGLE_AVAILABLE and not AMAZON_AVAILABLE, reason="Requires a cloud provider")
class TestRealProviderErrors:
    """Issue #173 — the names match the classes the SDKs really raise."""

    @google_only
    def test_google(self):
        from google.api_core import exceptions
        from google.auth.exceptions import RefreshError, TransportError
        from ai.starlake.airflow import StarlakeAirflowJob
        transient = [
            exceptions.ServiceUnavailable("x"), exceptions.TooManyRequests("x"),
            exceptions.ResourceExhausted("x"), exceptions.InternalServerError("x"),
            exceptions.BadGateway("x"), exceptions.GatewayTimeout("x"),
            exceptions.DeadlineExceeded("x"), exceptions.RetryError("x", cause=None),
            TransportError("x"),
        ]
        final = [
            exceptions.PermissionDenied("x"), exceptions.NotFound("x"),
            exceptions.InvalidArgument("x"), exceptions.Aborted("x"), RefreshError("x"),
        ]
        assert [e for e in transient if not StarlakeAirflowJob._sl_is_transient_api_error(e)] == []
        assert [e for e in final if StarlakeAirflowJob._sl_is_transient_api_error(e)] == []

    @amazon_only
    def test_amazon(self):
        from airflow.providers.amazon.aws.exceptions import EcsOperatorError
        from botocore import exceptions
        from ai.starlake.airflow import StarlakeAirflowJob

        def client_error(code, status):
            return exceptions.ClientError(
                {"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}, "RunTask"
            )

        transient = [
            client_error("ThrottlingException", 400), client_error("ServerException", 500),
            exceptions.EndpointConnectionError(endpoint_url="x"),
            exceptions.ConnectTimeoutError(endpoint_url="x"),
            exceptions.ReadTimeoutError(endpoint_url="x"),
            exceptions.ConnectionClosedError(endpoint_url="x"),
            EcsOperatorError([{"reason": "RESOURCE:CPU"}], "x"),
        ]
        final = [
            client_error("AccessDeniedException", 400), exceptions.NoCredentialsError(),
            EcsOperatorError([{"reason": "MISSING"}], "x"),
        ]
        assert [e for e in transient if not StarlakeAirflowJob._sl_is_transient_api_error(e)] == []
        assert [e for e in final if StarlakeAirflowJob._sl_is_transient_api_error(e)] == []


class TestCloudPreloadSensorSentinel:

    def _sensor(self, store, submit_result=True, submit_error=None, captured=None):
        from ai.starlake.airflow.starlake_airflow_job import StarlakeCloudPreloadSensor

        def submit_and_wait(context, payload):
            if captured is not None:
                captured.append(payload)
            if submit_error is not None:
                raise submit_error
            return submit_result

        def handlers():
            return (lambda p: p in store), (lambda p: store.discard(p))

        return StarlakeCloudPreloadSensor(
            task_id="preload_sensor",
            dataset=None,
            source=None,
            submit_and_wait=submit_and_wait,
            payload={"args": ["preload", "--notReadySentinel", f"gs://b/d/{SENTINEL_SCOPE_TOKEN}.notready"]},
            sentinel_path=f"gs://b/d/{SENTINEL_SCOPE_TOKEN}.notready",
            sentinel_handlers=handlers,
            poke_interval=1,
            timeout=10,
        )

    def test_ready_completes_truthy(self):
        from ai.starlake.airflow.compat import PokeReturnValue
        verdict = self._sensor(store=set()).poke(_fake_context())
        assert isinstance(verdict, PokeReturnValue)
        assert verdict.xcom_value is True

    def test_not_ready_consumes_and_pokes_again(self):
        expected = "gs://b/d/my_dag__wait_for__scheduled__2026-07-18T00:00:00+00:00.notready"
        store = {expected}
        verdict = self._sensor(store=store).poke(_fake_context())
        assert verdict is None  # poke again
        assert store == set()   # consumed

    def test_submitted_payload_has_no_token(self):
        captured = []
        self._sensor(store=set(), captured=captured).poke(_fake_context())
        assert SENTINEL_SCOPE_TOKEN not in json.dumps(captured[0])

    def test_engine_failure_fails_fast_instead_of_poking(self):
        from airflow.exceptions import AirflowFailException
        with pytest.raises(AirflowFailException):
            self._sensor(store=set(), submit_error=RuntimeError("IAM denied")).poke(_fake_context())

    def test_transient_api_error_pokes_again(self):
        """Issue #173 — a 503 on submission says nothing about the files."""
        sensor = self._sensor(store=set(), submit_error=_transient_error())
        assert sensor.poke(_fake_context()) is None

    def test_without_sentinel_submission_error_still_pokes(self):
        """6.5 regression pin — sentinel off keeps the poke-again-on-error
        contract."""
        from ai.starlake.airflow.starlake_airflow_job import StarlakeCloudPreloadSensor
        sensor = StarlakeCloudPreloadSensor(
            task_id="preload_sensor",
            dataset=None,
            source=None,
            submit_and_wait=lambda context, payload: (_ for _ in ()).throw(RuntimeError("no files")),
            payload={},
            poke_interval=1,
            timeout=10,
        )
        assert sensor.poke(_fake_context()) is None


# ---------------------------------------------------------------------------
# 6. Wrapper builders — generic executed contracts (provider-free)
# ---------------------------------------------------------------------------

class TestWrapperBuilders:

    def _run(self, script, tmp_path, extra_env=None):
        env = {"PATH": "/usr/bin:/bin", "HOME": str(tmp_path)}
        env.update(extra_env or {})
        return subprocess.run(
            ["bash", "-c", script], cwd=str(tmp_path), env=env,
            capture_output=True, text=True, timeout=30,
        )

    def test_sensor_builder_without_sanitize_uses_injected_safe_scope(self, tmp_path):
        """The gcloud flavor: python injects SL_SENTINEL_SCOPE_SAFE directly
        (BashSensor has no append_env) — no tr line in the wrapper."""
        from ai.starlake.airflow import StarlakeAirflowJob
        marker = tmp_path / "scope_value.notready"
        script = StarlakeAirflowJob._sl_sentinel_sensor_command(
            "true",
            f'[ -f "{tmp_path}/${{SL_SENTINEL_SCOPE_SAFE}}.notready" ]',
            f'rm -f "{tmp_path}/${{SL_SENTINEL_SCOPE_SAFE}}.notready"',
            sanitize_env=False,
        )
        assert "tr -c" not in script
        marker.touch()
        result = self._run(script, tmp_path, {"SL_SENTINEL_SCOPE_SAFE": "scope_value"})
        assert result.returncode == 2
        assert not marker.exists()

    def test_one_shot_builder_failure_short_circuits_probe(self, tmp_path):
        from ai.starlake.airflow import StarlakeAirflowJob
        probe_log = tmp_path / "probe.log"
        script = StarlakeAirflowJob._sl_sentinel_wrapped_command(
            "bash -c 'exit 3'",
            f'touch "{probe_log}"; false',
            "true",
        )
        result = self._run(script, tmp_path, {"SL_SENTINEL_SCOPE": "x"})
        assert result.returncode == 3
        # the probe must not run after a real failure
        assert not probe_log.exists()


# ---------------------------------------------------------------------------
# 7. Provider-guarded — cloud_run
# ---------------------------------------------------------------------------

def _provider_raises(monkeypatch, provider_class, method, errors, **attributes):
    """Makes the provider's `method` raise the `errors`, then succeed, after
    setting `attributes` on the operator; returns the list of its calls."""
    errors = list(errors)
    calls = []

    def call(self, context, event=None):
        calls.append(method)
        for name, value in attributes.items():
            setattr(self, name, value)
        if errors:
            raise errors.pop(0)

    monkeypatch.setattr(provider_class, method, call)
    return calls


_SUBMISSION_ERRORS = pytest.mark.parametrize("error, transient", [
    (_transient_error(), True),
    (_client_error("ThrottlingException", 400), True),
    (_client_error("AccessDeniedException", 400), False),
    (RuntimeError("IAM denied"), False),
], ids=["unavailable", "throttled", "denied", "other"])


def _check_the_submission_verdict(monkeypatch, provider_class, task, error, transient):
    """Issue #173 — the verdict of a refused submission, whichever the
    attempt: the last one fails the task too, soft fail only skips a 'not
    ready'."""
    from airflow.exceptions import AirflowFailException
    assert task.pre_load_wait.soft_fail is True
    _provider_raises(monkeypatch, provider_class, "execute", [error] * 2)
    for try_number in (1, 5):
        context = _fake_context(try_number=try_number, max_tries=4)
        if transient:
            _assert_spends_one_attempt(lambda: task.execute(context), error)
        else:
            with pytest.raises(AirflowFailException):
                task.execute(context)


def _check_the_resume_verdicts(monkeypatch, provider_class, task):
    """Issue #173 — the execution ran: a transient error while the provider
    reads its state is tried again, and never submits another execution."""
    from airflow.exceptions import AirflowFailException
    import ai.starlake.airflow.starlake_airflow_job as module
    monkeypatch.setattr(module.time, "sleep", lambda delay: None)
    monkeypatch.setattr(type(task), "_sl_sentinel_hook_handlers", lambda self: ((lambda p: False), (lambda p: None)))
    with monkeypatch.context() as submission:
        submission.setattr(provider_class, "execute", lambda *args, **kwargs: pytest.fail("submitted again"))

        calls = _provider_raises(monkeypatch, provider_class, "execute_complete", [_transient_error()] * 2)
        assert task.execute_complete(_fake_context(), event={}) is True
        assert len(calls) == 3

        for errors in ([_transient_error()] * 10, [RuntimeError("the execution failed")]):
            _provider_raises(monkeypatch, provider_class, "execute_complete", errors)
            with pytest.raises(AirflowFailException):
                task.execute_complete(_fake_context(), event={})


def _check_an_accepted_submission(monkeypatch, provider_class, attribute, waiting_task, poke_sensor, accepted="execution-1", waited_for=None):
    """Issue #173 — the API accepted the submission (the provider has the id
    of the execution, `accepted`): a transient error that follows fails fast,
    in the deferrable waiting as in the poke sensor. Issue #175 — unless the
    deferrable waiting waits for the same execution through a trigger of the
    class named `waited_for` (Dataproc's, whose provider reads the job before
    it defers)."""
    from airflow.exceptions import AirflowFailException, TaskDeferred
    if waited_for is not None:
        _provider_raises(monkeypatch, provider_class, "execute", [_transient_error()], **{attribute: accepted})
        with pytest.raises(TaskDeferred) as exc_info:
            waiting_task.execute(_fake_context())
        assert type(exc_info.value.trigger).__name__ == waited_for
        assert exc_info.value.trigger.serialize()[1][attribute] == accepted
    for submit in (poke_sensor.poke,) if waited_for is not None else (waiting_task.execute, poke_sensor.poke):
        _provider_raises(monkeypatch, provider_class, "execute", [_transient_error()], **{attribute: accepted})
        with pytest.raises(AirflowFailException):
            submit(_fake_context())
    _provider_raises(monkeypatch, provider_class, "execute", [_transient_error()])
    assert poke_sensor.poke(_fake_context()) is None


@google_only
class TestCloudRunSentinel:

    GS_OPTIONS = dict(CLOUD_RUN_OPTIONS, **{SENTINEL_OPTION: "gs://bucket/sentinels"})

    def _job(self, options, **kwargs):
        from ai.starlake.airflow.gcp import StarlakeAirflowCloudRunJob
        return StarlakeAirflowCloudRunJob(
            filename="test_airflow_sentinel.py",
            module_name=_AIRFLOW_TEST_MODULE_NAME,
            options=options,
            **kwargs,
        )

    def test_off_mode_gcloud_sync_byte_identical(self):
        options = dict(CLOUD_RUN_OPTIONS, cloud_run_async="false", use_gcloud="true")
        baseline = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        blank = self._job(dict(options, **{SENTINEL_OPTION: "  "})).sl_pre_load(
            domain="starbake", tables={"customers"}
        )
        assert blank.bash_command == baseline.bash_command
        assert "notReadySentinel" not in baseline.bash_command
        assert "SL_SENTINEL_SCOPE" not in baseline.bash_command

    def test_off_mode_python_sync_payload_identical(self):
        options = dict(CLOUD_RUN_OPTIONS, cloud_run_async="false", use_gcloud="false")
        baseline = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        blank = self._job(dict(options, **{SENTINEL_OPTION: ""})).sl_pre_load(
            domain="starbake", tables={"customers"}
        )
        assert blank.overrides == baseline.overrides
        assert baseline.sentinel_path is None
        assert "notReadySentinel" not in json.dumps(baseline.overrides)
        assert "sentinel_path" not in baseline.template_fields

    def test_off_mode_gcloud_async_byte_identical(self):
        options = dict(CLOUD_RUN_OPTIONS, cloud_run_async="true", use_gcloud="true")
        with _dag():
            baseline = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        with _dag():
            blank = self._job(dict(options, **{SENTINEL_OPTION: ""})).sl_pre_load(
                domain="starbake", tables={"customers"}
            )
        baseline_tasks = {t.task_id.split(".")[-1]: t for t in baseline}
        blank_tasks = {t.task_id.split(".")[-1]: t for t in blank}
        assert baseline_tasks.keys() == blank_tasks.keys()
        for name, task in baseline_tasks.items():
            if hasattr(task, "bash_command"):
                assert blank_tasks[name].bash_command == task.bash_command
                assert "SENTINEL" not in task.bash_command

    def test_gcloud_sync_sentinel_wrapper(self):
        options = dict(self.GS_OPTIONS, cloud_run_async="false", use_gcloud="true")
        task = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        cmd = task.bash_command
        assert SENTINEL_SCOPE_TOKEN not in cmd
        assert "gcloud storage ls" in cmd and "gcloud storage rm" in cmd
        assert "${SL_SENTINEL_SCOPE_SAFE}" in cmd
        assert "tr -c 'A-Za-z0-9_.+:=-' '_'" in cmd
        assert "exit $return_code" in cmd
        assert task.env["SL_SENTINEL_SCOPE"] == "{{ ti.dag_id }}__{{ ti.task_id }}__{{ run_id }}"
        assert task.append_env is True

    def _run_gcloud_wrapper(self, command, tmp_path, gcs_mode):
        """Execute a gcloud sentinel wrapper with a stub gcloud on PATH.
        gcs_mode: present | absent | error (probe infrastructure failure)."""
        bin_dir = tmp_path / "gcloud-bin"
        bin_dir.mkdir(exist_ok=True)
        stub = bin_dir / "gcloud"
        stub.write_text(
            "#!/usr/bin/env bash\n"
            "if [ \"$1\" = storage ] && [ \"$2\" = ls ]; then\n"
            "  case \"$STUB_GCS_MODE\" in\n"
            "    present) exit 0;;\n"
            "    absent) echo 'ERROR: (gcloud.storage.ls) One or more URLs matched no objects.' >&2; exit 1;;\n"
            "    *) echo 'ERROR: (gcloud.storage.ls) PERMISSION_DENIED: missing storage.objects.list' >&2; exit 1;;\n"
            "  esac\n"
            "fi\n"
            "if [ \"$1\" = storage ] && [ \"$2\" = rm ]; then exit 0; fi\n"
            "exit 0\n"
        )
        stub.chmod(stub.stat().st_mode | stat.S_IEXEC)
        env = {
            "PATH": f"{bin_dir}:/usr/bin:/bin",
            "SL_SENTINEL_SCOPE": "dag__run1",
            "STUB_GCS_MODE": gcs_mode,
            "HOME": str(tmp_path),
        }
        return subprocess.run(
            ["bash", "-c", command], cwd=str(tmp_path), env=env,
            capture_output=True, text=True, timeout=30,
        )

    def test_gcloud_probe_three_state_contract(self, tmp_path):
        """Review HIGH — a probe INFRASTRUCTURE failure (auth/permission)
        must fail loudly, never read as 'marker absent' (false READY)."""
        # a non-empty sl_env_var keeps the pre-existing --update-env-vars
        # fragment balanced (with no env vars it degenerates to a lone quote
        # — a generation quirk that would make bash exit 2 on syntax)
        options = dict(
            self.GS_OPTIONS, cloud_run_async="false", use_gcloud="true",
            sl_env_var=json.dumps({"SL_ROOT": "/tmp/sl"}),
        )
        command = self._job(options).sl_pre_load(
            domain="starbake", tables={"customers"}
        ).bash_command
        ready = self._run_gcloud_wrapper(command, tmp_path, "absent")
        assert ready.returncode == 0
        assert ready.stdout.strip().splitlines()[-1] == "0"
        not_ready = self._run_gcloud_wrapper(command, tmp_path, "present")
        assert not_ready.returncode == 0
        assert not_ready.stdout.strip().splitlines()[-1] == "1"
        probe_error = self._run_gcloud_wrapper(command, tmp_path, "error")
        assert probe_error.returncode == 1
        assert "sentinel probe failed" in probe_error.stdout

    def test_gcloud_async_retry_on_failure_true_rejected(self):
        options = dict(
            self.GS_OPTIONS, cloud_run_async="true", use_gcloud="true", retry_on_failure="true"
        )
        with pytest.raises(ValueError) as exc_info:
            self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        assert "retry_on_failure" in str(exc_info.value)

    def test_gcloud_async_status_task_gains_sentinel_branch(self):
        options = dict(self.GS_OPTIONS, cloud_run_async="true", use_gcloud="true")
        with _dag():
            group = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        tasks = {t.task_id.split(".")[-1]: t for t in group}
        status = tasks["get_completion_status"]
        assert "gcloud storage ls" in status.bash_command
        assert "gcloud storage rm" in status.bash_command
        assert "exit $return_code" in status.bash_command
        submission = tasks["submit"]
        assert SENTINEL_SCOPE_TOKEN not in submission.bash_command
        assert "${SL_SENTINEL_SCOPE_SAFE}" in submission.bash_command
        assert submission.append_env is True

    def test_gcloud_waiting_sensor_sentinel(self):
        from ai.starlake.airflow.bash.starlake_airflow_bash_job import StarlakePreloadBashSensor
        options = dict(
            self.GS_OPTIONS, use_gcloud="true",
            pre_load_sensor="true", pre_load_poke_interval="30", pre_load_timeout="120",
        )
        sensor = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        assert isinstance(sensor, StarlakePreloadBashSensor)
        assert sensor.retry_exit_code == 2
        assert sensor._sentinel_scope_in_environ is True
        cmd = sensor.bash_command
        assert "gcloud storage ls" in cmd
        assert "exit 2" in cmd
        # python-side scope injection — no tr line on this flavor
        assert "tr -c" not in cmd
        assert SENTINEL_SCOPE_TOKEN not in cmd

    def test_deferrable_operator_carries_sentinel(self):
        options = dict(
            self.GS_OPTIONS, use_gcloud="false",
            pre_load_sensor="true", pre_load_poke_interval="30", pre_load_timeout="120",
        )
        task = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        from ai.starlake.airflow.gcp.starlake_airflow_cloud_run_job import CloudRunJobOperator
        assert isinstance(task, CloudRunJobOperator)
        assert task.sentinel_path == f"gs://bucket/sentinels/starbake/{SENTINEL_SCOPE_TOKEN}.notready"
        assert task.deferrable is True

    def _waiting_task(self, **options):
        with _dag():
            return self._job(dict(
                self.GS_OPTIONS, use_gcloud="false", pre_load_sensor="true", pre_load_poke_interval="30",
                pre_load_timeout="120", pre_load_sensor_soft_fail="true", **options,
            )).sl_pre_load(domain="starbake", tables={"customers"})

    @_SUBMISSION_ERRORS
    def test_deferrable_submission_verdict(self, monkeypatch, error, transient):
        from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
        _check_the_submission_verdict(monkeypatch, CloudRunExecuteJobOperator, self._waiting_task(), error, transient)

    def test_deferrable_resume_verdicts(self, monkeypatch):
        from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
        _check_the_resume_verdicts(monkeypatch, CloudRunExecuteJobOperator, self._waiting_task())

    def test_an_accepted_submission_is_not_submitted_again(self, monkeypatch):
        """The poke sensor reads the operation again once the provider failed
        while it waited for it (issue #175): here, a failed execution."""
        from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
        sensor = self._waiting_task(pre_load_deferrable="false")
        failed = SimpleNamespace(done=lambda: True, exception=lambda: RuntimeError("the execution failed"))
        _check_an_accepted_submission(
            monkeypatch, CloudRunExecuteJobOperator, "operation", self._waiting_task(), sensor, accepted=failed,
        )

    @pytest.mark.parametrize("refused", [True, False], ids=["refused", "succeeded then unavailable"])
    def test_poke_sensor_through_the_provider(self, monkeypatch, refused):
        """The provider reads the job back once its execution succeeded: an
        error there must not submit the pre-load again, which would lose the
        ack file that the execution deleted. The verdict comes from the
        execution, read again (issue #175)."""
        from types import SimpleNamespace
        from airflow.providers.google.cloud.operators import cloud_run as provider
        submissions = []

        def unavailable(*args, **kwargs):
            raise _transient_error()

        class Hook:
            def __init__(self, *args, **kwargs):
                pass

            get_job = unavailable

            def execute_job(self, **kwargs):
                submissions.append(kwargs)
                if refused:
                    unavailable()
                execution = SimpleNamespace(task_count=1, succeeded_count=1, failed_count=0, job="job")
                return SimpleNamespace(
                    result=lambda timeout=None: execution, done=lambda: True, exception=lambda timeout=None: None,
                )

        monkeypatch.setattr(provider, "CloudRunHook", Hook)
        sensor = self._waiting_task(pre_load_deferrable="false")
        store = {"marker"}
        sensor._sentinel_handlers = lambda: ((lambda p: p in store), (lambda p: store.discard(p)))
        if refused:
            assert sensor.poke(_fake_context()) is None
        else:
            # the execution succeeded and wrote no marker: ready
            verdict = sensor.poke(_fake_context())
            assert verdict.is_done is True and verdict.xcom_value is True
        assert len(submissions) == 1

    def test_sync_operator_sentinel_precedence_over_retry_on_failure(self, monkeypatch):
        """retry_on_failure=true normally re-raises AND retry_on_failure=false
        swallows — with the sentinel configured BOTH raise (swallow removed)."""
        from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
        options = dict(self.GS_OPTIONS, cloud_run_async="false", use_gcloud="false", retry_on_failure="false")
        task = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        assert task.sentinel_path is not None

        def boom(self, context):
            raise RuntimeError("execution failed")

        monkeypatch.setattr(CloudRunExecuteJobOperator, "execute", boom)
        with pytest.raises(RuntimeError):
            task.execute(_fake_context())

    def test_sync_operator_substitutes_payload_before_submit(self, monkeypatch):
        from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
        options = dict(self.GS_OPTIONS, cloud_run_async="false", use_gcloud="false")
        task = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        seen = {}

        def fake_execute(self, context):
            seen["overrides"] = self.overrides
            return "job"

        monkeypatch.setattr(CloudRunExecuteJobOperator, "execute", fake_execute)
        monkeypatch.setattr(
            type(task), "_sl_sentinel_hook_handlers",
            lambda self: ((lambda p: False), (lambda p: None)),
        )
        assert task.execute(_fake_context()) is True
        assert SENTINEL_SCOPE_TOKEN not in json.dumps(seen["overrides"])

    def test_sync_operator_not_ready_returns_false(self, monkeypatch):
        from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
        options = dict(self.GS_OPTIONS, cloud_run_async="false", use_gcloud="false")
        task = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        monkeypatch.setattr(CloudRunExecuteJobOperator, "execute", lambda self, context: "job")
        expected = "gs://bucket/sentinels/starbake/my_dag__wait_for__scheduled__2026-07-18T00:00:00+00:00.notready"
        store = {expected}
        monkeypatch.setattr(
            type(task), "_sl_sentinel_hook_handlers",
            lambda self: ((lambda p: p in store), (lambda p: store.discard(p))),
        )
        assert task.execute(_fake_context()) is False
        assert store == set()

    def test_async_operator_submits_the_rendered_env(self, monkeypatch):
        """Issue #162 — every Cloud Run operator sends the env Airflow rendered
        in overrides; the sentinel preload sent the raw Jinja of a templated
        sl_env_var, which the container could not read as a number."""
        from ai.starlake.airflow import StarlakeAirflowJob
        from ai.starlake.airflow.gcp import starlake_airflow_cloud_run_job as cloud_run
        options = dict(
            self.GS_OPTIONS, cloud_run_async="true", use_gcloud="false",
            sl_env_var=json.dumps({"SL_REJECT_MAX_RECORDS": REJECT_MAX_RECORDS_JINJA}),
        )
        with _dag():
            group = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        task = {t.task_id.split(".")[-1]: t for t in group}["submit"]
        submitted = {}

        class FakeCloudRunHook:
            def __init__(self, **kwargs):
                pass

            def execute_job(self, region, project_id, job_name, overrides):
                submitted["overrides"] = overrides
                return SimpleNamespace(operation=SimpleNamespace(
                    name="operations/1", metadata=SimpleNamespace(value=b""),
                ))

        monkeypatch.setattr(cloud_run, "CloudRunHook", FakeCloudRunHook)
        monkeypatch.setattr(cloud_run, "Execution", SimpleNamespace(
            deserialize=lambda value: SimpleNamespace(name="executions/1", log_uri="uri"),
        ))
        context = dict(_fake_context(), params={"sl_reject_max_records": 2500})
        rendered, result = _render_and_execute(task, "overrides", context)
        assert result == "operations/1"
        assert submitted["overrides"] == StarlakeAirflowJob._sl_sentinel_substitute_payload(rendered, context)
        env = {item["name"]: item["value"] for item in submitted["overrides"]["container_overrides"][0]["env"]}
        assert env["SL_REJECT_MAX_RECORDS"] == "2500"

    def _capture_submissions(self, monkeypatch, task, store=frozenset()):
        """Stub the native submission (sync and deferrable paths) and the
        sentinel handlers; returns the list of submitted overrides."""
        from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
        submitted = []

        def fake_execute(self, context):
            submitted.append(self.overrides)
            return "job"

        store = set(store)
        monkeypatch.setattr(CloudRunExecuteJobOperator, "execute", fake_execute)
        monkeypatch.setattr(
            type(task), "_sl_sentinel_hook_handlers",
            lambda self: ((lambda p: p in store), (lambda p: store.discard(p))),
        )
        return submitted, store

    @pytest.mark.parametrize("mode_options", [
        {"cloud_run_async": "false"},
        {"pre_load_sensor": "true", "pre_load_poke_interval": "30", "pre_load_timeout": "120"},
    ], ids=["sync", "deferrable"])
    def test_sync_and_deferrable_operators_submit_the_rendered_env(self, monkeypatch, mode_options):
        from ai.starlake.airflow import StarlakeAirflowJob
        options = dict(
            self.GS_OPTIONS, use_gcloud="false",
            sl_env_var=json.dumps({"SL_REJECT_MAX_RECORDS": REJECT_MAX_RECORDS_JINJA}),
            **mode_options,
        )
        with _dag():
            task = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        submitted, _ = self._capture_submissions(monkeypatch, task)
        context = dict(_fake_context(), params={"sl_reject_max_records": 2500})
        rendered, _ = _render_and_execute(task, "overrides", context)
        assert submitted == [StarlakeAirflowJob._sl_sentinel_substitute_payload(rendered, context)]
        env = {item["name"]: item["value"] for item in submitted[0]["container_overrides"][0]["env"]}
        assert env["SL_REJECT_MAX_RECORDS"] == "2500"

    def test_a_rerun_of_the_same_operator_submits_its_own_run(self, monkeypatch):
        """Each rendering starts from the pristine template: running the same
        operator object again (dag.test() twice in-process) submits the
        second run's scope and values, never the first run's."""
        options = dict(
            self.GS_OPTIONS, cloud_run_async="false", use_gcloud="false",
            sl_env_var=json.dumps({"SL_REJECT_MAX_RECORDS": REJECT_MAX_RECORDS_JINJA}),
        )
        with _dag():
            task = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        submitted, _ = self._capture_submissions(monkeypatch, task)
        runs = (("manual__1", 1), ("manual__2", 2))
        for run_id, max_records in runs:
            context = dict(_fake_context(run_id=run_id), params={"sl_reject_max_records": max_records})
            _render_and_execute(task, "overrides", context)
        for (run_id, max_records), overrides in zip(runs, submitted):
            container = overrides["container_overrides"][0]
            env = {item["name"]: item["value"] for item in container["env"]}
            assert env["SL_REJECT_MAX_RECORDS"] == str(max_records)
            args = container["args"]
            assert args[args.index("--notReadySentinel") + 1] == (
                f"gs://bucket/sentinels/starbake/{sanitize_scope(f'my_dag__wait_for__{run_id}')}.notready"
            )

    TEMPLATED_PREFIX = "gs://bucket/{{ params.env | default('prod') }}/sentinels"

    def test_templated_prefix_is_written_and_polled_at_the_same_path(self, monkeypatch):
        options = dict(
            CLOUD_RUN_OPTIONS, cloud_run_async="false", use_gcloud="false",
            **{SENTINEL_OPTION: self.TEMPLATED_PREFIX},
        )
        with _dag():
            task = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        expected = "gs://bucket/dev/sentinels/starbake/my_dag__wait_for__scheduled__2026-07-18T00:00:00+00:00.notready"
        submitted, store = self._capture_submissions(monkeypatch, task, store={expected})
        _, result = _render_and_execute(task, "overrides", dict(_fake_context(), params={"env": "dev"}))
        args = submitted[0]["container_overrides"][0]["args"]
        assert args[args.index("--notReadySentinel") + 1] == expected  # where the CLI writes it
        assert result is False  # found there: NOT READY
        assert store == set()   # and consumed

    def test_async_completion_sensor_polls_the_rendered_path(self):
        options = dict(
            CLOUD_RUN_OPTIONS, cloud_run_async="true", use_gcloud="false",
            **{SENTINEL_OPTION: self.TEMPLATED_PREFIX},
        )
        with _dag():
            group = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        tasks = {t.task_id.split(".")[-1]: t for t in group}
        context = dict(_fake_context(), params={"env": "dev"})
        for task in tasks.values():
            task.render_template_fields(dict(context, dag=task.dag))
        expected = f"gs://bucket/dev/sentinels/starbake/{SENTINEL_SCOPE_TOKEN}.notready"
        assert tasks["check_completion"].sentinel_path == expected
        args = tasks["submit"].overrides["container_overrides"][0]["args"]
        assert args[args.index("--notReadySentinel") + 1] == expected


# ---------------------------------------------------------------------------
# 8. Provider-guarded — dataproc
# ---------------------------------------------------------------------------

@google_only
class TestDataprocSentinel:

    def _cluster(self, options):
        from ai.starlake.airflow.gcp import (
            StarlakeAirflowDataprocCluster,
            StarlakeAirflowDataprocClusterConfig,
        )
        config = StarlakeAirflowDataprocClusterConfig(
            cluster_id="test_cluster",
            dataproc_name=None,
            master_config=None,
            worker_config=None,
            secondary_worker_config=None,
            idle_delete_ttl=None,
            single_node=None,
            options=options,
        )
        return StarlakeAirflowDataprocCluster(cluster_config=config, options=options, pool="default_pool")

    def test_off_mode_payload_identical(self):
        from ai.starlake.job import TaskType
        arguments = ["preload", "--domain", "starbake", "--strategy", "imported"]
        baseline = self._cluster(DATAPROC_OPTIONS).submit_starlake_job(
            task_id="preload_task", arguments=list(arguments), task_type=TaskType.PRELOAD,
        )
        blank = self._cluster(dict(DATAPROC_OPTIONS, **{SENTINEL_OPTION: ""})).submit_starlake_job(
            task_id="preload_task", arguments=list(arguments), task_type=TaskType.PRELOAD,
        )
        assert blank.job["spark_job"]["args"] == baseline.job["spark_job"]["args"]
        assert baseline.sentinel_path is None
        assert "notReadySentinel" not in json.dumps(baseline.job["spark_job"]["args"])

    def test_sentinel_flows_into_operator(self):
        from ai.starlake.job import TaskType
        options = dict(DATAPROC_OPTIONS, **{SENTINEL_OPTION: "gs://bucket/sentinels"})
        task = self._cluster(options).submit_starlake_job(
            task_id="preload_task",
            arguments=["preload", "--domain", "starbake", "--strategy", "imported",
                       "--notReadySentinel", f"gs://bucket/sentinels/starbake/{SENTINEL_SCOPE_TOKEN}.notready"],
            task_type=TaskType.PRELOAD,
            sentinel_path=f"gs://bucket/sentinels/starbake/{SENTINEL_SCOPE_TOKEN}.notready",
        )
        assert task.preload is True
        assert task.sentinel_path.endswith(".notready")
        # definition-time payload still carries the token — substitution is
        # execute-time (token-leak covered by the substitution test below)
        assert SENTINEL_SCOPE_TOKEN in json.dumps(task.job["spark_job"]["args"])

    def _waiting_task(self):
        from datetime import timedelta
        from ai.starlake.airflow import PreLoadWait
        from ai.starlake.airflow.gcp.starlake_airflow_dataproc_job import DataprocJobOperator
        with _dag():
            return DataprocJobOperator(
                task_id="dataproc_preload", dataset=None, source=None, project_id="p", region="r",
                job={"reference": {"project_id": "p", "job_id": "j"}, "placement": {"cluster_name": "c"}, "spark_job": {}},
                preload=True, pre_load_wait=PreLoadWait("deferrable", 30, 120, True, 4, timedelta(seconds=30)),
                sentinel_path=f"gs://bucket/sentinels/starbake/{SENTINEL_SCOPE_TOKEN}.notready",
            )

    @_SUBMISSION_ERRORS
    def test_deferrable_submission_verdict(self, monkeypatch, error, transient):
        from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
        _check_the_submission_verdict(monkeypatch, DataprocSubmitJobOperator, self._waiting_task(), error, transient)

    def test_an_accepted_submission_is_not_submitted_again(self, monkeypatch):
        """A Dataproc job is read back right after its submission (deferrable)
        or while it runs (poke sensor)."""
        from datetime import timedelta
        from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
        from ai.starlake.airflow import PreLoadWait, StarlakeAirflowJob
        from ai.starlake.job import TaskType
        options = dict(DATAPROC_OPTIONS, **{SENTINEL_OPTION: "gs://bucket/sentinels"})
        sentinel = f"gs://bucket/sentinels/starbake/{SENTINEL_SCOPE_TOKEN}.notready"
        with _dag():
            sensor = self._cluster(options).submit_starlake_job(
                task_id="preload_task",
                arguments=["preload", "--domain", "starbake", "--strategy", "imported", "--notReadySentinel", sentinel],
                task_type=TaskType.PRELOAD,
                sentinel_path=sentinel,
                pre_load_wait=PreLoadWait("sensor", 30, 120, False, 0, timedelta(seconds=30)),
            )
        _check_an_accepted_submission(
            monkeypatch, DataprocSubmitJobOperator, "job_id", self._waiting_task(), sensor,
            waited_for="StarlakeDataprocSubmitTrigger",
        )

    def test_sync_operator_submits_the_rendered_job(self, monkeypatch):
        """Issue #162 — the job the sentinel preload submits is rendered like
        the job field Airflow rendered in place."""
        from airflow.providers.google.cloud.operators.dataproc import DataprocSubmitJobOperator
        from ai.starlake.airflow import StarlakeAirflowJob
        from ai.starlake.job import TaskType
        sentinel = f"gs://bucket/sentinels/starbake/{SENTINEL_SCOPE_TOKEN}.notready"
        options = dict(DATAPROC_OPTIONS, **{SENTINEL_OPTION: "gs://bucket/sentinels"})
        with _dag():
            task = self._cluster(options).submit_starlake_job(
                task_id="preload_task",
                arguments=["preload", "--domain", "starbake", "--strategy", "imported",
                           "--options", f"rejectMaxRecords={REJECT_MAX_RECORDS_JINJA}",
                           "--notReadySentinel", sentinel],
                task_type=TaskType.PRELOAD,
                sentinel_path=sentinel,
            )
        seen = {}

        def fake_execute(self, context):
            seen["job"] = self.job
            return "job-1"

        monkeypatch.setattr(DataprocSubmitJobOperator, "execute", fake_execute)
        monkeypatch.setattr(
            type(task), "_sl_sentinel_hook_handlers",
            lambda self: ((lambda p: False), (lambda p: None)),
        )
        context = dict(_fake_context(), params={"sl_reject_max_records": 2500})
        rendered, result = _render_and_execute(task, "job", context)
        assert result is True
        assert seen["job"] == StarlakeAirflowJob._sl_sentinel_substitute_payload(rendered, context)
        assert "rejectMaxRecords=2500" in seen["job"]["spark_job"]["args"]

    def test_templated_prefix_is_rendered_where_it_is_polled(self):
        from ai.starlake.job import TaskType
        sentinel = f"gs://bucket/{{{{ params.env | default('prod') }}}}/sentinels/starbake/{SENTINEL_SCOPE_TOKEN}.notready"
        options = dict(DATAPROC_OPTIONS, **{SENTINEL_OPTION: "gs://bucket/sentinels"})
        with _dag():
            task = self._cluster(options).submit_starlake_job(
                task_id="preload_task",
                arguments=["preload", "--domain", "starbake", "--notReadySentinel", sentinel],
                task_type=TaskType.PRELOAD,
                sentinel_path=sentinel,
            )
        task.render_template_fields(dict(_fake_context(), params={"env": "dev"}, dag=task.dag))
        expected = f"gs://bucket/dev/sentinels/starbake/{SENTINEL_SCOPE_TOKEN}.notready"
        assert task.sentinel_path == expected
        assert task.job["spark_job"]["args"][-1] == expected

    def test_s3_prefix_rejected_on_dataproc(self):
        from ai.starlake.job import TaskType
        with pytest.raises(ValueError) as exc_info:
            self._cluster(DATAPROC_OPTIONS).submit_starlake_job(
                task_id="preload_task",
                arguments=["preload"],
                task_type=TaskType.PRELOAD,
                sentinel_path="s3://bucket/sentinels/starbake/x.notready",
            )
        assert "dataproc" in str(exc_info.value)


# ---------------------------------------------------------------------------
# 9. Provider-guarded — fargate
# ---------------------------------------------------------------------------

@amazon_only
class TestFargateSentinel:

    S3_OPTIONS = dict(FARGATE_OPTIONS, **{SENTINEL_OPTION: "s3://bucket/sentinels"})

    def _job(self, options):
        from ai.starlake.airflow.aws import StarlakeAirflowFargateJob
        return StarlakeAirflowFargateJob(
            filename="test_airflow_sentinel.py",
            module_name=_AIRFLOW_TEST_MODULE_NAME,
            options=options,
        )

    def test_off_mode_payload_identical(self):
        options = dict(FARGATE_OPTIONS, fargate_async="false")
        baseline = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        blank = self._job(dict(options, **{SENTINEL_OPTION: "   "})).sl_pre_load(
            domain="starbake", tables={"customers"}
        )
        assert blank.overrides == baseline.overrides
        assert baseline.sentinel_path is None
        assert "notReadySentinel" not in json.dumps(baseline.overrides)

    def test_off_mode_async_payload_identical(self):
        options = dict(FARGATE_OPTIONS, fargate_async="true")
        with _dag():
            baseline = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        with _dag():
            blank = self._job(dict(options, **{SENTINEL_OPTION: ""})).sl_pre_load(
                domain="starbake", tables={"customers"}
            )
        baseline_run = {t.task_id.split(".")[-1]: t for t in baseline}["submit"]
        blank_run = {t.task_id.split(".")[-1]: t for t in blank}["submit"]
        assert blank_run.overrides == baseline_run.overrides
        assert baseline_run.sentinel_path is None

    def _waiting_task(self, **options):
        with _dag():
            return self._job(dict(
                self.S3_OPTIONS, pre_load_sensor="true", pre_load_poke_interval="30",
                pre_load_timeout="120", pre_load_sensor_soft_fail="true", **options,
            )).sl_pre_load(domain="starbake", tables={"customers"})

    @_SUBMISSION_ERRORS
    def test_deferrable_submission_verdict(self, monkeypatch, error, transient):
        from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
        _check_the_submission_verdict(monkeypatch, EcsRunTaskOperator, self._waiting_task(), error, transient)

    def test_deferrable_resume_verdicts(self, monkeypatch):
        from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
        _check_the_resume_verdicts(monkeypatch, EcsRunTaskOperator, self._waiting_task())

    def test_an_accepted_submission_is_not_submitted_again(self, monkeypatch):
        """An ECS task is read back once stopped (poke sensor)."""
        from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
        sensor = self._waiting_task(pre_load_deferrable="false")
        _check_an_accepted_submission(monkeypatch, EcsRunTaskOperator, "arn", self._waiting_task(), sensor)

    def test_gs_prefix_rejected_on_fargate(self):
        options = dict(FARGATE_OPTIONS, **{SENTINEL_OPTION: "gs://bucket/sentinels"})
        with pytest.raises(ValueError) as exc_info:
            self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        assert "fargate" in str(exc_info.value)

    def test_sync_operator_carries_sentinel_and_substitutes(self, monkeypatch):
        from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
        options = dict(self.S3_OPTIONS, fargate_async="false")
        task = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        assert task.sentinel_path == f"s3://bucket/sentinels/starbake/{SENTINEL_SCOPE_TOKEN}.notready"
        seen = {}

        def fake_execute(self, context):
            seen["overrides"] = self.overrides
            return None

        monkeypatch.setattr(EcsRunTaskOperator, "execute", fake_execute)
        monkeypatch.setattr(
            type(task), "_sl_sentinel_hook_handlers",
            lambda self: ((lambda p: False), (lambda p: None)),
        )
        assert task.execute(_fake_context()) is True
        assert SENTINEL_SCOPE_TOKEN not in json.dumps(seen["overrides"])

    def test_sync_operator_submits_the_rendered_overrides(self, monkeypatch):
        """Issue #162 — the sentinel preload sends the env Airflow rendered in
        overrides, not the raw Jinja of a templated sl_env_var."""
        from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
        from ai.starlake.airflow import StarlakeAirflowJob
        options = dict(
            self.S3_OPTIONS, fargate_async="false",
            sl_env_var=json.dumps({"SL_REJECT_MAX_RECORDS": REJECT_MAX_RECORDS_JINJA}),
        )
        with _dag():
            task = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        assert REJECT_MAX_RECORDS_JINJA in json.dumps(task.overrides)
        seen = {}

        def fake_execute(self, context):
            seen["overrides"] = self.overrides
            return None

        monkeypatch.setattr(EcsRunTaskOperator, "execute", fake_execute)
        monkeypatch.setattr(
            type(task), "_sl_sentinel_hook_handlers",
            lambda self: ((lambda p: False), (lambda p: None)),
        )
        context = dict(_fake_context(), params={"sl_reject_max_records": 2500})
        rendered, result = _render_and_execute(task, "overrides", context)
        assert result is True
        assert seen["overrides"] == StarlakeAirflowJob._sl_sentinel_substitute_payload(rendered, context)
        environment = {
            item["name"]: item["value"]
            for container in seen["overrides"]["containerOverrides"]
            for item in container.get("environment", [])
        }
        assert environment["SL_REJECT_MAX_RECORDS"] == "2500"

    def test_templated_prefix_is_rendered_wherever_it_is_polled(self):
        options = dict(
            FARGATE_OPTIONS, fargate_async="true",
            **{SENTINEL_OPTION: "s3://bucket/{{ params.env | default('prod') }}/sentinels"},
        )
        with _dag():
            group = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        tasks = {t.task_id.split(".")[-1]: t for t in group}
        submission = tasks["submit"]
        completion = tasks["check_completion"]
        # the task ARN is an XComArg resolved at runtime — not under test here
        completion.task = "arn:task"
        context = dict(_fake_context(), params={"env": "dev"})
        for task in (submission, completion):
            task.render_template_fields(dict(context, dag=task.dag))
        expected = f"s3://bucket/dev/sentinels/starbake/{SENTINEL_SCOPE_TOKEN}.notready"
        assert submission.sentinel_path == expected
        assert completion.sentinel_path == expected
        command = submission.overrides["containerOverrides"][0]["command"]
        assert command[command.index("--notReadySentinel") + 1] == expected

    def test_sync_operator_failure_raises_with_sentinel(self, monkeypatch):
        from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator
        options = dict(self.S3_OPTIONS, fargate_async="false")
        task = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})

        def boom(self, context):
            raise RuntimeError("task failed")

        monkeypatch.setattr(EcsRunTaskOperator, "execute", boom)
        with pytest.raises(RuntimeError):
            task.execute(_fake_context())

    def test_waiting_sensor_flavor_carries_sentinel_and_handlers(self):
        """Review finding 7 — proves the sl_job locals (aws_conn_id) feeding
        the sentinel handler factory exist on the waiting path."""
        from ai.starlake.airflow.starlake_airflow_job import StarlakeCloudPreloadSensor
        options = dict(
            self.S3_OPTIONS,
            pre_load_sensor="true", pre_load_poke_interval="30",
            pre_load_timeout="120", pre_load_deferrable="false",
        )
        sensor = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        assert isinstance(sensor, StarlakeCloudPreloadSensor)
        assert sensor._sentinel_path.endswith(".notready")
        assert callable(sensor._sentinel_handlers)

    def test_async_group_construction_with_sentinel(self):
        options = dict(self.S3_OPTIONS, fargate_async="true")
        with _dag():
            group = self._job(options).sl_pre_load(domain="starbake", tables={"customers"})
        tasks = {t.task_id.split(".")[-1]: t for t in group}
        completion = tasks["check_completion"]
        assert completion.sentinel_path.endswith(".notready")
        assert completion.sentinel_aws_conn_id == "aws_default"
        submission = tasks["submit"]
        assert submission.sentinel_path == completion.sentinel_path

    def test_async_completion_sensor_transient_describe_error_pokes_again(self, monkeypatch):
        """Review finding 4 — a describe_tasks hiccup is NOT a run failure:
        with the sentinel configured the sensor pokes again instead of
        fail-fasting (or silently skipping)."""
        from ai.starlake.airflow.aws.starlake_airflow_fargate_job import FargateTaskStateSensor
        sensor = FargateTaskStateSensor(
            task_id="preload_check",
            dataset=None,
            source=None,
            cluster="c",
            task="arn:task",
            preload=True,
            sentinel_path=f"s3://bucket/sentinels/starbake/{SENTINEL_SCOPE_TOKEN}.notready",
        )

        def boom(cluster, tasks):
            raise RuntimeError("throttled")

        fake_hook = SimpleNamespace(conn=SimpleNamespace(describe_tasks=boom))
        monkeypatch.setattr(type(sensor), "hook", property(lambda self: fake_hook))
        assert sensor.poke(_fake_context()) is None

    def test_async_completion_sensor_definitive_failure_fails_fast(self, monkeypatch):
        from airflow.exceptions import AirflowFailException
        from ai.starlake.airflow.aws.starlake_airflow_fargate_job import FargateTaskStateSensor
        sensor = FargateTaskStateSensor(
            task_id="preload_check",
            dataset=None,
            source=None,
            cluster="c",
            task="arn:task",
            preload=True,
            sentinel_path=f"s3://bucket/sentinels/starbake/{SENTINEL_SCOPE_TOKEN}.notready",
        )
        fake_hook = SimpleNamespace(conn=SimpleNamespace(describe_tasks=lambda cluster, tasks: {
            "tasks": [{"lastStatus": "STOPPED", "containers": [{"exitCode": 3}]}]
        }))
        monkeypatch.setattr(type(sensor), "hook", property(lambda self: fake_hook))
        with pytest.raises(AirflowFailException):
            sensor.poke(_fake_context())

    def test_async_completion_sensor_consumes(self, monkeypatch):
        from ai.starlake.airflow.aws.starlake_airflow_fargate_job import FargateTaskStateSensor
        from ai.starlake.airflow import StarlakeAirflowJob
        from ai.starlake.airflow.compat import PokeReturnValue

        sentinel = f"s3://bucket/sentinels/starbake/{SENTINEL_SCOPE_TOKEN}.notready"
        sensor = FargateTaskStateSensor(
            task_id="preload_check",
            dataset=None,
            source=None,
            cluster="c",
            task="arn:task",
            preload=True,
            sentinel_path=sentinel,
        )
        expected = "s3://bucket/sentinels/starbake/my_dag__wait_for__scheduled__2026-07-18T00:00:00+00:00.notready"
        store = {expected}
        monkeypatch.setattr(
            StarlakeAirflowJob, "_sl_s3_sentinel_hook_handlers",
            classmethod(lambda cls, aws_conn_id='aws_default': (
                lambda: ((lambda p: p in store), (lambda p: store.discard(p)))
            )),
        )
        fake_hook = SimpleNamespace(conn=SimpleNamespace(describe_tasks=lambda cluster, tasks: {
            "tasks": [{"lastStatus": "STOPPED", "containers": [{"exitCode": 0}]}]
        }))
        monkeypatch.setattr(type(sensor), "hook", property(lambda self: fake_hook))
        verdict = sensor.poke(_fake_context())
        assert isinstance(verdict, PokeReturnValue)
        assert verdict.xcom_value is False  # not ready → skip downstream
        assert store == set()               # consumed
