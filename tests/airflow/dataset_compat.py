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

"""Version-agnostic Dataset/Asset aliases for the Airflow test modules.

Airflow 2 names (Dataset/DatasetAll/DatasetAny, timetable.dataset_condition)
map to Airflow 3 assets (Asset/AssetAll/AssetAny, timetable.asset_condition).
Extracted from test_airflow_runtime.py so every Airflow test module shares
one alias block.
"""

from __future__ import annotations

try:
    import airflow

    AIRFLOW_AVAILABLE = True
    AIRFLOW_VERSION = tuple(int(x) for x in airflow.__version__.split(".")[:2])
    SUPPORTS_ASSETS = AIRFLOW_VERSION >= (3, 0)
    # Conditional dataset expressions (DatasetAny/DatasetAll via |/&) landed in
    # Airflow 2.9. Before that, datasets still exist but a DAG can only be
    # scheduled on a flat list (native ALL semantics) — so DatasetAll/DatasetAny
    # are absent. Do NOT conflate that with "Airflow unavailable" (issue #125).
    SUPPORTS_DATASET_CONDITIONS = SUPPORTS_ASSETS or AIRFLOW_VERSION >= (2, 9)
    # The condition object can be *built* on 2.9, but the timetable only exposes
    # it (``.dataset_condition`` / ``.asset_condition``) from Airflow 2.10 on —
    # so condition *introspection* in tests needs a separate, higher boundary.
    SUPPORTS_CONDITION_INTROSPECTION = SUPPORTS_ASSETS or AIRFLOW_VERSION >= (2, 10)
    if SUPPORTS_ASSETS:
        from airflow.sdk import Asset as Dataset
        from airflow.sdk import AssetAll as DatasetAll
        from airflow.sdk import AssetAny as DatasetAny
    else:
        from airflow.datasets import Dataset
        if SUPPORTS_DATASET_CONDITIONS:
            from airflow.datasets import DatasetAll, DatasetAny
        else:
            DatasetAll = DatasetAny = None
except ImportError:  # pragma: no cover — collection guard only
    AIRFLOW_AVAILABLE = False
    AIRFLOW_VERSION = (0, 0)
    SUPPORTS_ASSETS = False
    SUPPORTS_DATASET_CONDITIONS = False
    SUPPORTS_CONDITION_INTROSPECTION = False
    Dataset = DatasetAll = DatasetAny = None

# Name of the condition attribute on dataset/asset-triggered timetables.
CONDITION_ATTR = "asset_condition" if SUPPORTS_ASSETS else "dataset_condition"


def read_back_interval(pushed: dict) -> dict:
    """The XComs the start task pushed, its interval read back as the sl_dates
    macro reads it: datetimes where the XCom backend stores them, ISO 8601
    strings otherwise (Airflow 2.5 without XCom pickling, issue #171). The
    shape pushed is asserted first, so that reading it back cannot hide a
    wrong one."""
    from datetime import datetime

    from ai.starlake.airflow.compat import datetime_from_xcom, xcom_stores_datetimes
    from ai.starlake.common import StarlakeParameters

    values = dict(pushed)
    for key in (StarlakeParameters.DATA_INTERVAL_START_PARAMETER.value, StarlakeParameters.DATA_INTERVAL_END_PARAMETER.value):
        if values.get(key) is not None:
            assert isinstance(values[key], datetime if xcom_stores_datetimes() else str), (key, values[key])
            values[key] = datetime_from_xcom(values[key])
    return values
