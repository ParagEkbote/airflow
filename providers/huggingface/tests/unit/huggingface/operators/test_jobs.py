# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Tests for Hugging Face Job operator behavior."""

import hashlib
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from airflow.providers.huggingface.operators.jobs import HuggingFaceJobOperator, _sanitize_label
from airflow.providers.huggingface.triggers.jobs import HuggingFaceJobTrigger


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        ({}, "exactly one"),
        ({"script": "print(1)", "image": "python:3.12", "command": ["echo"]}, "exactly one"),
        ({"image": "python:3.12"}, "command is required"),
    ],
)
def test_operator_validates_job_mode(kwargs, message):
    with pytest.raises(ValueError, match=message):
        HuggingFaceJobOperator(task_id="job", **kwargs)


def test_operator_submits_uv_job_with_instance_labels(mocker):
    hook_class = mocker.patch(
        "airflow.providers.huggingface.operators.jobs.HuggingFaceHook", autospec=True
    )
    hook = hook_class.return_value
    hook.list_jobs.return_value = []
    hook.run_uv_job.return_value = SimpleNamespace(id="job-1")
    operator = HuggingFaceJobOperator(
        task_id="job", script="print(1)", namespace="org", secrets={"TOKEN": "hidden"}
    )
    operator.defer = Mock(spec=operator.defer)
    ti = SimpleNamespace(
        dag_id="example.dag",
        run_id="manual__2026-12-20T15:24:13.871379+00:00",
        task_id="job",
        map_index=-1,
    )
    task_instance_key = "\0".join((ti.dag_id, ti.run_id, ti.task_id, str(ti.map_index)))
    task_instance_hash = hashlib.sha256(task_instance_key.encode()).hexdigest()
    expected_labels = {
        "airflow-ti-hash": task_instance_hash,
        "airflow-dag-id": "example-dag",
        "airflow-run-id": "manual__2026-12-20T15-24-13-871379-00-00",
        "airflow-task-id": "job",
        "airflow-map-index": "unmapped",
    }

    operator.execute({"ti": ti})

    hook.list_jobs.assert_called_once_with(
        labels={"airflow-ti-hash": task_instance_hash},
        status=["RUNNING", "SCHEDULING"],
        namespace="org",
    )
    hook.run_uv_job.assert_called_once_with(
        "print(1)",
        script_args=None,
        dependencies=None,
        python=None,
        flavor="cpu-basic",
        timeout=None,
        env=None,
        secrets={"TOKEN": "hidden"},
        namespace="org",
        labels=expected_labels,
    )
    assert operator.secrets not in operator.template_fields
    assert operator.defer.call_args.kwargs["trigger"].job_id == "job-1"


def test_operator_reattaches_to_running_job(mocker):
    hook = mocker.patch(
        "airflow.providers.huggingface.operators.jobs.HuggingFaceHook", autospec=True
    ).return_value
    hook.list_jobs.return_value = [SimpleNamespace(id="existing", stage="RUNNING")]
    operator = HuggingFaceJobOperator(task_id="job", image="python:3.12", command=["echo"])
    operator.defer = Mock(spec=operator.defer)

    operator.execute({"ti": SimpleNamespace(dag_id="d", run_id="r", task_id="job", map_index=-1)})

    hook.run_job.assert_not_called()
    assert operator.defer.call_args.kwargs["trigger"].job_id == "existing"


def test_labels_distinguish_mapped_instances():
    operator = HuggingFaceJobOperator(task_id="job", script="print(1)")
    first = operator._get_labels(
        {"ti": SimpleNamespace(dag_id="dag", run_id="run", task_id="job", map_index=0)}
    )
    second = operator._get_labels(
        {"ti": SimpleNamespace(dag_id="dag", run_id="run", task_id="job", map_index=1)}
    )

    assert first["airflow-ti-hash"] != second["airflow-ti-hash"]
    assert first["airflow-map-index"] == "0"
    assert second["airflow-map-index"] == "1"


def test_sanitize_label_replaces_invalid_characters_and_bounds_length():
    assert _sanitize_label("--bad value:+") == "bad-value"
    assert len(_sanitize_label("x" * 120)) == 100


@pytest.mark.asyncio
async def test_trigger_emits_terminal_stage(mocker):
    hook = mocker.patch(
        "airflow.providers.huggingface.triggers.jobs.HuggingFaceHook", autospec=True
    ).return_value
    hook.ainspect_job.return_value = SimpleNamespace(stage="COMPLETED", url="https://hf.co/jobs/1")
    trigger = HuggingFaceJobTrigger("job-1", "huggingface_default", "org")

    events = [event async for event in trigger.run()]

    assert events[0].payload == {
        "job_id": "job-1",
        "stage": "COMPLETED",
        "url": "https://hf.co/jobs/1",
    }
    hook.ainspect_job.assert_awaited_once_with("job-1", namespace="org")


def test_operator_logs_and_returns_completed_result(mocker):
    hook = mocker.patch(
        "airflow.providers.huggingface.operators.jobs.HuggingFaceHook", autospec=True
    ).return_value
    hook.fetch_job_logs.return_value = ["hello\n"]
    operator = HuggingFaceJobOperator(task_id="job", script="print('hello')", namespace="org")

    result = operator.execute_complete(
        {}, {"job_id": "job-1", "stage": "COMPLETED", "url": "https://hf.co/jobs/1"}
    )

    assert result == {"job_id": "job-1", "stage": "COMPLETED", "url": "https://hf.co/jobs/1"}
    hook.fetch_job_logs.assert_called_once_with("job-1", namespace="org")


@pytest.mark.parametrize("stage", ["ERROR", "CANCELED", "DELETED"])
def test_operator_fails_for_non_completed_stage(mocker, stage):
    hook = mocker.patch(
        "airflow.providers.huggingface.operators.jobs.HuggingFaceHook", autospec=True
    ).return_value
    hook.fetch_job_logs.return_value = []
    operator = HuggingFaceJobOperator(task_id="job", script="print(1)")

    with pytest.raises(RuntimeError, match=stage):
        operator.execute_complete({}, {"job_id": "job-1", "stage": stage})
