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
"""Run a small UV script on Hugging Face Jobs hardware."""

from __future__ import annotations

import os

from airflow.providers.huggingface.hooks.huggingface import HuggingFaceHook
from airflow.providers.huggingface.operators.jobs import HuggingFaceJobOperator
from airflow.sdk import DAG, task

ORG = os.environ.get("HF_TEST_HUB_ORG", "airflow-hf")
CONN_ID = os.environ.get("HF_TEST_HUB_CONN_ID", "huggingface_default")

with DAG(dag_id="huggingface_jobs_system", schedule="@once", catchup=False) as dag:
    run_uv = HuggingFaceJobOperator(
        task_id="run_cpu_uv_job",
        script="python",
        script_args=["-c", "print('hello from Hugging Face Job')"],
        flavor="cpu-basic",
        namespace=ORG,
        huggingface_conn_id=CONN_ID,
        timeout="2m",
    )

    @task
    def verify_completed(result: dict[str, str]) -> None:
        job = HuggingFaceHook(CONN_ID).inspect_job(result["job_id"], namespace=ORG)
        status = getattr(job, "status", None)
        stage_value = getattr(status, "stage", getattr(job, "stage", None))
        stage = str(getattr(stage_value, "value", stage_value)).upper()
        if stage != "COMPLETED":
            raise RuntimeError(f"Expected COMPLETED Job, got {stage}.")

    verify_completed(run_uv.output)

    from tests_common.test_utils.watcher import watcher

    list(dag.tasks) >> watcher()


from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

test_run = get_test_run(dag)
