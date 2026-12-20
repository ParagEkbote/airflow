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
"""Operators for running Hugging Face Jobs."""

from __future__ import annotations

import hashlib
import re
from collections.abc import Sequence
from typing import Any

from airflow.providers.common.compat.sdk import BaseOperator, Context
from airflow.providers.huggingface.hooks.huggingface import HuggingFaceHook
from airflow.providers.huggingface.triggers.jobs import HuggingFaceJobTrigger


def _get_job_stage(job: Any) -> str:
    status = getattr(job, "status", None)
    stage = getattr(status, "stage", getattr(job, "stage", None))
    return str(getattr(stage, "value", stage)).upper()


class HuggingFaceJobOperator(BaseOperator):
    """Run a container command or UV script on Hugging Face Jobs hardware."""

    template_fields: Sequence[str] = ("image", "command", "script", "script_args", "env", "flavor", "namespace")

    def __init__(
        self,
        *,
        image: str | None = None,
        command: list[str] | None = None,
        script: str | None = None,
        script_args: list[str] | None = None,
        dependencies: list[str] | None = None,
        python: str | None = None,
        flavor: str = "cpu-basic",
        timeout: int | float | str | None = None,
        env: dict[str, Any] | None = None,
        secrets: dict[str, Any] | None = None,
        namespace: str | None = None,
        huggingface_conn_id: str = HuggingFaceHook.default_conn_name,
        poll_interval: float = 10.0,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        if bool(script) == bool(image):
            raise ValueError("Specify exactly one of script or image.")
        if image and not command:
            raise ValueError("command is required when image is specified.")
        self.image = image
        self.command = command
        self.script = script
        self.script_args = script_args
        self.dependencies = dependencies
        self.python = python
        self.flavor = flavor
        self.timeout = timeout
        self.env = env
        self.secrets = secrets
        self.namespace = namespace
        self.huggingface_conn_id = huggingface_conn_id
        self.poll_interval = poll_interval
        self.job_id: str | None = None

    def _get_labels(self, context: Context) -> dict[str, str]:
        ti = context["ti"]
        task_instance_key = "\0".join((ti.dag_id, ti.run_id, ti.task_id, str(ti.map_index)))
        return {
            "airflow-ti-hash": hashlib.sha256(task_instance_key.encode()).hexdigest(),
            "airflow-dag-id": _sanitize_label(ti.dag_id),
            "airflow-run-id": _sanitize_label(ti.run_id),
            "airflow-task-id": _sanitize_label(ti.task_id),
            "airflow-map-index": "unmapped" if ti.map_index < 0 else str(ti.map_index),
        }

    def execute(self, context: Context) -> None:
        hook = HuggingFaceHook(self.huggingface_conn_id)
        labels = self._get_labels(context)
        matches = hook.list_jobs(
            labels={"airflow-ti-hash": labels["airflow-ti-hash"]},
            status=["RUNNING", "SCHEDULING"],
            namespace=self.namespace,
        )
        job = next(
            (
                item
                for item in matches
                if _get_job_stage(item) in {"RUNNING", "SCHEDULING"}
            ),
            None,
        )
        if job is None:
            options = {
                "flavor": self.flavor,
                "timeout": self.timeout,
                "env": self.env,
                "secrets": self.secrets,
                "namespace": self.namespace,
                "labels": labels,
            }
            if self.script:
                job = hook.run_uv_job(
                    self.script,
                    script_args=self.script_args,
                    dependencies=self.dependencies,
                    python=self.python,
                    **options,
                )
            else:
                job = hook.run_job(image=self.image, command=self.command, **options)
        self.job_id = job.id
        self.log.info("Hugging Face Job submitted or reattached: %s", self.job_id)
        self.defer(
            trigger=HuggingFaceJobTrigger(
                self.job_id, self.huggingface_conn_id, self.namespace, self.poll_interval
            ),
            method_name="execute_complete",
        )

    def execute_complete(self, context: Context, event: dict[str, Any] | None = None) -> dict[str, Any]:
        if not event or event.get("stage") is None:
            raise RuntimeError("Hugging Face Job trigger returned no terminal stage.")
        job_id = event["job_id"]
        hook = HuggingFaceHook(self.huggingface_conn_id)
        for line in hook.fetch_job_logs(job_id, namespace=self.namespace):
            self.log.info("%s", line.rstrip())
        result = {"job_id": job_id, "stage": event["stage"], "url": event.get("url")}
        if event["stage"] != "COMPLETED":
            raise RuntimeError(f"Hugging Face Job {job_id} finished with stage {event['stage']}.")
        return result

    def on_kill(self) -> None:
        if self.job_id:
            HuggingFaceHook(self.huggingface_conn_id).cancel_job(self.job_id, namespace=self.namespace)


def _sanitize_label(value: str) -> str:
    """Return a Hub-compatible, bounded label value for display."""
    cleaned = re.sub(r"[^a-zA-Z0-9_-]+", "-", value).strip("-_")
    cleaned = cleaned[:100].rstrip("-_")
    return cleaned or "unknown"
