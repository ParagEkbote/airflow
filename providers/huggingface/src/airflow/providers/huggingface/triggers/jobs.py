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
"""Trigger for waiting on Hugging Face Jobs."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

from airflow.providers.huggingface.hooks.huggingface import HuggingFaceHook
from airflow.triggers.base import BaseTrigger, TriggerEvent


def _get_job_stage(job: object) -> str:
    status = getattr(job, "status", None)
    stage = getattr(status, "stage", getattr(job, "stage", None))
    return str(getattr(stage, "value", stage)).upper()


class HuggingFaceJobTrigger(BaseTrigger):
    """Poll a Hub Job until it reaches a terminal stage."""

    def __init__(self, job_id: str, huggingface_conn_id: str, namespace: str | None, poll_interval: float = 10.0):
        super().__init__()
        self.job_id = job_id
        self.huggingface_conn_id = huggingface_conn_id
        self.namespace = namespace
        self.poll_interval = poll_interval

    def serialize(self) -> tuple[str, dict[str, object]]:
        return (
            "airflow.providers.huggingface.triggers.jobs.HuggingFaceJobTrigger",
            {
                "job_id": self.job_id,
                "huggingface_conn_id": self.huggingface_conn_id,
                "namespace": self.namespace,
                "poll_interval": self.poll_interval,
            },
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        hook = HuggingFaceHook(self.huggingface_conn_id)
        while True:
            job = await hook.ainspect_job(self.job_id, namespace=self.namespace)
            stage = _get_job_stage(job)
            if stage in {"COMPLETED", "ERROR", "CANCELED", "DELETED"}:
                yield TriggerEvent({"job_id": self.job_id, "stage": stage, "url": getattr(job, "url", None)})
                return
            await asyncio.sleep(self.poll_interval)

    async def on_kill(self) -> None:
        """Cancel the Hub Job when Airflow removes a deferred task."""
        await HuggingFaceHook(self.huggingface_conn_id).acancel_job(self.job_id, namespace=self.namespace)
