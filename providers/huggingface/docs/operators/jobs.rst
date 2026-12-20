 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

Hugging Face Jobs
=================

``HuggingFaceJobOperator`` runs a container command or a UV script on Hub
hardware. It defers while the Job runs, then returns the Job ID, final stage,
and URL through XCom. Any terminal stage except ``COMPLETED`` fails the task.
The hook uses the ``huggingface_default`` connection by default.

The ``huggingface-hub>=2.4.0`` dependency is required because retry recovery
uses label-filtered ``list_jobs`` to find a still-running Job. Labels include
the Dag ID, run ID, task ID, and map index, so mapped tasks stay distinct.
Secrets are passed to the Hub API and are deliberately excluded from rendered
template fields.

.. code-block:: python

   from airflow.sdk import DAG
   from airflow.providers.huggingface.operators.jobs import HuggingFaceJobOperator

   with DAG(dag_id="run_hub_uv_job", schedule=None):
       HuggingFaceJobOperator(
           task_id="run_script",
           script="python",
           script_args=["-c", "print('hello from Hugging Face Job')"],
           dependencies=["requests"],
           flavor="cpu-basic",
           timeout="5m",
           namespace="airflow-hf",
       )

Set ``image`` and ``command`` instead of ``script`` to run a container. The
operator accepts ``env``, ``secrets``, ``flavor``, ``timeout``, and
``namespace`` for either job type. ``poll_interval`` controls trigger polling.
If a task is killed while running or deferred, the associated Hub Job is
canceled.
