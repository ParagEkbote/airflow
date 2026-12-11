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

from __future__ import annotations

from datetime import datetime

from airflow.providers.huggingface.operators.datasets import (
    LoadDatasetOperator,
    MapDatasetOperator,
    PushToHubOperator,
)
from airflow.sdk import DAG, get_current_context, task

SOURCE_SPLIT = "train[:15]"
SOURCE_OUTPUT_URI = "file:///tmp/huggingface-lineage-smoke/source.json"
MAPPED_OUTPUT_URI = "file:///tmp/huggingface-lineage-smoke/mapped.json"


def keep_columns(example):
    return {"sentence": example["sentence1"], "label": example["label"]}


with DAG(
    dag_id="huggingface_lineage_smoke",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["huggingface", "openlineage"],
) as dag:
    load = LoadDatasetOperator(
        task_id="load_sample",
        path="nyu-mll/glue",
        name="mrpc",
        split=SOURCE_SPLIT,
        revision="bcdcba79d07bc864c1c254ccfcedcce55bcc9a8c",
        output_uri=SOURCE_OUTPUT_URI,
        huggingface_conn_id=None,
    )
    mapped = MapDatasetOperator(
        task_id="map_sample",
        input_uri=load.output,
        output_uri=MAPPED_OUTPUT_URI,
        transform=keep_columns,
    )
    repeated_map = MapDatasetOperator(
        task_id="map_sample_repeat",
        input_uri=load.output,
        output_uri=MAPPED_OUTPUT_URI,
        transform=keep_columns,
    )
    publish = PushToHubOperator(
        task_id="publish_dataset",
        input_uri=repeated_map.output,
        repo_id="AINovice2005/airflow-lineage-smoke",
        private=True,
        huggingface_conn_id="huggingface_default",
    )

    @task
    def verify_artifact_lineage(first_map_result, repeated_map_result):
        task_instance = get_current_context()["ti"]
        source_lineage = load.get_openlineage_facets_on_complete(task_instance)
        map_start_lineage = mapped.get_openlineage_facets_on_start()
        map_lineage = mapped.get_openlineage_facets_on_complete(task_instance)

        if len(source_lineage.inputs) != 1:
            raise ValueError("Expected one Hugging Face source dataset in OpenLineage inputs")
        source = source_lineage.inputs[0]
        if (source.namespace, source.name) != (
            "https://huggingface.co",
            "datasets/nyu-mll/glue",
        ):
            raise ValueError("OpenLineage input does not identify the source Hub dataset")
        source_version = source.facets.get("version")
        if getattr(source_version, "datasetVersion", None) != "bcdcba79d07bc864c1c254ccfcedcce55bcc9a8c":
            raise ValueError("OpenLineage input is missing the pinned dataset revision")
        source_provenance = source.facets.get("huggingface")
        if (
            source_provenance is None
            or source_provenance.config_name != "mrpc"
            or source_provenance.split != SOURCE_SPLIT
        ):
            raise ValueError("OpenLineage input is missing dataset config or split provenance")

        source_file = ("file", "/tmp/huggingface-lineage-smoke/source.json")
        mapped_file = ("file", "/tmp/huggingface-lineage-smoke/mapped.json")
        source_output_ids = {(dataset.namespace, dataset.name) for dataset in source_lineage.outputs}
        if source_file not in source_output_ids:
            raise ValueError("Load COMPLETE output does not match the normalized file Dataset")
        if {dataset.namespace for dataset in map_start_lineage.inputs}:
            raise ValueError("Map START should not report unresolved runtime inputs")
        if {(dataset.namespace, dataset.name) for dataset in map_start_lineage.outputs} != {mapped_file}:
            raise ValueError("Map START should report only its mapped output")
        if {(dataset.namespace, dataset.name) for dataset in map_lineage.inputs} != {source_file}:
            raise ValueError("Map COMPLETE input does not match the Load output Dataset")
        if mapped_file not in {(dataset.namespace, dataset.name) for dataset in map_lineage.outputs}:
            raise ValueError("Map COMPLETE output does not match the mapped file Dataset")
        if first_map_result.get("fingerprint") != repeated_map_result.get("fingerprint"):
            raise ValueError("Identical dataset exports produced different artifact fingerprints")
        return {"fingerprint": first_map_result["fingerprint"]}

    @task
    def verify_openlineage_metadata(publication):
        task_instance = get_current_context()["ti"]
        source_lineage = load.get_openlineage_facets_on_complete(task_instance)
        publication_lineage = publish.get_openlineage_facets_on_complete(task_instance)
        if len(source_lineage.inputs) != 1:
            raise ValueError("Expected one Hugging Face source dataset in OpenLineage inputs")
        source = source_lineage.inputs[0]
        source_version = source.facets.get("version")
        if getattr(source_version, "datasetVersion", None) != "bcdcba79d07bc864c1c254ccfcedcce55bcc9a8c":
            raise ValueError("OpenLineage input is missing the pinned dataset revision")
        source_provenance = source.facets.get("huggingface")
        if (
            source_provenance is None
            or source_provenance.config_name != "mrpc"
            or source_provenance.split != SOURCE_SPLIT
        ):
            raise ValueError("OpenLineage input is missing dataset config or split provenance")

        if len(publication_lineage.outputs) != 1:
            raise ValueError("Expected one Hugging Face output dataset in OpenLineage outputs")
        if {(dataset.namespace, dataset.name) for dataset in publication_lineage.inputs} != {
            ("file", "/tmp/huggingface-lineage-smoke/mapped.json")
        }:
            raise ValueError("Publish input does not match the mapped file Dataset")
        output = publication_lineage.outputs[0]
        if (output.namespace, output.name) != (
            "https://huggingface.co",
            "datasets/AINovice2005/airflow-lineage-smoke",
        ):
            raise ValueError("OpenLineage output does not identify the published Hub dataset")
        version = output.facets.get("version")
        if getattr(version, "datasetVersion", None) != publication.get("commit_sha"):
            raise ValueError("OpenLineage output version does not match the published commit SHA")
        provenance = output.facets.get("huggingface")
        if (
            provenance is None
            or provenance.repository_id != "AINovice2005/airflow-lineage-smoke"
            or provenance.commit_url != publication.get("commit_url")
            or provenance.fingerprint != publication.get("fingerprint")
            or provenance.revision != "bcdcba79d07bc864c1c254ccfcedcce55bcc9a8c"
            or provenance.config_name != "mrpc"
            or provenance.split != SOURCE_SPLIT
            or not provenance._producer
            or not provenance._schemaURL.endswith("HuggingFaceDatasetFacet")
        ):
            raise ValueError("OpenLineage output is missing Hugging Face provenance metadata")
        return {"commit_sha": publication["commit_sha"]}

    mapped >> repeated_map
    artifact_check = verify_artifact_lineage(mapped.output, repeated_map.output)
    artifact_check >> publish
    verify_openlineage_metadata(publish.output)
