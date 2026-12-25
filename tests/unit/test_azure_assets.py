"""Static checks of the Azure definitions. They catch broken references, not Azure-side errors."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
import yaml

from lakehouse.cli import build_parser

ROOT = Path(__file__).parents[2]
ADF = ROOT / "azure" / "data_factory"
KINDS = {
    "LinkedServiceReference": "linkedService",
    "DatasetReference": "dataset",
    "PipelineReference": "pipeline",
}


def _documents() -> dict[Path, dict]:
    return {p: json.loads(p.read_text(encoding="utf-8")) for p in sorted(ADF.rglob("*.json"))}


def _references(node):
    if isinstance(node, dict):
        if node.get("type") in KINDS and "referenceName" in node:
            yield node["type"], node["referenceName"]
        for value in node.values():
            yield from _references(value)
    elif isinstance(node, list):
        for value in node:
            yield from _references(value)


def test_data_factory_files_are_named_after_their_resource():
    documents = _documents()
    assert documents
    for path, document in documents.items():
        assert document["name"] == path.stem


def test_data_factory_references_resolve():
    for path, document in _documents().items():
        for kind, name in _references(document):
            assert (ADF / KINDS[kind] / f"{name}.json").is_file(), f"{path.name} -> {name}"


def test_pipeline_activities_depend_on_existing_activities():
    for path in (ADF / "pipeline").glob("*.json"):
        activities = json.loads(path.read_text())["properties"]["activities"]
        names = {a["name"] for a in activities}
        for activity in activities:
            for dependency in activity.get("dependsOn", []):
                assert dependency["activity"] in names


@pytest.fixture(scope="module")
def job() -> dict:
    text = (ROOT / "databricks" / "resources" / "lakehouse_job.yml").read_text()
    return yaml.safe_load(text)["resources"]["jobs"]


def test_job_tasks_use_valid_cli_arguments(job):
    for definition in job.values():
        clusters = {c["job_cluster_key"] for c in definition["job_clusters"]}
        for task in definition["tasks"]:
            assert task["job_cluster_key"] in clusters
            arguments = task["python_wheel_task"]["parameters"]
            build_parser().parse_args([str(a) for a in arguments])


def test_job_parameters_sent_by_data_factory_exist_in_the_job(job):
    pipeline = json.loads((ADF / "pipeline" / "pl_retail_daily.json").read_text())
    activities = pipeline["properties"]["activities"]
    run = next(a for a in activities if a["type"] == "DatabricksJob")
    declared = {p["name"] for p in job["lakehouse_daily"]["parameters"]}
    assert set(run["typeProperties"]["jobParameters"]) <= declared


def test_no_secrets_in_azure_files():
    pattern = re.compile(r"(AccountKey=|sig=|dapi[0-9a-f]{16}|\"password\"|client_secret)", re.I)
    for folder in ("azure", "databricks"):
        for path in (ROOT / folder).rglob("*.*"):
            assert not pattern.search(path.read_text(encoding="utf-8")), path
