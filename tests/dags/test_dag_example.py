"""Automated DAG integrity and governance tests."""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

import pytest
from airflow.models import DagBag

REPO_ROOT = Path(__file__).resolve().parents[2]
DAGS_DIR = REPO_ROOT / "dags"

if str(DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(DAGS_DIR))


@pytest.fixture(scope="module")
def dag_bag() -> DagBag:
    start = time.perf_counter()
    bag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
    bag.parse_duration_seconds = time.perf_counter() - start
    return bag


def test_no_dag_import_errors(dag_bag: DagBag) -> None:
    assert not dag_bag.import_errors, f"DAG import errors: {dag_bag.import_errors}"


def test_expected_production_dags_loaded(dag_bag: DagBag) -> None:
    assert {"commodities_elt_pipeline", "data_warehouse_audit"}.issubset(set(dag_bag.dags.keys()))


def test_dag_parse_performance(dag_bag: DagBag) -> None:
    assert dag_bag.parse_duration_seconds < 5.0


def test_all_dags_enforce_tags_retries_and_no_catchup(dag_bag: DagBag) -> None:
    for dag_id, dag in dag_bag.dags.items():
        assert dag.tags, f"{dag_id} must define tags"
        assert (dag.default_args.get("retries") or 0) >= 2, f"{dag_id} must configure retries >= 2"
        assert dag.catchup is False, f"{dag_id} must disable catchup"
        assert len(dag.tasks) >= 3, f"{dag_id} should contain multi-stage tasks"
