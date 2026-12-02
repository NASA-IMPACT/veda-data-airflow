import logging
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from veda_data_pipeline import veda_vector_pipeline
from veda_data_pipeline.veda_vector_pipeline import (
    get_ingest_vector_dag,
    refresh_features_catalog,
)

REFRESH_URL = "https://features.test/api/features/refresh"


def run_refresh(**conf):
    refresh_features_catalog.function(
        dag_run=SimpleNamespace(conf=conf, run_id="manual__1")
    )


@pytest.fixture(autouse=True)
def slack_warning(monkeypatch):
    warning = MagicMock()
    monkeypatch.setattr(veda_vector_pipeline, "slack_warning_alert", warning)
    return warning


@pytest.fixture
def features_api_url(monkeypatch):
    monkeypatch.setenv(
        "AIRFLOW_VAR_FEATURES_API_URL", "https://features.test/api/features"
    )


def test_refresh_runs_after_table_is_configured():
    dag = get_ingest_vector_dag(id="test_ingest_vector", event={})
    refresh = dag.get_task("refresh_features_catalog")
    assert refresh.upstream_task_ids == {"configure_table"}


def test_refresh_is_called_with_the_run_id(
    features_api_url, requests_mock, slack_warning
):
    refresh = requests_mock.get(REFRESH_URL, json={"status": "ok"})
    run_refresh()
    assert refresh.last_request.qs == {"run_id": ["manual__1"]}
    slack_warning.assert_not_called()


@pytest.mark.parametrize("env", [{}, {"AIRFLOW_VAR_FEATURES_API_URL": ""}])
def test_refresh_is_skipped_when_variable_is_unset_or_empty(
    env, monkeypatch, requests_mock
):
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    run_refresh()
    assert not requests_mock.called


def test_refresh_is_skipped_when_run_opts_out(features_api_url, requests_mock):
    run_refresh(refresh_catalog=False)
    assert not requests_mock.called


def test_failed_refresh_warns_and_does_not_raise(
    features_api_url, requests_mock, caplog, slack_warning
):
    requests_mock.get(REFRESH_URL, status_code=500)
    with caplog.at_level(logging.ERROR):
        run_refresh()
    assert "Features catalog refresh failed" in caplog.text
    slack_warning.assert_called_once()
