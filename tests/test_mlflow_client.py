"""Unit tests for MLflow experiment auto-namespacing, including the

create-if-absent race, without needing a real MLflow server.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest
from mlflow.exceptions import MlflowException

from agentic_mlops import mlflow_client


def test_returns_existing_experiment_id_without_creating(monkeypatch):
    existing = SimpleNamespace(experiment_id="123")
    monkeypatch.setattr("mlflow.get_experiment_by_name", lambda name: existing)

    def _fail_create(name):
        raise AssertionError("should not attempt to create an experiment that already exists")

    monkeypatch.setattr("mlflow.create_experiment", _fail_create)

    assert mlflow_client.get_or_create_experiment("url-shortener-api") == "123"


def test_creates_experiment_when_absent(monkeypatch):
    monkeypatch.setattr("mlflow.get_experiment_by_name", lambda name: None)
    monkeypatch.setattr("mlflow.create_experiment", lambda name: "456")

    assert mlflow_client.get_or_create_experiment("new-service") == "456"


def test_recovers_from_concurrent_create_race(monkeypatch):
    """Simulates losing the create race: create_experiment raises because

    another instance already created it; re-fetching by name must succeed.
    """
    winner_experiment = SimpleNamespace(experiment_id="789")
    calls = {"get_count": 0}

    def _get_experiment_by_name(name):
        calls["get_count"] += 1
        if calls["get_count"] == 1:
            return None
        return winner_experiment

    def _create_experiment(name):
        raise MlflowException("Experiment 'new-service' already exists.")

    monkeypatch.setattr("mlflow.get_experiment_by_name", _get_experiment_by_name)
    monkeypatch.setattr("mlflow.create_experiment", _create_experiment)

    assert mlflow_client.get_or_create_experiment("new-service") == "789"
    assert calls["get_count"] == 2


def test_reraises_if_create_fails_and_experiment_still_absent(monkeypatch):
    monkeypatch.setattr("mlflow.get_experiment_by_name", lambda name: None)

    def _create_experiment(name):
        raise MlflowException("some other unrelated failure")

    monkeypatch.setattr("mlflow.create_experiment", _create_experiment)

    with pytest.raises(MlflowException):
        mlflow_client.get_or_create_experiment("broken-service")
