"""MLflow experiment auto-namespacing per producing service name.

Create-if-absent race: two consumer instances (or retries) could both see
"not found" and both call create_experiment concurrently - the loser gets a
uniqueness-constraint exception from MLflow's backend. Resolution: catch that
specific exception and re-fetch by name, rather than a distributed lock
(unnecessary for a single sqlite-backed MLflow instance, which serializes
writes itself).
"""

from __future__ import annotations

import mlflow
from mlflow.exceptions import MlflowException


def get_or_create_experiment(service: str) -> str:
    """Returns the experiment_id for `service`, creating it if absent.

    Safe under concurrent calls for the same service name - see module docstring.
    """
    experiment = mlflow.get_experiment_by_name(service)
    if experiment is not None:
        return experiment.experiment_id
    try:
        return mlflow.create_experiment(service)
    except MlflowException:
        experiment = mlflow.get_experiment_by_name(service)
        if experiment is None:
            raise
        return experiment.experiment_id
