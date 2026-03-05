"""Pytest fixtures: shared SparkSession for tests (dependency injection)."""

import pytest
from pyspark.sql import SparkSession

from practical_app.session import get_session


@pytest.fixture(scope="session")
def spark_session() -> SparkSession:
    """
    Provide a single SparkSession for the test session.

    Injects the local session via get_session(local=True)—the same entry point
    the app uses—so tests share the same DI path as production.
    """
    session = get_session(local=True)
    yield session
    session.stop()
