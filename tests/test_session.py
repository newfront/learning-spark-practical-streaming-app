"""Tests for the session factory (dependency injection)."""

import pytest
from pyspark.sql import SparkSession

from practical_app.session import get_session


def test_get_session_local_returns_spark_session() -> None:
    """get_session(local=True) returns a valid SparkSession."""
    session = get_session(local=True)
    assert session is not None
    assert isinstance(session, SparkSession)
    assert session.sparkContext.appName is not None
    # Do not stop(); session may be the shared fixture session (getOrCreate).


def test_get_session_local_has_delta_config() -> None:
    """Local session is configured with Delta extensions."""
    session = get_session(local=True)
    catalog = session.conf.get("spark.sql.catalog.spark_catalog", "")
    assert "delta" in catalog.lower()
    # Do not stop(); session may be the shared fixture session (getOrCreate).


def test_get_session_use_existing_returns_session() -> None:
    """get_session(local=False) uses getOrCreate and returns a session."""
    session = get_session(local=False)
    assert session is not None
    assert isinstance(session, SparkSession)
    # Do not stop(); it may be shared in the process
