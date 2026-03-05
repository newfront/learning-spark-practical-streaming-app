"""Tests for the streaming job with injected session (no real streaming)."""

from pyspark.sql import SparkSession

from practical_app.job import build_app


def test_build_app_with_injected_session(spark_session: SparkSession) -> None:
    """Job builds and initializes when given an injected SparkSession."""
    app = build_app(spark_session)
    assert app is not None
    assert app.spark is spark_session
    assert app.source() is not None
    assert app.sink() is not None


def test_build_app_with_custom_config(spark_session: SparkSession) -> None:
    """Job accepts custom app_config and attaches source/sink."""
    from practical_app.config import get_default_config

    config = get_default_config()
    config["spark.app.name"] = "test-practical-app"
    app = build_app(spark_session, app_config=config)
    assert app.app_name == "test-practical-app"
    assert app.delta_source() is not None
    assert app.delta_sink() is not None
