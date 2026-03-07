"""Tests for injectable transforms used with job.run(transform=...)."""

import logging
from pathlib import Path

from pyspark.sql import SparkSession

from practical_app.transforms import drop_columns, identity

logger = logging.getLogger(__name__)


def test_identity_returns_same_dataframe(spark_session: SparkSession) -> None:
    """identity(df) returns the DataFrame unchanged (pass-through)."""
    df = spark_session.createDataFrame([(1, "a"), (2, "b")], ["id", "name"])
    result = identity(df)
    assert result is df
    assert result.columns == ["id", "name"]


def test_drop_columns_returns_callable(spark_session: SparkSession) -> None:
    """drop_columns(...) returns a transform callable that drops columns."""
    df = spark_session.createDataFrame([(1, "a", True)], ["id", "name", "active"])
    transform = drop_columns("active")
    result = transform(df)
    assert "active" not in result.columns
    assert result.columns == ["id", "name"]


def test_drop_columns_multiple(spark_session: SparkSession) -> None:
    """drop_columns can drop multiple columns."""
    df = spark_session.createDataFrame(
        [(1, "a", True, 10)], ["id", "name", "active", "score"]
    )
    transform = drop_columns("active", "score")
    result = transform(df)
    assert result.columns == ["id", "name"]


def test_transform_injectable_into_run_signature(spark_session: SparkSession) -> None:
    """Transforms from the package match the run(..., transform=...) signature."""
    # run() expects Optional[Callable[[DataFrame], DataFrame]]; identity is a valid injectable.
    transform = identity
    assert callable(transform)
    df = spark_session.createDataFrame([(1,)], ["x"])
    assert transform(df).columns == ["x"]


def test_identity_on_orders_delta_table(spark_session: SparkSession) -> None:
    """Read orders Delta table from tests/resources/delta/orders and transform via identity."""
    orders_path = Path(__file__).resolve().parent / "resources" / "delta" / "orders"
    df = spark_session.read.format("delta").load(str(orders_path))

    count = df.count()
    logger.info("orders_path=%s count=%d schema=%s", orders_path, count, df.schema.simpleString())
    assert count > 5000  # sanity check

    result = identity(df)
    logger.info("identity(result is df)=%s result.count()=%d", result is df, result.count())
    assert result is df
    assert result.count() == df.count()
    assert result.schema == df.schema
