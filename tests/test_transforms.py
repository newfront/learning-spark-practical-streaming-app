"""Tests for injectable transforms used with job.run(transform=...)."""

from pyspark.sql import SparkSession

from practical_app.transforms import drop_columns, identity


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
