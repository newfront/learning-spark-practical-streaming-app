"""
Session factory for dependency injection.

Returns a SparkSession that can be passed into App/StreamingApp(session=...).
Use local=True for local development (embedded Delta/Kafka jars); use
local=False to use the existing session (e.g. SparkSession.builder.getOrCreate()),
which in Databricks notebooks is the notebook's session.
"""

from pyspark.sql import SparkSession

from pyspark_streaming_base.app import App


def get_session(*, local: bool = True) -> SparkSession:
    """
    Create or obtain a SparkSession for use with StreamingApp(session=...).

    This is the dependency-injection entry point: the same application code
    runs in local dev, Databricks, and tests by swapping how the session
    is obtained here.

    :param local: If True, use App.generate_spark_session() (local[*] with
        Delta and Kafka jars). If False, use SparkSession.builder.getOrCreate()
        (e.g. Databricks notebook session).
    :return: SparkSession to inject into StreamingApp(session=...).
    """
    if local:
        return App.generate_spark_session()
    return SparkSession.builder.getOrCreate()
