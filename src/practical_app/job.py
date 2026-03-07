"""
Streaming job: builds and runs a Delta-to-Delta pipeline using an injected session.

This module does not create a SparkSession; it receives one (dependency injection)
so the same code runs locally, in Databricks, or in tests.
"""

from typing import Callable, Optional

from pyspark.sql import DataFrame, SparkSession

from pyspark_streaming_base.app import StreamingApp
from pyspark_streaming_base.sources import DeltaStreamingSource
from pyspark_streaming_base.sinks import DeltaStreamingSink

from practical_app.config import get_default_config


def run(
    session: SparkSession,
    app_config: Optional[dict[str, str]] = None,
    *,
    transform: Optional[Callable[[DataFrame], DataFrame]] = None,
    await_termination: bool = True,
):
    """
    Build and run the Delta-to-Delta streaming query with the given session.

    :param session: Injected SparkSession (from session.get_session() or test fixture).
    :param app_config: Optional config dict; if None, get_default_config() is used.
    :param transform: Optional callable that takes a DataFrame and returns a DataFrame,
        applied to the stream after loading from the source and before writing to the sink.
    :param await_termination: If True, call query.awaitTermination(); otherwise
        return the started query (e.g. for tests).
    :return: The started StreamingQuery if await_termination is False, else None.
    """
    config = app_config or get_default_config()
    app = StreamingApp(session=session, app_config=config)
    app.initialize()

    delta_source = DeltaStreamingSource(config_prefix="spark.app.source")
    delta_sink = DeltaStreamingSink(config_prefix="spark.app.sink")
    app.with_source(delta_source).with_sink(delta_sink)

    df = app.delta_source().generate().load()
    
    if transform is not None:
        df = transform(df)
    
    sink_options = app.delta_sink().options()
    
    query = (
        delta_sink.fromDF(df)
        .queryName(sink_options["queryName"])
        # TODO: he trigger can be set using config to make it easier
        # to debug. availableNow is good for triage, backfilling, and workloads that don't mind intermittent latency
        # while processingTime is good for workloads that need to be running 24/7
        .trigger(availableNow=True)
        .outputMode(sink_options["outputMode"])
        .start()
    )

    if await_termination:
        query.awaitTermination()
        return None
    return query


def build_app(
    session: SparkSession,
    app_config: Optional[dict[str, str]] = None,
) -> StreamingApp:
    """
    Build and return a configured StreamingApp (no query started).

    Useful for tests that assert source/sink are attached without running a stream.
    """
    config = app_config or get_default_config()
    app = StreamingApp(session=session, app_config=config)
    app.initialize()

    delta_source = DeltaStreamingSource(config_prefix="spark.app.source")
    delta_sink = DeltaStreamingSink(config_prefix="spark.app.sink")
    app.with_source(delta_source).with_sink(delta_sink)
    return app
