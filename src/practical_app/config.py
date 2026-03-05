"""
Default Spark and streaming configuration for the practical-app.

Centralizes config so the job and main entry stay simple. Paths are suitable
for local runs (e.g. under data/); override via app_config or environment for
Databricks or other environments.
"""

from pathlib import Path


def get_default_config(*, base_path: str | Path | None = None) -> dict[str, str]:
    """
    Return the default spark_config for the Delta-to-Delta streaming job.

    :param base_path: Base directory for Delta tables and checkpoints.
        Defaults to ./data relative to current working directory.
    :return: Configuration dict with spark.* keys for StreamingApp/sources/sinks.
    """
    if base_path is None:
        base_path = Path.cwd() / "data"
    base_path = Path(base_path)
    checkpoints_path = str(base_path / "checkpoints")
    source_table_name = "source_table"
    sink_table_name = "sink_table"
    source_table_path = str(base_path / "delta_tables" / source_table_name)
    sink_table_path = str(base_path / "delta_tables" / sink_table_name)

    return {
        "spark.app.name": "practical-app",
        "spark.app.version": "0.1.0",
        "spark.app.checkpoints.path": checkpoints_path,
        "spark.app.checkpoint.version": "1.0.0",
        "spark.app.source.delta.options.path": source_table_path,
        "spark.app.source.delta.options.startingVersion": "0",
        "spark.app.source.delta.options.maxFilesPerTrigger": "10",
        "spark.app.source.delta.options.ignoreChanges": "true",
        "spark.app.source.delta.options.withEventTimeOrder": "true",
        "spark.app.source.delta.table.tableName": source_table_name,
        "spark.app.sink.delta.options.path": sink_table_path,
        "spark.app.sink.delta.options.outputMode": "append",
        "spark.app.sink.delta.options.mergeSchema": "true",
        "spark.app.sink.delta.options.maxRecordsPerFile": "100000",
        "spark.app.sink.delta.options.queryName": "practical-app-delta-to-delta",
        "spark.app.sink.delta.table.name": sink_table_name,
    }
