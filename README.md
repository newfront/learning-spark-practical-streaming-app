# practical-app

A teaching application for writing simplified Apache Spark Structured Streaming applications. It uses [pyspark-streaming-base](https://github.com/datacircus/pyspark-streaming-base) and demonstrates **session-based dependency injection** so the same app runs locally, in Databricks notebooks, or in tests.

## Prerequisites

- **Python 3.13+** (managed via [uv](https://docs.astral.sh/uv/))
- **Java 17 or 21** (required for PySpark)
- **uv** for dependency management

### Java (macOS)

```bash
brew install openjdk@21
export JAVA_HOME=$(/usr/libexec/java_home -v 21)
```

## Setup

```bash
uv sync
```

## Running the app

- **Local** (default): uses an embedded SparkSession with Delta and Kafka support:

  ```bash
  uv run practical-app
  # or
  uv run practical-app --local
  ```

- **Use existing session** (e.g. in a Databricks notebook): use the current SparkSession via `getOrCreate()`:

  ```bash
  uv run practical-app --use-existing-session
  ```

You can also run as a module:

```bash
uv run python -m practical_app
```

## Dependency injection with the session

`App` and `StreamingApp` in pyspark-streaming-base accept an optional **`session`** argument. By injecting the session, the same application code runs in different environments:

| Environment        | Session source                                      |
|--------------------|-----------------------------------------------------|
| Local development  | `App.generate_spark_session()` (local with jars)   |
| Databricks notebook| `SparkSession.builder.getOrCreate()` (notebook session) |
| Tests              | Pytest fixture using `App.generate_spark_session()` |

In this project:

- **`session.py`** — Session factory: `get_session(local=True)` or `get_session(local=False)` returns the `SparkSession` to inject.
- **`job.py`** — Accepts `session` and optional `app_config`; it never creates a session, only uses the one passed in.
- **`transforms`** — Optional **transform** injection: `run(session, transform=...)` accepts a callable `(DataFrame) -> DataFrame`. The job doesn’t hardcode what happens to the stream; the caller injects that behavior (e.g. `transforms.identity` or `transforms.drop_columns("col_a")`).

So the flow is: **one place creates the session** (CLI or test fixture), **one place consumes it** (`StreamingApp(session=...)` in the job). Similarly, **one place chooses the transform** (caller), **one place applies it** (`run(..., transform=...)`).

## Tests

```bash
uv run pytest tests/ -v
uv run pytest tests/ --cov=practical_app --cov-report=term
```

## Injecting a transform

The `run()` method accepts an optional **transform** so you can customize the stream without changing the job:

```python
from practical_app.session import get_session
from practical_app.job import run
from practical_app import transforms

session = get_session(local=True)

# No transform (raw stream)
run(session)

# Pass-through (explicit no-op)
run(session, transform=transforms.identity)

# Inject a transform that drops columns
run(session, transform=transforms.drop_columns("col_a", "col_b"))
```

The **transforms** package provides callables you inject into `run(..., transform=...)`. The job never decides what transformation to apply—the caller does (dependency injection of behavior).

## Project layout

```
src/practical_app/
  __init__.py
  main.py       # CLI: parses --local / --use-existing-session, calls session + job
  session.py    # get_session(local=...) for dependency injection
  config.py     # Default spark_config for Delta-to-Delta
  job.py        # run(session, ..., transform=...) and build_app(session, ...)
  transforms/   # Injectable transforms: identity, drop_columns(...)
tests/
  conftest.py   # spark_session fixture (App.generate_spark_session())
  test_session.py
  test_job.py
  test_transforms.py
```

## Links

- [pyspark-streaming-base](https://github.com/datacircus/pyspark-streaming-base) — Base classes and Delta/Kafka sources/sinks
- [pyspark-streaming-base docs](https://github.com/datacircus/pyspark-streaming-base/blob/main/docs/overview.md)
