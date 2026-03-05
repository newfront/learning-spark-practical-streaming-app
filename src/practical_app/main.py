"""
CLI entry point: create session (local or existing) and run the streaming job.

Demonstrates dependency injection: session is created in one place and passed
into the job, so the same app runs locally, in Databricks, or in tests.
"""

import argparse
import sys

from practical_app.session import get_session
from practical_app.job import run


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run the practical-app Delta-to-Delta streaming job.",
    )
    parser.add_argument(
        "--local",
        action="store_true",
        default=True,
        help="Use a local SparkSession with embedded Delta/Kafka jars (default).",
    )
    parser.add_argument(
        "--use-existing-session",
        action="store_true",
        dest="use_existing",
        help="Use SparkSession.builder.getOrCreate() (e.g. Databricks notebook session).",
    )
    parser.add_argument(
        "--no-local",
        action="store_false",
        dest="local",
        help="Same as --use-existing-session.",
    )
    args = parser.parse_args()
    local = not args.use_existing

    session = get_session(local=local)
    try:
        run(session, await_termination=True)
    except KeyboardInterrupt:
        sys.exit(0)
