"""
Transform implementations: callables (DataFrame) -> DataFrame for use with job.run(transform=...).
"""

from typing import Callable

from pyspark.sql import DataFrame


def identity(df: DataFrame) -> DataFrame:
    """
    Pass-through: return the DataFrame unchanged.

    Use as run(session, transform=identity) to explicitly show "no transform"
    or as a base for composing transforms.
    """
    return df


def drop_columns(*column_names: str) -> Callable[[DataFrame], DataFrame]:
    """
    Return a transform that drops the given columns from the stream.

    Inject into run(): run(session, transform=drop_columns("col_a", "col_b")).
    This showcases DI: the job doesn't know which columns to drop; the caller
    injects that behavior.
    """

    def _transform(df: DataFrame) -> DataFrame:
        return df.drop(*column_names)

    return _transform

def join_with_users(users_df: DataFrame, orders_df: DataFrame) -> DataFrame:
    """
    Join the orders DataFrame with the users DataFrame on the user_id column.
    """
    return orders_df.join(users_df, "user_id", "left")