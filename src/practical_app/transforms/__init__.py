"""
Transform functions to inject into job.run(..., transform=...).

Each transform is a callable (DataFrame) -> DataFrame. Pass one into run() to
customize the stream without changing the job itself—dependency injection of
behavior.
"""

from practical_app.transforms.transforms import drop_columns, identity

__all__ = ["identity", "drop_columns"]
