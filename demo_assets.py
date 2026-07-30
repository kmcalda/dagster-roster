"""Demo Dagster code location — defines a few simple assets."""

from dagster import asset


@asset
def hello_dagster() -> str:
    return "Hello from dagster-roster!"


@asset
def users_count() -> int:
    return 42
