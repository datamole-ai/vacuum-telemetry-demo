# For the local editor only. Open-source pyspark has no expectation decorators;
# Databricks adds them at runtime, so this stub declares them for Pylance.
from typing import Any, Callable

from pyspark.pipelines.api import (
    append_flow as append_flow,
    create_auto_cdc_flow as create_auto_cdc_flow,
    create_sink as create_sink,
    create_streaming_table as create_streaming_table,
    materialized_view as materialized_view,
    table as table,
    temporary_view as temporary_view,
)

def expect(name: str, condition: str) -> Callable[[Any], Any]: ...
def expect_or_drop(name: str, condition: str) -> Callable[[Any], Any]: ...
def expect_or_fail(name: str, condition: str) -> Callable[[Any], Any]: ...
def expect_all(expectations: dict[str, str]) -> Callable[[Any], Any]: ...
def expect_all_or_drop(expectations: dict[str, str]) -> Callable[[Any], Any]: ...
def expect_all_or_fail(expectations: dict[str, str]) -> Callable[[Any], Any]: ...
