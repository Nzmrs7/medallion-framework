"""Apply the contract's transforms to the raw bronze strings, then cast to the contract's
logical types.

Each silver column becomes one Spark SQL expression:

    listened_at: epoch_seconds(listened_at)
        → try_cast(timestamp_seconds(try_cast(`listened_at` AS DOUBLE)) AS TIMESTAMP)
    artist_name (no transform)
        → try_cast(`artist_name` AS STRING)

Only `try_` functions are used, because Databricks runs with ANSI mode on: a plain cast of a
bad value ("abc" AS DOUBLE) would fail the whole run instead of giving null. A null result
from a non-null input is reported by quality.py as a cast failure; the row is still loaded.
"""

from __future__ import annotations

from collections.abc import Callable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from framework.silver.contract import (
    FUNCTIONS,
    Call,
    Col,
    Column,
    Contract,
    Expr,
    Lit,
    columns_used,
)

_SCALAR = {
    "string": "STRING",
    "integer": "BIGINT",
    "number": "DOUBLE",
    "boolean": "BOOLEAN",
    "date": "DATE",
    "timestamp": "TIMESTAMP",
}

# Lineage columns carried from bronze to silver unchanged (source_system is a contract column).
LINEAGE = ("_source_file", "_run_id", "_page", "_record_index", "_extracted_at", "_ingested_at")
RAW_PREFIX = "__raw__"  # the raw inputs, kept next to the results only for the quality checks


def type_ddl(logical_type: str, items: dict | None = None, properties=()) -> str:
    """ODCS logical type → Spark DDL type, e.g. array of {tag, count} → ARRAY<STRUCT<...>>."""
    if logical_type in _SCALAR:
        return _SCALAR[logical_type]
    if logical_type == "array":
        item = items or {"logicalType": "string"}
        inner = type_ddl(
            item.get("logicalType", "string"), item.get("items"), item.get("properties") or ()
        )
        return f"ARRAY<{inner}>"
    if logical_type == "object":
        if not properties:
            return "MAP<STRING, STRING>"
        fields = ", ".join(
            f"`{p['name']}`: "
            + type_ddl(p.get("logicalType", "string"), p.get("items"), p.get("properties") or ())
            for p in properties
        )
        return f"STRUCT<{fields}>"
    raise ValueError(f"unsupported logicalType {logical_type!r}")


def column_ddl(column: Column) -> str:
    return type_ddl(column.logical_type, column.items, column.properties)


def _quote(name: str) -> str:
    return f"`{name}`"


def _lit(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


# Each function gets its arguments as SQL and the target column's DDL type.
_FUNCS: dict[str, Callable[[list[str], str], str]] = {
    "coalesce": lambda a, t: "coalesce(" + ", ".join(f"try_cast({x} AS {t})" for x in a) + ")",
    "epoch_seconds": lambda a, _t: f"timestamp_seconds(try_cast({a[0]} AS DOUBLE))",
    "seconds_to_ms": lambda a, _t: f"try_cast(round(try_cast({a[0]} AS DOUBLE) * 1000) AS BIGINT)",
    "json_array": lambda a, t: f"from_json({a[0]}, {_lit(t)})",
    "mbid_source": lambda a, _t: (
        f"CASE WHEN {a[0]} IS NOT NULL THEN 'mbid_mapping' "
        f"WHEN {a[1]} IS NOT NULL THEN 'submitted' END"
    ),
    "to_date": lambda a, _t: f"CAST(try_to_timestamp({a[0]}, {a[1]}) AS DATE)",
    "to_timestamp": lambda a, _t: f"try_to_timestamp({a[0]}, {a[1]})",
}
assert set(_FUNCS) == set(FUNCTIONS), "cast.py must implement every function in contract.py"


def expression_sql(expr: Expr, target_ddl: str) -> str:
    """`target_ddl` is the type the expression must produce. coalesce passes it on to its
    arguments (each is try_cast to it, so mixed inputs never fail under ANSI mode); every
    other function reads raw text, so its arguments stay strings."""
    if isinstance(expr, Col):
        return _quote(expr.name)
    if isinstance(expr, Lit):
        return _lit(expr.value)
    inner = target_ddl if expr.func == "coalesce" else "STRING"
    args = [expression_sql(a, inner) for a in expr.args]
    return _FUNCS[expr.func](args, target_ddl)


def column_sql(contract: Contract, column: Column) -> str:
    """The SQL that builds one silver column from bronze, cast to its contract type."""
    ddl = column_ddl(column)
    expr = contract.transforms.get(column.name, Col(column.name))
    if isinstance(expr, Col) and column.logical_type in ("array", "object"):
        expr = Call("json_array", (expr,))  # bronze keeps arrays and objects as JSON strings
    return f"try_cast({expression_sql(expr, ddl)} AS {ddl})"


def inputs(contract: Contract, column: Column) -> tuple[str, ...]:
    """The bronze columns a silver column is built from."""
    expr = contract.transforms.get(column.name, Col(column.name))
    return tuple(sorted(columns_used(expr)))


def apply(contract: Contract, bronze: DataFrame) -> DataFrame:
    """Bronze rows → silver columns + lineage, with the raw inputs alongside (RAW_PREFIX)."""
    missing = {c for col in contract.columns for c in inputs(contract, col)} - set(bronze.columns)
    if missing:
        raise ValueError(f"{contract.table}: bronze has no column(s) {sorted(missing)}")
    raw_names = sorted({c for col in contract.columns for c in inputs(contract, col)})
    return bronze.select(
        *[F.expr(column_sql(contract, c)).alias(c.name) for c in contract.columns],
        *[F.col(n) for n in LINEAGE if n in bronze.columns],
        *[F.col(n).alias(RAW_PREFIX + n) for n in raw_names],
    )


def drop_raw(df: DataFrame) -> DataFrame:
    return df.select(*[c for c in df.columns if not c.startswith(RAW_PREFIX)])
