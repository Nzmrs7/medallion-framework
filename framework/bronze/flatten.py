"""Turn landing files into one row per record, copying each configured field as-is.

Bronze is raw: every value is kept as the source wrote it, as a string (numbers as their text,
arrays and objects as JSON text, JSON null as NULL). Nothing is cast, combined or chosen.
Every field the config doesn't map is kept in the extra column (as JSON), so nothing is lost.
"""

from __future__ import annotations

import json
from typing import Any

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from framework.common.config import BronzeConfig
from framework.common.lineage import finish

_ENVELOPE = "struct<_meta: struct<run_id: string, page: string, extracted_at: string>>"


def json_path(path: str) -> str:
    """Config path → Spark JSON path: 'payload.listens' → '$.payload.listens', '$' → '$'."""
    return "$" if path == "$" else f"$.{path}"


def explode_json(files: DataFrame, cfg: BronzeConfig) -> DataFrame:
    """One row per record (a JSON string in `_record`), keeping files that yield none
    (`_record` null) so checks can see them. Unwraps the landing envelope:
    `_meta` → lineage, `payload` → the body that record_path is relative to."""
    envelope = F.from_json("value", _ENVELOPE)["_meta"]
    body = F.get_json_object("value", "$.payload")
    records = F.from_json(F.get_json_object(body, json_path(cfg.record_path)), "array<string>")
    return files.select(
        "_source_file",
        "_file_modified_at",
        envelope.alias("_meta"),
        F.posexplode_outer(records).alias("_record_index", "_record"),
    )


def _remove_paths(record: dict, paths: list[list[str]]) -> dict:
    """The record without the given paths; objects left empty by the removal are dropped too."""
    for path in paths:
        node: Any = record
        parents = []
        for key in path[:-1]:
            if not isinstance(node, dict) or key not in node:
                node = None
                break
            parents.append((node, key))
            node = node[key]
        if isinstance(node, dict):
            node.pop(path[-1], None)
            for parent, key in reversed(parents):
                if parent[key] == {}:
                    del parent[key]
    return record


def _extra_json_udf(mapped: list[str]):
    paths = [p.split(".") for p in mapped if p != "$"]

    def extra(record):  # no type hints: they'd make Spark guess the UDF kind
        if record is None:
            return None
        parsed = json.loads(record)
        if not isinstance(parsed, dict):
            return None
        rest = _remove_paths(parsed, paths)
        return json.dumps(rest, ensure_ascii=False, separators=(",", ":")) if rest else None

    return F.udf(extra, StringType())


def flatten_json(exploded: DataFrame, cfg: BronzeConfig) -> DataFrame:
    """Records from explode_json → bronze rows."""
    rows = exploded.where(F.col("_record").isNotNull())
    data: dict[str, Column] = {
        c.name: F.get_json_object("_record", json_path(c.path)) for c in cfg.columns
    }
    if cfg.extra_column:
        data[cfg.extra_column] = _extra_json_udf([c.path for c in cfg.columns])("_record")
    selected = rows.select(
        *[col.alias(name) for name, col in data.items()],
        "_source_file",
        "_record_index",
        F.col("_meta.run_id").alias("_run_id"),
        F.col("_meta.page").alias("_page"),
        F.col("_meta.extracted_at").alias("_extracted_at"),
    )
    return finish(
        selected,
        list(data),
        {
            "source_system": F.lit(cfg.source_system),
            "_source_file": F.col("_source_file"),
            "_run_id": F.col("_run_id"),
            "_page": F.col("_page"),
            "_record_index": F.col("_record_index"),
            "_extracted_at": F.col("_extracted_at"),
            "_ingested_at": F.current_timestamp(),
        },
    )


def flatten_csv(rows: DataFrame, cfg: BronzeConfig) -> DataFrame:
    """CSV rows (all strings) → bronze rows. Mapped columns missing from a file become NULL;
    checks.py fails the run if a required one is missing everywhere."""
    present = set(rows.columns)
    data: dict[str, Column] = {
        c.name: (F.col(f"`{c.column}`") if c.column in present else F.lit(None).cast("string"))
        for c in cfg.columns
    }
    if cfg.extra_column:
        mapped = {c.column for c in cfg.columns}
        unmapped = [
            c
            for c in rows.columns
            if c not in mapped and c not in ("_source_file", "_file_modified_at")
        ]
        data[cfg.extra_column] = (
            F.to_json(F.struct(*[F.col(f"`{c}`") for c in unmapped]))
            if unmapped
            else F.lit(None).cast("string")
        )
    selected = rows.select(
        *[col.alias(name) for name, col in data.items()], "_source_file", "_file_modified_at"
    )
    return finish(
        selected,
        list(data),
        {
            "source_system": F.lit(cfg.source_system),
            "_source_file": F.col("_source_file"),
            "_extracted_at": F.col("_file_modified_at"),
            "_ingested_at": F.current_timestamp(),
        },
    )
