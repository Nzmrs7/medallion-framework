"""Structural checks: catch a source whose shape changed before bad rows reach bronze.

Bronze is permissive about content (new fields go to the extra column), but fails loudly when
the structure it relies on is gone:
- a file yields no records (e.g. record_path no longer points at a list), when
  fail_on_zero_records is on;
- a required path (JSON) or required column (CSV) is missing in every record of a file.

Planned later: a field inventory that logs new and missing paths (ignore_drift_under marks
free-form parts of the payload where new keys are normal).
"""

from __future__ import annotations

import re

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from framework.bronze.flatten import json_path
from framework.common.config import BronzeConfig


class BronzeCheckError(RuntimeError):
    """The source's structure doesn't match its bronze config. Nothing from this batch is
    written, so fixing the config and re-running loses nothing."""


def _problems(stats: DataFrame, cfg: BronzeConfig, required: list[str]) -> list[str]:
    problems: list[str] = []
    for row in stats.collect():
        name = row["_source_file"]
        if row["records"] == 0:
            if cfg.fail_on_zero_records:
                problems.append(f"{name}: no records found")
            continue
        for i, req in enumerate(required):
            if row[f"req_{i}"] == 0:
                problems.append(f"{name}: required {req!r} is missing in every record")
    return problems


def same_file(path: str) -> str:
    """Spark writes local paths as file:/x or file:///x depending on the API; compare them as /x."""
    return re.sub(r"^file:/+", "/", path)


def _raise(cfg: BronzeConfig, problems: list[str]) -> None:
    if problems:
        shown = "\n  ".join(problems[:20])
        more = f"\n  ... and {len(problems) - 20} more" if len(problems) > 20 else ""
        raise BronzeCheckError(f"bronze checks failed for {cfg.entity}:\n  {shown}{more}")


def check_json(exploded: DataFrame, cfg: BronzeConfig) -> None:
    """`exploded` is explode_json's output: one row per record, or one null row per empty file."""
    required = list(cfg.required_paths)
    stats = exploded.groupBy("_source_file").agg(
        F.count("_record").alias("records"),
        *[
            F.count(F.get_json_object("_record", json_path(p))).alias(f"req_{i}")
            for i, p in enumerate(required)
        ],
    )
    _raise(cfg, _problems(stats, cfg, required))


def check_csv(rows: DataFrame, files: list[str], cfg: BronzeConfig) -> None:
    """`rows` is read_csv_files' output; `files` all files read, so empty ones are noticed."""
    required = list(cfg.required_paths)
    present = set(rows.columns)
    stats = rows.groupBy("_source_file").agg(
        F.count(F.lit(1)).alias("records"),
        *[
            (F.count(F.col(f"`{c}`")) if c in present else F.lit(0)).alias(f"req_{i}")
            for i, c in enumerate(required)
        ],
    )
    problems = _problems(stats, cfg, required)
    seen = {same_file(r["_source_file"]) for r in stats.select("_source_file").collect()}
    if cfg.fail_on_zero_records:
        problems += [f"{f}: no records found" for f in files if same_file(f) not in seen]
    _raise(cfg, problems)
