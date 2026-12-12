"""Run one bronze entity end to end: read → flatten → lineage → check → append.

Two modes:
- **autoloader** (Databricks): only files not processed before, tracked by a checkpoint per
  landing folder; each batch is checked and appended to <catalog>.bronze.<entity> (Delta).
  If a check fails, the batch isn't written and the checkpoint doesn't move, so the files are
  read again on the next run, after the config is fixed.
- **batch** (local runs and tests): every file under a local landing root; returns the bronze
  DataFrame and optionally writes it as Parquet. No checkpoint: reruns read everything again.
"""

from __future__ import annotations

import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from framework.bronze import checks, flatten, readers
from framework.common import naming
from framework.common.config import BronzeConfig

log = logging.getLogger(__name__)


def build(spark: SparkSession, cfg: BronzeConfig, files: DataFrame) -> DataFrame:
    """Files (as produced by readers) → checked bronze rows. Raises BronzeCheckError."""
    if cfg.format == "json":
        # No caching: serverless compute doesn't support it, so the files are parsed twice
        # (once for the checks, once for the rows).
        exploded = flatten.explode_json(files, cfg)
        checks.check_json(exploded, cfg)
        return flatten.flatten_json(exploded, cfg)
    if cfg.format == "csv":
        paths = sorted({r["_source_file"] for r in files.select("_source_file").collect()})
        rows = readers.read_csv_files(spark, paths, cfg.options)
        checks.check_csv(rows, paths, cfg)
        return flatten.flatten_csv(rows, cfg)
    raise ValueError(f"{cfg.entity}: unsupported format {cfg.format!r}")


def _require_files(cfg: BronzeConfig) -> None:
    if cfg.source_type != "file":
        raise NotImplementedError(
            f"{cfg.entity}: source type {cfg.source_type!r} isn't supported yet (files only)"
        )


def run_batch(
    spark: SparkSession, cfg: BronzeConfig, landing_root: Path, output: Path | None = None
) -> DataFrame:
    """Local mode: read every file for this entity under `landing_root`/<folder>/."""
    _require_files(cfg)
    folders = [str(Path(landing_root) / f) for f in cfg.folders]
    if cfg.format == "json":
        files = readers.read_json_files(spark, folders)
    else:
        csv_files = readers.list_files(spark, folders, ".csv")
        files = spark.createDataFrame([(f,) for f in csv_files], "_source_file string")
    bronze = build(spark, cfg, files)
    if output is not None:
        bronze.write.mode("append").parquet(str(Path(output) / cfg.entity))
    return bronze


def files_read(query) -> int:
    """New files a finished availableNow query read (one input row per file: wholetext)."""
    total = 0
    for p in query.recentProgress:
        total += p["numInputRows"] if isinstance(p, dict) else p.numInputRows
    return total


def run_autoloader(spark: SparkSession, cfg: BronzeConfig, catalog: str) -> None:
    """Databricks mode: append new files to <catalog>.bronze.<entity>."""
    _require_files(cfg)
    table = naming.bronze_table(catalog, cfg.entity)
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {naming.identifier(catalog, 'catalog')}.bronze")
    spark.sql(
        f"CREATE VOLUME IF NOT EXISTS {naming.identifier(catalog, 'catalog')}.raw.checkpoints"
    )

    # On serverless (Spark Connect) this runs in a separate process: use the batch's own
    # session, and don't rely on its log lines appearing in the run output.
    def write_batch(batch: DataFrame, batch_id: int) -> None:
        bronze = build(batch.sparkSession, cfg, batch)
        bronze.write.format("delta").mode("append").option("mergeSchema", True).saveAsTable(table)

    for folder in cfg.folders:
        query = (
            readers.discover_new_files(spark, naming.landing_folder(catalog, folder))
            .writeStream.foreachBatch(write_batch)
            .option("checkpointLocation", naming.checkpoint_path(catalog, cfg.entity, folder))
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
        log.info("%s: %s done, %d new file(s) loaded", cfg.entity, folder, files_read(query))
