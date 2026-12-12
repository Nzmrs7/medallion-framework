"""Run one silver table end to end: read → cast → validate → dedupe → load.

Two modes, like bronze:
- **delta** (Databricks): reads only bronze rows not processed before, loads
  <catalog>.silver.<table> with the contract's load type, appends check results to
  <catalog>.raw.dq_results and records progress in <catalog>.raw.silver_progress.
- **local** (development and tests): reads bronze DataFrames (e.g. Parquet from a bronze
  batch run), builds the whole table from them and returns it, with the check results.

Progress: per silver table and bronze source, the latest `_ingested_at` loaded. A run reads
rows after it, up to the newest row present when the run starts. Progress is saved only
after the load, and every load type is safe to repeat, so a failed run is simply run again.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from framework.common import naming
from framework.common.config import ConfigError
from framework.silver import cast, load, quality
from framework.silver.contract import Contract, load_contract

log = logging.getLogger(__name__)

PROGRESS_DDL = (
    "silver_table STRING, source_table STRING, last_ingested_at TIMESTAMP, updated_at TIMESTAMP"
)


def load_contracts(domain_path: Path, bronze_entities: set[str]) -> dict[str, Contract]:
    """Every contract in domains/<domain>/silver/, checked against the domain's bronze."""
    contracts: dict[str, Contract] = {}
    for path in sorted((Path(domain_path) / "silver").glob("*.odcs.yaml")):
        contract = load_contract(path)
        unknown = set(contract.source_tables) - bronze_entities
        if unknown:
            raise ConfigError(f"{path}: source_tables without a bronze config: {sorted(unknown)}")
        contracts[contract.table] = contract
    return contracts


@dataclass
class SilverResult:
    table: str
    rows_read: int
    checks: list[quality.CheckResult] = field(default_factory=list)
    output: DataFrame | None = None  # local mode: the built table


def prepare(contract: Contract, bronze: DataFrame) -> tuple[DataFrame, list[quality.CheckResult]]:
    """Bronze rows → typed silver rows with valid keys, and the row-check results."""
    typed = cast.apply(contract, bronze)
    checks = quality.check_rows(contract, typed)
    rows = cast.drop_raw(typed).where(quality.key_not_null(contract))
    return rows, checks


def _union(frames: list[DataFrame]) -> DataFrame:
    out = frames[0]
    for f in frames[1:]:
        out = out.unionByName(f, allowMissingColumns=True)
    return out


def build_local(
    contract: Contract, bronze: dict[str, DataFrame], target: DataFrame | None = None
) -> SilverResult:
    """Local mode: `bronze` maps each source entity to its rows; returns the built table."""
    frames = [bronze[s] for s in contract.source_tables]
    source = _union(frames)
    rows, checks = prepare(contract, source)
    table = load.LOCAL[contract.load_type](contract, target, rows)
    checks += quality.check_table(contract, table)
    total = checks[0].rows_checked if checks else 0
    quality.log_results(contract.table, checks)
    return SilverResult(contract.table, total, checks, table)


# ---------- Databricks ----------


def _ensure_tables(spark: SparkSession, catalog: str) -> tuple[str, str]:
    c = naming.identifier(catalog, "catalog")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {c}.silver")
    progress, dq = f"{c}.raw.silver_progress", f"{c}.raw.dq_results"
    spark.sql(f"CREATE TABLE IF NOT EXISTS {progress} ({PROGRESS_DDL})")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {dq} ({quality.RESULT_DDL}, checked_at TIMESTAMP)")
    return progress, dq


def _last_loaded(spark: SparkSession, progress: str, table: str, source: str):
    rows = (
        spark.table(progress)
        .where((F.col("silver_table") == table) & (F.col("source_table") == source))
        .select("last_ingested_at")
        .collect()
    )
    return rows[0][0] if rows else None


def build_delta(spark: SparkSession, contract: Contract, catalog: str, run_id: str) -> SilverResult:
    progress, dq = _ensure_tables(spark, catalog)
    table = naming.silver_table(catalog, contract.table)

    frames, upper = [], {}
    for source in contract.source_tables:
        bronze = spark.table(naming.bronze_table(catalog, source))
        last = _last_loaded(spark, progress, contract.table, source)
        new = bronze if last is None else bronze.where(F.col("_ingested_at") > F.lit(last))
        hi = new.agg(F.max("_ingested_at")).collect()[0][0]
        if hi is None:
            continue  # nothing new from this source
        upper[source] = hi
        frames.append(new.where(F.col("_ingested_at") <= F.lit(hi)))

    if not frames:
        log.info("%s: no new bronze rows", contract.table)
        return SilverResult(contract.table, 0)

    rows, checks = prepare(contract, _union(frames))
    total = checks[0].rows_checked
    load.write_delta(spark, contract, table, rows)
    checks += quality.check_table(contract, spark.table(table))
    quality.log_results(contract.table, checks)

    now = datetime.now(timezone.utc)
    if checks:
        (
            spark.createDataFrame(
                quality.as_rows(run_id, contract.table, checks), quality.RESULT_DDL
            )
            .withColumn("checked_at", F.lit(now).cast("timestamp"))
            .write.mode("append")
            .saveAsTable(dq)
        )
    marks = spark.createDataFrame(
        [(contract.table, s, hi, now) for s, hi in upper.items()], PROGRESS_DDL
    )
    view = "_silver_progress_update"
    marks.createOrReplaceTempView(view)
    spark.sql(
        f"MERGE INTO {progress} t USING {view} s "
        "ON t.silver_table = s.silver_table AND t.source_table = s.source_table "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )
    spark.catalog.dropTempView(view)
    warned = sum(1 for c in checks if c.status == "warn")
    log.info(
        "%s: %d new bronze row(s) loaded into %s; %d warning(s)",
        contract.table,
        total,
        table,
        warned,
    )
    return SilverResult(contract.table, total, checks)
