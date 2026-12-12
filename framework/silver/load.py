"""Load types: append, merge, scd2.

The logic is plain DataFrame code (tested on local Spark); writing to Delta is a thin layer
at the bottom of this file, used on Databricks.

    append  insert every new row
    merge   one row per primary key; a newer row (by order_by) replaces the stored one
    scd2    one row per version: a change in a tracked column closes the current version
            and opens a new one; other columns are type 1 (overwritten on the current version)

SCD2 columns: valid_from (when the version was first observed: the first order_by column),
valid_to (9999-12-31 for the current version), is_current.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from framework.silver import cast
from framework.silver.contract import Contract

OPEN_END = "9999-12-31 00:00:00"
SCD2_COLUMNS = ("valid_from", "valid_to", "is_current")


def output_columns(contract: Contract) -> list[str]:
    """Silver table columns, in order: contract columns, SCD2 columns, lineage."""
    scd2 = list(SCD2_COLUMNS) if contract.load_type == "scd2" else []
    return [*contract.column_names, *scd2, *cast.LINEAGE]


def _order(contract: Contract, descending: bool = False) -> list:
    cols = [F.col(c) for c in contract.order_by]
    return [c.desc_nulls_last() if descending else c.asc_nulls_first() for c in cols]


def latest_per_key(contract: Contract, rows: DataFrame) -> DataFrame:
    """Keep the newest row per primary key (by order_by)."""
    w = Window.partitionBy(*contract.primary_key).orderBy(*_order(contract, descending=True))
    return rows.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def _hash(contract: Contract) -> object:
    return F.sha2(F.to_json(F.struct(*[F.col(c) for c in contract.tracked_columns])), 256)


# ---------- merge ----------


def merge_local(contract: Contract, target: DataFrame | None, new: DataFrame) -> DataFrame:
    """The table a MERGE would produce (local runs and tests)."""
    new = latest_per_key(contract, new).select(*output_columns(contract))
    if target is None:
        return new
    return latest_per_key(contract, target.unionByName(new))


# ---------- scd2 ----------


@dataclass
class Scd2Changes:
    inserts: DataFrame  # new versions (full rows)
    closes: DataFrame  # key + valid_to of current versions to close
    type1: DataFrame  # key + type 1 columns to overwrite on the current version


def scd2_changes(contract: Contract, current: DataFrame | None, new: DataFrame) -> Scd2Changes:
    """Compare new observations with the current versions.

    `current`: the target's is_current rows (None on the first load).
    Observations at or before the current version's valid_from are ignored, so reprocessing
    the same bronze rows changes nothing.
    """
    key = list(contract.primary_key)
    eff = contract.order_by[0]
    type1_cols = [
        c for c in contract.column_names if c not in key and c not in contract.tracked_columns
    ]
    obs = new.withColumn("_hash", _hash(contract)).withColumn("_eff", F.col(eff).cast("timestamp"))

    if current is not None:
        cur = current.select(
            *key,
            _hash(contract).alias("_cur_hash"),
            F.col("valid_from").alias("_cur_from"),
        )
        obs = obs.join(cur, key, "left").where("_cur_from IS NULL OR _eff > _cur_from")
    else:
        obs = obs.withColumn("_cur_hash", F.lit(None).cast("string")).withColumn(
            "_cur_from", F.lit(None).cast("timestamp")
        )

    by_time = Window.partitionBy(*key).orderBy(*_order(contract))
    obs = obs.withColumn("_prev", F.coalesce(F.lag("_hash").over(by_time), F.col("_cur_hash")))
    versions = obs.where("_prev IS NULL OR _prev <> _hash")

    # Type 1 columns always take the latest observation's values.
    latest = latest_per_key(contract, obs).select(
        *key, *[F.col(c).alias(f"_t1_{c}") for c in type1_cols]
    )
    v_window = Window.partitionBy(*key).orderBy(*_order(contract))
    inserts = (
        versions.withColumn("valid_from", F.col("_eff"))
        .withColumn(
            "valid_to",
            F.coalesce(F.lead("_eff").over(v_window), F.to_timestamp(F.lit(OPEN_END))),
        )
        .withColumn("is_current", F.lead("_eff").over(v_window).isNull())
        .join(latest, key, "left")
    )
    for c in type1_cols:  # the current version gets the latest type 1 values
        inserts = inserts.withColumn(
            c, F.when(F.col("is_current"), F.col(f"_t1_{c}")).otherwise(F.col(c))
        )
    inserts = inserts.select(*output_columns(contract))

    if current is None:
        empty = new.sparkSession.createDataFrame([], new.select(*key).schema)
        return Scd2Changes(
            inserts, empty.withColumn("valid_to", F.lit(None).cast("timestamp")), empty
        )

    first_new = versions.groupBy(*key).agg(F.min("_eff").alias("valid_to"))
    closes = first_new.join(current.select(*key), key, "inner")

    changed_keys = versions.select(*key).distinct()
    t1 = latest.join(changed_keys, key, "left_anti").join(current.select(*key, *type1_cols), key)
    differs = F.lit(False)
    for c in type1_cols:
        differs = differs | ~F.col(f"_t1_{c}").eqNullSafe(F.col(c))
    type1 = t1.where(differs).select(*key, *[F.col(f"_t1_{c}").alias(c) for c in type1_cols])
    return Scd2Changes(inserts, closes, type1)


def scd2_local(contract: Contract, target: DataFrame | None, new: DataFrame) -> DataFrame:
    """The table the SCD2 MERGE would produce (local runs and tests)."""
    current = target.where("is_current") if target is not None else None
    ch = scd2_changes(contract, current, new)
    if target is None:
        return ch.inserts
    key = list(contract.primary_key)
    closes = ch.closes.select(
        *key, F.col("valid_to").alias("_close_to"), F.lit(True).alias("_close")
    )
    t1_cols = [c for c in ch.type1.columns if c not in key]
    type1 = ch.type1.select(
        *key, *[F.col(c).alias(f"_new_{c}") for c in t1_cols], F.lit(True).alias("_t1")
    )
    out = target.join(closes, key, "left").join(type1, key, "left")
    is_cur = F.col("is_current")
    out = out.withColumn(
        "valid_to",
        F.when(is_cur & F.col("_close"), F.col("_close_to")).otherwise(F.col("valid_to")),
    )
    for c in t1_cols:
        out = out.withColumn(
            c, F.when(is_cur & F.col("_t1"), F.col(f"_new_{c}")).otherwise(F.col(c))
        )
    out = out.withColumn("is_current", is_cur & F.col("_close").isNull())
    return out.select(*output_columns(contract)).unionByName(ch.inserts)


def append_local(contract: Contract, target: DataFrame | None, new: DataFrame) -> DataFrame:
    new = new.select(*output_columns(contract))
    return new if target is None else target.unionByName(new)


LOCAL = {"append": append_local, "merge": merge_local, "scd2": scd2_local}


# ---------- Delta (Databricks) ----------


def _q(name: str) -> str:
    return f"`{name}`"


def _add_missing_columns(spark: SparkSession, table: str, source: DataFrame) -> None:
    """Columns added to a contract are added to the table first (older rows: null)."""
    existing = {f.name for f in spark.table(table).schema.fields}
    for f in source.schema.fields:
        if f.name not in existing and not f.name.startswith("_mk_") and f.name != "_action":
            spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({_q(f.name)} {f.dataType.simpleString()})")


def _view(df: DataFrame) -> str:
    name = f"_silver_src_{uuid.uuid4().hex[:8]}"
    df.createOrReplaceTempView(name)
    return name


def scd2_staged(
    contract: Contract, current: DataFrame, new: DataFrame
) -> tuple[DataFrame, list[str]]:
    """The rows the SCD2 MERGE reads: one per close, type 1 update and new version."""
    key = contract.primary_key
    ch = scd2_changes(contract, current, new)
    mk = [F.col(k).alias(f"_mk_{k}") for k in key]
    no_mk = [F.lit(None).cast(new.schema[k].dataType).alias(f"_mk_{k}") for k in key]
    staged = (
        ch.closes.select(*mk, "valid_to", F.lit("close").alias("_action"))
        .unionByName(
            ch.type1.select(*mk, *ch.type1.columns, F.lit("type1").alias("_action")),
            allowMissingColumns=True,
        )
        .unionByName(
            ch.inserts.select(*no_mk, "*", F.lit("insert").alias("_action")),
            allowMissingColumns=True,
        )
    )
    return staged, [c for c in ch.type1.columns if c not in key]


def merge_sql(contract: Contract, table: str, view: str) -> str:
    """Insert new keys; replace a stored row only with a newer one (by order_by)."""
    on = " AND ".join(f"t.{_q(k)} = s.{_q(k)}" for k in contract.primary_key)
    newer = (
        f"struct({', '.join('s.' + _q(c) for c in contract.order_by)}) > "
        f"struct({', '.join('t.' + _q(c) for c in contract.order_by)})"
    )
    return (
        f"MERGE INTO {table} t USING {view} s ON {on} "
        f"WHEN MATCHED AND {newer} THEN UPDATE SET * "
        "WHEN NOT MATCHED THEN INSERT *"
    )


def scd2_merge_sql(contract: Contract, table: str, view: str, type1_cols: list[str]) -> str:
    """One MERGE over the staged rows: 'close' and 'type1' rows match the current version by
    key (_mk_<key>); 'insert' rows have a null _mk_ key, so they never match and are inserted."""
    key = contract.primary_key
    cols = output_columns(contract)
    on = " AND ".join(f"t.{_q(k)} = s.{_q('_mk_' + k)}" for k in key) + " AND t.is_current"
    t1_set = ", ".join(f"t.{_q(c)} = s.{_q(c)}" for c in type1_cols)
    t1_clause = (
        f"WHEN MATCHED AND s._action = 'type1' THEN UPDATE SET {t1_set} " if type1_cols else ""
    )
    return (
        f"MERGE INTO {table} t USING {view} s ON {on} "
        "WHEN MATCHED AND s._action = 'close' "
        "THEN UPDATE SET t.valid_to = s.valid_to, t.is_current = false "
        f"{t1_clause}"
        "WHEN NOT MATCHED AND s._action = 'insert' "
        f"THEN INSERT ({', '.join(_q(c) for c in cols)}) "
        f"VALUES ({', '.join('s.' + _q(c) for c in cols)})"
    )


def write_delta(spark: SparkSession, contract: Contract, table: str, new: DataFrame) -> None:
    """Load the new silver rows into a Delta table with the contract's load type."""
    exists = spark.catalog.tableExists(table)
    cols = output_columns(contract)
    key = contract.primary_key

    if contract.load_type == "append" or not exists:
        rows = new.select(*cols)
        if contract.load_type == "merge":
            rows = latest_per_key(contract, new).select(*cols)
        elif contract.load_type == "scd2":
            rows = scd2_changes(contract, None, new).inserts
        rows.write.format("delta").mode("append").option("mergeSchema", True).saveAsTable(table)
        return

    if contract.load_type == "merge":
        src = latest_per_key(contract, new).select(*cols)
        _add_missing_columns(spark, table, src)
        view = _view(src)
        spark.sql(merge_sql(contract, table, view))
        spark.catalog.dropTempView(view)
        return

    # scd2: one MERGE closes changed versions, applies type 1 updates and inserts new versions.
    staged, t1_cols = scd2_staged(contract, spark.table(table).where("is_current"), new)
    _add_missing_columns(spark, table, staged.drop(*[f"_mk_{k}" for k in key], "_action"))
    view = _view(staged)
    spark.sql(scd2_merge_sql(contract, table, view, t1_cols))
    spark.catalog.dropTempView(view)
