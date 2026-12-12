"""Run the contract's quality rules as warnings: failing rows are still loaded, and
every failure is recorded.

Row checks (counted in one pass over the new rows, before loading):

    cast_failed      the bronze value was there, but the transform/cast gave null
    required         a required column is null
    minimum/maximum  logicalTypeOptions bounds
    primary_key_null rows that can't be keyed; the one exception to "still loaded": they're
                     skipped, because they can't be merged (reported as a warning)

Table checks (after loading, on the whole silver table): the contract's `quality` rules,
e.g. `{metric: rowCount, mustBeGreaterThan: 0}`.

Every check produces one result row (status pass / warn / info) for <catalog>.raw.dq_results.
Planned: Databricks Labs DQX as the check engine; only this file would change.
"""

from __future__ import annotations

import logging
import operator
from dataclasses import asdict, dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from framework.silver import cast
from framework.silver.contract import Contract

log = logging.getLogger(__name__)

_OPS = {">": operator.gt, ">=": operator.ge, "<": operator.lt, "<=": operator.le, "==": operator.eq}

RESULT_DDL = (
    "run_id STRING, silver_table STRING, check_name STRING, column_name STRING, "
    "rows_checked BIGINT, failed_rows BIGINT, status STRING, detail STRING"
)


@dataclass(frozen=True)
class CheckResult:
    check_name: str
    column_name: str | None
    rows_checked: int
    failed_rows: int
    status: str  # pass | warn | info
    detail: str = ""


def _row_conditions(contract: Contract) -> list[tuple[str, str | None, object, str]]:
    """(check, column, condition that marks a failing row, detail) for every row check."""
    out = []
    for c in contract.columns:
        result = F.col(c.name)
        raw = [F.col(cast.RAW_PREFIX + n) for n in cast.inputs(contract, c)]
        if raw:
            any_raw = raw[0].isNotNull()
            for r in raw[1:]:
                any_raw = any_raw | r.isNotNull()
            out.append(
                ("cast_failed", c.name, result.isNull() & any_raw, "value present but unreadable")
            )
        if c.required and not c.primary_key_position:
            out.append(("required", c.name, result.isNull(), "required column is null"))
        if c.minimum is not None:
            out.append(("minimum", c.name, result < F.lit(c.minimum), f"below {c.minimum}"))
        if c.maximum is not None:
            out.append(("maximum", c.name, result > F.lit(c.maximum), f"above {c.maximum}"))
    key_null = F.lit(False)
    for k in contract.primary_key:
        key_null = key_null | F.col(k).isNull()
    out.append(("primary_key_null", ",".join(contract.primary_key), key_null, "rows skipped"))
    return out


def check_rows(contract: Contract, typed: DataFrame) -> list[CheckResult]:
    """Count failures of every row check in a single aggregation over the new rows."""
    conditions = _row_conditions(contract)
    aggs = [F.count(F.lit(1)).alias("_n")] + [
        F.sum(F.when(cond, 1).otherwise(0)).alias(f"_c{i}")
        for i, (_, _, cond, _) in enumerate(conditions)
    ]
    row = typed.agg(*aggs).collect()[0]
    total = row["_n"]
    results = []
    for i, (check, column, _, detail) in enumerate(conditions):
        failed = row[f"_c{i}"] or 0
        results.append(
            CheckResult(check, column, total, failed, "warn" if failed else "pass", detail)
        )
    return results


def key_not_null(contract: Contract) -> object:
    cond = F.lit(True)
    for k in contract.primary_key:
        cond = cond & F.col(k).isNotNull()
    return cond


def check_table(contract: Contract, table: DataFrame) -> list[CheckResult]:
    results = []
    if not contract.table_rules:
        return results
    count = table.count()
    for rule in contract.table_rules:
        ok = _OPS[rule.op](count, rule.value)
        results.append(
            CheckResult(
                rule.id,
                None,
                count,
                0 if ok else 1,
                "pass" if ok else "warn",
                f"{rule.metric} {count} {rule.op} {rule.value}",
            )
        )
    return results


def info(check: str, rows_checked: int, count: int, detail: str) -> CheckResult:
    return CheckResult(check, None, rows_checked, count, "info", detail)


def log_results(table: str, results: list[CheckResult]) -> None:
    for r in results:
        if r.status == "warn":
            log.warning(
                "%s: %s%s: %d of %d row(s): %s",
                table,
                r.check_name,
                f" ({r.column_name})" if r.column_name else "",
                r.failed_rows,
                r.rows_checked,
                r.detail,
            )


def as_rows(run_id: str, table: str, results: list[CheckResult]) -> list[dict]:
    return [{"run_id": run_id, "silver_table": table, **asdict(r)} for r in results]
