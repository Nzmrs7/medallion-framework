"""Entry point for silver: load a domain's contracts, then build its silver tables.

Reads command-line arguments, so the same file runs on Databricks, locally and in CI:

    # Databricks job (after bronze): new bronze rows → <catalog>.silver.<table> (Delta)
    python entrypoints/run_silver.py --domain music

    # Local: bronze Parquet from `run_bronze.py --mode batch` → silver Parquet
    python entrypoints/run_silver.py --domain music --mode local \\
        --bronze-root /tmp/bronze --output /tmp/silver
"""

from __future__ import annotations

import argparse
import logging
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path


def _this_file() -> Path:
    """This script's path. Serverless Databricks runs it with exec(), which doesn't set
    __file__; the script path is still passed as sys.argv[0]."""
    try:
        return Path(__file__)
    except NameError:
        return Path(sys.argv[0])


ROOT = _this_file().resolve().parents[1]
if str(ROOT) not in sys.path:  # a Databricks Python-file task only puts this file's folder on it
    sys.path.insert(0, str(ROOT))

from framework.common.config import load_domain  # noqa: E402
from framework.silver import build  # noqa: E402

log = logging.getLogger("run_silver")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Build silver tables for one domain.")
    p.add_argument("--domain", required=True, help="folder name under domains/, e.g. music")
    p.add_argument("--catalog", help="override the catalog from domain.yaml")
    p.add_argument("--table", action="append", help="build only this silver table (repeatable)")
    p.add_argument("--mode", choices=["delta", "local"], default="delta")
    p.add_argument("--domains-dir", type=Path, default=ROOT / "domains")
    p.add_argument(
        "--bronze-root", type=Path, help="local mode: bronze Parquet, one folder per entity"
    )
    p.add_argument("--output", type=Path, help="local mode: write silver Parquet here")
    args = p.parse_args(argv)
    if args.mode == "local" and args.bronze_root is None:
        p.error("--bronze-root is required in local mode")
    return args


def main(argv: list[str] | None = None, spark=None) -> int:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    args = parse_args(argv)
    domain = load_domain(args.domains_dir, args.domain)
    if not domain.enabled:
        log.error("domain %s is disabled (enabled: false in domain.yaml); nothing run", domain.name)
        return 2
    contracts = build.load_contracts(domain.path, set(domain.bronze))

    selected = args.table or list(contracts)
    unknown = set(selected) - set(contracts)
    if unknown:
        log.error("unknown silver tables for %s: %s", domain.name, ", ".join(sorted(unknown)))
        return 2

    if spark is None:
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.getOrCreate()

    catalog = args.catalog or domain.catalog
    run_id = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}_{uuid.uuid4().hex[:6]}"
    for name in selected:
        contract = contracts[name]
        log.info("silver %s.%s (%s, %s)", domain.name, name, contract.load_type, args.mode)
        if args.mode == "local":
            bronze = {
                s: spark.read.parquet(str(args.bronze_root / s)) for s in contract.source_tables
            }
            result = build.build_local(contract, bronze)
            if args.output:
                result.output.write.mode("overwrite").parquet(str(args.output / name))
            log.info("silver %s: %d row(s)", name, result.output.count())
        else:
            build.build_delta(spark, contract, catalog, run_id)
    return 0


if __name__ == "__main__":
    # Exit only on an error: Databricks runs this file inside IPython, where even
    # sys.exit(0) is reported as a failed run.
    code = main()
    if code:
        sys.exit(code)
