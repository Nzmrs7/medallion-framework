"""Entry point for bronze: load a domain, then run its bronze entities.

Reads command-line arguments (not Databricks widgets), so the same file runs on Databricks,
locally and in CI:

    # Databricks job (Auto Loader, appends to <catalog>.bronze.<entity>)
    python entrypoints/run_bronze.py --domain music

    # Local: read a folder of landing files, write Parquet
    python entrypoints/run_bronze.py --domain music --mode batch \\
        --landing-root tests/fixtures/music/landing --output /tmp/bronze
"""

from __future__ import annotations

import argparse
import logging
import sys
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

from framework.bronze import ingest  # noqa: E402
from framework.common.config import load_domain  # noqa: E402

log = logging.getLogger("run_bronze")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Load landing files into bronze for one domain.")
    p.add_argument("--domain", required=True, help="folder name under domains/, e.g. music")
    p.add_argument("--catalog", help="override the catalog from domain.yaml")
    p.add_argument("--entity", action="append", help="run only this entity (repeatable)")
    p.add_argument("--mode", choices=["autoloader", "batch"], default="autoloader")
    p.add_argument("--domains-dir", type=Path, default=ROOT / "domains")
    p.add_argument("--landing-root", type=Path, help="batch mode: local landing folder")
    p.add_argument("--output", type=Path, help="batch mode: write Parquet here")
    args = p.parse_args(argv)
    if args.mode == "batch" and args.landing_root is None:
        p.error("--landing-root is required in batch mode")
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

    selected = args.entity or list(domain.bronze)
    unknown = set(selected) - set(domain.bronze)
    if unknown:
        log.error("unknown entities for %s: %s", domain.name, ", ".join(sorted(unknown)))
        return 2

    if spark is None:
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.getOrCreate()

    catalog = args.catalog or domain.catalog
    for name in selected:
        cfg = domain.bronze[name]
        log.info("bronze %s.%s (%s, %s)", domain.name, name, cfg.format, args.mode)
        if args.mode == "batch":
            rows = ingest.run_batch(spark, cfg, args.landing_root, args.output).count()
            log.info("bronze %s: %d rows", name, rows)
        else:
            ingest.run_autoloader(spark, cfg, catalog)
    return 0


if __name__ == "__main__":
    # Exit only on an error: Databricks runs this file inside IPython, where even
    # sys.exit(0) is reported as a failed run.
    code = main()
    if code:
        sys.exit(code)
