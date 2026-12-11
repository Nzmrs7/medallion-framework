"""The standard lineage columns every bronze table ends with, in this order.

    source_system   from the bronze config (e.g. listenbrainz_api)
    _source_file    the landing file the row came from
    _run_id         the producer's run (JSON envelope; null for CSV)
    _page           the producer's page number (JSON envelope; null for CSV)
    _record_index   position of the record inside its file's record list (JSON; null for CSV)
    _extracted_at   when the producer fetched the data (JSON envelope; file time for CSV)
    _ingested_at    when bronze loaded the row

Source values stay raw strings; these pipeline columns are typed, so silver can order by them.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

LINEAGE_TYPES: dict[str, str] = {
    "source_system": "string",
    "_source_file": "string",
    "_run_id": "string",
    "_page": "int",
    "_record_index": "int",
    "_extracted_at": "timestamp",
    "_ingested_at": "timestamp",
}


def finish(df: DataFrame, data_columns: list[str], lineage: dict[str, Column]) -> DataFrame:
    """Select the data columns, then every lineage column (null where a format has none)."""
    tail = [
        (lineage[name] if name in lineage else F.lit(None)).cast(dtype).alias(name)
        for name, dtype in LINEAGE_TYPES.items()
    ]
    return df.select(*[F.col(c) for c in data_columns], *tail)
