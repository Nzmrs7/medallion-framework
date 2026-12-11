"""Read landing files into DataFrames for flatten.py.

Two ways to find files:
- **Auto Loader** (on Databricks): `discover_new_files` streams only files not seen before; the
  checkpoint remembers which ones are done.
- **Batch** (local runs and tests): `read_json_files` / `read_csv_files` read everything given.

Both produce the same columns, so flatten.py doesn't care which was used:
    JSON: value (whole file as text), _source_file, _file_modified_at
    CSV:  one column per header (all strings), _source_file, _file_modified_at

When a database source is added, this file becomes a readers/ folder (files.py, database.py).
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def _file_lineage() -> list:
    # Built on call: Spark columns can't be created before a session exists.
    return [
        F.col("_metadata.file_path").alias("_source_file"),
        F.col("_metadata.file_modification_time").alias("_file_modified_at"),
    ]


# Bronze option names → Spark CSV reader options. Everything is read as a string.
_CSV_OPTIONS = {"header": "header", "delimiter": "sep", "encoding": "encoding", "quote": "quote"}


def read_json_files(spark: SparkSession, paths: list[str]) -> DataFrame:
    """Every JSON file under `paths` as one row (the whole file as text)."""
    # wholetext must be passed to .text() itself: its default False overrides .option().
    return (
        spark.read.option("recursiveFileLookup", True)
        .text(paths, wholetext=True)
        .select("value", *_file_lineage())
    )


def read_csv_files(spark: SparkSession, files: list[str], options: dict) -> DataFrame:
    """Every CSV file, all columns as strings. Files are read one by one and combined by
    column name, so files with different column orders (or extra columns) still line up."""
    reader = spark.read.option("inferSchema", False).option("header", True)
    for name, value in options.items():
        if name not in _CSV_OPTIONS:
            raise ValueError(f"unsupported CSV option {name!r}; use one of {sorted(_CSV_OPTIONS)}")
        reader = reader.option(_CSV_OPTIONS[name], value)
    frames = [reader.csv(f).select("*", *_file_lineage()) for f in files]
    if not frames:
        raise ValueError("no CSV files to read")
    result = frames[0]
    for frame in frames[1:]:
        result = result.unionByName(frame, allowMissingColumns=True)
    return result


def list_files(spark: SparkSession, paths: list[str], suffix: str) -> list[str]:
    """All files under `paths` (recursively) ending in `suffix`, e.g. '.csv'."""
    found = (
        spark.read.format("binaryFile")
        .option("recursiveFileLookup", True)
        .option("pathGlobFilter", f"*{suffix}")
        .load(paths)
        .select("path")
        .collect()
    )
    return sorted(r.path for r in found)


def discover_new_files(spark: SparkSession, folder: str) -> DataFrame:
    """Databricks only: a stream of files in `folder` not yet processed (Auto Loader).

    Each new file arrives as one row with its whole content as text plus its path; CSV files are
    then re-read properly by path. The caller attaches the checkpoint that remembers progress.
    """
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "text")
        .option("wholetext", True)
        .load(folder)
        .select("value", *_file_lineage())
    )
