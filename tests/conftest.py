import shutil
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DOMAINS = ROOT / "domains"
LANDING = ROOT / "tests" / "fixtures" / "music" / "landing"


@pytest.fixture(scope="session")
def spark():
    pyspark = pytest.importorskip("pyspark", reason="local Spark tests need pyspark")
    if shutil.which("java") is None:
        pytest.skip("local Spark tests need Java")
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("medallion-framework-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    assert pyspark  # imported for the skip above
    yield session
    session.stop()
