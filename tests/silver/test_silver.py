"""Silver on local Spark: real fixture landing files → bronze (batch) → silver (local mode)."""

import pytest
from pyspark.sql import functions as F

from entrypoints import run_silver
from framework.bronze import ingest
from framework.common.config import ConfigError, load_domain
from framework.silver import build, cast, contract, load, quality
from tests.conftest import DOMAINS, LANDING

MUSIC = load_domain(DOMAINS, "music")
CONTRACTS = build.load_contracts(MUSIC.path, set(MUSIC.bronze))
LISTENS = CONTRACTS["listens"]
ARTISTS = CONTRACTS["artists"]


@pytest.fixture(scope="module")
def bronze(spark):
    # localCheckpoint: stored rows, like a bronze table (a lazy DataFrame would get a new
    # _ingested_at every time it is read)
    return {
        e: ingest.run_batch(spark, MUSIC.bronze[e], LANDING).localCheckpoint()
        for e in ("user_listens", "artists")
    }


def utc(df, *columns):
    """Timestamps as UTC text: collect() would convert them to this machine's time zone."""
    for c in columns:
        df = df.withColumn(c, F.date_format(c, "yyyy-MM-dd HH:mm:ss"))
    return df


def by(df, *key):
    return {tuple(r[k] for k in key) if len(key) > 1 else r[key[0]]: r for r in df.collect()}


def results(res):
    return {(c.check_name, c.column_name): c for c in res.checks}


# ---------- contracts (no Spark) ----------


def test_transform_parser():
    e = contract.parse_transform("coalesce(duration_ms, seconds_to_ms(duration))")
    assert e == contract.Call(
        "coalesce",
        (contract.Col("duration_ms"), contract.Call("seconds_to_ms", (contract.Col("duration"),))),
    )
    assert contract.parse_transform("to_date(d, 'yyyy-MM-dd')").args[1] == contract.Lit(
        "yyyy-MM-dd"
    )
    assert contract.columns_used(e) == {"duration_ms", "duration"}


@pytest.mark.parametrize(
    "text, message",
    [
        ("coalesec(a, b)", "unknown function"),
        ("epoch_seconds(a, b)", "takes 1 argument"),
        ("coalesce(a, b", "expected ','"),
        ("a b", "unexpected text"),
    ],
)
def test_transform_parser_rejects_mistakes(text, message):
    with pytest.raises(ConfigError, match=message):
        contract.parse_transform(text)


def test_contracts_load_with_keys_and_settings():
    assert LISTENS.primary_key == ("user_name", "listened_at", "recording_msid")
    assert LISTENS.load_type == "merge" and LISTENS.source_tables == ("user_listens",)
    assert ARTISTS.load_type == "scd2" and "tags" in ARTISTS.tracked_columns
    assert [r.id for r in LISTENS.table_rules] == ["listens_not_empty"]


def test_types_follow_odcs_items():
    tags = next(c for c in ARTISTS.columns if c.name == "tags")
    assert cast.column_ddl(tags) == (
        "ARRAY<STRUCT<`tag`: STRING, `count`: BIGINT, `genre_mbid`: STRING>>"
    )


# ---------- listens (merge) ----------


def test_listens_are_typed_and_interpreted(bronze):
    res = build.build_local(LISTENS, bronze)
    rows = by(utc(res.output, "listened_at"), "recording_msid")
    assert len(rows) == 4

    mapped = rows["fd0cad33-0000-0000-0000-000000000001"]
    assert mapped["listened_at"] == "2026-02-18 11:28:29"  # 1771414109
    assert mapped["recording_mbid"] == "30d08f4c-0000-0000-0000-000000000001"
    assert mapped["mbid_source"] == "mbid_mapping"
    assert mapped["artist_mbids"] == ["1c70a3fc-0000-0000-0000-000000000001"]
    assert mapped["duration_ms"] == 402390

    seconds = rows["fd0cad33-0000-0000-0000-000000000002"]
    assert seconds["duration_ms"] == 200000  # `duration` in seconds → ms
    assert seconds["music_service"] == "spotify.com"
    assert seconds["mbid_source"] == "submitted"  # no mapping: the client's own MBID
    assert seconds["recording_mbid"] == "sub-0001"
    assert rows["fd0cad33-0000-0000-0000-000000000003"]["mbid_source"] is None

    assert dict(res.output.dtypes)["listened_at"] == "timestamp"
    assert res.output.columns[-6:] == list(cast.LINEAGE)


def test_clean_fixtures_raise_no_warnings(bronze):
    res = build.build_local(LISTENS, bronze)
    assert [c for c in res.checks if c.status == "warn"] == []
    assert results(res)[("listens_not_empty", None)].status == "pass"


def test_bad_values_warn_but_rows_still_load(bronze):
    bad = (
        bronze["user_listens"]
        .withColumn(
            "duration_ms",
            F.when(F.col("recording_msid").endswith("001"), F.lit("not a number")).otherwise(
                F.col("duration_ms")
            ),
        )
        .withColumn(
            "artist_name",
            F.when(F.col("recording_msid").endswith("002"), F.lit(None)).otherwise(
                F.col("artist_name")
            ),
        )
    )
    res = build.build_local(LISTENS, {"user_listens": bad})
    r = results(res)
    assert r[("cast_failed", "duration_ms")].failed_rows == 1
    assert r[("required", "artist_name")].failed_rows == 1
    assert res.output.count() == 4  # warn only: every row is still loaded


def test_rows_without_a_key_are_skipped_and_reported(bronze):
    bad = bronze["user_listens"].withColumn(
        "listened_at",
        F.when(F.col("recording_msid").endswith("003"), F.lit("garbage")).otherwise(
            F.col("listened_at")
        ),
    )
    res = build.build_local(LISTENS, {"user_listens": bad})
    pk = results(res)[("primary_key_null", "user_name,listened_at,recording_msid")]
    assert pk.failed_rows == 1 and pk.status == "warn"
    assert res.output.count() == 3


def test_merge_keeps_one_row_per_key_newest_wins(spark, bronze):
    first = build.build_local(LISTENS, bronze).output
    later = (
        bronze["user_listens"]
        .withColumn("_extracted_at", F.col("_extracted_at") + F.expr("INTERVAL 1 DAY"))
        .withColumn("track_name", F.concat(F.col("track_name"), F.lit(" (remaster)")))
    )
    res = build.build_local(LISTENS, {"user_listens": later}, target=first)
    rows = res.output.collect()
    assert len(rows) == 4  # same keys: replaced, not duplicated
    assert all(r["track_name"].endswith("(remaster)") for r in rows)

    older = (
        bronze["user_listens"]
        .withColumn("_extracted_at", F.col("_extracted_at") - F.expr("INTERVAL 1 DAY"))
        .withColumn("track_name", F.lit("stale"))
    )
    again = build.build_local(LISTENS, {"user_listens": older}, target=res.output).output
    assert {r["track_name"] for r in again.collect()} == {r["track_name"] for r in rows}


def test_duplicates_in_one_batch_collapse(bronze):
    doubled = bronze["user_listens"].unionByName(bronze["user_listens"])
    assert build.build_local(LISTENS, {"user_listens": doubled}).output.count() == 4


def test_empty_table_fails_the_row_count_rule_as_a_warning(bronze):
    empty = bronze["user_listens"].limit(0)
    res = build.build_local(LISTENS, {"user_listens": empty})
    assert results(res)[("listens_not_empty", None)].status == "warn"


# ---------- artists (scd2) ----------

RADIOHEAD = "a74b1b7f-71a5-4011-9441-d0b5e4122711"


def _later(df, days, **changes):
    out = df.withColumn("_extracted_at", F.col("_extracted_at") + F.expr(f"INTERVAL {days} DAYS"))
    for column, value in changes.items():
        out = out.withColumn(
            column, F.when(F.col("artist_mbid") == RADIOHEAD, F.lit(value)).otherwise(F.col(column))
        )
    return out


def test_first_load_gives_one_current_version_per_artist(bronze):
    out = build.build_local(ARTISTS, bronze).output
    rows = by(utc(out, "valid_to"), "artist_mbid")
    assert len(rows) == 2 and all(r["is_current"] for r in rows.values())
    radiohead = rows[RADIOHEAD]
    assert radiohead["begin_year"] == 1991
    assert radiohead["valid_to"] == "9999-12-31 00:00:00"
    assert radiohead["tags"][0]["tag"] == "experimental rock"
    assert radiohead["tags"][0]["genre_mbid"] == "65c97e89-b42b-45c2-a70e-0eca1b8f0ff7"
    assert out.columns[-9:-6] == list(load.SCD2_COLUMNS)


def test_tracked_change_closes_the_version_and_opens_a_new_one(bronze):
    v1 = build.build_local(ARTISTS, bronze).output
    later = _later(bronze["artists"], 3, area="Oxford")
    out = build.build_local(ARTISTS, {"artists": later}, target=v1).output
    versions = sorted(
        (r for r in out.collect() if r["artist_mbid"] == RADIOHEAD), key=lambda r: r["valid_from"]
    )
    assert [v["area"] for v in versions] == ["United Kingdom", "Oxford"]
    assert [v["is_current"] for v in versions] == [False, True]
    assert versions[0]["valid_to"] == versions[1]["valid_from"]
    assert out.where(F.col("artist_mbid") != RADIOHEAD).count() == 1  # unchanged artist: 1 version


def test_type1_change_overwrites_without_a_new_version(bronze):
    v1 = build.build_local(ARTISTS, bronze).output
    later = _later(bronze["artists"], 3, artist_name="RADIOHEAD")
    out = build.build_local(ARTISTS, {"artists": later}, target=v1).output
    versions = [r for r in out.collect() if r["artist_mbid"] == RADIOHEAD]
    assert len(versions) == 1 and versions[0]["artist_name"] == "RADIOHEAD"


def test_reprocessing_the_same_rows_changes_nothing(bronze):
    v1 = build.build_local(ARTISTS, bronze).output
    v2 = build.build_local(
        ARTISTS, {"artists": _later(bronze["artists"], 3, area="Oxford")}, target=v1
    )
    again = build.build_local(
        ARTISTS, {"artists": _later(bronze["artists"], 3, area="Oxford")}, target=v2.output
    ).output
    assert sorted(map(tuple, again.collect()), key=str) == sorted(
        map(tuple, v2.output.collect()), key=str
    )


def test_history_inside_one_batch(bronze):
    """A rebuild sees several observations at once: each change is its own version."""
    a = bronze["artists"]
    batch = a.unionByName(_later(a, 1)).unionByName(_later(a, 2, area="Oxford"))
    out = build.build_local(ARTISTS, {"artists": batch}).output
    versions = sorted(
        (r for r in out.collect() if r["artist_mbid"] == RADIOHEAD), key=lambda r: r["valid_from"]
    )
    assert [v["area"] for v in versions] == ["United Kingdom", "Oxford"]  # day 1 = no change


# ---------- entry point ----------


def test_run_silver_local_mode(spark, bronze, tmp_path):
    for entity, df in bronze.items():
        df.write.parquet(str(tmp_path / "bronze" / entity))
    code = run_silver.main(
        ["--domain", "music", "--mode", "local", "--bronze-root", str(tmp_path / "bronze"),
         "--output", str(tmp_path / "silver")],
        spark=spark,
    )  # fmt: skip
    assert code == 0
    assert spark.read.parquet(str(tmp_path / "silver" / "listens")).count() == 4
    assert spark.read.parquet(str(tmp_path / "silver" / "artists")).count() == 2


def test_check_results_become_dq_rows(bronze):
    res = build.build_local(LISTENS, bronze)
    rows = quality.as_rows("run1", "listens", res.checks)
    assert set(rows[0]) == {
        "run_id", "silver_table", "check_name", "column_name",
        "rows_checked", "failed_rows", "status", "detail",
    }  # fmt: skip


# ---------- Delta statements (no Delta locally: check what can be checked) ----------


def _parses(spark, sql):
    spark._jsparkSession.sessionState().sqlParser().parsePlan(sql)  # raises on a syntax error


def test_merge_statements_parse(spark):
    _parses(spark, load.merge_sql(LISTENS, "music.silver.listens", "src"))
    _parses(spark, load.scd2_merge_sql(ARTISTS, "music.silver.artists", "src", ["artist_name"]))
    _parses(spark, load.scd2_merge_sql(ARTISTS, "music.silver.artists", "src", []))


def test_newer_row_comparison_orders_by_every_order_by_column(spark):
    row = spark.sql(
        "SELECT struct(timestamp'2026-01-02', timestamp'2026-01-01') > "
        "struct(timestamp'2026-01-01', timestamp'2026-01-09') AS newer"
    ).first()
    assert row["newer"] is True


def test_scd2_staged_rows_for_one_change(bronze):
    v1 = build.build_local(ARTISTS, bronze).output
    later = cast.drop_raw(cast.apply(ARTISTS, _later(bronze["artists"], 3, area="Oxford")))
    staged, t1 = load.scd2_staged(ARTISTS, v1.where("is_current"), later)
    actions = sorted((r["_action"], r["_mk_artist_mbid"]) for r in staged.collect())
    assert actions == [("close", RADIOHEAD), ("insert", None)]
    assert t1 == ["artist_name", "source_system"]
