import json
from dataclasses import replace

import pytest

from entrypoints import run_bronze
from framework.bronze import ingest
from framework.bronze.checks import BronzeCheckError
from framework.common.config import BronzeConfig, load_domain
from tests.conftest import DOMAINS, LANDING

MUSIC = load_domain(DOMAINS, "music")
LISTENS = MUSIC.bronze["user_listens"]
ARTISTS = MUSIC.bronze["artists"]
LINEAGE = ["source_system", "_source_file", "_run_id", "_page", "_record_index",
           "_extracted_at", "_ingested_at"]  # fmt: skip


def rows_by(df, key):
    return {r[key]: r for r in df.collect()}


# ---------- JSON: user_listens ----------


def test_one_row_per_listen_with_columns_then_extra_then_lineage(spark):
    df = ingest.run_batch(spark, LISTENS, LANDING)
    assert df.count() == 4  # 3 listens on page 1, 1 on page 2
    expected = [c.name for c in LISTENS.columns] + ["_extra"] + LINEAGE
    assert df.columns == expected
    data_types = {
        name: t for name, t in df.dtypes if not name.startswith("_") and name != "source_system"
    }
    assert set(data_types.values()) == {"string"}  # bronze is raw: every source field a string


def test_values_are_copied_raw(spark):
    rows = rows_by(ingest.run_batch(spark, LISTENS, LANDING), "recording_msid")
    first = rows["fd0cad33-0000-0000-0000-000000000001"]
    assert first["listened_at"] == "1771414109"  # epoch seconds as text, not a timestamp
    assert first["artist_name"] == "Röyksopp"
    assert first["duration_ms"] == "402390"
    assert json.loads(first["mapped_artist_mbids"]) == ["1c70a3fc-0000-0000-0000-000000000001"]
    # mapped and submitted IDs are separate columns: nothing is chosen in bronze
    assert first["mapped_recording_mbid"] == first["submitted_recording_mbid"]

    second = rows["fd0cad33-0000-0000-0000-000000000002"]
    assert second["release_name"] is None  # JSON null stays null
    assert (
        second["mapped_recording_mbid"] is None and second["submitted_recording_mbid"] == "sub-0001"
    )
    assert second["duration"] == "200" and second["duration_ms"] is None

    third = rows["fd0cad33-0000-0000-0000-000000000003"]
    assert third["submission_client"] is None  # absent path → null


def test_unmapped_fields_are_kept_in_extra_and_mapped_ones_are_not(spark):
    rows = rows_by(ingest.run_batch(spark, LISTENS, LANDING), "recording_msid")
    extra = json.loads(rows["fd0cad33-0000-0000-0000-000000000001"]["_extra"])
    assert extra == {
        "track_metadata": {
            "additional_info": {"tracknumber": 10},
            "mbid_mapping": {
                "url_rels": [{"type": "free streaming", "url": "https://example.com"}]
            },
        }
    }
    assert rows["fd0cad33-0000-0000-0000-000000000003"]["_extra"] is None  # nothing left over


def test_lineage_comes_from_the_envelope_and_the_file(spark):
    df = ingest.run_batch(spark, LISTENS, LANDING)
    rows = rows_by(df, "recording_msid")
    first, anna = (
        rows["fd0cad33-0000-0000-0000-000000000001"],
        rows["fd0cad33-0000-0000-0000-000000000004"],
    )
    assert first["source_system"] == "listenbrainz_api"
    assert first["_run_id"] == "20261211T022029Z_aeccc7"
    assert (first["_page"], first["_record_index"]) == (1, 0)
    assert (anna["_page"], anna["_record_index"]) == (2, 0)
    assert rows["fd0cad33-0000-0000-0000-000000000003"]["_record_index"] == 2
    assert first["_source_file"].endswith("_0001.json")
    # Compared in Spark (session time zone UTC): collecting converts to the machine's local time.
    extracted = df.where("_page = 1 AND _record_index = 0").selectExpr(
        "date_format(_extracted_at, \"yyyy-MM-dd'T'HH:mm:ss.SSSSSS\") AS t"
    )
    assert extracted.first()["t"] == "2026-12-11T02:20:30.123456"
    assert first["_ingested_at"] is not None


# ---------- JSON: artists (the body itself is the list) ----------


def test_artists_record_path_is_the_body_and_tags_stay_raw_json(spark):
    rows = rows_by(ingest.run_batch(spark, ARTISTS, LANDING), "artist_name")
    assert set(rows) == {"Radiohead", "Röyksopp"}
    radiohead = rows["Radiohead"]
    assert radiohead["begin_year"] == "1991"
    tags = json.loads(radiohead["tags"])
    assert tags[0]["genre_mbid"] == "65c97e89-b42b-45c2-a70e-0eca1b8f0ff7"
    assert rows["Röyksopp"]["tags"] is None and rows["Röyksopp"]["end_year"] is None
    assert json.loads(radiohead["_extra"]) == {
        "mbid": "a74b1b7f-71a5-4011-9441-d0b5e4122711",
        "rels": {"wikidata": "https://www.wikidata.org/wiki/Q44190"},
    }


# ---------- JSON checks ----------


def write_landing(tmp_path, entity: str, pages: list) -> None:
    folder = tmp_path / entity / "ingest_date=2026-12-11"
    folder.mkdir(parents=True)
    for i, payload in enumerate(pages, start=1):
        meta = {"run_id": "r", "entity": entity, "page": i,
                "extracted_at": "2026-12-11T00:00:00+00:00"}  # fmt: skip
        envelope = {"_meta": meta, "payload": payload}
        (folder / f"r_{i:04d}.json").write_text(json.dumps(envelope))


def listen(msid: str) -> dict:
    return {"listened_at": 1, "recording_msid": msid, "user_name": "u",
            "track_metadata": {"artist_name": "a", "track_name": "t"}}  # fmt: skip


def test_a_page_with_no_records_fails(spark, tmp_path):
    write_landing(tmp_path, "user_listens", [{"payload": {"listens": []}}])
    with pytest.raises(BronzeCheckError, match="r_0001.json: no records found"):
        ingest.run_batch(spark, LISTENS, tmp_path)


def test_a_moved_record_path_fails_instead_of_loading_nothing(spark, tmp_path):
    write_landing(tmp_path, "user_listens", [{"payload": {"data": {"listens": [listen("m1")]}}}])
    with pytest.raises(BronzeCheckError, match="no records found"):
        ingest.run_batch(spark, LISTENS, tmp_path)


def test_a_required_path_missing_everywhere_in_a_file_fails(spark, tmp_path):
    broken = listen("m1")
    broken["track_metadata"]["artist_credit"] = broken["track_metadata"].pop(
        "artist_name"
    )  # renamed
    write_landing(tmp_path, "user_listens", [{"payload": {"listens": [listen("ok")]}},
                                             {"payload": {"listens": [broken]}}])  # fmt: skip
    with pytest.raises(BronzeCheckError) as err:
        ingest.run_batch(spark, LISTENS, tmp_path)
    assert "r_0002.json: required 'track_metadata.artist_name' is missing" in str(err.value)
    assert "r_0001.json" not in str(err.value)  # the good file isn't blamed


def test_zero_records_can_be_allowed(spark, tmp_path):
    write_landing(tmp_path, "user_listens", [{"payload": {"listens": []}}])
    lenient = replace(LISTENS, fail_on_zero_records=False)
    assert ingest.run_batch(spark, lenient, tmp_path).count() == 0


# ---------- CSV ----------

CSV = BronzeConfig.from_dict({
    "entity": "history", "source": {"type": "file"}, "format": "csv",
    "options": {"header": True, "delimiter": ","}, "source_system": "spotify_csv",
    "columns": {"played_at": {"column": "End Time"}, "artist_name": {"column": "Artist Name"}},
    "extra_column": "_extra", "checks": {"required_paths": ["End Time"]},
})  # fmt: skip


def write_csv(tmp_path, name: str, text: str) -> None:
    folder = tmp_path / "history" / "ingest_date=2026-12-11"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / name).write_text(text)


def test_csv_columns_are_mapped_raw_and_the_rest_goes_to_extra(spark, tmp_path):
    write_csv(tmp_path, "a.csv", "End Time,Artist Name,ms Played\n2026-12-01 10:00,Björk,1200\n")
    write_csv(
        tmp_path, "b.csv", "Artist Name,End Time\nRadiohead,2026-12-02 11:00\n"
    )  # other order
    rows = rows_by(ingest.run_batch(spark, CSV, tmp_path), "artist_name")
    assert rows["Björk"]["played_at"] == "2026-12-01 10:00"
    assert json.loads(rows["Björk"]["_extra"]) == {"ms Played": "1200"}
    assert rows["Radiohead"]["played_at"] == "2026-12-02 11:00"  # lined up by header, not position
    assert rows["Radiohead"]["source_system"] == "spotify_csv"
    assert rows["Radiohead"]["_run_id"] is None and rows["Radiohead"]["_extracted_at"] is not None


def test_csv_missing_a_required_column_fails(spark, tmp_path):
    write_csv(tmp_path, "a.csv", "Artist Name\nBjörk\n")
    with pytest.raises(BronzeCheckError, match="required 'End Time' is missing"):
        ingest.run_batch(spark, CSV, tmp_path)


def test_csv_with_only_a_header_fails(spark, tmp_path):
    write_csv(tmp_path, "a.csv", "End Time,Artist Name\n")
    with pytest.raises(BronzeCheckError, match="a.csv: no records found"):
        ingest.run_batch(spark, CSV, tmp_path)


# ---------- not supported yet ----------


def test_database_sources_are_refused_clearly(spark, tmp_path):
    employees = load_domain(DOMAINS, "human_resource").bronze["employees"]
    with pytest.raises(NotImplementedError, match="isn't supported yet"):
        ingest.run_batch(spark, employees, tmp_path)


# ---------- entry point ----------


def test_entrypoint_runs_a_domain_locally_and_writes_parquet(spark, tmp_path):
    code = run_bronze.main(
        [
            "--domain",
            "music",
            "--mode",
            "batch",
            "--landing-root",
            str(LANDING),
            "--output",
            str(tmp_path),
        ],  # fmt: skip
        spark=spark,
    )
    assert code == 0
    assert spark.read.parquet(str(tmp_path / "user_listens")).count() == 4
    assert spark.read.parquet(str(tmp_path / "artists")).count() == 2


def test_entrypoint_refuses_disabled_domains_and_unknown_entities(spark, tmp_path):
    batch = ["--mode", "batch", "--landing-root", str(tmp_path)]
    assert run_bronze.main(["--domain", "human_resource", *batch], spark=spark) == 2
    assert run_bronze.main(["--domain", "music", "--entity", "nope", *batch], spark=spark) == 2


def test_files_read_sums_progress_dicts_and_objects():
    from types import SimpleNamespace

    from framework.bronze.ingest import files_read

    query = SimpleNamespace(recentProgress=[{"numInputRows": 3}, SimpleNamespace(numInputRows=2)])
    assert files_read(query) == 5
    assert files_read(SimpleNamespace(recentProgress=[])) == 0
