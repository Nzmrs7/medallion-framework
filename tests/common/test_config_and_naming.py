import pytest

from framework.common import naming
from framework.common.config import ConfigError, load_domain
from tests.conftest import DOMAINS


def test_music_domain_loads_with_its_bronze_configs():
    domain = load_domain(DOMAINS, "music")
    assert (domain.name, domain.catalog, domain.enabled) == ("music", "music", True)
    assert set(domain.bronze) == {"user_listens", "artists"}

    listens = domain.bronze["user_listens"]
    assert (listens.source_type, listens.format, listens.record_path) == (
        "file",
        "json",
        "payload.listens",
    )
    assert listens.folders == ("user_listens",)
    assert listens.columns[0].name == "user_name" and listens.columns[0].path == "user_name"
    assert listens.extra_column == "_extra"
    assert "recording_msid" in listens.required_paths


def test_placeholder_domain_loads_but_is_disabled():
    domain = load_domain(DOMAINS, "human_resource")
    assert not domain.enabled
    employees = domain.bronze["employees"]
    assert employees.source_type == "database" and employees.format is None
    assert employees.source["connection"] == "hr_db"


def _domain(tmp_path, bronze_files: dict[str, str]):
    root = tmp_path / "shop"
    (root / "bronze").mkdir(parents=True)
    (root / "domain.yaml").write_text(
        "name: shop\ncatalog: shop\nowner: me\ndescription: test\nenabled: true\n"
    )
    for name, text in bronze_files.items():
        (root / "bronze" / name).write_text(text)
    return tmp_path


def test_invalid_bronze_config_is_rejected_with_its_location(tmp_path):
    domains = _domain(
        tmp_path,
        {
            "orders.yaml": "entity: orders\nsource: {type: file}\nformat: xml\n"
            "source_system: s\ncolumns: {id: {path: id}}\n"
        },
    )
    with pytest.raises(ConfigError, match=r"shop/bronze/orders.yaml"):
        load_domain(domains, "shop")


def test_entity_must_match_the_file_name(tmp_path):
    domains = _domain(
        tmp_path,
        {
            "orders.yaml": "entity: order\nsource: {type: file}\nformat: csv\n"
            "source_system: s\ncolumns: {id: {column: id}}\n"
        },
    )
    with pytest.raises(ConfigError, match="must equal the file name"):
        load_domain(domains, "shop")


def test_unknown_domain(tmp_path):
    with pytest.raises(ConfigError, match="not found"):
        load_domain(tmp_path, "nope")


def test_names_are_derived_from_catalog_and_entity():
    assert (
        naming.landing_folder("music", "user_listens") == "/Volumes/music/raw/landing/user_listens"
    )
    assert naming.bronze_table("music", "user_listens") == "music.bronze.user_listens"
    assert (
        naming.checkpoint_path("music", "user_listens", "user_listens")
        == "/Volumes/music/raw/checkpoints/bronze/user_listens/user_listens"
    )


@pytest.mark.parametrize("bad", ["<catalog_name>", "Music", "music.bronze", "", "a b"])
def test_names_reject_anything_but_plain_identifiers(bad):
    with pytest.raises(ValueError, match="lowercase identifier"):
        naming.bronze_table(bad, "x")
