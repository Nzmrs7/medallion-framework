"""Every config file must load safely and be valid before anything runs on Databricks."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from jsonschema import Draft202012Validator

ROOT = Path(__file__).resolve().parents[1]
BRONZE_CONFIGS = sorted((ROOT / "config" / "bronze").glob("*.yaml"))
CONTRACTS = sorted((ROOT / "contracts").glob("*.odcs.yaml"))
LOAD_TYPES = {"append", "merge", "scd2"}


def load(path: Path):
    return yaml.safe_load(path.read_text(encoding="utf-8"))


@pytest.fixture(scope="module")
def bronze_validator():
    schema = load(ROOT / "schemas" / "bronze_config.schema.yaml")
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema)


def test_there_is_something_to_validate():
    assert BRONZE_CONFIGS and CONTRACTS


@pytest.mark.parametrize("path", BRONZE_CONFIGS, ids=lambda p: p.name)
def test_bronze_config_is_valid(path, bronze_validator):
    config = load(path)
    errors = sorted(bronze_validator.iter_errors(config), key=lambda e: list(e.path))
    assert not errors, "\n".join(f"{list(e.path)}: {e.message}" for e in errors)
    assert config["entity"] == path.stem, "file name must equal the entity name"


def _custom(contract: dict) -> dict:
    return {p["property"]: p["value"] for p in contract.get("customProperties", [])}


@pytest.mark.parametrize("path", CONTRACTS, ids=lambda p: p.name)
def test_contract_has_what_the_silver_engine_needs(path):
    contract = load(path)
    assert contract["kind"] == "DataContract"
    assert str(contract["apiVersion"]).startswith("v3")
    assert isinstance(contract["version"], str), 'quote the version, e.g. "1.0.0"'

    (table,) = contract["schema"]
    columns = {p["name"] for p in table["properties"]}
    assert len(columns) == len(table["properties"]), "duplicate column names"

    settings = _custom(contract)
    for key in ("source_tables", "primary_key", "order_by", "load_type"):
        assert key in settings, f"customProperties is missing {key}"
    assert settings["load_type"] in LOAD_TYPES
    missing_keys = set(settings["primary_key"]) - columns
    assert not missing_keys, f"primary key columns not in schema: {missing_keys}"
    required = {p["name"] for p in table["properties"] if p.get("required")}
    assert set(settings["primary_key"]) <= required, "primary key columns must be required"
    unknown = set(settings.get("transforms", {})) - columns
    assert not unknown, f"transforms for columns not in schema: {unknown}"


@pytest.mark.parametrize("path", CONTRACTS, ids=lambda p: p.name)
def test_contract_sources_have_bronze_configs(path):
    entities = {load(p)["entity"] for p in BRONZE_CONFIGS}
    for source in _custom(load(path))["source_tables"]:
        schema, table = source.split(".")
        if schema == "bronze":
            assert table in entities, f"{source} has no config/bronze/{table}.yaml"
