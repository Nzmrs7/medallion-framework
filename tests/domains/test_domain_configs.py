"""Every domain's YAML must load safely and be valid before anything runs on Databricks."""

from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml
from jsonschema import Draft202012Validator

ROOT = Path(__file__).resolve().parents[2]
DOMAINS = sorted(p for p in (ROOT / "domains").iterdir() if p.is_dir())
BRONZE = sorted(p for d in DOMAINS for p in (d / "bronze").glob("*.yaml"))
CONTRACTS = sorted(p for d in DOMAINS for p in (d / "silver").glob("*.odcs.yaml"))
LOAD_TYPES = {"append", "merge", "scd2"}
QUALITY_ACTIONS = {"fail", "warn", "quarantine"}
PLACEHOLDER = re.compile(r"<[^>]+>")


def load(path: Path):
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def schema(name: str) -> dict:
    s = load(ROOT / "schemas" / name)
    Draft202012Validator.check_schema(s)
    return s


def validate(instance, s) -> None:
    errors = sorted(Draft202012Validator(s).iter_errors(instance), key=lambda e: list(e.path))
    assert not errors, "\n".join(f"{list(e.path)}: {e.message}" for e in errors)


def custom(contract: dict) -> dict:
    return {p["property"]: p["value"] for p in contract.get("customProperties", [])}


def domain_of(path: Path) -> Path:
    return path.parents[1]


def test_every_domain_has_something_to_validate():
    assert DOMAINS and BRONZE and CONTRACTS
    for d in DOMAINS:
        assert (d / "domain.yaml").exists(), f"{d.name} has no domain.yaml"


# ---------- domain.yaml / connections.yaml ----------


@pytest.mark.parametrize("domain", DOMAINS, ids=lambda p: p.name)
def test_domain_file_is_valid(domain):
    s = schema("domain.schema.yaml")
    config = load(domain / "domain.yaml")
    validate(config, {**s, "$ref": "#/$defs/domain"})
    assert config["name"] == domain.name, "domain.yaml name must equal the folder name"


@pytest.mark.parametrize("domain", DOMAINS, ids=lambda p: p.name)
def test_connections_file_is_valid(domain):
    path = domain / "connections.yaml"
    if path.exists():
        s = schema("domain.schema.yaml")
        validate(load(path), {**s, "$ref": "#/$defs/connections"})


@pytest.mark.parametrize("domain", DOMAINS, ids=lambda p: p.name)
def test_enabled_domains_have_no_placeholders(domain):
    if not load(domain / "domain.yaml")["enabled"]:
        pytest.skip("disabled: placeholders allowed")
    for path in domain.rglob("*.yaml"):
        found = PLACEHOLDER.findall(path.read_text(encoding="utf-8"))
        assert not found, f"{path.relative_to(ROOT)} still has placeholders: {found}"


# ---------- bronze ----------


@pytest.mark.parametrize("path", BRONZE, ids=lambda p: f"{p.parents[1].name}/{p.name}")
def test_bronze_config_is_valid(path):
    config = load(path)
    validate(config, schema("bronze_config.schema.yaml"))
    assert config["entity"] == path.stem, "file name must equal the entity name"


@pytest.mark.parametrize("path", BRONZE, ids=lambda p: f"{p.parents[1].name}/{p.name}")
def test_database_sources_use_a_declared_connection(path):
    config = load(path)
    if config["source"]["type"] != "database":
        pytest.skip("not a database source")
    connections = domain_of(path) / "connections.yaml"
    assert connections.exists(), "database sources need a connections.yaml in their domain"
    assert config["source"]["connection"] in load(connections)["connections"]


# ---------- silver contracts ----------


@pytest.mark.parametrize("path", CONTRACTS, ids=lambda p: f"{p.parents[1].name}/{p.name}")
def test_contract_has_what_the_silver_engine_needs(path):
    contract = load(path)
    assert contract["kind"] == "DataContract"
    assert str(contract["apiVersion"]).startswith("v3")
    assert isinstance(contract["version"], str), 'quote the version, e.g. "1.0.0"'

    (table,) = contract["schema"]
    props = table["properties"]
    columns = [p["name"] for p in props]
    assert len(columns) == len(set(columns)), "duplicate column names"

    key = sorted((p["primaryKeyPosition"], p) for p in props if p.get("primaryKey"))
    assert key, "the contract needs a primary key (primaryKey: true)"
    assert [pos for pos, _ in key] == list(range(1, len(key) + 1)), (
        "primaryKeyPosition must run 1, 2, 3, ..."
    )
    assert all(p.get("required") for _, p in key), "primary key columns must be required"

    settings = custom(contract)
    for name in ("source_tables", "load_type", "order_by"):
        assert name in settings, f"customProperties is missing {name}"
    assert settings["load_type"] in LOAD_TYPES
    if settings["load_type"] == "scd2":
        tracked = set(settings.get("scd2", {}).get("tracked_columns", []))
        assert tracked, "scd2 needs scd2.tracked_columns"
        assert tracked <= set(columns), f"tracked columns not in schema: {tracked - set(columns)}"

    unknown = set(settings.get("transforms", {})) - set(columns)
    assert not unknown, f"transforms for columns not in schema: {unknown}"

    rule_ids = {q["id"] for q in table.get("quality", []) if "id" in q}
    for p in props:
        rule_ids |= {q["id"] for q in p.get("quality", []) if "id" in q}
    actions = settings.get("quality_actions", {})
    assert set(actions) <= rule_ids, f"quality_actions for unknown rules: {set(actions) - rule_ids}"
    assert set(actions.values()) <= QUALITY_ACTIONS


@pytest.mark.parametrize("path", CONTRACTS, ids=lambda p: f"{p.parents[1].name}/{p.name}")
def test_contract_sources_are_bronze_tables_of_the_same_domain(path):
    entities = {load(p)["entity"] for p in (domain_of(path) / "bronze").glob("*.yaml")}
    for source in custom(load(path))["source_tables"]:
        layer, table = source.split(".")
        assert layer == "bronze", f"{source}: silver reads from bronze"
        assert table in entities, f"{source} has no bronze config in {domain_of(path).name}"


@pytest.mark.parametrize("path", CONTRACTS, ids=lambda p: f"{p.parents[1].name}/{p.name}")
def test_contract_columns_come_from_bronze_or_a_transform(path):
    """Every silver column must be produced: mapped in a source bronze config, built by a
    named transform, or one the engine adds itself."""
    contract = load(path)
    settings = custom(contract)
    produced = {"source_system"} | set(settings.get("transforms", {}))
    for source in settings["source_tables"]:
        bronze = load(domain_of(path) / "bronze" / f"{source.split('.')[1]}.yaml")
        produced |= set(bronze["columns"])
    (table,) = contract["schema"]
    missing = {p["name"] for p in table["properties"]} - produced
    assert not missing, f"columns nothing produces: {missing}"


@pytest.mark.parametrize("path", CONTRACTS, ids=lambda p: f"{p.parents[1].name}/{p.name}")
def test_contract_loads_in_the_silver_engine(path):
    """Types, transforms (known functions, right number of arguments) and quality rules."""
    from framework.silver.contract import load_contract

    load_contract(path)


def _transform_inputs(expression: str) -> set[str]:
    """Column names used by a transform like coalesce(a, seconds_to_ms(b)): every identifier
    that isn't a function name, ignoring quoted arguments such as date formats."""
    unquoted = re.sub(r"'[^']*'", "", expression)
    return set(re.findall(r"\b([a-z_][a-z0-9_]*)\b(?!\s*\()", unquoted))


@pytest.mark.parametrize("path", CONTRACTS, ids=lambda p: f"{p.parents[1].name}/{p.name}")
def test_transforms_only_use_bronze_columns(path):
    settings = custom(load(path))
    bronze_columns: set[str] = set()
    for source in settings["source_tables"]:
        bronze = load(domain_of(path) / "bronze" / f"{source.split('.')[1]}.yaml")
        bronze_columns |= set(bronze["columns"])
    for column, expression in settings.get("transforms", {}).items():
        unknown = _transform_inputs(expression) - bronze_columns
        assert not unknown, f"{column}: {expression!r} uses columns bronze doesn't have: {unknown}"


JOBS = sorted(d / "job.yml" for d in DOMAINS if (d / "job.yml").exists())


def test_bundle_includes_domain_jobs():
    bundle = load(ROOT / "databricks.yml")
    assert "domains/*/job.yml" in bundle["include"]
    for target in bundle["targets"].values():  # development mode pauses every trigger
        assert target.get("mode") != "development"


@pytest.mark.parametrize("path", JOBS, ids=lambda p: p.parent.name)
def test_job_runs_bronze_then_silver_then_optional_gold_on_ready_marker(path):
    domain_dir = path.parent
    domain = load(domain_dir / "domain.yaml")
    (job,) = load(path)["resources"]["jobs"].values()

    trigger = job["trigger"]
    assert trigger["pause_status"] == "UNPAUSED"
    assert trigger["file_arrival"]["url"] == f"/Volumes/{domain['catalog']}/raw/landing/_ready/"
    assert job["max_concurrent_runs"] == 1
    assert job["tags"]["domain"] == domain_dir.name

    env_keys = {e["environment_key"] for e in job["environments"]}
    tasks = {t["task_key"]: t for t in job["tasks"]}
    assert {"bronze", "silver"} <= set(tasks) <= {"bronze", "silver", "gold"}
    assert [d["task_key"] for d in tasks["silver"]["depends_on"]] == ["bronze"]
    if "gold" in tasks:  # optional: starts the domain's gold job (another repo) after silver
        gold = tasks.pop("gold")
        assert [d["task_key"] for d in gold["depends_on"]] == ["silver"]
        assert gold["run_job_task"]["job_id"].startswith("${var.")
    for name, task in tasks.items():
        script = (domain_dir / task["spark_python_task"]["python_file"]).resolve()
        assert script == ROOT / "entrypoints" / f"run_{name}.py"
        params = task["spark_python_task"]["parameters"]
        assert params[params.index("--domain") + 1] == domain_dir.name
        assert task["environment_key"] in env_keys


def test_enabled_domains_have_a_job():
    for d in DOMAINS:
        if load(d / "domain.yaml").get("enabled", True):
            assert (d / "job.yml").exists(), f"{d.name}: enabled domain without job.yml"
