"""Load a domain's YAML (yaml.safe_load only) and validate it against the schemas in schemas/.

The engines receive these objects, never raw dictionaries, so a config that loads here is one
they can run.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml
from jsonschema import Draft202012Validator

SCHEMAS_DIR = Path(__file__).resolve().parents[2] / "schemas"


class ConfigError(ValueError):
    """A domain file is missing, unreadable or doesn't match its schema."""


def load_yaml(path: Path) -> Any:
    try:
        return yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise ConfigError(f"{path}: file not found") from None
    except yaml.YAMLError as exc:
        raise ConfigError(f"{path}: not valid YAML: {exc}") from None


def validate(instance: Any, schema_file: str, ref: str | None = None, *, where: str) -> None:
    schema = load_yaml(SCHEMAS_DIR / schema_file)
    if ref:
        schema = {**schema, "$ref": ref}
    errors = sorted(Draft202012Validator(schema).iter_errors(instance), key=lambda e: list(e.path))
    if errors:
        details = "; ".join(f"{list(e.path) or '(top)'}: {e.message}" for e in errors)
        raise ConfigError(f"{where}: {details}")


@dataclass(frozen=True)
class ColumnSpec:
    """One bronze column: where its raw value comes from (a JSON path or a CSV/database column)."""

    name: str
    path: str | None = None
    column: str | None = None


@dataclass(frozen=True)
class BronzeConfig:
    entity: str
    source_type: str  # "file" | "database"
    source_system: str
    columns: tuple[ColumnSpec, ...]
    format: str | None = None  # "json" | "csv" (file sources)
    record_path: str | None = None  # JSON only; "$" = the body itself
    options: dict = field(default_factory=dict)
    extra_column: str | None = None
    landing_folders: tuple[str, ...] = ()
    fail_on_zero_records: bool = True
    required_paths: tuple[str, ...] = ()
    ignore_drift_under: tuple[str, ...] = ()
    source: dict = field(default_factory=dict)  # the raw source block (database settings)

    @property
    def folders(self) -> tuple[str, ...]:
        """Landing folders to read: the entity's own folder unless the config lists others."""
        return self.landing_folders or (self.entity,)

    @classmethod
    def from_dict(cls, d: dict) -> BronzeConfig:
        checks = d.get("checks") or {}
        source = d["source"]
        return cls(
            entity=d["entity"],
            source_type=source["type"],
            source_system=d["source_system"],
            columns=tuple(
                ColumnSpec(name=name, path=spec.get("path"), column=spec.get("column"))
                for name, spec in d["columns"].items()
            ),
            format=d.get("format"),
            record_path=d.get("record_path"),
            options=dict(d.get("options") or {}),
            extra_column=d.get("extra_column"),
            landing_folders=tuple(source.get("landing_folders") or ()),
            fail_on_zero_records=checks.get("fail_on_zero_records", True),
            required_paths=tuple(checks.get("required_paths") or ()),
            ignore_drift_under=tuple(checks.get("ignore_drift_under") or ()),
            source=dict(source),
        )


@dataclass(frozen=True)
class Domain:
    name: str
    catalog: str
    enabled: bool
    path: Path
    bronze: dict[str, BronzeConfig]


def load_domain(domains_dir: Path, name: str) -> Domain:
    """Load and validate domains/<name>/: domain.yaml and every bronze config."""
    root = Path(domains_dir) / name
    if not root.is_dir():
        raise ConfigError(f"domain {name!r} not found in {domains_dir}")

    meta = load_yaml(root / "domain.yaml")
    validate(meta, "domain.schema.yaml", "#/$defs/domain", where=f"{name}/domain.yaml")
    if meta["name"] != name:
        raise ConfigError(f"{name}/domain.yaml: name {meta['name']!r} must equal the folder name")

    bronze: dict[str, BronzeConfig] = {}
    for path in sorted((root / "bronze").glob("*.yaml")):
        raw = load_yaml(path)
        where = f"{name}/bronze/{path.name}"
        validate(raw, "bronze_config.schema.yaml", where=where)
        if raw["entity"] != path.stem:
            raise ConfigError(f"{where}: entity {raw['entity']!r} must equal the file name")
        bronze[raw["entity"]] = BronzeConfig.from_dict(raw)

    return Domain(
        name=name, catalog=meta["catalog"], enabled=meta["enabled"], path=root, bronze=bronze
    )
