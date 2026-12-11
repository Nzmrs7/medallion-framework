# Medallion Framework

A reusable, config-driven lakehouse framework for Databricks: **landing → bronze → silver** (gold to follow).

Each **domain** is a folder of YAML: bronze configs that say where data comes from and how to flatten it, and [ODCS](https://bitol-io.github.io/open-data-contract-standard/) contracts that define the silver tables. Generic engines read that YAML and do the work. Adding a new source or table means adding YAML, not writing new Python.

| Domain | Source | Status |
|---|---|---|
| [`music`](domains/music/) | JSON files landed by [music-data-platform](https://github.com/Nzmrs7/music-data-platform) (ListenBrainz API) | Configs and contracts drafted |
| [`human_resource`](domains/human_resource/) | A database, read directly | **Placeholder only**, disabled; shows how a database source is configured |

| Phase | Status |
|---|---|
| Design ([docs/design.md](docs/design.md)) | ✅ Agreed |
| Repo layout, landing contract, domain configs, config validation in CI | ✅ Done |
| Bronze engine (JSON and CSV files) | ⏳ Next |
| Silver engine (ODCS contracts, casts, quarantine, merge, SCD2) | ⬜ |
| Database reader (for domains like `human_resource`) | ⬜ Later |
| Gold (SQL models; tool open, leaning dbt) | ⬜ Later |

---

## Principles

1. **Config-driven up to silver.** Bronze and silver are generic engines that read YAML.
2. **Only bronze knows the source.** Bronze maps every source to canonical column names; silver never knows where data came from.
3. **Contracts at every boundary.** The [landing contract](LANDING_CONTRACT.md) for file producers, an ODCS contract per silver table.
4. **Landing is permanent** for file sources, so bronze can always be rebuilt. Database sources can't be replayed, so their bronze tables are append-only history.
5. **Additive changes flow, breaking changes stop.** New fields go to `_extra`; missing required fields or broken structure fail loudly. Stale data is better than wrong data.
6. **The engine never mentions a domain.** `framework/` takes a domain folder and a catalog as inputs.

**What makes it reusable**

> **New source** = a bronze config that maps it onto an existing silver contract. Silver untouched.
>
> **New table** = a new silver contract (plus its bronze config).

---

## Layout

```
medallion-framework/
├── LANDING_CONTRACT.md        the interface every file producer follows
├── framework/                 ENGINE (generic)
│   ├── common/                config loading, naming, lineage
│   ├── bronze/                readers, flatten, checks, ingest (runs one entity)
│   └── silver/                contract, cast, quality, load, build (runs one table)
├── entrypoints/               where every run starts (Databricks, local, CI)
│   ├── run_bronze.py          --domain --catalog [--entity]
│   └── run_silver.py          --domain --catalog [--table]
├── domains/                   DEFINITIONS, one folder per domain
│   ├── music/
│   │   ├── domain.yaml        catalog, owner, enabled
│   │   ├── bronze/            user_listens.yaml, artists.yaml
│   │   └── silver/            listens.odcs.yaml, artists.odcs.yaml
│   └── human_resource/        placeholder: database source
│       ├── domain.yaml        enabled: false
│       ├── connections.yaml   connection names → secret names (never credentials)
│       ├── bronze/            employees.yaml (source type: database)
│       └── silver/            employees.odcs.yaml
├── schemas/                   JSON Schemas (in YAML) that validate every domain file
├── tests/                     mirrors framework/; tests/domains validates all YAML
└── docs/design.md             the full design
```

## Naming conventions

| Level | Rule | Example |
|---|---|---|
| Catalog | Domain (+ environment) | `music` |
| Schema | Layer | `raw`, `bronze`, `silver`, `gold` |
| Bronze table | The entity name = its landing folder = its config file | `user_listens` |
| Silver table | The entity, plural, no source | `listens`, `artists` |
| Columns | `snake_case`; `_` prefix for pipeline metadata; `_at` timestamps, `_date` dates, `is_` booleans | `listened_at`, `_ingested_at`, `is_current` |

## Bronze configs

A bronze config names its **source** and maps fields to **canonical column names**. Values are stored as strings; silver does the typing.

```yaml
entity: user_listens
source: {type: file}
format: json                     # json | csv
record_path: payload.listens     # JSON: where the records are, inside the landing envelope
source_system: listenbrainz_api
columns:
  listened_at:    {path: listened_at, format: epoch_seconds}
  recording_mbid: {path: [track_metadata.mbid_mapping.recording_mbid,
                          track_metadata.additional_info.recording_mbid]}   # first non-null
extra_column: _extra
```

| Mapping | For |
|---|---|
| `path` | A JSON path, or a list of paths (first non-null wins) |
| `column` | A CSV header or database column |
| `value` | A constant |
| `format` | How the source writes the value (e.g. `epoch_seconds`, `yyyy-MM-dd`), used by silver when casting |

A database source replaces `format` and `record_path` with `connection`, `table` and `mode` (`snapshot`, or `incremental` with a `watermark_column`). See [`domains/human_resource/bronze/employees.yaml`](domains/human_resource/bronze/employees.yaml).

## Silver contracts

Standard ODCS v3.1.0: columns, `logicalType`, `required`, `primaryKey` + `primaryKeyPosition`, `logicalTypeOptions` and quality rules. Engine settings go in `customProperties`: `source_tables`, `load_type` (`append` / `merge` / `scd2`), `order_by`, `transforms`, `scd2.tracked_columns` and `quality_actions`.

## Validation

All configuration is YAML (2-space indentation, values that could be misread are quoted), loaded only with `yaml.safe_load`. CI checks every domain:

- domain, connection and bronze files against the schemas in `schemas/`
- each bronze file name equals its entity, and database sources use a declared connection
- each contract has a primary key (positions 1, 2, 3…, all required), a valid load type, SCD2 tracked columns that exist, and quality actions for real rule ids
- each contract's sources are bronze tables of the same domain, and every silver column is produced by a bronze mapping or a transform
- **enabled** domains contain no `<placeholder>` values

## Development

```bash
python -m venv .venv
source .venv/bin/activate          # Git Bash on Windows: source .venv/Scripts/activate
pip install -e ".[dev]"
pytest -q
ruff check . && ruff format --check .
```
