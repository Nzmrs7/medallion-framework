# Medallion Framework

A reusable, config-driven lakehouse framework for Databricks: **landing → bronze → silver → gold**.

It takes files from any source that follows the [landing contract](LANDING_CONTRACT.md) (API payloads, CSV files, and later OLTP extracts) and turns them into validated, modelled tables. Adding a new source or entity means adding YAML and SQL, not writing new Python.

The first project using it is ListenBrainz listening data, extracted by the separate [music-data-platform](https://github.com/Nzmrs7/music-data-platform) repo.

| Phase | Status |
|---|---|
| Design ([docs/design.md](docs/design.md)) | ✅ Agreed |
| Repo structure, landing contract, example configs, config validation in CI | ✅ Done |
| Bronze engine (readers, flattener, `_extra`, drift checks) | ⏳ Next |
| Silver engine (ODCS contracts, casts, quarantine, MERGE, SCD2) | ⬜ |
| Gold runner (`.sql` files) + star schema + marts | ⬜ |
| Observability (`dq_results`, `schema_history`, dashboard) | ⬜ |
| Second source type (CSV) to prove reusability | ⬜ |

---

## Principles

1. **Config-driven up to silver; SQL files in gold.** Bronze and silver are generic engines that read YAML. Gold is plain `.sql` files run in order (dbt-like, without dbt).
2. **Only bronze knows the source format.** From silver onwards nothing knows where the data came from.
3. **Contracts at every boundary.** The [landing contract](LANDING_CONTRACT.md) between producers and the framework; an ODCS contract per silver table; contracts on the marts a dashboard reads.
4. **Landing is permanent.** Every layer can be rebuilt from landing.
5. **Additive changes flow, breaking changes stop.** New fields never break the pipeline; missing required fields or broken structure fail it loudly. Stale data is better than wrong data.
6. **Same name end to end.** One entity name for its landing folder, checkpoint, config and table.

**What makes it reusable**

> **New source** = files that follow the landing contract + a bronze config that meets an existing silver contract. Silver and gold untouched.
>
> **New entity** = a new silver contract + gold SQL.

---

## Architecture

```
 Producers (other repos/tools)           This framework
 ┌──────────────────────────┐            ┌─────────────────────────────────────────────┐
 │ music-data-platform (API)│──► landing ─►│ bronze ──► silver ──► gold ──► marts        │
 │ CSV file drop            │──► landing ─►│ (YAML)     (ODCS)     (.sql)                │
 │ (future) OLTP / CDC      │──► landing ─►│                                             │
 └──────────────────────────┘            └─────────────────────────────────────────────┘
```

| Layer | Driven by | Output |
|---|---|---|
| Bronze | `config/bronze/*.yaml` | One row per record, all strings, unmapped fields in `_extra`, lineage columns |
| Silver | `contracts/*.odcs.yaml` | Typed, validated, deduped tables; quarantine for bad rows; SCD2 for dimensions |
| Gold | `src/gold/sql/**/*.sql` | Star schema + marts, full rebuild each run |

Full details, decisions and trade-offs: **[docs/design.md](docs/design.md)**.

---

## Repository layout

```
medallion-framework/
├── LANDING_CONTRACT.md    the interface every producer follows
├── config/bronze/         one YAML per bronze entity: format, record path, column mapping
├── contracts/             one ODCS contract per silver table (and per dashboard-facing mart)
├── schemas/               JSON Schemas that validate the config files
├── framework/
│   ├── bronze/            readers (json, jsonl, csv, parquet), flattener, drift checks
│   ├── silver/            contract loader, named transforms, load types, quarantine, checks
│   └── gold/              SQL runner
├── src/
│   ├── notebooks/         thin Databricks entry points that call the framework
│   └── gold/sql/          01_dims, 02_facts, 03_marts, 99_checks
├── docs/design.md         the full design
└── tests/
```

## Naming conventions

| Level | Rule | Example |
|---|---|---|
| Catalog | Domain (+ environment) | `music` |
| Schema | Layer | `raw`, `bronze`, `silver`, `gold` |
| Bronze table | `<source>_<entity>` | `listenbrainz_user_listens` |
| Silver table | `<entity>`, plural, no source | `listens`, `artists` |
| Gold table | `<type>_<subject>`, singular | `dim_artist`, `fact_listen`, `mart_top_artists` |
| Columns | `snake_case`; `_` prefix for pipeline metadata; `_at` timestamps, `_date` dates, `is_` booleans, `_key` surrogate keys | `listened_at`, `_loaded_at`, `is_current`, `artist_key` |

## Configuration

All configuration is YAML:
- 2-space indentation, never tabs
- quote values that could be misread (`"NO"`, `"1.10"`, times)
- loaded only with `yaml.safe_load`

Every config file is validated in CI (`tests/test_configs.py`):
- bronze configs against [`schemas/bronze_config.schema.yaml`](schemas/bronze_config.schema.yaml)
- contracts for the fields and engine settings the silver engine needs

## Development

```bash
python -m venv .venv
source .venv/bin/activate          # Git Bash on Windows: source .venv/Scripts/activate
pip install -e ".[dev]"
pytest -q
ruff check . && ruff format --check .
```
