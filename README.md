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
| Bronze engine (JSON and CSV files) + `run_bronze` entry point | ✅ Done |
| Silver engine (ODCS contracts, transforms + casts, quality warnings, merge, SCD2) | ⏳ Next |
| Database reader (for domains like `human_resource`) | ⬜ Later |
| Gold (SQL models; tool open, leaning dbt) | ⬜ Later |

---

## Principles

1. **Config-driven up to silver.** Bronze and silver are generic engines that read YAML.
2. **Bronze is raw.** Bronze copies each source field, as-is, into its own string column: no casting, no formats, no choosing between fields. Silver does all interpretation, as declared in its contract.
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
│   │   ├── job.yml            Databricks job: bronze → silver → gold job, started by the ready marker
│   │   ├── bronze/            user_listens.yaml, artists.yaml
│   │   └── silver/            listens.odcs.yaml, artists.odcs.yaml
│   └── human_resource/        placeholder: database source
│       ├── domain.yaml        enabled: false
│       ├── connections.yaml   connection names → secret names (never credentials)
│       ├── bronze/            employees.yaml (source type: database)
│       └── silver/            employees.odcs.yaml
├── databricks.yml             Databricks Asset Bundle: deploys code + every domains/*/job.yml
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

A bronze config says **where the data is** and **which fields to copy**. Each field goes into its own string column exactly as the source wrote it (arrays and objects as JSON strings). Nothing is cast or combined.

```yaml
entity: user_listens             # also the landing folder and the bronze table name
source: {type: file}
format: json                     # how to read the file: json | csv
record_path: payload.listens     # JSON: where the records are, inside the landing envelope
source_system: listenbrainz_api
columns:
  listened_at:              {path: listened_at}                                   # e.g. "1771414109"
  mapped_recording_mbid:    {path: track_metadata.mbid_mapping.recording_mbid}
  submitted_recording_mbid: {path: track_metadata.additional_info.recording_mbid}
extra_column: _extra             # every field not listed is kept here
```

| Mapping | For |
|---|---|
| `path` | A JSON path |
| `column` | A CSV header or database column |

A database source replaces `format` and `record_path` with `connection`, `table` and `mode` (`snapshot`, or `incremental` with a `watermark_column`). See [`domains/human_resource/bronze/employees.yaml`](domains/human_resource/bronze/employees.yaml).

## Running bronze

```bash
# On Databricks (job task): new files only, via Auto Loader → <catalog>.bronze.<entity> (Delta)
python entrypoints/run_bronze.py --domain music

# Locally: every file under a landing folder → Parquet (no checkpoint: reruns read everything)
python entrypoints/run_bronze.py --domain music --mode batch \
    --landing-root tests/fixtures/music/landing --output /tmp/bronze

# One entity only
python entrypoints/run_bronze.py --domain music --entity user_listens
```

What a run does, per entity:
1. **Find files**: Auto Loader on Databricks (a checkpoint per landing folder remembers what's done), or every file in batch mode.
2. **Unwrap and explode** (JSON): `_meta` becomes lineage, `record_path` inside `payload` gives one row per record.
3. **Copy fields raw**: each mapped path or column becomes a string column; everything unmapped goes to `_extra` as JSON.
4. **Check structure**: a file with no records, or a required path missing in every record of a file, fails the run, naming the file. Nothing from that batch is written, and on Databricks the checkpoint doesn't move, so the files are read again after the config is fixed.
5. **Append** with the lineage columns: `source_system`, `_source_file`, `_run_id`, `_page`, `_record_index`, `_extracted_at`, `_ingested_at`.

## Deploying to Databricks

The bronze job starts when a **ready marker** lands in `/Volumes/<catalog>/raw/landing/_ready/` ([landing contract §6](LANDING_CONTRACT.md#6-ready-marker)). The producer writes one marker after each complete delivery. The trigger watches only `_ready/` because file-arrival triggers stop working on folders with more than 10,000 files, and landing keeps every file.

**Deploying happens in GitHub Actions** (`.github/workflows/deploy.yml`): every push to `main` creates the `_ready/` folder if needed, validates the bundle and deploys the jobs.

It signs in as the `github-deploy` **service principal** with OAuth M2M: its client ID and OAuth secret are exchanged for a Databricks token that lasts an hour, and jobs then run as that service principal. (GitHub OIDC, with no stored secret at all, needs account-level federation policies, which Databricks Free Edition doesn't offer.) Repository settings: secrets `DATABRICKS_HOST` and `DATABRICKS_CLIENT_SECRET`; variables `DATABRICKS_CLIENT_ID` (the service principal's application ID) and `ALERT_EMAIL` (who gets failure emails).

The first run starts with the next ready marker and loads everything already in landing. To run it earlier, click **Run now** on `music-medallion` in Databricks. The job runs bronze, then silver (only if bronze succeeded).

A run with nothing new finishes quickly: Auto Loader decides which files are new, so an extra marker never loads anything twice.

## Silver contracts

Standard ODCS v3.1.0: columns, `logicalType`, `required`, `primaryKey` + `primaryKeyPosition`, `logicalTypeOptions` and quality rules. Engine settings go in `customProperties`: `source_tables`, `load_type` (`append` / `merge` / `scd2`), `order_by`, `transforms` and `scd2.tracked_columns`. Quality rule failures are **warnings**: rows are still loaded, and the failures are recorded.

`transforms` is where raw bronze strings are interpreted, e.g. `listened_at: epoch_seconds(listened_at)` or `recording_mbid: coalesce(mapped_recording_mbid, submitted_recording_mbid)`. A column without a transform is a plain cast of the bronze column with the same name; arrays and objects are parsed from their JSON text, typed by the column's ODCS `items` / `properties`.

| Transform | Does |
|---|---|
| `coalesce(a, b, …)` | first non-null, each cast to the column's type |
| `epoch_seconds(x)` | `"1771414109"` → timestamp |
| `seconds_to_ms(x)` | `"215.5"` seconds → `215500` |
| `json_array(x)` | JSON array text → typed array |
| `mbid_source(mapped, submitted)` | `mbid_mapping`, `submitted` or null |
| `to_date(x, 'fmt')`, `to_timestamp(x, 'fmt')` | text in a given format → date / timestamp |

Every cast is a `try_` cast (Databricks runs with ANSI mode on), so a bad value becomes null and is reported, never a failed run. A typo or unknown function fails when the contract is loaded (and in CI).

## Running silver

```bash
# On Databricks (job task after bronze): new bronze rows → <catalog>.silver.<table> (Delta)
python entrypoints/run_silver.py --domain music

# Locally: bronze Parquet from run_bronze --mode batch → silver Parquet (whole table rebuilt)
python entrypoints/run_silver.py --domain music --mode local --bronze-root /tmp/bronze --output /tmp/silver
```

Per table:
1. **Read new bronze rows**: after the `_ingested_at` recorded in `<catalog>.raw.silver_progress`, up to the newest row present at the start.
2. **Transform and cast** each column as the contract says.
3. **Check rows** (warn only): `cast_failed` (value present, unreadable), `required`, `minimum`/`maximum`. Rows with a null primary key are skipped (`primary_key_null`), because they can't be merged.
4. **Load**: `append`; `merge` (newest row per key by `order_by`; a stored row is replaced only by a newer one); `scd2` (a change in a tracked column closes the current version and opens a new one, `valid_from` / `valid_to` / `is_current`; other columns overwrite the current version).
5. **Check the table**: the contract's `quality` rules, e.g. `rowCount > 0`.
6. **Record** every check in `<catalog>.raw.dq_results` (status `pass` / `warn`), then the progress.

Every load is safe to repeat, so a failed run is just run again. Silver keeps the lineage columns (`_source_file`, `_run_id`, `_page`, `_record_index`, `_extracted_at`, `_ingested_at`), so any silver row traces back to its landing file.

```sql
-- warnings from the latest runs
SELECT * FROM music.raw.dq_results WHERE status = 'warn' ORDER BY checked_at DESC;
```

## Validation

All configuration is YAML (2-space indentation, values that could be misread are quoted), loaded only with `yaml.safe_load`. CI checks every domain:

- domain, connection and bronze files against the schemas in `schemas/`
- each bronze file name equals its entity, and database sources use a declared connection
- each contract has a primary key (positions 1, 2, 3…, all required), a valid load type, SCD2 tracked columns that exist
- each contract's sources are bronze tables of the same domain, every silver column is produced by a bronze column or a transform, and every transform only uses columns bronze has
- **enabled** domains contain no `<placeholder>` values
- each `job.yml` runs bronze then silver for its own domain (optionally followed by a `gold` task that starts the domain's gold job), and its file-arrival trigger watches that domain's `landing/_ready/`

## Development

```bash
python -m venv .venv
source .venv/bin/activate          # Git Bash on Windows: source .venv/Scripts/activate
pip install -e ".[dev,spark]"   # spark: local PySpark for the engine tests (also needs Java)
pytest -q
ruff check . && ruff format --check .
```
