# Music Data Platform v2: Framework Design

Status: **agreed design, not yet built**. This replaces the per-entity, hand-written pipeline (v1) with a reusable, config-driven framework, split into an **extraction repo** (sources → landing) and a **medallion framework repo** (landing → bronze → silver → gold). See §13.

---

## 1. Goal and principles

**Goal:** a reusable lakehouse framework. Adding a new source or entity should mean adding configuration (YAML) and gold SQL, not writing new Python.

**Principles**

1. **Config-driven up to silver; SQL in gold.** Extract, bronze and silver are run by generic engines that read YAML. Gold is SQL models; the tool is open (see §18), with dbt the leading option. Bronze and silver are built first.
2. **Only extract and bronze know the source.** Everything up to and including bronze is source-specific (API, CSV, …). From silver onwards nothing knows where the data came from.
3. **Bronze → silver contract.** Every bronze table feeding the same entity outputs the same shape. Silver enforces an ODCS contract per entity.
4. **Landing is permanent.** Raw API responses are never changed or deleted. Every downstream layer can be rebuilt from landing.
5. **Additive changes flow, breaking changes stop.** New fields never break the pipeline; missing required fields or broken structure fail it loudly.
6. **Stale data is better than wrong data.** A failed run is preferred over loading data that is silently wrong.
7. **Same name end to end.** One entity name is used for its landing folder, checkpoint, config file and table, so the engines derive paths from the name.

**The rules that define reusability**

> **New source** = extract/landing setup + a bronze config that meets an existing contract. Silver and gold untouched.
>
> **New entity** = new contract + gold SQL.

---

## 2. Architecture

```
        SOURCE-SPECIFIC (YAML)              │        SOURCE-AGNOSTIC
                                            │
 API ──► extractor ──► landing (json) ──► bronze ┤
 CSV ──► file drop ──► landing (csv) ──► bronze ┼──► silver ──► gold ──► marts / dashboard
                                            │   (ODCS)     (.sql)
                                            │
                          contract ─────────┘
```

| Layer | Driven by | Output |
|---|---|---|
| Extract | `config/sources/*.yaml` | Raw files in landing |
| Landing | (no config) | Permanent raw files, Unity Catalog volume |
| Bronze | `config/bronze/*.yaml` | Flattened rows, all strings, one row per record |
| Silver | `contracts/*.odcs.yaml` | Typed, validated, deduped tables; SCD2 for dimensions |
| Gold | `src/gold/sql/**/*.sql` | Star schema + marts |

---

## 3. Sources

### In scope (API, daily, `music` catalog)

| Entity | Endpoint | Purpose |
|---|---|---|
| `listenbrainz_users` | `/1/stats/sitewide/artists` → `/1/stats/artist/{mbid}/listeners` | Builds a stable user panel from the top listeners of the top artists (spread across genres, not one person's taste) |
| `listenbrainz_user_listens` | `/1/user/{user_name}/listens` | Individual listens, one row per song played |
| `listenbrainz_artists` | `/1/metadata/artist/` | Artist attributes and tags (feeds the SCD2 artist dimension) |

### Later

- **CSV sources**, e.g. a personal streaming-history export (check its real format first).

### Privacy

Usernames are public on ListenBrainz but belong to real people. Silver keeps `user_name` for deduplication; gold uses a hashed user key, and nothing per-user is published unaggregated.

---

## 4. Naming conventions

Unity Catalog levels: **catalog → schema → table** ("schema" = "database").

| Level | Rule | Examples |
|---|---|---|
| Catalog | Domain (+ environment) | `music` (or `music_dev` / `music_prod`) |
| Schema | Layer | `raw` (volumes only), `bronze`, `silver`, `gold` |
| Bronze table | `<source>_<entity>`: source-shaped | `listenbrainz_user_listens`, `listenbrainz_artists` |
| Silver table | `<entity>`: conformed, no source, **plural** | `listens`, `artists`, `users`, `artist_tags` |
| Gold table | `<type>_<subject>`, **singular** | `dim_artist`, `fact_listen`, `bridge_artist_genre`, `mart_top_artists` |

The catalog is named after the domain, not the source, because the source has already changed three times (Spotify → Last.fm → ListenBrainz).

**One name everywhere (bronze entity):**

```
landing folder   /Volumes/music/raw/landing/listenbrainz_user_listens/
checkpoint       /Volumes/music/raw/checkpoints/bronze/listenbrainz_user_listens/
source config    config/sources/listenbrainz_user_listens.yaml
bronze config    config/bronze/listenbrainz_user_listens.yaml
bronze table     music.bronze.listenbrainz_user_listens
```

**Columns**

| Rule | Examples |
|---|---|
| lowercase `snake_case` | `artist_name` |
| `_` prefix = pipeline metadata | `_run_id`, `_source_file`, `_loaded_at`, `_extra` |
| Timestamps `_at`, dates `_date` | `listened_at`, `listen_date` |
| Booleans `is_` / `has_` | `is_current` |
| Surrogate keys `_key`, natural IDs keep their name | `artist_key` vs `artist_mbid` |
| Counts `_count` | `listen_count` |
| SCD2 columns are always | `valid_from`, `valid_to`, `is_current` |
| Source column on conformed data | `source_system` (`listenbrainz_api`, `spotify_csv`) |

---

## 5. Unity Catalog layout

```
music
├── raw                                   volumes + framework tables
│   ├── landing/                          volume: raw files (permanent)
│   ├── checkpoints/                      volume: Auto Loader progress
│   ├── state/watermarks.json             volume: extractor watermarks
│   ├── dq_results                        table: every check result, every run
│   └── schema_history                    table: JSON paths seen per entity
├── bronze
│   ├── listenbrainz_user_listens
│   ├── listenbrainz_artists
│   └── listenbrainz_users
├── silver
│   ├── listens                           merge
│   ├── artists                           SCD2
│   ├── artist_tags
│   └── users
└── gold
    ├── dim_date, dim_artist, dim_genre, dim_user
    ├── bridge_artist_genre
    ├── fact_listen
    └── mart_top_artists, mart_genre_share, mart_daily_listens, ...
```

There is **no separate raw table**: landing files already hold the original payloads, and bronze is rebuilt from them when needed.

---

## 6. Extract (extraction repo)

### What stays from v1

The HTTP client (retries with backoff and jitter, rate-limit headers with proactive pause and exact 429 wait, 204 handling, non-JSON 200 detection, User-Agent), the atomic state store, the landing writer with its `_meta` envelope, and the upload outbox.

### Source config (YAML)

```yaml
entity: listenbrainz_user_listens
type: api                      # api | file (file = dropped into landing by other means)
endpoint: /1/user/{user_name}/listens
fan_out:
  over: users.tracked          # one request series per tracked user
  param: user_name
pagination:
  type: timestamp              # none | offset | timestamp | batch
  param: max_ts
  field: listened_at
  page_size: 1000
incremental:
  watermark_field: listened_at
  overlap_seconds: 3600
record_path: payload.listens
limits:
  max_pages_per_run: 10
```

### Pagination strategies (written once in Python)

| Type | How | Used by |
|---|---|---|
| `none` | One request | Listening activity, era activity |
| `offset` | `count` + `offset` | Ranked lists (none extracted today) |
| `timestamp` | `max_ts` backwards, newest first | User listens |
| `batch` | Groups of IDs per request | Artist metadata (50 MBIDs per call) |

### Incremental behaviour (user listens)

- First run backfills a window (default 30 days); later runs stop at the watermark minus an overlap (default 1 hour) to catch late listens.
- A per-run page cap; if hit, the unfinished range is saved as a gap and finished next run.
- A user that returns 404 is recorded as missing and skipped.
- Delivery is at-least-once; silver deduplicates.

### Landing file format

```
/Volumes/music/raw/landing/<entity>/ingest_date=YYYY-MM-DD/<run_id>_<page>.json
{"_meta": {"run_id", "entity", "page", "extracted_at"}, "payload": <raw API response>}
```

Rules: **never modify or delete landing files.** File names are unique per run.

---

## 7. Bronze

### Job

Turn landing files into **one row per business record** (one per listen, one per artist), **all columns as strings**, with lineage. Bronze is **permissive**: it accepts additive changes and fails only on broken structure.

### How files are picked up: Auto Loader

- `cloudFiles` reads each landing folder; the **checkpoint** records every file already ingested, so each file is processed exactly once.
- `trigger(availableNow=True)`: process all new files, then stop (batch-style).
- Read as text (`wholetext`), no schema inference: the YAML config defines the columns.
- Files stay in landing (no archive); the checkpoint is the record of what's done.
- Rebuild = new checkpoint path + drop the bronze table, done together as one documented step.

### Scope: files only, JSON or CSV (decided 11 Dec 2026)

Bronze reads **only files in the landing volume**, in two formats: `json` and `csv`. Streams (Kafka), databases (JDBC/ODBC, CDC) and other file formats (JSONL, Parquet) are out of scope for now. They would be added later as new `format` values or readers, without changing silver.

Auto Loader is the **reader** for files (an engine detail), not something configs mention.

### Bronze is raw (decided 11 Dec 2026)

Bronze copies each source field, as-is, into its own **string** column: **no casting, no value formats, no choosing between fields** (no "first non-null" fallbacks). Arrays and objects are kept as JSON strings (e.g. artist tags stay one raw JSON column in `artists`). Silver's contract declares all interpretation in `transforms`.

### Where file sources are read from (decided 11 Dec 2026)

The location is derived, not written in the bronze config:

```
/Volumes/<catalog>/raw/landing/<entity>/
          │                     └── entity, from the bronze config's file name (e.g. user_listens)
          └── catalog, from domains/<domain>/domain.yaml (e.g. music)

→ /Volumes/music/raw/landing/user_listens/   (Auto Loader reads every ingest_date=…/ below it)
```

`framework/common/naming.py` builds it. Only if a folder name differs from the entity does the config say so, with `source.landing_folders`.

### Bronze config (YAML)

**JSON** (one landing file = one API page, wrapped in the landing envelope):

```yaml
entity: user_listens                  # = landing folder = bronze table name
source: {type: file}
format: json                          # how to read the file
record_path: payload.listens          # relative to the body inside the landing envelope
source_system: listenbrainz_api
columns:                              # column name → JSON path, copied as a string
  user_name:                {path: user_name}
  listened_at:              {path: listened_at}
  mapped_recording_mbid:    {path: track_metadata.mbid_mapping.recording_mbid}
  submitted_recording_mbid: {path: track_metadata.additional_info.recording_mbid}
extra_column: _extra                  # every unmapped field lands here
checks:
  required_paths: [user_name, listened_at, recording_msid]
  ignore_drift_under: [track_metadata.additional_info]
```

**CSV** (one landing file = many rows):

```yaml
entity: <entity>
source: {type: file}
format: csv
options: {header: true, delimiter: ",", encoding: UTF-8}
source_system: <system>
columns:
  listened_at: {column: "End Time"}
  artist_name: {column: "Artist Name"}
```

Column mapping options: `path` (JSON path) or `column` (CSV header or database column). Nothing else.

### What `format` changes

| Step | `json` | `csv` |
|---|---|---|
| Read | Auto Loader, one file = one API page | Auto Loader, one file = many rows |
| Unwrap | Strip the landing envelope (`_meta` → lineage, `payload` → body) | Nothing to unwrap |
| Explode | `record_path` → one row per record | Already one row per record |
| Map | `path:` (JSON paths, with fallbacks) | `column:` (header names) |
| `_extra` | Unmapped JSON fields | Unmapped CSV columns |
| Lineage | file, `run_id`, page, record index | file, row number |

### Engine steps

1. **Read** new files from the entity's landing folder (Auto Loader, checkpoint per entity).
2. **Decode** by `format` (JSON parse / CSV parse with the configured options).
3. **Unwrap** the landing envelope (JSON): `_meta` becomes lineage, `payload` becomes the body.
4. **Explode** `record_path` (JSON) → one row per business record.
5. **Map** each configured column to a **string** under its canonical name (arrays/objects as JSON strings).
6. **Extra:** every unmapped field → `_extra`.
7. **Lineage:** `_source_file`, `_run_id`, `_page` / `_row_number`, `_record_index`, `_extracted_at`, `_ingested_at`, `source_system`.
8. **Check** (below), then **append** to `bronze.<entity>`.

Steps 3–8 are shared; only decoding differs by format.

### Bronze design decisions

| # | Decision | Status |
|---|---|---|
| B1 | Bronze column names are chosen in the config (readable names, one per source field) | Decided |
| B2 | No fallbacks in bronze: each source field gets its own column; silver combines them (e.g. `coalesce`) | **Decided:** bronze is raw |
| B3 | No value formats or casting in bronze: silver interprets raw strings via contract `transforms` (e.g. `epoch_seconds(listened_at)`, `to_date(hire_date, 'yyyy-MM-dd')`) | **Decided:** bronze is raw |
| B4 | Nested lists stay raw JSON columns (artist tags in `artists`); no extra bronze tables for them | **Decided** |
| B5 | Append-only; columns added to a config are added to the table (older rows null until a rebuild from landing) | Decided |

Consequence to remember: because value formats now live in silver contracts, two sources feeding one silver table must either write values the same way, or the contract's transforms must handle both. Revisit if a second source for the same table appears.

### Implementation notes (bronze, as built)

- **Checkpoint per landing folder**: `/Volumes/<catalog>/raw/checkpoints/bronze/<entity>/<folder>/`; one Auto Loader stream per folder, `availableNow`, `foreachBatch` → checks → Delta append (`mergeSchema` on, so new config columns are added).
- **A failed check writes nothing** from that batch, and the checkpoint doesn't move: the same files are read again after the config is fixed.
- **No caching** (`persist`/`localCheckpoint`): serverless compute doesn't support it, so JSON is parsed twice (checks, then rows).
- **CSV** files are found by Auto Loader, then re-read one by one by path and combined by column name, so files with different column orders still line up.
- **Batch mode** (local) reads every file each time and writes Parquet: for development and tests only.
- **Lineage columns are typed** (`_page`, `_record_index` int; `_extracted_at`, `_ingested_at` timestamp); all source fields stay strings.

### Bronze checks

| Check | Result |
|---|---|
| Non-empty file yields 0 records from `record_path` (structure changed) | **Fail** |
| Field inventory: JSON paths seen vs `raw.schema_history` | New paths **logged** (not an error); missing paths **warned** |
| Every row has lineage metadata | **Fail** if not |

`track_metadata.additional_info` is free-form, scrobbler-supplied data: new or missing keys there are normal and are not treated as drift.

---

## 8. Silver

### Job

Turn bronze strings into typed, validated, deduplicated, conformed tables. Silver knows entities, never sources.

### Contract: ODCS (one per silver table)

The Open Data Contract Standard (ODCS) describes a dataset regardless of its source. It's YAML and covers schema, quality rules, SLAs and more. ODCS is a format, not an engine: our silver engine reads the contract and enforces it. Engine-specific settings go in `customProperties`.

```yaml
apiVersion: v3.1.0
kind: DataContract
id: music-silver-listens
version: "1.0.0"
status: active
schema:
  - name: listens
    properties:
      - name: user_name
        logicalType: string
        required: true
      - name: listened_at
        logicalType: timestamp
        required: true
      - name: recording_msid
        logicalType: string
        required: true
      - name: artist_name
        logicalType: string
        required: true
      - name: release_name
        logicalType: string
        required: false
      - name: recording_mbid
        logicalType: string
        required: false
customProperties:
  - property: source_tables
    value: [bronze.listenbrainz_user_listens]
  - property: primary_key
    value: [user_name, listened_at, recording_msid]
  - property: order_by
    value: [_loaded_at]
  - property: load_type
    value: merge               # append | merge | scd2
  - property: transforms
    value:
      listened_at: epoch_seconds
      recording_mbid: coalesce(mapped_recording_mbid, submitted_recording_mbid)
```

### Named transforms (registry, written once in Python)

Plain casts can't handle everything. Examples:

| Transform | Why |
|---|---|
| `epoch_seconds` | `"1771414109"` cast straight to timestamp gives null; must go string → long → timestamp |
| `json_array` | Arrays stored as JSON strings in bronze |
| `coalesce(a, b)` | Best MBID: ListenBrainz's own match first, client-submitted second (with `mbid_source` recording which) |
| `ms_from_seconds` | Some clients send `duration` in seconds instead of `duration_ms` |

### Engine steps

1. **Incremental read**: only bronze rows newer than the latest `_loaded_at` this silver table has seen, per source table.
2. **Cast** each column (type + named transform).
3. **Cast-failure check**: raw value non-null but cast result null → warning (row still loaded, value null).
4. **Required-field and quality checks** from the contract.
5. **Warn, don't block**: failing rows are still loaded; every failure is recorded (DQX `_warnings`, summarised in `dq_results`). The one exception: rows with a null primary key can't be merged, so they are skipped and reported as a warning.
6. **Dedupe** on the primary key; newest by `order_by` wins.
7. **Load** by `load_type`.
8. **Key checks**: no null or duplicate keys (fail).
9. Write every check result to `raw.dq_results`.

### Load types

| `load_type` | Used for | Behaviour |
|---|---|---|
| `append` | Facts that never repeat | Insert only |
| `merge` | Facts/snapshots that can be re-sent (listens, stats) | MERGE on key; only a newer row updates |
| `scd2` | Dimensions with history (artists) | Close the current version, insert a new one when tracked columns change |

### SCD2 (silver)

- Applied to **dimensions** only: `artists` (type, area, tags/genre can change). Listens and stats are facts, so no SCD2.
- `users` has almost no attributes from the API; SCD2 is optional there (e.g. panel membership).
- Settings in the contract: `scd2.tracked_columns` (type 2: new version) vs other columns (type 1: overwrite).
- Change detection: hash of tracked columns compared to the current row.
- Columns added: `valid_from`, `valid_to` (`9999-12-31` for current), `is_current`.
- History is built **once, in silver**. Gold reads it; it does not rebuild it.

---

## 9. Gold

### Job

Star schema and marts for analytics, built with SQL files.

### Layout and runner

```
src/gold/sql/
  01_dims/      dim_date.sql, dim_artist.sql, dim_genre.sql, dim_user.sql, bridge_artist_genre.sql
  02_facts/     fact_listen.sql, fact_daily_listens.sql
  03_marts/     mart_top_artists.sql, mart_genre_share.sql, mart_daily_listens.sql
  99_checks/    queries that return bad rows (any row = run fails)
```

- One model per file; file name = table name.
- A small runner notebook executes files in sorted order and fills in `{catalog}`.
- The same files run in local Spark tests in CI.
- Full rebuild each run (`CREATE OR REPLACE`); Delta time travel keeps previous builds.

```sql
CREATE OR REPLACE TABLE {catalog}.gold.dim_artist AS
SELECT ...
FROM {catalog}.silver.artists
```

### Models

| Table | Grain | Notes |
|---|---|---|
| `dim_date` | Day | Calendar attributes |
| `dim_artist` | **Artist version** (from SCD2 silver) | Surrogate key per version (hash), `valid_from`/`valid_to`/`is_current`, primary genre, `Unknown artist` member (key -1) |
| `dim_genre` | Genre | Tags MusicBrainz recognises as genres |
| `bridge_artist_genre` | Artist × genre | **Weighted** (weights sum to 1 per artist) so genre totals don't double count |
| `dim_user` | User | **Hashed** user key; no raw username exposed downstream |
| `fact_listen` | One listen | Joins `dim_artist` **point-in-time**: `listened_at BETWEEN valid_from AND valid_to` (the artist's attributes at the time of the listen) |
| `mart_top_artists` | Artist × period | Top listens per artist |
| `mart_genre_share` | Genre × period | Listens per genre via the weighted bridge |
| `mart_daily_listens` | Day | **Computed from our own listens** (not the stats endpoint) |

### Checks (`99_checks/`)

Each check is a query returning the bad rows: dimension keys unique, every fact key exists in its dimension, bridge weights sum to 1, no SCD2 overlaps (two current versions of one artist).

### Versioned, reviewed releases

- Gold SQL changes only through pull requests that pass CI.
- **Contracts on dashboard-facing marts** (`contracts/mart_top_artists.odcs.yaml`): a PR that removes or renames a column the dashboard uses fails CI.
- Breaking mart changes get a **new version** (`mart_top_artists_v2`); the old one stays for a while.
- Releases tagged (`gold-v1.2.0`).

---

## 10. Data quality and schema drift

### Policy

| Change / problem | Where caught | Action |
|---|---|---|
| New field added by the API | Bronze (field inventory) | Flows into `_extra`; logged in `schema_history` |
| Type changed (e.g. number → string) | Silver (cast) | Bronze unaffected (all strings); casts handle it, or failures are warned |
| Optional field missing / null-rate jump | Silver | **Warn** |
| Rows fail a cast or a quality rule | Silver | **Warn** (rows still loaded, failures recorded) |
| Required field missing or renamed | Silver | **Fail** |
| Structure changed (0 records from a non-empty page) | Bronze | **Fail** |
| Duplicate or null keys | Silver / gold checks | **Fail** |

Severity is configured per field and per check in the contract, so the policy is visible and reviewable.

### Recovery

Fix the config or contract → rebuild bronze from landing (new checkpoint) → silver and gold catch up. Nothing is lost.

### "Don't do it twice" chain

| Stage | Mechanism |
|---|---|
| Extract | Watermarks in state |
| Upload | Outbox (`data/uploaded/`) |
| Bronze | Auto Loader checkpoint |
| Silver | Dedupe + MERGE on the primary key (also the safety net for any duplicates that reach bronze) |

---

## 11. Orchestration and CI/CD

**Daily pipeline (split across the two repos)**

```
Extraction repo: GitHub Actions (daily)
 └─ extract:  state pull → extract (configs) → upload to landing volume → state push
                                   │
                         new files in landing
                                   ▼
Framework repo: Databricks job (file arrival trigger, see §13)
 └─ bronze → silver → gold
```

Each repo has its own CI. The rows below are for the framework repo; the extraction repo keeps its current lint, unit tests, secret scan and extract workflow.

**CI (every PR)**

| Check | New in v2? |
|---|---|
| Lint + format | — |
| Unit tests (engines, JSON/CSV readers, transforms, load types) | Rewritten for the engines |
| Local Spark tests (bronze, silver, gold SQL) | Gold tests read the `.sql` files |
| **Config validation**: every YAML file parsed with `yaml.safe_load` and checked against a JSON Schema; ODCS contracts validated against the official ODCS schema | ✅ New |
| **Mart contract check** (dashboard columns still exist) | ✅ New |
| Bundle validate, secret scan | — |
| Deploy on `main` only | — |

**YAML rules:** 2-space indentation, no tabs; quote values that could be misread (`"NO"`, `"1.10"`, times); always `safe_load`.

---

## 12. Lineage and observability

- **Unity Catalog lineage**: table- and column-level lineage for Spark/SQL writes shows the blast radius of a broken column (which silver/gold tables and dashboards depend on it).
- **Row-level lineage**: `_run_id`, `_source_file`, `_page`, `_record_index` carried from bronze to silver: any bad row traces back to its exact API response.
- **Observability dashboard** on `raw.dq_results` and `raw.schema_history`: failures, warnings, null rates and new fields over time.
- **Alerts**: job failure emails (Databricks + GitHub Actions); optional Slack/Teams for warnings.

---

## 13. Repository split (decided)

The work is split into two repositories with **landing as the only interface** between them.

| Repo | Responsibility | Knows about |
|---|---|---|
| **Extraction repo** (current `music-data-platform`, could be renamed e.g. `listenbrainz-extractor`) | Get data out of sources and put it in landing: API calls, pagination, watermarks, upload | The source (ListenBrainz API) |
| **Medallion framework repo** (new) | Landing → bronze → silver → gold, for any source type | File formats + contracts, never the API |

```
 Extraction repo                         Medallion framework repo
 ┌────────────────────┐                  ┌──────────────────────────────────────┐
 │ API ──► extractor  │──► landing ─────►│ bronze (readers: json, csv)          │
 └────────────────────┘    volume        │   ──► silver (ODCS) ──► gold (.sql)  │
 CSV / file drop ──────────► landing ───►│                                      │
                                         └──────────────────────────────────────┘
```

### The interface: the landing contract

Because the repos only meet at landing, the landing layout must be written down and treated as a contract (e.g. `LANDING_CONTRACT.md` in the framework repo):

- **Path:** `/Volumes/<catalog>/raw/landing/<source>_<entity>/ingest_date=YYYY-MM-DD/<file>`
- **File naming:** unique per run (`<run_id>_<page>.<ext>`)
- **Formats accepted:** `json` (with the `_meta` envelope) and `csv`
- **JSON envelope:** `{"_meta": {"run_id", "entity", "page", "extracted_at"}, "payload": <raw response>}`
- **Rules:** files are immutable and never deleted; one folder per entity; folder name = bronze entity name

Any producer that follows it (the API extractor, a person dropping a CSV) can be ingested by the framework with only a bronze config.

### What goes where

| Item | Extraction repo | Framework repo |
|---|---|---|
| HTTP client, pagination, watermarks, state, writer, upload | ✅ | |
| Source configs (`config/sources/*.yaml`) | ✅ | |
| Extract workflow (GitHub Actions, daily) | ✅ | |
| Bronze configs, readers, flattener, drift checks | | ✅ |
| ODCS contracts, silver engine, SCD2, quality warnings | | ✅ |
| Gold `.sql` files + runner, mart contracts | | ✅ |
| Databricks Asset Bundle + job (bronze → silver → gold) | | ✅ |
| Dashboard | | ✅ |

### Orchestration across the repos

The extraction repo lands and uploads files; the framework job then has to run. Options:

| Option | How | Trade-off |
|---|---|---|
| File arrival trigger on landing | The Databricks job starts when new files appear in the landing volume | Decoupled, but **doesn't scale here**: a trigger on a volume path is limited to 10,000 files, and landing keeps every file forever |
| **Ready marker + file arrival trigger** | The extractor writes one marker to `landing/_ready/` after a complete delivery; the trigger watches only `_ready/` | Starts right after a delivery, never on half a delivery; `_ready/` grows one file per run. Small change in both repos |
| Archive processed files | Move files out of landing after bronze, so landing stays small | Breaks "landing is permanent"; rebuilds read two places |
| Extractor triggers the job | The extract workflow's last step runs the framework job by name | Simple, but couples the extractor to the framework |
| Two schedules | Extract at 14:05, transform at 15:00 | Simplest, but breaks if extraction runs late |

**Decided (12 Dec 2026): ready marker + file arrival trigger.** See `LANDING_CONTRACT.md` §6. The marker only says *when*; Auto Loader still decides *which* files are new. Job definition: `domains/<domain>/job.yml`, deployed with the bundle in `databricks.yml`.

### Out of scope for now

Streams (Kafka), databases (JDBC/ODBC snapshots or CDC) and other file formats (JSONL, Parquet). The landing contract and the `format` setting leave room to add them later without touching silver.

---

## 14. Framework repo layout (agreed 11 Dec 2026)

Scope today: JSON/CSV files → bronze → silver. Every bronze config declares `source: {type: file}` or `{type: database}`; only `file` is implemented first. Gold is parked (likely dbt, see §18) and gets its own folder when it starts.

```
medallion-framework/
├── README.md
├── LANDING_CONTRACT.md
├── pyproject.toml
├── databricks.yml
│
├── framework/                 ENGINE: generic, never mentions a domain
│   ├── common/
│   │   ├── config.py          load and validate the YAML files
│   │   ├── naming.py          entity → table name, landing folder, checkpoint path
│   │   └── lineage.py         the standard lineage columns
│   │
│   ├── bronze/
│   │   ├── readers.py         read new JSON and CSV files (Auto Loader)
│   │   ├── flatten.py         unwrap envelope, record_path, map columns, _extra
│   │   ├── checks.py          structural checks (e.g. 0 records from a non-empty file)
│   │   └── ingest.py          runs one bronze entity: read → flatten → lineage → check → write
│   │
│   └── silver/
│       ├── contract.py        read an ODCS contract
│       ├── cast.py            apply contract transforms, cast to contract types
│       ├── quality.py         quality rules as warnings (planned: DQX)
│       ├── load.py            merge and scd2
│       └── build.py           runs one silver table: read → cast → validate → dedupe → load
│
├── entrypoints/               where every run starts (Databricks job, local, CI):
│   ├── run_bronze.py          parse command-line params (--domain --catalog), call the engine
│   └── run_silver.py
│
├── domains/                   DEFINITIONS: one folder per domain
│   ├── music/                 JSON files from the ListenBrainz extractor
│   │   ├── domain.yaml        catalog, owner, enabled
│   │   ├── bronze/            user_listens.yaml, artists.yaml
│   │   └── silver/            listens.odcs.yaml, artists.odcs.yaml
│   └── human_resource/        PLACEHOLDER: a database source (disabled)
│       ├── domain.yaml        enabled: false
│       ├── connections.yaml   connection name → secret names (never credentials)
│       ├── bronze/            employees.yaml (source type: database)
│       └── silver/            employees.odcs.yaml
│
└── tests/                     mirrors framework/
    ├── fixtures/              sample landing files
    ├── common/
    ├── bronze/
    └── silver/
```

**Rules**
- `framework/` never refers to `domains/`; engines take a domain folder and a catalog as inputs. This keeps a later split (framework repo + music repo) mechanical.
- Each layer has one file that runs it end to end (`ingest.py`, `build.py`); the other files each do one step.
- Entry points read **command-line arguments** (not Databricks widgets), so the same files run on Databricks, locally and in CI.
- Platform ties are isolated: Auto Loader in `bronze/readers.py`, Unity Catalog names in `common/naming.py`, the job in `domains/<d>/job.yml`.
- Build only what's in scope; split a file into a folder only when it has a real reason to.

### Database sources (example domain: `human_resource`)

Music only reads JSON files, so the database example lives in its own placeholder domain, `human_resource` (all values `<placeholders>`, `enabled: false`). It's validated in CI but never runs until the framework has a database reader. Enabled domains may not contain placeholders (CI enforces this).

When the reader is built, only reading changes; flatten/mapping, lineage, checks, write and all of silver stay the same.

```
framework/
├── common/
│   ├── secrets.py        new: resolve a connection name → credentials from a secret store
│   └── state.py          new: per-table watermark (last row loaded)
└── bronze/
    ├── readers/          readers.py becomes a folder on that day
    │   ├── files.py      JSON and CSV files
    │   └── database.py   full snapshot, or rows changed since the watermark
    └── ingest.py         + picks the reader from the config's source type (default: file)

domains/human_resource/
├── connections.yaml      connection name → where its secret is stored (no passwords)
└── bronze/
    └── employees.yaml    source type: database, connection, table, mode
```

For database sources, bronze is the history (the database overwrites and deletes its own rows), so those bronze tables are strictly append-only and never rebuilt from the source. CDC (which brings deletes, and a delete-aware silver load type) is left out until needed.

## 15. Changes from v1

| Area | v1 (now) | v2 (this design) | Size |
|---|---|---|---|
| Extract | `STATS` dict + hand-written functions | Source YAML + pagination strategies | Medium (low priority: v1 works) |
| Landing | Envelope, permanent | Unchanged | — |
| Bronze | Whole API page as one JSON string | Flattened rows, all strings, `_extra`, drift checks | **Large** |
| Silver | Hand-written parser per table; generic incremental/dedupe/MERGE/checks | ODCS contracts + generic caster + quality warnings + SCD2; keeps the generic loading pieces | Medium |
| Gold | SQL strings in Python | `.sql` files + runner, SCD2 dims, point-in-time joins, mart contracts | Small–medium |
| Facts | Sitewide stats (already aggregated) | Individual listens only; all aggregations computed by us | New |
| Config format | Python dicts | YAML everywhere; ODCS for contracts | — |

**Stays in the extraction repo:** HTTP client, state store, landing writer, upload outbox, extract workflow.

**Carried into the framework repo:** Auto Loader setup, CI/CD approach, Asset Bundle, local Spark test approach, the gold modelling ideas (hash keys, weighted genre bridge, integrity checks), and the known data-quality findings from live data (future release years, MBID spelling variants, null MBIDs).

---

## 16. Migration plan

Decided 11 Dec 2026: `music-data-platform` becomes **extraction-only immediately**, rather than after v2 is live.

1. **Tag v1** (`git tag v1.0`) in `music-data-platform`, so the full v1 pipeline (bronze, silver, gold, dashboard, Databricks job) is always available.
2. **Optional: remove the v1 Databricks job** while the bundle files still exist (`git checkout v1.0` then `databricks bundle destroy`), or leave it and its tables in place as a frozen reference.
3. **Merge the extraction-only change** into `music-data-platform`: the bronze/silver/gold code, dashboard, bundle and transform step are removed, and the individual-listens extraction is added. From then on the daily workflow only extracts and uploads to landing.
4. **Build v2 in `medallion-framework`**, in a separate catalog (e.g. `music_v2`) with **new checkpoint paths**, reading the same landing volume.
5. **Compare** with the frozen v1 tables (row counts, known artists, marts), then point the dashboard at v2.
6. **Drop** the old v1 tables and checkpoints once v2 is trusted.

Consequence: between step 3 and step 5 the v1 tables and dashboard stop refreshing (they keep their last data). Landing keeps filling every day, so v2 loses nothing.

**Never delete:** the landing volume and the state file.

| Layer | On migration |
|---|---|
| Bronze tables + checkpoints | Drop and rebuild (shape changes) |
| Silver tables | Drop and rebuild (types, SCD2 columns, new incremental tracking) |
| Gold | Replaced by `CREATE OR REPLACE`; drop any table v2 no longer builds |

---

## 17. Build order

1. ✅ **Bronze engine** (done 11 Dec 2026): JSON and CSV readers, envelope unwrap, `record_path`, raw string columns, `_extra`, lineage, structural checks, Auto Loader mode (Databricks) and batch mode (local), `run_bronze` entry point; tested on local Spark with fixtures shaped like the real landing files.
2. ✅ **Silver engine** (done 12 Dec 2026, own warn-only checks; DQX later): ODCS contract loader, transforms + casts, quality warnings, dedupe, `merge`, `dq_results`.
3. **More entities as config only** (artists, users). If the framework is right, each is quick.
4. ✅ **SCD2** load type for `artists` (done 12 Dec 2026).
5. **Gold** to `.sql` files + runner; `dim_artist` from SCD2 + point-in-time `fact_listen`; marts; mart contracts.
6. **Extract configs** in the extraction repo (source YAML + pagination strategies).
7. **Observability dashboard**, then a **CSV** source to prove reusability.

The first entity end to end is the real work; every entity after it should mostly be configuration.

---

## 18. Open decisions

| Decision | Options | Leaning |
|---|---|---|
| Repo | Same repo with `v1` tag, or new repo | **Decided:** split. Current repo = extraction to landing; new medallion framework repo |
| Framework repo name | e.g. `medallion-framework`, `lakehouse-framework`, `music-lakehouse` | **Decided:** `medallion-framework` |
| Extraction repo name | Keep `music-data-platform` or rename (e.g. `listenbrainz-extractor`) | Rename: it no longer is the whole platform |
| Gold tool | Own SQL runner, dbt, Lakeflow Declarative Pipelines, SQLMesh | **Leaning dbt** (industry standard, tests/contracts/lineage built in). Depends on SQL warehouse availability and plan. Gold parked until bronze and silver work; write models as plain `SELECT`s so the choice stays cheap to change |
| S4 quality actions | fail / warn / quarantine per rule | **Decided:** warn only. No `quality_actions`, no quarantine table; rows are loaded and failures recorded |
| S6 DQX | Use DQX as the check engine, or build our own | **Decided (12 Dec 2026):** own small checks first (`framework/silver/quality.py`), so silver works end to end with nothing extra to install; swap in DQX later as a separate change (only `quality.py` changes) |
| ~~Data dumps~~ | — | **Out of scope for now** (dropped 10 Dec 2026); revisit only after the API path works end to end |
| Cross-repo trigger | File arrival trigger, ready marker, archive, extractor triggers job, or two schedules | **Decided:** ready marker in `landing/_ready/` + file arrival trigger on that folder (plain trigger on landing hits the 10,000-file limit) |
| v2 catalog during migration | `music_v2` side by side, or drop and rebuild `music` directly | Side by side |
| `_extra` column type | `VARIANT` or JSON string | `VARIANT` if the runtime supports it |
| SCD2 tracked columns for artists | Which attributes create a new version | Type, area, genre tags (type 2); name (type 1) |
| `users` dimension | SCD2 or simple | Simple (few attributes) |
| Sitewide stats | Keep as context facts, or drop | **Decided:** dropped (11 Dec 2026). The extractor lands only users, listens and artists; artist enrichment is fed by the listens |
| Individual-listens patch (`user-listens.patch`) | Apply now, or rework first | Its extractor part (user panel + listens with watermarks) belongs in the extraction repo; its silver part is replaced by the framework |
