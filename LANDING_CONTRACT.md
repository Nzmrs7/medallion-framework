# Landing Contract

The landing zone is the **only interface** between file producers (extractors, file drops) and this framework. Anything that follows this contract can be ingested by adding one bronze config; nothing else in the framework changes.

Producers today: [music-data-platform](https://github.com/Nzmrs7/music-data-platform) (ListenBrainz API extractor).

---

## 1. Location

```
/Volumes/<catalog>/raw/landing/<entity>/ingest_date=YYYY-MM-DD/<file>
```

| Part | Rule | Example |
|---|---|---|
| `<catalog>` | The domain catalog | `music` |
| `<entity>` | lowercase `snake_case`; **must equal the bronze config's `entity`** (or be listed in its `landing_folders`) | `user_listens` |
| `ingest_date=` | UTC date the file was produced (Hive-style partition) | `ingest_date=2026-12-11` |

One folder per entity. Never mix two entities, or two formats, in one folder.

Folders starting with `_` are reserved for the framework (e.g. `_ready/`, §6). Entity names can't start with `_`, so bronze never reads them.

## 2. File naming

```
<run_id>_<sequence>.<ext>
```

- `run_id` must be **unique per producer run** (e.g. `20261211T060500Z_a1b2c3`: UTC timestamp + random suffix).
- `sequence` is zero-padded (`0001`), so files from one run sort in order.
- A name is **never reused**. The framework tracks processed files by path, so a reused name would be skipped.

## 3. Accepted formats

| `format` | Extension | Shape | Notes |
|---|---|---|---|
| `json` | `.json` | **One API response per file, wrapped in the envelope (§4)** | Records found at the bronze config's `record_path` (relative to `payload`) |
| `csv` | `.csv` | Header row + data rows | UTF-8 by default; delimiter, quoting and encoding declared in the bronze config |

Other formats (JSONL, Parquet) and non-file sources (streams, databases) are out of scope for now.

## 4. JSON envelope (`json` format)

```json
{
  "_meta": {
    "run_id": "20261211T060500Z_a1b2c3",
    "entity": "listenbrainz_user_listens",
    "page": 1,
    "extracted_at": "2026-12-11T06:05:03.123456+00:00"
  },
  "payload": { "...": "the raw response, untouched" }
}
```

| Field | Rule |
|---|---|
| `_meta.run_id` | Same as in the file name |
| `_meta.entity` | Same as the folder name |
| `_meta.page` | Same as the file's sequence number |
| `_meta.extracted_at` | ISO 8601 UTC timestamp of the request |
| `payload` | **Exactly what the source returned.** No filtering, renaming or reshaping. |

## 5. Rules

1. **Immutable.** A file is never edited after it's written. Corrections arrive as new files.
2. **Permanent.** Files are never deleted or moved. Landing is what every layer is rebuilt from.
3. **Complete before visible.** Write to a temporary name or location and move into place when done, so the framework never reads a half-written file.
4. **At-least-once is fine.** The same record may arrive in more than one file (retries, overlapping windows). Silver deduplicates on the primary key in its contract.
5. **No secrets or credentials** in files or paths.

## 6. Ready marker

After a delivery is **complete** (every file of the run uploaded), the producer writes one marker:

```
/Volumes/<catalog>/raw/landing/_ready/<UTC time>.json      e.g. _ready/20261212T061204Z.json
{"producer": "music-data-platform", "ready_at": "2026-12-12T06:12:04+00:00"}
```

- The domain's bronze job has a **file-arrival trigger on `_ready/` only**, so it starts right after a complete delivery.
- **No marker after a failed run.** Bronze then doesn't start on half a delivery; the files already uploaded are picked up after the next successful run.
- **One new marker per run**, never overwritten. `_ready/` grows by one small file a run, far below Databricks' 10,000-file limit for file-arrival triggers; the entity folders can grow without limit.
- The marker only says **when** to run. Auto Loader still decides **which** files are new, so a missing or extra marker never loses or duplicates data.
- Producers without a marker can still be loaded: run the bronze job by hand or give it a schedule.

## 7. Onboarding a new producer

1. Pick the entity name (lowercase `snake_case`).
2. Write files following §1–§5, then a ready marker (§6) after each complete delivery.
3. Add `domains/<domain>/bronze/<entity>.yaml` mapping the source's fields to an existing silver contract's columns (or add a new contract in `domains/<domain>/silver/` for a new entity).
4. Open a pull request. CI validates the config.

## 8. Not covered here: database sources

A domain can also read a database directly (see `domains/human_resource/` for a placeholder example). Those sources don't go through landing, so this contract doesn't apply to them; their bronze tables are append-only history instead.
