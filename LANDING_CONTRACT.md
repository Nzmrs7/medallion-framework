# Landing Contract

The landing zone is the **only interface** between data producers (extractors, file drops, future database extracts) and this framework. Anything that follows this contract can be ingested by adding one bronze config; nothing else in the framework changes.

Producers today: [music-data-platform](https://github.com/Nzmrs7/music-data-platform) (ListenBrainz API extractor).

---

## 1. Location

```
/Volumes/<catalog>/raw/landing/<source>_<entity>/ingest_date=YYYY-MM-DD/<file>
```

| Part | Rule | Example |
|---|---|---|
| `<catalog>` | The domain catalog | `music` |
| `<source>_<entity>` | lowercase `snake_case`; **must equal the bronze config's `entity`** | `listenbrainz_user_listens` |
| `ingest_date=` | UTC date the file was produced (Hive-style partition) | `ingest_date=2026-12-11` |

One folder per entity. Never mix two entities, or two formats, in one folder.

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
| `json` | `.json` | **One API response per file, wrapped in the envelope (§4)** | Records found at the bronze config's `record_path` |
| `jsonl` | `.jsonl` | One JSON record per line | No envelope; lineage comes from the file path |
| `csv` | `.csv` | Header row + data rows | UTF-8; delimiter and quoting declared in the bronze config |
| `parquet` | `.parquet` | Columnar | Read as-is; columns cast to strings in bronze |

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

## 6. Onboarding a new producer

1. Pick the entity name: `<source>_<entity>`.
2. Write files following §1–§5.
3. Add `config/bronze/<source>_<entity>.yaml` mapping the source's fields to an existing silver contract's columns (or add a new contract for a new entity).
4. Open a pull request. CI validates the config.

## 7. Reserved: OLTP / change data capture

Not designed yet. A database producer will land files following this contract, with additional per-record fields for change data capture: operation (`insert` / `update` / `delete`) and an ordering value such as a log position. These will be defined here before the first database source is added.
