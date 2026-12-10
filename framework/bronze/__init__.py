"""Bronze engine (not built yet).

Reads landing files through Auto Loader, picks a reader by `format` (json, jsonl, csv,
parquet), flattens one row per record as strings using config/bronze/<entity>.yaml, keeps
unmapped fields in `_extra`, adds lineage columns, and runs the structural drift checks.
See docs/design.md, section 7.
"""
