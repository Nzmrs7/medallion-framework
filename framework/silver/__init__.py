"""Silver engine (not built yet).

Reads an ODCS contract per table (contracts/<table>.odcs.yaml): casts bronze strings with
named transforms, quarantines rows that fail the contract, deduplicates on the primary key,
and loads by load_type (append, merge, scd2). See docs/design.md, section 8.
"""
