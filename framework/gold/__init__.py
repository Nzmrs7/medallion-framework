"""Gold runner (not built yet).

Runs src/gold/sql/**/*.sql in sorted order, filling in {catalog}; files in 99_checks
return bad rows and fail the run if any come back. See docs/design.md, section 9.
"""
