"""Silver: bronze strings → typed, validated, deduplicated tables defined by ODCS contracts.

contract.py (read a contract) → cast.py (transforms + types) → quality.py (warn-only checks)
→ load.py (append / merge / scd2) ; build.py runs one table end to end.
"""
