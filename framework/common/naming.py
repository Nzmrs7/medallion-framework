"""Names and paths derived from a catalog and an entity, so configs never spell them out.

    landing folder   /Volumes/<catalog>/raw/landing/<folder>/
    checkpoint       /Volumes/<catalog>/raw/checkpoints/bronze/<entity>/<folder>/
    bronze table     <catalog>.bronze.<entity>
    silver table     <catalog>.silver.<table>

Unity Catalog specifics live here and nowhere else.
"""

from __future__ import annotations

import re

_IDENTIFIER = re.compile(r"^[a-z][a-z0-9_]*$")


def identifier(value: str, what: str) -> str:
    """Accept only plain lowercase identifiers, so names are safe to put into paths and SQL."""
    if not _IDENTIFIER.match(value or ""):
        raise ValueError(f"{what} must be a lowercase identifier (a-z, 0-9, _), got {value!r}")
    return value


def landing_folder(catalog: str, folder: str) -> str:
    return f"/Volumes/{identifier(catalog, 'catalog')}/raw/landing/{identifier(folder, 'folder')}"


def checkpoint_path(catalog: str, entity: str, folder: str) -> str:
    return (
        f"/Volumes/{identifier(catalog, 'catalog')}/raw/checkpoints/bronze/"
        f"{identifier(entity, 'entity')}/{identifier(folder, 'folder')}"
    )


def bronze_table(catalog: str, entity: str) -> str:
    return f"{identifier(catalog, 'catalog')}.bronze.{identifier(entity, 'entity')}"


def silver_table(catalog: str, table: str) -> str:
    return f"{identifier(catalog, 'catalog')}.silver.{identifier(table, 'table')}"
