"""Read an ODCS contract: native fields (columns, types, primaryKey, quality) + customProperties.

Plain Python (no Spark), so CI and the domain tests can load every contract without a cluster.

What the engine uses from a contract:

    schema[0].physicalName          silver.<table>
    schema[0].properties[]          name, logicalType, required, primaryKey(Position),
                                    logicalTypeOptions (minimum/maximum), items (array elements)
    schema[0].quality[]             table rules, e.g. {metric: rowCount, mustBeGreaterThan: 0}
    customProperties                source_tables, load_type, order_by, transforms, scd2

A transform is a small expression over bronze columns, e.g.
`coalesce(duration_ms, seconds_to_ms(duration))` or `to_date(hire_date, 'yyyy-MM-dd')`.
It is parsed here, so a typo or an unknown function fails when the contract is loaded,
not halfway through a run.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from framework.common.config import ConfigError, load_yaml

LOAD_TYPES = ("append", "merge", "scd2")
LOGICAL_TYPES = ("string", "integer", "number", "boolean", "date", "timestamp", "array", "object")

# Transform functions and how many arguments each takes (None = one or more).
# framework/silver/cast.py implements exactly these.
FUNCTIONS: dict[str, int | None] = {
    "coalesce": None,
    "epoch_seconds": 1,  # "1771414109" → timestamp
    "seconds_to_ms": 1,  # "215.5" (seconds) → 215500
    "json_array": 1,  # raw JSON array string → array typed by the column's `items`
    "mbid_source": 2,  # (mapped, submitted) → 'mbid_mapping' | 'submitted' | null
    "to_date": 2,  # (column, 'format')
    "to_timestamp": 2,  # (column, 'format')
}

TABLE_METRICS = ("rowCount",)
COMPARISONS = {
    "mustBeGreaterThan": ">",
    "mustBeGreaterOrEqualTo": ">=",
    "mustBeLessThan": "<",
    "mustBeLessOrEqualTo": "<=",
    "mustBe": "==",
}


# ---------- transform expressions ----------


@dataclass(frozen=True)
class Col:
    name: str


@dataclass(frozen=True)
class Lit:
    value: str


@dataclass(frozen=True)
class Call:
    func: str
    args: tuple[Col | Lit | Call, ...]


Expr = Col | Lit | Call

_TOKEN = re.compile(r"\s*(?:([a-z_][a-z0-9_]*)|'([^']*)'|(\()|(\))|(,))")


def parse_transform(text: str) -> Expr:
    """`coalesce(a, seconds_to_ms(b))` → Call('coalesce', (Col('a'), Call(...)))."""
    tokens: list[tuple[str, str]] = []
    pos, text = 0, text.strip()
    while pos < len(text):
        m = _TOKEN.match(text, pos)
        if not m or m.end() == pos:
            raise ConfigError(f"transform {text!r}: can't read it at {text[pos:]!r}")
        pos = m.end()
        ident, literal, lp, rp, comma = m.groups()
        if ident is not None:
            tokens.append(("ident", ident))
        elif literal is not None:
            tokens.append(("lit", literal))
        else:
            tokens.append(("sym", lp or rp or comma))

    def expr(i: int) -> tuple[Expr, int]:
        if i >= len(tokens):
            raise ConfigError(f"transform {text!r}: ends too early")
        kind, value = tokens[i]
        if kind == "lit":
            return Lit(value), i + 1
        if kind != "ident":
            raise ConfigError(f"transform {text!r}: unexpected {value!r}")
        if i + 1 < len(tokens) and tokens[i + 1] == ("sym", "("):
            if value not in FUNCTIONS:
                known = ", ".join(sorted(FUNCTIONS))
                raise ConfigError(f"transform {text!r}: unknown function {value!r} ({known})")
            args: list[Expr] = []
            i += 2
            while True:
                arg, i = expr(i)
                args.append(arg)
                if i < len(tokens) and tokens[i] == ("sym", ","):
                    i += 1
                    continue
                if i < len(tokens) and tokens[i] == ("sym", ")"):
                    i += 1
                    break
                raise ConfigError(f"transform {text!r}: expected ',' or ')'")
            arity = FUNCTIONS[value]
            if arity is not None and len(args) != arity:
                raise ConfigError(f"transform {text!r}: {value} takes {arity} argument(s)")
            return Call(value, tuple(args)), i
        return Col(value), i + 1

    if not tokens:
        raise ConfigError("transform is empty")
    result, end = expr(0)
    if end != len(tokens):
        raise ConfigError(f"transform {text!r}: unexpected text after the expression")
    return result


def columns_used(e: Expr) -> set[str]:
    if isinstance(e, Col):
        return {e.name}
    if isinstance(e, Call):
        return set().union(*(columns_used(a) for a in e.args))
    return set()


# ---------- the contract ----------


@dataclass(frozen=True)
class Column:
    name: str
    logical_type: str
    required: bool = False
    primary_key_position: int | None = None
    minimum: float | None = None
    maximum: float | None = None
    items: dict | None = None  # ODCS `items` of an array column
    properties: tuple[dict, ...] = ()  # ODCS `properties` of an object column


@dataclass(frozen=True)
class TableRule:
    id: str
    metric: str
    op: str  # one of COMPARISONS' values
    value: float


@dataclass(frozen=True)
class Contract:
    id: str
    table: str  # silver table name, e.g. listens
    columns: tuple[Column, ...]
    source_tables: tuple[str, ...]  # bronze entities, e.g. ("user_listens",)
    load_type: str
    order_by: tuple[str, ...]
    transforms: dict[str, Expr] = field(default_factory=dict)
    tracked_columns: tuple[str, ...] = ()
    table_rules: tuple[TableRule, ...] = ()

    @property
    def primary_key(self) -> tuple[str, ...]:
        keyed = sorted(
            (c.primary_key_position, c.name) for c in self.columns if c.primary_key_position
        )
        return tuple(name for _, name in keyed)

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(c.name for c in self.columns)


def _custom(contract: dict) -> dict[str, Any]:
    return {p["property"]: p["value"] for p in contract.get("customProperties") or []}


def contract_from_dict(d: dict, where: str) -> Contract:
    def fail(msg: str) -> ConfigError:
        return ConfigError(f"{where}: {msg}")

    schema = d.get("schema") or []
    if len(schema) != 1:
        raise fail("a contract describes exactly one table (one entry under schema)")
    table = schema[0]
    physical = table.get("physicalName") or f"silver.{table['name']}"
    layer, _, name = physical.partition(".")
    if layer != "silver" or not name:
        raise fail(f"physicalName must be silver.<table>, got {physical!r}")

    columns = []
    for p in table.get("properties") or []:
        lt = p.get("logicalType", "string")
        if lt not in LOGICAL_TYPES:
            raise fail(
                f"{p['name']}: logicalType {lt!r} isn't supported ({', '.join(LOGICAL_TYPES)})"
            )
        opts = p.get("logicalTypeOptions") or {}
        columns.append(
            Column(
                name=p["name"],
                logical_type=lt,
                required=bool(p.get("required")),
                primary_key_position=p.get("primaryKeyPosition") if p.get("primaryKey") else None,
                minimum=opts.get("minimum"),
                maximum=opts.get("maximum"),
                items=p.get("items"),
                properties=tuple(p.get("properties") or ()),
            )
        )
    names = [c.name for c in columns]

    custom = _custom(d)
    load_type = custom.get("load_type")
    if load_type not in LOAD_TYPES:
        raise fail(f"load_type must be one of {', '.join(LOAD_TYPES)}, got {load_type!r}")
    sources = []
    for source in custom.get("source_tables") or []:
        source_layer, _, entity = str(source).partition(".")
        if source_layer != "bronze" or not entity:
            raise fail(f"source_tables entries are bronze.<entity>, got {source!r}")
        sources.append(entity)
    if not sources:
        raise fail("customProperties needs source_tables")

    transforms = {}
    for column, text in (custom.get("transforms") or {}).items():
        if column not in names:
            raise fail(f"transform for {column!r}, which isn't a column")
        try:
            transforms[column] = parse_transform(str(text))
        except ConfigError as exc:
            raise fail(f"{column}: {exc}") from None

    tracked = tuple((custom.get("scd2") or {}).get("tracked_columns") or ())
    if load_type == "scd2" and not tracked:
        raise fail("scd2 needs scd2.tracked_columns")
    if set(tracked) - set(names):
        raise fail(f"scd2 tracked columns not in the schema: {sorted(set(tracked) - set(names))}")

    rules = []
    for q in table.get("quality") or []:
        if q.get("metric") not in TABLE_METRICS:
            raise fail(f"quality rule {q.get('id')!r}: metric must be one of {TABLE_METRICS}")
        comparisons = [(k, v) for k, v in q.items() if k in COMPARISONS]
        if len(comparisons) != 1:
            raise fail(f"quality rule {q.get('id')!r}: needs exactly one of {list(COMPARISONS)}")
        ((key, value),) = comparisons
        rules.append(TableRule(q.get("id") or q["metric"], q["metric"], COMPARISONS[key], value))

    contract = Contract(
        id=d.get("id") or name,
        table=name,
        columns=tuple(columns),
        source_tables=tuple(sources),
        load_type=load_type,
        order_by=tuple(custom.get("order_by") or ()),
        transforms=transforms,
        tracked_columns=tracked,
        table_rules=tuple(rules),
    )
    if not contract.primary_key:
        raise fail("the contract needs a primary key (primaryKey: true)")
    return contract


def load_contract(path: Path) -> Contract:
    return contract_from_dict(load_yaml(path), where=str(path))
