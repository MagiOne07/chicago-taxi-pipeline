"""YAML data contract: schema, types, nullability, quality rules and target layout of a dataset.

Pure Python (no pyspark import) so it can be validated anywhere.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from taxi_pipeline.config import LAYERS

SIMPLE_TYPES = {"string", "int", "long", "double", "boolean", "date", "timestamp"}
_DECIMAL = re.compile(r"^decimal\(\s*\d+\s*,\s*\d+\s*\)$")
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
RESERVED_PREFIX = "__raw_"


class ContractError(ValueError):
    pass


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    source: str
    nullable: bool = True
    format: str | None = None
    trim: bool = True
    description: str = ""


@dataclass(frozen=True)
class DerivedColumn:
    name: str
    expr: str
    type: str
    nullable: bool = True


@dataclass(frozen=True)
class Rule:
    name: str
    expr: str


@dataclass(frozen=True)
class Dataset:
    layer: str
    dataset: str
    format: str
    partition_by: tuple[str, ...] = ()


@dataclass(frozen=True)
class Contract:
    name: str
    version: int
    source: Dataset
    target: Dataset
    quarantine: Dataset
    dedup_keys: tuple[str, ...]
    dedup_order_by: tuple[tuple[str, bool], ...]  # (column, ascending)
    max_quarantine_ratio: float
    columns: tuple[Column, ...]
    derived_columns: tuple[DerivedColumn, ...] = field(default_factory=tuple)
    rules: tuple[Rule, ...] = field(default_factory=tuple)


def _check_type(type_: str, where: str) -> str:
    normalized = type_.strip().lower()
    if normalized not in SIMPLE_TYPES and not _DECIMAL.match(normalized):
        raise ContractError(f"{where}: unsupported type '{type_}'")
    return normalized.replace(" ", "")


def _check_identifier(value: str, where: str) -> str:
    if not isinstance(value, str) or not _IDENTIFIER.match(value) or value.startswith(RESERVED_PREFIX):
        raise ContractError(f"{where}: invalid identifier '{value}'")
    return value


def _dataset(raw: dict, section: str, partition_allowed: bool = False) -> Dataset:
    if not isinstance(raw, dict):
        raise ContractError(f"Missing section '{section}'")
    layer = raw.get("layer")
    if layer not in LAYERS:
        raise ContractError(f"{section}.layer must be one of {LAYERS}, got '{layer}'")
    if not raw.get("dataset"):
        raise ContractError(f"{section}.dataset is required")
    partition_by = tuple(raw.get("partition_by", [])) if partition_allowed else ()
    return Dataset(layer, raw["dataset"], raw.get("format", "parquet"), partition_by)


def _parse_order(items: list[str]) -> tuple[tuple[str, bool], ...]:
    parsed = []
    for item in items:
        parts = item.split()
        direction = parts[1].lower() if len(parts) == 2 else "asc"
        if len(parts) not in (1, 2) or direction not in ("asc", "desc"):
            raise ContractError(f"deduplication.order_by: invalid entry '{item}'")
        parsed.append((parts[0], direction == "asc"))
    return tuple(parsed)


def parse_contract(raw: dict) -> Contract:
    meta = raw.get("contract") or {}
    columns = []
    for i, c in enumerate(raw.get("columns") or []):
        where = f"columns[{i}]"
        name = _check_identifier(c.get("name"), where)
        source = _check_identifier(c.get("source", name), f"{where}.source")
        type_ = _check_type(c.get("type", ""), f"{where} ({name})")
        if c.get("format") and type_ not in ("date", "timestamp"):
            raise ContractError(f"{where} ({name}): 'format' only applies to date/timestamp")
        columns.append(
            Column(
                name=name,
                type=type_,
                source=source,
                nullable=bool(c.get("nullable", True)),
                format=c.get("format"),
                trim=bool(c.get("trim", True)),
                description=c.get("description", ""),
            )
        )
    if not columns:
        raise ContractError("Contract defines no columns")

    derived = []
    for i, d in enumerate(raw.get("derived_columns") or []):
        where = f"derived_columns[{i}]"
        if not d.get("expr"):
            raise ContractError(f"{where}: 'expr' is required")
        derived.append(
            DerivedColumn(
                name=_check_identifier(d.get("name"), where),
                expr=d["expr"],
                type=_check_type(d.get("type", ""), where),
                nullable=bool(d.get("nullable", True)),
            )
        )

    rules = []
    for i, r in enumerate(raw.get("rules") or []):
        if not r.get("name") or not r.get("expr"):
            raise ContractError(f"rules[{i}]: 'name' and 'expr' are required")
        rules.append(Rule(r["name"], r["expr"]))

    names = [c.name for c in columns] + [d.name for d in derived]
    if len(set(names)) != len(names):
        raise ContractError("Column names (including derived columns) must be unique")
    if len({r.name for r in rules}) != len(rules):
        raise ContractError("Rule names must be unique")

    dedup = raw.get("deduplication") or {}
    keys = tuple(dedup.get("keys", []))
    order_by = _parse_order(dedup.get("order_by", []))
    target = _dataset(raw.get("target"), "target", partition_allowed=True)
    for ref in (*keys, *(col for col, _ in order_by), *target.partition_by):
        if ref not in names:
            raise ContractError(f"'{ref}' is referenced but not defined as a column")

    ratio = float((raw.get("quality") or {}).get("max_quarantine_ratio", 1.0))
    if not 0 <= ratio <= 1:
        raise ContractError("quality.max_quarantine_ratio must be between 0 and 1")

    return Contract(
        name=meta.get("name") or target.dataset,
        version=int(meta.get("version", 1)),
        source=_dataset(raw.get("source"), "source"),
        target=target,
        quarantine=_dataset(raw.get("quarantine"), "quarantine"),
        dedup_keys=keys,
        dedup_order_by=order_by,
        max_quarantine_ratio=ratio,
        columns=tuple(columns),
        derived_columns=tuple(derived),
        rules=tuple(rules),
    )


def load_contract(path: str | Path) -> Contract:
    with open(path, encoding="utf-8") as fh:
        return parse_contract(yaml.safe_load(fh) or {})
