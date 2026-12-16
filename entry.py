"""L3 entry — the main wiring: (db path, interpretation file, data source).

This is the piece that makes the spine a program rather than a library
of parts. One call — `run()` or `python -m dbwork` — takes the database
path, the interpretation JSON (the declared mapping + field kinds +
region dialect) and CSV sources, and drives: load -> compile -> normalize
-> verify -> resolve -> write.

Config dies here, at the boundary, in the strict sense: the
interpretation file is loaded and compiled BEFORE any data flows. A typo
in a column name, a bad role, an unknown field kind — all die at startup
with named errors. Nothing half-configured ever touches a batch.

Field kinds (the entry normalization law: values arrive formatted for
SQL raw types):
* text       — passthrough; the verifier guards the column family
* integer    — int or digit-string; floats REFUSED (int lanes never
               touch float: float64 is exact only to 2**53)
* epoch_ns   — machine observation lane: int or digit-string, then
               ensure_ns; bool refused (SQLite would bind True as 1)
* real       — int/float or numeric string
* date_text  — human-declared wall clock: parsed with the region's
               ordered formats (+ ISO fallbacks), rendered to canonical
               ISO-8601 UTC TEXT once, through the pivot

CSV emptiness ("") means ABSENT — the field is omitted, so NULL or the
column default applies. That is the honest reading of a blank cell, not
an empty string value.

Every normalization failure becomes a typed Reject (TYPE_MISMATCH,
stage 'entry') that rides into the writer's transaction — one quarantine
sink, one commit, even for rows that never reached the verifier.
"""
from __future__ import annotations

import asyncio
import csv
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping

from contracts import Reject, Role, UniquePolicy
from dates import canonicalize_text, ensure_ns
from errors import InterpretationError, IssueCode
from regions import RegionProfile, resolve as resolve_region
from schemar import load_snapshot
from planner import MappingDecl, compile_plan
from pipeline import WriterActor, open_connection, pump

# Tried after the region's own formats; canonical ISO round-trips (an
# already-normalized file re-entering the pipeline costs nothing).
_ISO_FALLBACKS = (
    "%Y-%m-%dT%H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%d",
)

_KNOWN_KINDS = ("text", "integer", "epoch_ns", "real", "date_text")


@dataclass(frozen=True, slots=True)
class Interpretation:
    """The loaded config: everything run() needs, nothing more."""

    label: str | None
    region: RegionProfile
    decl: MappingDecl
    field_kinds: Mapping[str, str]


@dataclass(frozen=True, slots=True)
class RunSummary:
    plan_id: str
    batches: int
    records_seen: int
    inserted: Mapping[str, int]
    updated: Mapping[str, int]
    skipped: Mapping[str, int]
    rejects: Mapping[str, int]


def load_interpretation(data: Mapping | str | Path) -> Interpretation:
    """JSON file or already-parsed dict -> validated Interpretation."""
    if isinstance(data, (str, Path)):
        data = json.loads(Path(data).read_text(encoding="utf-8"))

    label = data.get("label")

    region_decl = data.get("region")
    if region_decl is None:
        region = resolve_region(None)
    elif isinstance(region_decl, str):
        region = resolve_region(region_decl)
    elif isinstance(region_decl, dict):
        region = resolve_region(region_decl.get("name"),
                                **{k: v for k, v in region_decl.items()
                                   if k != "name"})
    else:
        raise InterpretationError(
            f"region must be a preset name or an object, got {type(region_decl).__name__}"
        )

    tables = data.get("tables")
    if not isinstance(tables, dict) or not tables:
        raise InterpretationError("interpretation needs a non-empty 'tables' block")

    roles = {}
    attribution = {}
    unique_policy = {}
    for table, spec in tables.items():
        if not isinstance(spec, dict):
            raise InterpretationError(f"table {table!r}: expected an object")
        role_raw = spec.get("role")
        try:
            roles[table] = Role(role_raw)
        except ValueError:
            raise InterpretationError(
                f"table {table!r}: role must be 'parent' or 'target', got {role_raw!r}"
            ) from None
        attr = spec.get("attribution", {})
        if not isinstance(attr, dict) or not all(isinstance(v, str) for v in attr.values()):
            raise InterpretationError(
                f"table {table!r}: attribution must map field -> column strings"
            )
        attribution[table] = dict(attr)
        policy_raw = spec.get("unique_policy")
        if policy_raw is not None:
            try:
                unique_policy[table] = UniquePolicy(policy_raw)
            except ValueError:
                raise InterpretationError(
                    f"table {table!r}: unique_policy must be one of "
                    f"skip/update/reject, got {policy_raw!r}"
                ) from None

    identifying = {}
    for table, cols in (data.get("identifying") or {}).items():
        if not isinstance(cols, list) or not cols:
            raise InterpretationError(
                f"identifying[{table!r}] must be a non-empty column list"
            )
        identifying[table] = tuple(cols)

    field_kinds = {}
    for field, spec in (data.get("fields") or {}).items():
        kind = spec.get("kind") if isinstance(spec, dict) else spec
        if kind not in _KNOWN_KINDS:
            raise InterpretationError(
                f"field {field!r}: unknown kind {kind!r}; known: {_KNOWN_KINDS}"
            )
        field_kinds[field] = kind

    return Interpretation(
        label=label,
        region=region,
        decl=MappingDecl(roles=roles, attribution=attribution,
                         identifying=identifying, unique_policy=unique_policy),
        field_kinds=field_kinds,
    )


class EntryNormalizer:
    """Pure per-record normalization; failures become Rejects, never
    exceptions — one bad cell must not kill the file."""

    def __init__(self, field_kinds: Mapping[str, str], region: RegionProfile):
        # accept both forms: field -> kind string (loader output) or
        # field -> {"kind": ...} (raw interpretation block)
        self._kinds = {
            k: (v.get("kind") if isinstance(v, dict) else v)
            for k, v in field_kinds.items()
        }
        formats: list[str] = list(region.date_formats)
        for f in _ISO_FALLBACKS:
            if f not in formats:
                formats.append(f)
        self._formats = tuple(formats)

    def normalize(self, fields: Mapping) -> tuple[dict | None, Reject | None]:
        out: dict[str, Any] = {}
        for k, v in fields.items():
            if v is None or (isinstance(v, str) and v == ""):
                continue  # blank cell == absent: NULL / default applies
            kind = self._kinds.get(k, "text")
            try:
                out[k] = self._convert(kind, v)
            except (TypeError, ValueError) as e:
                return None, Reject(
                    code=IssueCode.TYPE_MISMATCH,
                    stage="entry",
                    detail=f"field {k!r} (kind {kind!r}): {e}",
                    fields=dict(fields),
                )
        return out, None

    def _convert(self, kind: str, v: Any) -> Any:
        if kind == "text":
            return v
        if kind in ("integer", "epoch_ns"):
            if isinstance(v, bool) or isinstance(v, float):
                raise TypeError(
                    f"integer lanes take int or digit-string, got "
                    f"{type(v).__name__} {v!r} (floats are exact only to "
                    f"2**53 and must never feed an int lane)"
                )
            if isinstance(v, int):
                return ensure_ns(v) if kind == "epoch_ns" else v
            return ensure_ns(int(str(v).strip())) if kind == "epoch_ns" \
                else int(str(v).strip())
        if kind == "real":
            if isinstance(v, bool):
                raise TypeError("bool into a real lane")
            if isinstance(v, (int, float)):
                return v
            return float(str(v).strip())
        if kind == "date_text":
            if not isinstance(v, str):
                raise TypeError(f"date_text takes a string, got {type(v).__name__}")
            return canonicalize_text(v, self._formats)
        raise InterpretationError(f"kind {kind!r} escaped load validation")


def iter_csv(path: str | Path, region: RegionProfile) -> Iterator[dict]:
    """CSV -> field dicts, dialect from the region preset, BOM-tolerant.
    Extra columns beyond the header are dropped (DictReader's None key);
    short rows leave absent fields — the normalizer's blank-cell rule
    turns both into NULL / default semantics."""
    with open(path, newline="", encoding="utf-8-sig") as fh:
        for row in csv.DictReader(fh, delimiter=region.delimiter,
                                  quotechar=region.quotechar):
            yield {k: v for k, v in row.items() if k is not None}


async def run_async(
    db_path: str | Path,
    interpretation: Mapping | str | Path,
    sources: Iterable,
    *,
    batch_size: int = 500,
    queue_max: int = 4,
) -> RunSummary:
    """The main path: compile once, then pump every source through the
    spine. Schema first (migrations are authored, never grown here), then
    this. Raises named config errors before any data flows."""
    interp = load_interpretation(interpretation)
    conn = open_connection(str(db_path))
    try:
        snapshot = load_snapshot(conn, tuple(interp.decl.roles))
        plan = compile_plan(snapshot, interp.decl)
        normalizer = EntryNormalizer(interp.field_kinds, interp.region)
        actor = await WriterActor(conn, queue_max=queue_max).start()
        inserted, updated, skipped, rejects = {}, {}, {}, {}
        batches = 0
        seen = _Seen(0)
        try:
            async for result, _rej in pump(
                _iter_sources(sources, interp.region, seen),
                plan, actor,
                batch_size=batch_size,
                source=interp.label or "entry",
                normalize=normalizer.normalize,
            ):
                batches += 1
                _merge(inserted, result.inserted)
                _merge(updated, result.updated)
                _merge(skipped, result.skipped)
                _merge(rejects, result.rejects)
        finally:
            await actor.stop()
        return RunSummary(
            plan_id=plan.plan_id,
            batches=batches,
            records_seen=seen.value,
            inserted=inserted, updated=updated, skipped=skipped,
            rejects=rejects,
        )
    finally:
        conn.close()


class _Seen:
    """Tiny mutable counter threaded through the source generator."""

    def __init__(self, start: int):
        self.value = start


def _iter_sources(sources, region, seen):
    items = sources if isinstance(sources, (list, tuple)) else [sources]
    for item in items:
        if isinstance(item, Mapping):
            seen.value += 1
            yield item
        else:
            for row in iter_csv(item, region):
                seen.value += 1
                yield row


def _merge(dst: dict, src: Mapping[str, int]) -> None:
    for k, v in src.items():
        dst[k] = dst.get(k, 0) + v


def run(
    db_path: str | Path,
    interpretation: Mapping | str | Path,
    sources: Iterable,
    **kwargs,
) -> RunSummary:
    """Synchronous entry point — the 'main main'. Programmatic callers
    use this; the CLI (python -m dbwork) is a thin wrapper over it."""
    return asyncio.run(run_async(db_path, interpretation, sources, **kwargs))


__all__ = [
    "Interpretation", "RunSummary", "load_interpretation",
    "EntryNormalizer", "iter_csv", "run", "run_async",
]