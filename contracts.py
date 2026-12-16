"""L1 contracts — the data structures that travel.

Laws embodied here:
* Config dies at the boundary; contracts are self-sufficient in flight.
  Records carry plain provenance maps — never the adapter object, which
  may be gone by the time the writer dequeues the batch.
* The WritePlan carries everything the writer needs except database
  state: column specs, fk wiring, identifying keys, policies. The writer
  re-probes existence (the table may be gone by apply time) but never
  re-derives the mapping.
* Derived values are never stored twice: counts live in the JobResult;
  quarantine rows are the per-row evidence. One is the summary, the
  other the detail — not two copies of the same fact at different
  granularities.
"""
from __future__ import annotations

import enum
from dataclasses import dataclass, field
from typing import Any, Mapping

from errors import IssueCode

# The result future is set by the runtime layer; L1 only needs "an
# awaitable result". Typed as Any so contracts stays transport-agnostic.
AsyncResult = Any


class Role(str, enum.Enum):
    PARENT = "parent"    # get-or-create by identifying key; children wire to its key
    TARGET = "target"    # inserted per record; unique conflicts follow the declared policy


class UniquePolicy(str, enum.Enum):
    """Target-table unique conflict policy. Declared per table in the
    plan — never improvised at runtime. Conservative default is REJECT:
    SKIP silently drops, UPDATE silently overwrites; both are named
    misattribution hazards unless declared."""

    SKIP = "skip"
    UPDATE = "update"
    REJECT = "reject"


@dataclass(frozen=True, slots=True)
class Record:
    """One incoming row, normalized to SQL raw types by the entry stage.

    seq is batch-scoped and IS the resolution identity: the writer's key
    map is keyed (table, seq). No global ids, no cross-batch identity —
    a batch is the transaction unit.
    """

    seq: int
    fields: Mapping[str, Any]
    provenance: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class Batch:
    batch_id: str
    plan_id: str
    records: tuple[Record, ...]


@dataclass(frozen=True, slots=True)
class Reject:
    """Quarantine envelope: evidence, cleaner than the raw input.

    fields is the record's field snapshot at the failing stage (already
    normalized where the stage got that far) so replay can re-enter at
    the verifier without re-parsing. chain carries the parent failure
    that cascaded here, outermost first, as (table, code) pairs.
    """

    code: IssueCode
    stage: str
    detail: str
    table: str | None = None
    record_seq: int | None = None
    chain: tuple[tuple[str, str], ...] = ()
    fields: Mapping[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class ColumnSpec:
    """Plan-local copy of the column facts the writer needs. Frozen so a
    plan is a value, not a window onto a mutable schema."""

    name: str
    decl_type: str
    notnull: bool
    dflt: str | None
    pk: int          # 0 = not part of PK; 1.. = PK position (xinfo semantics)
    hidden: int      # 0 ordinary; 2 VIRTUAL generated; 3 STORED generated

    @property
    def insertable(self) -> bool:
        return self.hidden == 0


def type_family(decl_type: str) -> str:
    """SQLite declared-type family. STRICT tables admit exactly
    INT/INTEGER/REAL/TEXT/BLOB/ANY; this mapping is deliberately used for
    non-STRICT tables too — stricter than SQLite's affinity coercion,
    because silent coercion is data-quality misattribution."""
    type_ = decl_type.strip().upper()
    if type_.startswith("INT"):
        return "int"
    if type_.startswith(("REAL", "FLOA", "DOUB")):
        return "real"
    if type_.startswith(("TEXT", "CHAR", "CLOB")):
        return "text"
    if type_.startswith("BLOB"):
        return "blob"
    if type_ == "ANY":
        return "any"
    return "numeric"


@dataclass(frozen=True, slots=True)
class TablePlan:
    name: str
    role: Role
    attribution: Mapping[str, str]        # source field -> column
    fk_wired: Mapping[str, str]           # fk column -> parent table (resolution-fed)
    identifying: tuple[str, ...] | None   # natural key for get-or-create / policy
    unique_policy: UniquePolicy | None
    columns: tuple[ColumnSpec, ...]
    without_rowid: bool

    def column(self, name: str) -> ColumnSpec | None:
        for c in self.columns:
            if c.name == name:
                return c
        return None

    @property
    def rowid_alias(self) -> str | None:
        """Single-column PK + INTEGER family + rowid table = the DB assigns
        it. Such a column is never required and is the substitute key."""
        pks = [c for c in self.columns if c.pk > 0]
        if self.without_rowid or len(pks) != 1:
            return None
        pk = pks[0]
        return pk.name if type_family(pk.decl_type) == "int" else None

    @property
    def required_columns(self) -> tuple[str, ...]:
        """NOT NULL without default, minus the auto-assigned alias.
        WITHOUT ROWID pk columns are implicitly NOT NULL even when xinfo
        reports otherwise, so they are required here too."""
        alias = self.rowid_alias
        out = []
        for c in self.columns:
            if not c.insertable:
                continue
            enforced_notnull = c.notnull or (self.without_rowid and c.pk > 0)
            if enforced_notnull and c.dflt is None and c.name != alias:
                out.append(c.name)
        return tuple(out)

    @property
    def insertable_columns(self) -> tuple[str, ...]:
        return tuple(c.name for c in self.columns if c.insertable)


@dataclass(frozen=True, slots=True)
class WritePlan:
    """The compiled artifact: tables in topo order (parents before
    children), everything the writer needs to execute a batch."""

    plan_id: str
    tables: tuple[TablePlan, ...]
    cycle_edges: tuple[tuple[str, str], ...] = ()   # enforced via defer_foreign_keys at COMMIT
    warnings: tuple[str, ...] = ()

    def table(self, name: str) -> TablePlan | None:
        for t in self.tables:
            if t.name == name:
                return t
        return None

    @property
    def claimed_fields(self) -> frozenset[str]:
        return frozenset(f for t in self.tables for f in t.attribution)


@dataclass
class Job:
    """The unit of writer work. done is the future the pump that enqueued
    this job awaits: errors are attributed to the right pump, never to
    whoever reads the log first."""

    batch: Batch
    plan: WritePlan
    verifier_rejects: tuple[Reject, ...] = ()
    done: AsyncResult = None


@dataclass(frozen=True, slots=True)
class JobResult:
    batch_id: str
    plan_id: str
    inserted: Mapping[str, int]
    updated: Mapping[str, int]
    skipped: Mapping[str, int]
    rejects: Mapping[str, int]        # IssueCode value -> count, verifier rejects included
    created_ns: int


__all__ = [
    "Role", "UniquePolicy", "Record", "Batch", "Reject", "ColumnSpec",
    "type_family", "TablePlan", "WritePlan", "Job", "JobResult",
]