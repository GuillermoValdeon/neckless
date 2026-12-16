"""L2 resolver — batch-grain get-or-create, pure.

Row-at-a-time get-or-create is the anti-pattern that gives shredding its
slow reputation. Here the work happens at batch grain: collect the
distinct natural keys per parent table (500 photos -> 3 cameras), one
existence lookup per distinct key (the existence snapshot is loaded at
the edge by the writer, inside the transaction), then fan the keys back
out over the records that share them.

A placeholder is not an object — it is the sentinel tuple
(GROUP_REF, index): it travels through dicts as plain data, and the
writer resolves it against its key map. What looks like recursion is the
topological iteration over the transitive FK closure, unrolled: nesting
depth costs table count in a loop, not call depth on the stack.
manufacturer -> camera -> photo is three loop iterations, each seeing
keys the previous one resolved.

Identity rules (SQLite facts, verified):
* UNIQUE treats NULLs as distinct, so a NULL inside an identifying value
  cannot get-or-create anything — such records are rejected
  (IDENTITY_NULL) whole, before grouping.
* Wired columns of a parent (unattributed fk columns fed by resolution)
  resolve against the record's own parent group: concrete key when the
  parent was a hit, sentinel when the parent will be inserted by this
  same batch. This is what makes a camera row carry its manufacturer's
  key whether the manufacturer existed or is being born here.

Divergent non-key fields under the same identity are FIELD_CONFLICT
evidence (first owner wins; the divergent owners are quarantined but
their target part still inserts — partial acceptance, since the target
row is well-defined once the parent key exists).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

from contracts import Record, Reject, Role, TablePlan, WritePlan
from errors import IssueCode

# Sentinel for "the key of group #i, resolved by the writer". Plain tuple:
# hashable, serializable, never a valid SQL parameter by accident.
GROUP_REF = "@grp"


@dataclass(frozen=True, slots=True)
class ParentGroup:
    """One identity (natural key) of one parent table within the batch."""

    index: int
    table: str
    nk: tuple[Any, ...]                     # identifying values; wired parts -> key or sentinel
    owners: tuple[int, ...]                 # record seqs sharing this identity
    hit_key: Any | None                     # existing DB key; None = must insert
    fields: dict[str, Any]                  # attributed columns (first owner)
    wired: dict[str, Any]                   # wired columns -> concrete key or sentinel
    conflicts: tuple[tuple[int, tuple[str, ...]], ...]  # (owner_seq, diverging columns)


@dataclass(frozen=True, slots=True)
class Resolution:
    groups: tuple[ParentGroup, ...]                    # topo order; owner-seq order within a table
    parent_ref: Mapping[tuple[str, int], int]          # (table, seq) -> group index
    rejects: tuple[Reject, ...]


def compute(
    plan: WritePlan,
    records: tuple[Record, ...],
    existence: Mapping[str, Mapping[tuple, Any]],
) -> Resolution:
    rejects: list[Reject] = []
    parent_ref: dict[tuple[str, int], int] = {}
    groups: list[ParentGroup] = []

    for tp in plan.tables:
        if tp.role is not Role.PARENT or tp.identifying is None:
            continue
        col_field = {col: fld for fld, col in tp.attribution.items()}
        buckets: dict[tuple, dict] = {}
        order: list[tuple] = []

        for rec in records:
            nk: list[Any] = []
            wired_vals: dict[str, Any] = {}
            ok = True
            for col in tp.identifying:
                if col in tp.fk_wired:
                    v, good = _wired_value(tp, col, rec.seq, parent_ref, groups)
                    if not good:
                        rejects.append(_reject(
                            rec, tp,
                            detail=f"identifying column {tp.name}.{col} rides "
                                   f"on a parent identity rejected upstream",
                            chain=((tp.fk_wired[col], IssueCode.UNRESOLVED_PARENT.value),),
                        ))
                        ok = False
                        break
                    nk.append(v)
                    wired_vals[col] = v
                else:
                    fld = col_field.get(col)
                    v = rec.fields.get(fld) if fld is not None else None
                    if v is None:
                        rejects.append(_reject(
                            rec, tp,
                            detail=f"identifying column {tp.name}.{col} is "
                                   f"NULL in this record; NULLs are distinct "
                                   f"under UNIQUE and cannot get-or-create",
                            code=IssueCode.IDENTITY_NULL,
                        ))
                        ok = False
                        break
                    nk.append(v)
            if not ok:
                continue
            for col in tp.fk_wired:
                if col in wired_vals:
                    continue  # identifying wired cols already resolved
                v, good = _wired_value(tp, col, rec.seq, parent_ref, groups)
                if not good:
                    rejects.append(_reject(
                        rec, tp,
                        detail=f"wired column {tp.name}.{col} rides on a "
                               f"parent identity rejected upstream",
                        chain=((tp.fk_wired[col], IssueCode.UNRESOLVED_PARENT.value),),
                    ))
                    ok = False
                    break
                wired_vals[col] = v
            if not ok:
                continue

            nk_tuple = tuple(nk)
            bucket = buckets.get(nk_tuple)
            if bucket is None:
                buckets[nk_tuple] = {
                    "owners": [rec.seq],
                    "fields": _project(tp, rec),
                    "wired": wired_vals,
                    "conflicts": [],
                }
                order.append(nk_tuple)
            else:
                bucket["owners"].append(rec.seq)
                diverging = _conflicts(tp, bucket["fields"], rec)
                if diverging:
                    bucket["conflicts"].append((rec.seq, diverging))

        for nk_tuple in order:
            b = buckets[nk_tuple]
            hit = existence.get(tp.name, {}).get(nk_tuple)
            # an nk containing a sentinel can never match the DB snapshot
            # (the parent row does not exist yet) — by design.
            g = ParentGroup(
                index=len(groups),
                table=tp.name,
                nk=nk_tuple,
                owners=tuple(b["owners"]),
                hit_key=hit,
                fields=b["fields"],
                wired=dict(b["wired"]),
                conflicts=tuple(b["conflicts"]),
            )
            groups.append(g)
            for seq in b["owners"]:
                parent_ref[(tp.name, seq)] = g.index

    return Resolution(groups=tuple(groups), parent_ref=parent_ref,
                      rejects=tuple(rejects))


def _wired_value(tp, col, seq, parent_ref, groups):
    """Concrete key if the record's parent group was a hit, sentinel if
    the parent group will be inserted by this batch."""
    parent_table = tp.fk_wired[col]
    gidx = parent_ref.get((parent_table, seq))
    if gidx is None:
        return None, False
    g = groups[gidx]
    return (g.hit_key if g.hit_key is not None else (GROUP_REF, gidx)), True


def _reject(rec, tp, detail, code=IssueCode.UNRESOLVED_PARENT, chain=()) -> Reject:
    return Reject(
        code=code,
        stage="resolve",
        table=tp.name,
        record_seq=rec.seq,
        detail=detail,
        chain=tuple(chain),
        fields=dict(rec.fields),
    )


def _project(tp: TablePlan, rec: Record) -> dict[str, Any]:
    """First-owner fields for the parent insert. Present nullable fields
    included; absent fields omitted (default applies); NULL kept (the
    verifier already admitted NULL only into nullable columns). Wired
    columns are not in attribution — they travel separately in `wired`."""
    out: dict[str, Any] = {}
    for fld, col in tp.attribution.items():
        if fld in rec.fields:
            out[col] = rec.fields[fld]
    return out


def _conflicts(tp: TablePlan, first: Mapping[str, Any], rec: Record) -> tuple[str, ...]:
    """Attributed non-key fields that diverge from the first owner's
    values under the same identity."""
    diverging = []
    for fld, col in tp.attribution.items():
        if col in tp.identifying:
            continue
        if fld in rec.fields and col in first and rec.fields[fld] != first[col]:
            diverging.append(col)
    return tuple(diverging)


__all__ = ["ParentGroup", "Resolution", "compute", "GROUP_REF"]