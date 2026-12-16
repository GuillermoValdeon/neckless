"""L2 verifier — plan-aware row checking, pure split.

The old check "no extra fields for no reason" carried a hidden
assumption: one incoming row = one target table. The planner breaks that
assumption by design — one row feeds several tables, so extra fields are
not only allowed but required. The check survives with a new referent:
fields are checked against the WritePlan's attribution, not against one
table's column list.

Checks per record (each a named IssueCode, none of them exceptions):
* UNATTRIBUTED_FIELD — no table in the plan claims this field. The
  misattribution failure: either the mapping is missing an entry or the
  entry stage emitted a field nobody wants.
* MISSING_REQUIRED_FIELD — an attributed field feeding a NOT NULL
  no-default column is absent. Absence of a nullable field is fine
  (NULL / default applies).
* NULL_IN_NOTNULL — explicit null into a NOT NULL column. SQLite would
  reject it at insert anyway; the verifier names it here, with record
  and field attribution, instead of surfacing a bare IntegrityError.
* TYPE_MISMATCH — value type vs the column's declared family. Bools are
  rejected deliberately: SQLite binds them as integers, so a bool in
  flight is a normalization bug at the entry stage, not legitimate data.
* *_ns columns must be integers (the dates law's typeof check at the
  gate; the STRICT table repeats it as the backstop).

The verifier fails the WHOLE record: a record that cannot satisfy its
plan must not partially insert. Partial acceptance exists only at
writer level (parent FIELD_CONFLICT first-wins), where the target row is
still well-defined.

Output: (accepted, rejects) — a pure split. Rejects ride with the Job
into the writer's transaction, so quarantine is one sink in one commit.
"""
from __future__ import annotations

from typing import Mapping

from contracts import Record, Reject, WritePlan, type_family
from errors import IssueCode

_MISSING = object()


def verify_batch(
    plan: WritePlan,
    records: tuple[Record, ...],
) -> tuple[tuple[Record, ...], tuple[Reject, ...]]:
    claimed = plan.claimed_fields
    accepted: list[Record] = []
    rejects: list[Reject] = []

    for rec in records:
        bad = False
        unknown = sorted(f for f in rec.fields if f not in claimed)
        if unknown:
            rejects.append(Reject(
                code=IssueCode.UNATTRIBUTED_FIELD,
                stage="verify",
                detail=f"fields not claimed by any table in plan {plan.plan_id}: {unknown}",
                record_seq=rec.seq,
                fields=dict(rec.fields),
            ))
            bad = True

        for tp in plan.tables:
            for fld, col_name in tp.attribution.items():
                spec = tp.column(col_name)
                if spec is None:  # plan bug; planner audits make this unreachable
                    raise AssertionError(f"plan column {col_name} missing spec")
                v = rec.fields.get(fld, _MISSING)
                if v is _MISSING:
                    if col_name in tp.required_columns:
                        rejects.append(Reject(
                            code=IssueCode.MISSING_REQUIRED_FIELD,
                            stage="verify",
                            table=tp.name,
                            detail=f"field {fld!r} -> required column "
                                   f"{tp.name}.{col_name} is absent",
                            record_seq=rec.seq,
                            fields=dict(rec.fields),
                        ))
                        bad = True
                    continue  # absent nullable: NULL / default applies at insert
                if v is None:
                    alias = tp.rowid_alias
                    if spec.notnull and spec.name != alias:
                        rejects.append(Reject(
                            code=IssueCode.NULL_IN_NOTNULL,
                            stage="verify",
                            table=tp.name,
                            detail=f"explicit null into NOT NULL column "
                                   f"{tp.name}.{col_name} (field {fld!r})",
                            record_seq=rec.seq,
                            fields=dict(rec.fields),
                        ))
                        bad = True
                    continue  # NULL into nullable / the auto-assigned alias: legitimate
                if not _type_ok(spec.decl_type, col_name, v):
                    rejects.append(Reject(
                        code=IssueCode.TYPE_MISMATCH,
                        stage="verify",
                        table=tp.name,
                        detail=f"field {fld!r} -> {tp.name}.{col_name} "
                               f"({spec.decl_type or 'ANY'}): got "
                               f"{type(v).__name__} {v!r}",
                        record_seq=rec.seq,
                        fields=dict(rec.fields),
                    ))
                    bad = True

        if not bad:
            accepted.append(rec)

    return tuple(accepted), tuple(rejects)


def _type_ok(decl_type: str, col_name: str, v: object) -> bool:
    """Declared-family check; *_ns columns are int-only regardless (the
    machine-observation lane never legitimately carries anything else)."""
    if isinstance(v, bool):
        return False  # SQLite binds bool as int; a bool in flight is a bug
    if col_name.endswith("_ns"):
        return isinstance(v, int)
    fam = type_family(decl_type)
    if fam == "int":
        return isinstance(v, int)
    if fam == "real":
        return isinstance(v, (int, float))
    if fam == "text":
        return isinstance(v, str)
    if fam == "blob":
        return isinstance(v, (bytes, bytearray))
    return True  # ANY / numeric: accepted at the gate, backstopped by the table


__all__ = ["verify_batch"]