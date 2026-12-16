"""L2 planner — compile-then-execute, static half.

The declared mapping is compiled ONCE per schema version into a frozen
WritePlan; the writer executes it over flowing batches. This is the
shape every schema-driven ETL tool converges on (dbt, SSIS mapping
specs): compile a plan from metadata, execute it over data.

The mapping DECLARES field->column attribution; the planner never infers
attribution from data. Schema-derived things are compiled here:
topological insert order, FK wiring, identifying keys, required-column
coverage. Every audit below is a nameable failure that would otherwise
surface per-row at insert time with the wrong attribution.

Audits:
* every declared table exists and is a table (catalog probe; empty
  PRAGMA results never decide existence)
* attributed columns exist, are insertable (generated columns reject
  INSERT by definition)
* every required column (NOT NULL, no default, not the rowid alias) is
  covered by attribution, FK wiring, or auto-assignment — reject at plan
  time instead of failing every row
* every PARENT-role table has an identifying key: a parent reachable
  only by rowid cannot be get-or-created deterministically
* unattributed single-column FK edges to parent-role tables are wired
  to the parent's resolution; wiring across a FK cycle is refused (a
  resolution-fed key cannot precede its own parent's insert) — literal
  keys plus defer_foreign_keys are the way through a cycle
* unique policies require an identifying key (ON CONFLICT needs a
  target); the conservative default for an undeclared policy is REJECT
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Mapping

from contracts08 import (
    ColumnSpec, Role, TablePlan, UniquePolicy, WritePlan,
)
from errors import (
    AmbiguousIdentifyingKey, CycleNeedsLiteralKey, FkWiringToNonParent,
    GeneratedColumnMapped, InvalidIdentifyingKey, NoIdentifyingKey,
    PlanError, RequiredColumnUncovered, UniquePolicyWithoutKey,
    UnknownColumnMapped,
)
from schemar08 import SchemaSnapshot, TableShape


@dataclass(frozen=True, slots=True)
class MappingDecl:
    """The declaration: which table plays which role, which source field
    feeds which column. Optional identifying keys and unique policies
    (auto-picked / defaulted where unambiguous — see audits)."""

    roles: Mapping[str, Role]
    attribution: Mapping[str, Mapping[str, str]]
    identifying: Mapping[str, tuple[str, ...]] = field(default_factory=dict)
    unique_policy: Mapping[str, UniquePolicy] = field(default_factory=dict)


def compile_plan(snapshot: SchemaSnapshot, decl: MappingDecl) -> WritePlan:
    warnings: list[str] = []
    tables: list[TablePlan] = []

    for name in snapshot.topo:
        if name not in decl.roles:
            raise PlanError(
                f"table {name!r} is in the snapshot but not declared in roles"
            )
        role = decl.roles[name]
        shape: TableShape = snapshot.shapes[name]
        attr = dict(decl.attribution.get(name, {}))

        # --- attribution audit -------------------------------------
        col_spec = {c.name: c for c in shape.columns}
        for fld, col in attr.items():
            spec = col_spec.get(col)
            if spec is None:
                raise UnknownColumnMapped(f"table {name} has no column {col!r} "
                                          f"(mapped from field {fld!r})")
            if spec.hidden != 0:
                raise GeneratedColumnMapped(
                    f"column {name}.{col} is generated (hidden={spec.hidden}) "
                    f"and rejects INSERT/UPDATE; map its source columns instead"
                )

        # --- fk wiring ----------------------------------------------
        fk_wired: dict[str, str] = {}
        for edge in snapshot.fk_edges[name]:
            if len(edge.from_cols) != 1:
                warnings.append(
                    f"composite fk edge {name}{edge.from_cols} -> "
                    f"{edge.to_table}: left to attribution (no auto-wiring)"
                )
                continue
            col = edge.from_cols[0]
            if col in attr.values():
                continue  # explicit key travels as attributed data
            parent_role = decl.roles.get(edge.to_table)
            if parent_role is Role.PARENT:
                if name in snapshot.cycle_members or edge.to_table in snapshot.cycle_members:
                    raise CycleNeedsLiteralKey(
                        f"wired fk {name}.{col} -> {edge.to_table} crosses a FK "
                        f"cycle; attribute the column (literal key) or break "
                        f"the cycle with a nullable edge"
                    )
                parent_shape = snapshot.shapes[edge.to_table]
                key_col = _single_key_column(parent_shape)
                if key_col is None:
                    warnings.append(
                        f"parent {edge.to_table} has no single-column key; "
                        f"fk column {name}.{col} must be attributed instead"
                    )
                    continue
                fk_wired[col] = edge.to_table
            elif parent_role is Role.TARGET:
                raise FkWiringToNonParent(
                    f"fk {name}.{col} references {edge.to_table}, which is a "
                    f"target-role table: explicit keys must travel as "
                    f"attributed fields, resolution feeds only parents"
                )
            # parent not in the plan: the column must be attributed or NULL;
            # required-coverage below rejects the impossible combination.
            elif col not in attr.values() and name not in snapshot.cycle_members:
                warnings.append(
                    f"fk {name}.{col} -> {edge.to_table} references a table "
                    f"outside the plan: supply the key as an attributed field "
                    f"or it stays NULL"
                )

        # --- identifying key ------------------------------------------
        ident = decl.identifying.get(name)
        if ident is not None:
            _validate_identifying(shape, ident)
        else:
            ident = _auto_identifying(shape, role, name, warnings)

        policy = decl.unique_policy.get(name)
        if policy is not None and ident is None:
            raise UniquePolicyWithoutKey(
                f"unique policy {policy.value!r} on {name} needs an "
                f"identifying key; ON CONFLICT has nothing to target"
            )
        if policy is UniquePolicy.UPDATE and shape.rowid_alias is None:
            raise UniquePolicyWithoutKey(
                f"unique policy 'update' on {name} needs a single-column "
                f"key (rowid alias) to address the existing row; {name} "
                f"has none — use reject or skip, or add a surrogate key"
            )
        if policy is None and role is Role.TARGET and ident is not None:
            policy = UniquePolicy.REJECT  # conservative default: no silent drop, no silent overwrite
            warnings.append(
                f"target {name} has an identifying key but no declared "
                f"policy; defaulted to REJECT (declare skip/update/reject "
                f"explicitly to change it)"
            )

        if ident is not None:
            for col in ident:
                if not col_spec[col].notnull:
                    warnings.append(
                        f"identifying column {name}.{col} is nullable: SQLite "
                        f"UNIQUE treats NULLs as distinct, so a NULL identity "
                        f"cannot get-or-create; such rows are rejected "
                        f"(IDENTITY_NULL) at resolve time"
                    )

        # --- required coverage ------------------------------------------
        alias = shape.rowid_alias
        covered = set(attr.values()) | set(fk_wired)
        if alias:
            covered.add(alias)
        for col in shape.required_columns:
            if col not in covered:
                raise RequiredColumnUncovered(name, col)

        tables.append(TablePlan(
            name=name,
            role=role,
            attribution=dict(attr),
            fk_wired=dict(fk_wired),
            identifying=ident,
            unique_policy=policy,
            columns=tuple(
                ColumnSpec(name=c.name, decl_type=c.decl_type, notnull=c.notnull,
                           dflt=c.dflt, pk=c.pk, hidden=c.hidden)
                for c in shape.columns
            ),
            without_rowid=shape.without_rowid,
        ))

    return WritePlan(
        plan_id=_plan_id(decl, snapshot),
        tables=tuple(tables),
        cycle_edges=tuple(snapshot.cycle_edges),
        warnings=tuple(warnings),
    )


def _single_key_column(shape: TableShape) -> str | None:
    """The single-column key a parent must offer for key substitution:
    the rowid alias, or a single-column WITHOUT ROWID pk."""
    if shape.rowid_alias:
        return shape.rowid_alias
    if shape.without_rowid:
        pks = [c.name for c in shape.columns if c.pk > 0]
        if len(pks) == 1:
            return pks[0]
    return None


def _validate_identifying(shape: TableShape, ident: tuple[str, ...]) -> None:
    col_names = {c.name for c in shape.columns if c.hidden == 0}
    unknown = [c for c in ident if c not in col_names]
    if unknown:
        raise InvalidIdentifyingKey(
            f"identifying key {ident} of {shape.name} names unknown "
            f"columns {unknown}"
        )
    if not any(sorted(u) == sorted(ident) for u in shape.uniques):
        raise InvalidIdentifyingKey(
            f"identifying key {ident} of {shape.name} is not a declared "
            f"unique constraint; found: {shape.uniques}"
        )


def _auto_identifying(shape: TableShape, role: Role, name: str,
                      warnings: list[str]) -> tuple[str, ...] | None:
    """Unambiguous single candidate auto-picks; multiple candidates need a
    declaration; a parent without any candidate is uncompilable."""
    candidates = [u for u in shape.uniques
                  if all(c in {c2.name for c2 in shape.columns if c2.hidden == 0}
                         for c in u)]
    if len(candidates) == 1:
        return candidates[0]
    if len(candidates) > 1:
        raise AmbiguousIdentifyingKey(
            f"{name} has several unique constraints {candidates}; declare "
            f"which one identifies rows"
        )
    if role is Role.PARENT:
        raise NoIdentifyingKey(
            f"parent {name} has no unique constraint to get-or-create by; "
            f"a parent reachable only by rowid would duplicate on every batch"
        )
    return None


def _plan_id(decl: MappingDecl, snapshot: SchemaSnapshot) -> str:
    """Content hash: the plan is a value; the same declaration against
    the same schema always yields the same id (reject provenance cites
    it, so replay knows which mapping produced a quarantine row)."""
    def norm(mapping):
        if mapping is None:
            return None
        if isinstance(mapping, dict):
            return {k: norm(v) for k, v in sorted(mapping.items())}
        if isinstance(mapping, tuple):
            return [norm(v) for v in mapping]
        if isinstance(mapping, (str, int, float, bool)) or mapping is None:
            return mapping
        return str(mapping)

    roles = {k: v.value for k, v in decl.roles.items()}
    payload = {
        "roles": norm(roles),
        "attribution": norm(dict(decl.attribution)),
        "identifying": norm({k: list(v) for k, v in decl.identifying.items()}),
        "unique_policy": norm({k: v.value for k, v in decl.unique_policy.items()}),
        "tables": norm({name: {"topo_index": i,
                               "without_rowid": snapshot.shapes[name].without_rowid,
                               "uniques": [list(u) for u in snapshot.shapes[name].uniques],
                               "required": list(snapshot.shapes[name].required_columns)}
                        for i, name in enumerate(snapshot.topo)}),
    }
    return hashlib.sha256(
        json.dumps(payload, sort_keys=True, default=repr).encode()
    ).hexdigest()[:16]


__all__ = ["MappingDecl", "compile_plan"]