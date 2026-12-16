"""L1 schemar — schema introspection as pure data.

The edge loads; the core decides. Everything here reads, never writes.

Verified facts this module relies on (SQLite 3.54.1, probe scripts kept
under scripts/):

* PRAGMA table_info/table_xinfo on a missing name returns [] silently —
  so table existence NEVER rides on an empty pragma result. The catalog
  query below is the source of truth: parameterized (the object name
  travels as data, the only such place in SQLite), compared with
  COLLATE NOCASE (ASCII-only folding, exactly SQLite's identifier rule —
  Python's str.lower() folds Unicode and would over-match).
* An empty table_info result is ambiguous: an index holding the same
  name also yields []. The catalog resolves the three-way state:
  absent / name held by a non-table / table.
* Generated columns carry hidden=2 (VIRTUAL) / 3 (STORED) in table_xinfo
  and reject INSERT/UPDATE ('cannot INSERT into generated column ...').
* WITHOUT ROWID and STRICT are detected from the sqlite_master.sql text
  (suffix / token) — there is no pragma that reports them directly.
* rowid-alias rule: single-column PK + INTEGER family + rowid table ->
  the database assigns the key; such a column is never required.
* STRICT converts losslessly: TEXT '5' into an INTEGER column is stored
  as integer 5; 'abc' and REAL 1.5 raise IntegrityError. The verifier is
  deliberately stricter than this backstop.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Mapping

import sqlite3

from contracts import type_family
from errors import IntrospectionError, TargetNotTableError, UnknownTableError

_ASCII_FOLD = str.maketrans(
    "ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz"
)


def fold_ascii(name: str) -> str:
    """Mirror SQLite's identifier folding: ASCII letters only."""
    return name.translate(_ASCII_FOLD)


@dataclass(frozen=True, slots=True)
class ColumnShape:
    name: str
    decl_type: str
    notnull: bool
    dflt: str | None
    pk: int
    hidden: int


@dataclass(frozen=True, slots=True)
class FkEdge:
    """One foreign-key constraint of a table. to_cols is None when the
    edge references the parent's implicit primary key."""

    from_cols: tuple[str, ...]
    to_table: str
    to_cols: tuple[str, ...] | None


@dataclass(frozen=True, slots=True)
class TableShape:
    name: str
    obj_type: str
    columns: tuple[ColumnShape, ...]
    without_rowid: bool
    strict: bool
    sql: str
    uniques: tuple[tuple[str, ...], ...]   # declared UNIQUE constraints + WITHOUT ROWID pk

    @property
    def insertable_columns(self) -> tuple[str, ...]:
        return tuple(c.name for c in self.columns if c.hidden == 0)

    @property
    def rowid_alias(self) -> str | None:
        pks = [c for c in self.columns if c.pk > 0]
        if self.without_rowid or len(pks) != 1:
            return None
        pk = pks[0]
        return pk.name if type_family(pk.decl_type) == "int" else None

    @property
    def required_columns(self) -> tuple[str, ...]:
        alias = self.rowid_alias
        out = []
        for c in self.columns:
            if c.hidden != 0:
                continue
            enforced = c.notnull or (self.without_rowid and c.pk > 0)
            if enforced and c.dflt is None and c.name != alias:
                out.append(c.name)
        return tuple(out)


def load_table_catalog(conn: sqlite3.Connection, schema: str = "main") -> dict[str, str]:
    """name -> object type, one query, per schema. The parameterized
    probe: object names as data, not code."""
    if schema == "temp":
        source = "temp.sqlite_master"
    else:
        source = f'"{schema.replace(chr(34), chr(34) * 2)}".sqlite_master'
    return {
        name: obj_type
        for name, obj_type in conn.execute(f"SELECT name, type FROM {source}")
    }


def resolve_table(catalog: Mapping[str, str], name: str, schema: str = "main") -> str:
    """Three-way resolution, returns the stored-cased table name.
    Identifiers fold ASCII-insensitively; the namespace guarantees at
    most one hit."""
    if name in catalog:
        stored = name
    else:
        hits = [k for k in catalog if fold_ascii(k) == fold_ascii(name)]
        if not hits:
            raise UnknownTableError(name, schema)
        stored = hits[0]  # namespace uniqueness: len(hits) <= 1 by construction
    obj_type = catalog[stored]
    if obj_type != "table":
        raise TargetNotTableError(stored, obj_type)
    return stored


def load_table_shape(conn: sqlite3.Connection, name: str, schema: str = "main") -> TableShape:
    """Catalog probe first, then the shape. An empty xinfo after a
    confirmed table is an internal bug, not a missing table."""
    catalog = load_table_catalog(conn, schema)
    stored = resolve_table(catalog, name, schema)
    xinfo = conn.execute(f"PRAGMA table_xinfo({qident(stored)})").fetchall()
    if not xinfo:
        raise IntrospectionError(
            f"table {stored!r} confirmed by the catalog but table_xinfo is empty."
        )
    columns = tuple(
        ColumnShape(name=r[1], decl_type=r[2], notnull=bool(r[3]), dflt=r[4],
                    pk=int(r[5]), hidden=int(r[6]))
        for r in xinfo
    )
    sql_row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE name = ?", (stored,)
    ).fetchone()
    sql = sql_row[0] or ""
    shape = TableShape(
        name=stored,
        obj_type="table",
        columns=columns,
        without_rowid=bool(re.search(
            r"\bWITHOUT\s+ROWID\s*(,\s*STRICT)?\s*$", sql, re.IGNORECASE)),
        strict=bool(re.search(
            r"\bSTRICT\s*(,\s*WITHOUT\s+ROWID)?\s*$", sql, re.IGNORECASE)),
        sql=sql,
        uniques=load_unique_constraints(conn, stored),
    )
    return shape


def load_unique_constraints(conn: sqlite3.Connection, table: str) -> tuple[tuple[str, ...], ...]:
    """Declared unique constraints via PRAGMA index_list (origin 'u' user
    or 'pk' the implicit WITHOUT ROWID / composite-pk index), skipping
    partial and expression indexes. The rowid-alias PK produces no index
    and is correctly absent here."""
    out = []
    for _seq, idx_name, unique, origin, partial in conn.execute(
        f"PRAGMA index_list({qident(table)})"
    ):
        if not unique or origin not in ("u", "pk") or partial:
            continue
        cols = []
        ok = True
        for _s, _cid, col in conn.execute(f"PRAGMA index_info({qident(idx_name)})"):
            if col is None:  # expression index: not a usable natural key
                ok = False
                break
            cols.append(col)
        if ok and cols:
            out.append(tuple(cols))
    return tuple(out)


def load_foreign_keys(conn: sqlite3.Connection, table: str) -> tuple[FkEdge, ...]:
    """FK constraints grouped by constraint id (composite edges share an
    id). Column order inside an edge follows the constraint definition."""
    rows = list(conn.execute(f"PRAGMA foreign_key_list({qident(table)})"))
    by_id: dict[int, dict] = {}
    for row in rows:  # (id, seq, table, from, to, on_update, on_delete, match)
        rid, _seq, to_table, from_col, to_col = row[:5]
        edge = by_id.setdefault(rid, {"to": to_table, "from": [], "to_cols": []})
        edge["from"].append(from_col)
        edge["to_cols"].append(to_col)
    edges = []
    for rid in sorted(by_id):
        e = by_id[rid]
        to_cols = tuple(e["to_cols"]) if all(c is not None for c in e["to_cols"]) else None
        edges.append(FkEdge(tuple(e["from"]), e["to"], to_cols))
    return tuple(edges)


def topo_order(
    shapes: Mapping[str, TableShape],
    fk_edges: Mapping[str, tuple[FkEdge, ...]],
) -> tuple[tuple[str, ...], tuple[tuple[str, str], ...], tuple[str, ...]]:
    """Kahn topological order over table->table FK edges. Self-referential
    edges are dropped from ordering (a table's own rows cannot order it)
    and reported as cycle edges: enforcement for them happens via
    defer_foreign_keys at COMMIT, verified to reset per transaction.
    Returns (order, cycle_edges, cycle_members): cycle members are appended
    to the order deterministically so a plan still covers every table;
    the writer defers their FK edges to COMMIT. Deterministic overall:
    alphabetical tiebreak so plans are reproducible."""
    names = sorted(shapes)
    deps: dict[str, set[str]] = {n: set() for n in names}
    cycle_edges: list[tuple[str, str]] = []
    for tbl, edges in fk_edges.items():
        if tbl not in deps:
            continue
        for e in edges:
            if e.to_table not in deps:
                continue  # references outside the planned set
            if e.to_table == tbl:
                cycle_edges.append((tbl, tbl))  # dropped per the self-ref law
                continue
            deps[tbl].add(e.to_table)  # tbl depends on its parent
    order: list[str] = []
    resolved: set[str] = set()
    pending = set(names)
    while True:
        ready = sorted(n for n in pending if deps[n] <= resolved)
        if not ready:
            break
        order.extend(ready)
        resolved.update(ready)
        pending.difference_update(ready)
    cycle_members: list[str] = []
    if pending:
        # FK cycles among `pending`: append in deterministic order so the
        # plan still covers every table; the writer turns on
        # defer_foreign_keys for the batch and the commit arbitrates.
        cycle_members = sorted(pending)
        order.extend(cycle_members)
        for tbl in cycle_members:
            for parent in sorted(deps[tbl] & pending):
                if (tbl, parent) not in cycle_edges:
                    cycle_edges.append((tbl, parent))
    return tuple(order), tuple(cycle_edges), tuple(cycle_members)


@dataclass(frozen=True, slots=True)
class SchemaSnapshot:
    """Everything the planner needs, loaded once at the boundary. Shapes
    are frozen values — the snapshot is a value, not a live connection."""

    catalog: Mapping[str, str]
    shapes: Mapping[str, TableShape]
    fk_edges: Mapping[str, tuple[FkEdge, ...]]
    topo: tuple[str, ...]
    cycle_edges: tuple[tuple[str, str], ...]
    cycle_members: tuple[str, ...] = ()


def load_snapshot(conn: sqlite3.Connection, tables: tuple[str, ...],
                  schema: str = "main") -> SchemaSnapshot:
    """Resolve every requested table (raises UnknownTableError /
    TargetNotTableError on the first bad name — plan-time fails loud),
    then load shapes, FK edges and the topo order of the induced graph."""
    catalog = load_table_catalog(conn, schema)
    shapes: dict[str, TableShape] = {}
    fks: dict[str, tuple[FkEdge, ...]] = {}
    for name in tables:
        stored = resolve_table(catalog, name, schema)
        shapes[name] = load_table_shape(conn, stored, schema)
        fks[name] = load_foreign_keys(conn, stored)
    order, cycle_edges, cycle_members = topo_order(shapes, fks)
    return SchemaSnapshot(catalog=catalog, shapes=shapes, fk_edges=fks,
                          topo=order, cycle_edges=cycle_edges,
                          cycle_members=cycle_members)


def qident(name: str) -> str:
    """Quote an identifier for embedding in PRAGMA/DDL text (PRAGMA
    arguments cannot be bound parameters — verified)."""
    return '"' + name.replace('"', '""') + '"'


__all__ = [
    "ColumnShape", "FkEdge", "TableShape", "SchemaSnapshot",
    "load_table_catalog", "resolve_table", "load_table_shape",
    "load_unique_constraints", "load_foreign_keys", "topo_order",
    "load_snapshot", "fold_ascii", "qident",
]