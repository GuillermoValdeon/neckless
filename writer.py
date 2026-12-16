"""L2 writer — executes one Job inside ONE transaction.

The shape that looked "too brief" — one tx: parents -> keys -> children
-> quarantine — is unrolled here, and the recursion question answers
itself: tables run in topological order, parents before children, keys
substituted downward. Nesting depth costs loop iterations (one per
table), never call depth: manufacturer -> camera -> photo is three
iterations of the same code path, each seeing the keys the previous one
resolved. What cannot be ordered (FK cycles) is deferred to COMMIT via
PRAGMA defer_foreign_keys, which resets per transaction (verified), and
whose violations therefore surface at commit time with batch-level
attribution — the documented price of cycles.

Transaction discipline:
  BEGIN IMMEDIATE
    re-probe existence (the table may be gone since planning: the
    missing-table law re-armed at the boundary)
    load parent existence snapshots (dimensions; one read pass)
    resolve: distinct natural keys, one get-or-create per distinct key
      INSERT ... ON CONFLICT(ident) DO NOTHING RETURNING key
      -> [] means "it already existed or an in-batch owner won" ->
         SELECT by natural key takes the winning key
    insert targets per declared unique policy
    quarantine every Reject (the verifier's ride along in the Job)
    one run-summary row
  COMMIT
Quarantine rows are DATA, not failure: accepted rows, rejects and
counts commit atomically, so a run record cannot drift from its
quarantine. Only an internal failure ROLLBACKs — nothing persists.

Backstop classification: the verifier is the gate, but IntegrityErrors
that still surface (races, deferred FKs at COMMIT, STRICT's own
convertibility rule) are classified into named codes from message text
— verified forms: 'UNIQUE constraint failed', 'NOT NULL constraint
failed', 'FOREIGN KEY constraint failed', 'CHECK constraint failed',
'cannot store ... value in ... column' (STRICT).
"""
from __future__ import annotations

import json
from collections import Counter

import sqlite3

from contracts import Job, JobResult, Reject, Role, TablePlan, UniquePolicy, WritePlan
from dates import now_ns
from errors import IssueCode, WriterInternalError
from schemar import load_snapshot, qident
import resolver
from resolver import GROUP_REF

PIPELINE_QUARANTINE = "pipeline_quarantine"
PIPELINE_RUN = "pipeline_run"

_INFRA_DDL = (
    f"""CREATE TABLE IF NOT EXISTS {PIPELINE_QUARANTINE} (
  reject_id INTEGER PRIMARY KEY,
  batch_id TEXT NOT NULL,
  plan_id TEXT NOT NULL,
  stage TEXT NOT NULL,
  code TEXT NOT NULL,
  table_name TEXT,
  record_seq INTEGER,
  detail TEXT NOT NULL,
  chain TEXT NOT NULL,          -- json [[table, code], ...] outermost first
  fields TEXT,                  -- json snapshot of the record at the failing stage
  created_ns INTEGER NOT NULL
) STRICT""",
    f"""CREATE TABLE IF NOT EXISTS {PIPELINE_RUN} (
  run_id INTEGER PRIMARY KEY,
  batch_id TEXT NOT NULL,
  plan_id TEXT NOT NULL,
  inserted TEXT NOT NULL,       -- json {{table: count}}
  updated TEXT NOT NULL,
  skipped TEXT NOT NULL,
  rejects TEXT NOT NULL,        -- json {{code: count}}
  created_ns INTEGER NOT NULL
) STRICT""",
)


def classify_integrity(message: str) -> IssueCode:
    m = message.lower()
    if "unique constraint failed" in m:
        return IssueCode.UNIQUE_CONFLICT
    if "not null constraint failed" in m:
        return IssueCode.NULL_IN_NOTNULL
    if "foreign key constraint failed" in m:
        return IssueCode.UNRESOLVED_PARENT
    if "check constraint failed" in m:
        return IssueCode.CHECK_VIOLATION
    if "cannot store" in m:  # STRICT conversion refusal, verified wording
        return IssueCode.TYPE_MISMATCH
    return IssueCode.WRITE_REJECTED


def ensure_infra(conn: sqlite3.Connection) -> None:
    """Pipeline-owned tables only. This CREATE IF NOT EXISTS is
    sanctioned; the contrast is deliberate — user tables are never
    created implicitly by the writer, a typo must fail as UnknownTable,
    not grow a silently wrong table."""
    for ddl in _INFRA_DDL:
        conn.execute(ddl)


def execute_job(conn: sqlite3.Connection, job: Job) -> JobResult:
    plan: WritePlan = job.plan
    batch = job.batch
    created_ns = now_ns()
    reject_bag: list[Reject] = list(job.verifier_rejects)
    # every planned table appears, zeros included: consumers read
    # result.inserted[table] without .get() dances
    inserted: Counter = Counter({tp.name: 0 for tp in plan.tables})
    updated: Counter = Counter({tp.name: 0 for tp in plan.tables})
    skipped: Counter = Counter({tp.name: 0 for tp in plan.tables})
    failed_records: dict[int, Reject] = {}      # seq -> the reject that killed it
    failed_groups: dict[int, Reject] = {}       # group index -> parent-side failure

    ensure_infra(conn)
    conn.execute("BEGIN IMMEDIATE")
    try:
        if plan.cycle_edges:
            conn.execute("PRAGMA defer_foreign_keys=ON")

        if batch.records and not plan.tables:
            # The writer trusts pre-verified Jobs; with no tables in the
            # plan there is nothing to check records against, and writing
            # nothing would be silent loss. Impossible through the lawful
            # path (the verifier would have rejected every field) — so
            # this is an internal error, not a quarantine case.
            raise WriterInternalError(
                f"job {batch.batch_id} carries {len(batch.records)} records "
                f"but its plan has no tables"
            )

        # existence backstop: raises UnknownTableError on a table gone
        # missing since planning — rollback, attributed to this Job.
        snapshot = load_snapshot(conn, tuple(tp.name for tp in plan.tables))

        existence = {tp.name: _load_parent_keys(conn, tp)
                     for tp in plan.tables if tp.role is Role.PARENT}
        resolution = resolver.compute(plan, batch.records, existence)
        reject_bag.extend(resolution.rejects)
        dead_seqs = {r.record_seq for r in resolution.rejects}

        keyed: dict[int, object] = {}

        # --- parents: get-or-create per distinct identity, topo order ---
        for g in resolution.groups:
            for owner_seq, cols in g.conflicts:
                reject_bag.append(Reject(
                    code=IssueCode.FIELD_CONFLICT,
                    stage="write",
                    table=g.table,
                    record_seq=owner_seq,
                    detail=f"fields {list(cols)} diverge from the first "
                           f"owner of this identity; first wins",
                    fields=dict(batch.records[owner_seq].fields),
                ))
            if g.hit_key is not None:
                keyed[g.index] = g.hit_key
                continue
            fields = dict(g.fields)
            fields.update(g.wired)          # wired cols: concrete or sentinel
            fields, bad = _substitute(fields, keyed, failed_groups)
            if bad is not None:
                _fail_group(g, failed_groups, bad, f"parent {bad.table} "
                            f"failed upstream")
                _cascade(g, failed_groups, failed_records, batch)
                continue
            if fields is None:
                _fail_group(g, failed_groups, None,
                            "parent key not yet available (forward "
                            "self-reference or cycle)")
                _cascade(g, failed_groups, failed_records, batch)
                continue
            tp = plan.table(g.table)
            key_col = _key_column(tp)
            try:
                key = _insert_get_or_create(conn, tp, key_col, fields)
            except sqlite3.IntegrityError as e:
                failed_groups[g.index] = Reject(
                    code=classify_integrity(str(e)),
                    stage="write",
                    table=g.table,
                    detail=str(e),
                )
                # not counted here: the group failure surfaces as the
                # owners' UNRESOLVED_PARENT rows (its evidence rides in
                # their chain) — counts always equal quarantine rows.
                _cascade(g, failed_groups, failed_records, batch)
                continue
            if key is None:  # DO NOTHING + reselect both missed: impossible
                raise WriterInternalError(
                    f"get-or-create for {g.table} {g.nk!r} produced no key"
                )
            keyed[g.index] = key
            inserted[tp.name] += 1  # parents count: they are real inserts

        # --- targets: project + substitute + insert per policy ---------
        for tp in plan.tables:
            if tp.role is not Role.TARGET:
                continue
            for rec in batch.records:
                seq = rec.seq
                if seq in dead_seqs or seq in failed_records:
                    continue
                fields, fail = _target_fields(tp, rec, resolution, keyed,
                                              failed_groups)
                if fail is not None:
                    failed_records[seq] = fail
                    continue
                try:
                    outcome = _insert_target(conn, tp, fields)
                except sqlite3.IntegrityError as e:
                    code = classify_integrity(str(e))
                    failed_records[seq] = Reject(
                        code=code,
                        stage="write",
                        table=tp.name,
                        record_seq=seq,
                        detail=str(e),
                        fields=dict(rec.fields),
                    )
                    continue
                kind, _key = outcome
                if kind == "inserted":
                    inserted[tp.name] += 1
                elif kind == "updated":
                    updated[tp.name] += 1
                elif kind == "skipped":
                    skipped[tp.name] += 1
                    reject_bag.append(Reject(
                        code=IssueCode.UNIQUE_CONFLICT,
                        stage="write",
                        table=tp.name,
                        record_seq=seq,
                        detail="identity exists; skipped by policy=skip",
                        fields=dict(rec.fields),
                    ))
                elif kind == "noop":
                    skipped[tp.name] += 1  # existed, nothing to update

        # --- quarantine + run summary: data, same commit ---------------
        # counts derive from exactly the rows quarantined: they cannot
        # drift from the evidence, by construction
        rejects_counter = Counter(r.code.value for r in reject_bag)
        rejects_counter.update(r.code.value for r in failed_records.values())
        for r in reject_bag:
            _write_reject(conn, batch, plan, r, created_ns)
        for seq in sorted(failed_records):
            _write_reject(conn, batch, plan, failed_records[seq], created_ns)
        conn.execute(
            f"INSERT INTO {qident(PIPELINE_RUN)} "
            f"(batch_id, plan_id, inserted, updated, skipped, rejects, created_ns) "
            f"VALUES (?, ?, ?, ?, ?, ?, ?)",
            (batch.batch_id, plan.plan_id,
             json.dumps(dict(inserted)), json.dumps(dict(updated)),
             json.dumps(dict(skipped)), json.dumps(dict(rejects_counter)),
             created_ns),
        )
        conn.execute("COMMIT")
    except BaseException:
        try:
            conn.execute("ROLLBACK")
        except sqlite3.OperationalError:
            pass  # tx already gone (e.g. failed COMMIT released it)
        raise

    return JobResult(
        batch_id=batch.batch_id,
        plan_id=plan.plan_id,
        inserted=dict(inserted),
        updated=dict(updated),
        skipped=dict(skipped),
        rejects=dict(rejects_counter),
        created_ns=created_ns,
    )


# ---------------------------------------------------------------- helpers

def _key_column(tp: TablePlan) -> str | None:
    """Single-column key: the rowid alias, or a single-col WITHOUT ROWID pk."""
    alias = tp.rowid_alias
    if alias:
        return alias
    if tp.without_rowid:
        pks = [c.name for c in tp.columns if c.pk > 0]
        if len(pks) == 1:
            return pks[0]
    return None


def _load_parent_keys(conn, tp: TablePlan) -> dict[tuple, object]:
    """Full pass over a parent table: identity -> key. Parent tables are
    dimensions in the intended workloads (cameras, manufacturers); the
    scaling path is pushing the batch's distinct keys into a WHERE clause
    once wired-identifying columns no longer need full context."""
    key_col = _key_column(tp)
    ident = tp.identifying
    if key_col is None or ident is None:
        raise WriterInternalError(
            f"parent {tp.name} lacks a single-column key or identifying set"
        )
    cols = ", ".join(qident(c) for c in ident + (key_col,))
    out = {}
    for row in conn.execute(f"SELECT {cols} FROM {qident(tp.name)}"):
        out[tuple(row[:len(ident)])] = row[-1]
    return out


def _substitute(fields, keyed, failed_groups):
    """Replace (GROUP_REF, idx) sentinels with resolved keys. Returns
    (fields, None) | (None, parent_failure) | (None, None) for forward refs."""
    out = {}
    for k, v in fields.items():
        if isinstance(v, tuple) and len(v) == 2 and v[0] == GROUP_REF:
            idx = v[1]
            if idx in failed_groups:
                return None, failed_groups[idx]
            if idx not in keyed:
                return None, None
            out[k] = keyed[idx]
        else:
            out[k] = v
    return out, None


def _fail_group(g, failed_groups, parent_failure, detail):
    """Mark a parent group failed and count the failure. chain grows by
    the causal hop: child rejects carry (parent_table, parent_code)."""
    if parent_failure is not None:
        chain = parent_failure.chain + ((parent_failure.table,
                                         parent_failure.code.value),)
        code = IssueCode.UNRESOLVED_PARENT
    else:
        chain = ()
        code = IssueCode.UNRESOLVED_PARENT
    failed_groups[g.index] = Reject(
        code=code, stage="write", table=g.table, detail=detail, chain=chain,
    )


def _cascade(g, failed_groups, failed_records, batch):
    """A failed parent group fails all its owners' records with the full
    causal chain attached — the misattribution-proof part of cascading."""
    fail = failed_groups[g.index]
    for seq in g.owners:
        if seq not in failed_records:
            failed_records[seq] = Reject(
                code=IssueCode.UNRESOLVED_PARENT,
                stage="write",
                table=g.table,
                record_seq=seq,
                detail=f"record rides on parent identity {g.nk!r} of "
                       f"{g.table}, which failed",
                chain=fail.chain + ((fail.table, fail.code.value),),
                fields=dict(batch.records[seq].fields),
            )


def _insert_get_or_create(conn, tp, key_col, fields):
    cols = list(fields)
    col_sql = ", ".join(qident(c) for c in cols)
    marks = ", ".join("?" for _ in cols)
    ident_sql = ", ".join(qident(c) for c in tp.identifying)
    sql = (f"INSERT INTO {qident(tp.name)} ({col_sql}) VALUES ({marks}) "
           f"ON CONFLICT ({ident_sql}) DO NOTHING RETURNING {qident(key_col)}")
    row = conn.execute(sql, list(fields.values())).fetchone()
    if row is not None:
        return row[0]
    where = " AND ".join(f"{qident(c)} = ?" for c in tp.identifying)
    nk_vals = [fields[c] for c in tp.identifying]
    row = conn.execute(
        f"SELECT {qident(key_col)} FROM {qident(tp.name)} WHERE {where}",
        nk_vals,
    ).fetchone()
    return row[0] if row else None


def _target_fields(tp, rec, resolution, keyed, failed_groups):
    """Project attributed fields + substitute wired parents. Returns
    (fields, None) or (None, reject)."""
    fields: dict = {}
    for col, ptable in tp.fk_wired.items():
        gidx = resolution.parent_ref.get((ptable, rec.seq))
        if gidx is None:
            return None, Reject(
                code=IssueCode.UNRESOLVED_PARENT,
                stage="write",
                table=tp.name,
                record_seq=rec.seq,
                detail=f"no parent group for {ptable} (record was not an "
                       f"owner; resolver rejected it earlier)",
                fields=dict(rec.fields),
            )
        if gidx in failed_groups:
            bad = failed_groups[gidx]
            return None, Reject(
                code=IssueCode.UNRESOLVED_PARENT,
                stage="write",
                table=tp.name,
                record_seq=rec.seq,
                detail=f"parent {ptable} failed: {bad.detail}",
                chain=bad.chain + ((bad.table, bad.code.value),),
                fields=dict(rec.fields),
            )
        if gidx not in keyed:
            return None, Reject(
                code=IssueCode.UNRESOLVED_PARENT,
                stage="write",
                table=tp.name,
                record_seq=rec.seq,
                detail=f"parent {ptable} key not yet available "
                       f"(forward self-reference or cycle)",
                fields=dict(rec.fields),
            )
        fields[col] = keyed[gidx]
    for fld, col in tp.attribution.items():
        if fld in rec.fields:
            fields[col] = rec.fields[fld]
    return fields, None


def _insert_target(conn, tp: TablePlan, fields):
    """Returns (kind, key). kinds: inserted | skipped | noop | updated."""
    cols = list(fields)
    col_sql = ", ".join(qident(c) for c in cols)
    marks = ", ".join("?" for _ in cols)
    ident = tp.identifying
    if ident is None or tp.unique_policy is None:
        conn.execute(
            f"INSERT INTO {qident(tp.name)} ({col_sql}) VALUES ({marks})",
            list(fields.values()),
        )
        return "inserted", None
    ident_sql = ", ".join(qident(c) for c in ident)
    if tp.unique_policy is UniquePolicy.SKIP:
        cur = conn.execute(
            f"INSERT INTO {qident(tp.name)} ({col_sql}) VALUES ({marks}) "
            f"ON CONFLICT ({ident_sql}) DO NOTHING",
            list(fields.values()),
        )
        return ("inserted", None) if cur.rowcount == 1 else ("skipped", None)
    if tp.unique_policy is UniquePolicy.REJECT:
        where = " AND ".join(f"{qident(c)} = ?" for c in ident)
        nk_vals = [fields[c] for c in ident]
        hit = conn.execute(
            f"SELECT 1 FROM {qident(tp.name)} WHERE {where}", nk_vals
        ).fetchone()
        if hit:
            return "skipped", None  # caller quarantines with policy detail
        conn.execute(
            f"INSERT INTO {qident(tp.name)} ({col_sql}) VALUES ({marks})",
            list(fields.values()),
        )
        return "inserted", None
    # UPDATE: last-wins on the declared key
    where = " AND ".join(f"{qident(c)} = ?" for c in ident)
    nk_vals = [fields[c] for c in ident]
    key_col = _key_column(tp)
    hit = conn.execute(
        f"SELECT {qident(key_col)} FROM {qident(tp.name)} WHERE {where}",
        nk_vals,
    ).fetchone()
    if hit:
        updatable = [c for c in cols if c not in ident]
        if updatable:
            sets = ", ".join(f"{qident(c)} = ?" for c in updatable)
            conn.execute(
                f"UPDATE {qident(tp.name)} SET {sets} WHERE {qident(key_col)} = ?",
                [fields[c] for c in updatable] + [hit[0]],
            )
            return "updated", hit[0]
        return "noop", hit[0]
    conn.execute(
        f"INSERT INTO {qident(tp.name)} ({col_sql}) VALUES ({marks})",
        list(fields.values()),
    )
    return "inserted", None


def _write_reject(conn, batch, plan, r: Reject, created_ns: int) -> None:
    conn.execute(
        f"INSERT INTO {qident(PIPELINE_QUARANTINE)} "
        f"(batch_id, plan_id, stage, code, table_name, record_seq, detail, "
        f"chain, fields, created_ns) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (
            batch.batch_id,
            plan.plan_id,
            r.stage,
            r.code.value,
            r.table,
            r.record_seq,
            r.detail,
            json.dumps([list(p) for p in r.chain]),
            json.dumps(dict(r.fields), default=repr) if r.fields else None,
            created_ns,
        ),
    )


__all__ = [
    "execute_job", "classify_integrity", "ensure_infra",
    "PIPELINE_QUARANTINE", "PIPELINE_RUN",
]