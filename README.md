# dbwork — a dependency-aware ingestion spine for SQLite

Working name; rename the package freely. This is the load-bearing spine
from the design conversations: multi-source ingestion where one incoming
row feeds several tables, resolved dependency-first, with every failure
named, quarantined and counted.

## Layout and the layer law

Imports flow strictly downward. The pipeline is the only conductor.

```
dbwork/
  core/     (L1) errors, contracts, dates, regions, schemar
                 imports: stdlib + sqlite3 only
  stages/   (L2) planner, verifier, resolver, writer
                 imports: core/ only; stages import types, never producers
  runtime/  (L3) pipeline (actor + pump), entry (the main wiring)
                 imports: core/ + stages/; the only multi-stage conductor
  __main__.py    CLI: python -m dbwork <db> <interpretation.json> <csv...>
tests/      (L4) 78 tests, real SQLite, no mocks of the database
examples/        a runnable interpretation file + sample CSV
```

Note: `stages/` is a *package* — a directory with an `__init__.py` — not a
single module file. `from ..stages import writer` imports
`dbwork/stages/writer.py` from inside that directory. Nothing named
`stages` is a builtin; it is all part of this package.

## The five laws the code embodies

1. **Async shell, pure core.** Every stage is a pure sync function over
   plain data. I/O lives at the edges: `load_snapshot`, the writer's
   transaction, the actor's `to_thread` hop.
2. **Config dies at the boundary; contracts are self-sufficient in
   flight.** Records carry plain provenance maps; the WritePlan carries
   column specs, wiring, keys and policies. The adapter object never
   travels.
3. **Named failures only.** Plan-time problems raise named exceptions
   (`UnknownTableError`, `NoIdentifyingKey`, ...). Row-time problems
   become typed `IssueCode`s on Reject envelopes — quarantine is
   queryable (`WHERE code = 'UNRESOLVED_PARENT'`), never a log grep.
4. **One quarantine, one commit.** Verifier rejects ride into the
   writer's transaction. Accepted rows + rejects + counts commit
   atomically; counts derive from exactly the quarantined rows, so they
   cannot drift. Only an internal failure rolls back.
5. **The database is the truth at apply time.** The writer re-probes
   existence inside the transaction (the missing-table law re-armed at
   the boundary); nothing is created implicitly except the pipeline's
   own `pipeline_quarantine` / `pipeline_run` infra tables.

## The recursion answer

What looked like "recursion baked into the writer" is the **topological
iteration over the transitive FK closure, unrolled**: tables run in
planned order, parents before children, keys substituted downward. Nesting
depth costs loop iterations (one per table), never call depth.
manufacturer -> camera -> photo is three iterations of the same code
path, each seeing the keys the previous one resolved. FK cycles are the
exception: their edges are deferred to COMMIT via
`PRAGMA defer_foreign_keys` (resets per transaction, verified) and a
resolution-fed key may not cross them (plan-time `CycleNeedsLiteralKey`).

Get-or-create is batch-grain: distinct natural keys per parent table, one
`INSERT ... ON CONFLICT DO NOTHING RETURNING key` per distinct key, reselect
on conflict, fan the keys back out. Divergent non-key fields under one
identity are `FIELD_CONFLICT` evidence (first wins, variant quarantined,
target still inserts).

## Verified SQLite facts baked into the code

Probe scripts kept in the repo that produced them:

* `PRAGMA table_info` on a missing name returns `[]` silently — and an
  index holding the name returns `[]` too. Existence therefore comes from
  the parameterized `sqlite_master` probe with `COLLATE NOCASE`
  (ASCII-only folding, exactly SQLite's identifier rule).
* Generated columns: `hidden` 2/3 in `table_xinfo`, INSERT/UPDATE refuse.
* STRICT converts losslessly: TEXT `'5'` into INTEGER is stored as 5;
  `'abc'` and `1.5` raise. The verifier is deliberately stricter.
* `defer_foreign_keys` resets at COMMIT; DAG violations raise at INSERT
  (per-row attribution), cycle edges at COMMIT.
* A date prefix CHECK must be NULL-safe — `strftime(...) = substr(...)`
  alone admits `'02/04/2019'` because CHECK passes on NULL.
  `dates.iso_check_sql` emits the corrected form.
* `RETURNING` fires only for rows actually inserted under
  `ON CONFLICT DO NOTHING` — the get-or-create primitive.

## Running it end to end

The main wiring lives in `runtime/entry.py`; there are two ways in:

```python
from dbwork.runtime.entry import run
summary = run(db_path, "photos.interpretation.json", ["file1.csv", "file2.csv"])
# summary.plan_id / batches / records_seen / inserted / updated / skipped / rejects
```

or the CLI, which wraps exactly that function:

```
python -m dbwork mydb.sqlite photos.interpretation.json sd-card-01/*.csv
```

The interpretation file is the config that dies at the boundary: tables
with roles (`parent` / `target`), per-table `attribution` (source field ->
column), optional `identifying` keys and `unique_policy`, a `region`
preset (delimiter / decimal / date candidates — see `core/regions.py`),
and per-field `kind`s that drive entry normalization:

| kind | behavior |
| --- | --- |
| `text` | passthrough; the verifier guards the column family |
| `integer` | int or digit-string; floats refused (2**53 law) |
| `epoch_ns` | machine lane: int or digit-string, exact |
| `real` | int/float or numeric string |
| `date_text` | parsed with region formats + ISO fallbacks, rendered to canonical ISO-8601 UTC through the pivot |

A blank CSV cell means ABSENT (NULL / default applies), not an empty
string. Order of operations is strict: the schema must exist first
(migrations are authored, never grown implicitly), the interpretation is
compiled before any data flows (config typos kill the run at startup
with named errors and zero side effects), and every row-level failure —
entry normalization included — quarantines in the same commit as the
accepted rows. Exit code 0 means "the run committed", not "every row was
clean": read `pipeline_quarantine` for that.

`examples/photos.interpretation.json` + `examples/photos_sample.csv`
are a runnable pair — they are the fixture behind the entry tests.

## Running the tests

```
cd dbwork          # this directory (contains dbwork/ and tests/)
python -m pytest tests -q
```

Requires Python ≥ 3.10 and SQLite ≥ 3.37 (STRICT tables; the code
checks nothing below that floor). `pytest-asyncio` for the runtime tests.

## Build order — what to code next

The spine below the line is done and tested. Suggested sequence, each
step independently testable:

1. **Entry normalization** (adapter-side): CSV + sidecar interpretation
   files -> records. Uses `regions.resolve` for dialects and
   `dates.canonicalize_text` / `ns_from_int` per column. Output is the
   Record shape the verifier already consumes. *Why first: it is pure
   and unlocks real data immediately.*
2. **Filesystem walker + hasher**: `os.stat` (`*_ns` passthrough),
   streaming SHA-256, size-twin funnel for duplicate detection, writing
   into `file_registry` / `file_location` via this spine (identity vs
   location schema).
3. **Replay tooling**: read `pipeline_quarantine`, re-drive through the
   verifier (envelopes already carry normalized fields + plan_id).
4. **Multi-mapping runs**: several WritePlans per database (photo
   library vs general CSV targets), one writer actor, plan registry
   keyed by `plan_id`.
5. **Scaling the parent snapshot**: push the batch's distinct natural
   keys into the existence query (`WHERE (k1, k2) IN (...)`) once
   dimension tables outgrow the full-pass assumption — the writer
   documents the seam already.
6. **Deferred-update cycles** (only if a real schema needs one):
   resolution-fed keys across cycles need an UPDATE pass after commit —
   currently refused at plan time with `CycleNeedsLiteralKey`.
