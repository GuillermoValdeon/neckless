"""L1 errors — the named failure taxonomy.

Law: every check that can fail must fail with a *named* error whose
remediation is nameable. Errors live in L1 so every layer imports the
type, never the producer.

Two families, deliberately different mechanisms:

* Plan-time exceptions (DbWorkError tree) — raised while compiling a
  WritePlan or introspecting the schema. The batch never enters the
  pipeline; the fix is a mapping or schema fix.

* Row-time issue codes (IssueCode) — attached to Reject envelopes and
  persisted to quarantine. They quarantine data, they never raise: one
  bad row must not kill a batch of ten thousand. Each code names a
  failure scenario the contract audit would demand.
"""
from __future__ import annotations

import enum


class DbWorkError(Exception):
    """Base for plan-time and introspection failures."""


class UnknownTableError(DbWorkError):
    """The target table does not exist in the probed schema.

    Remediation: fix the table name in the mapping, or run the missing
    migration. Named so an empty PRAGMA result can never masquerade as
    "no insertable columns" downstream.
    """

    def __init__(self, name: str, schema: str = "main"):
        self.name = name
        self.schema = schema
        super().__init__(f"no table named {name!r} in schema {schema!r}.")


class TargetNotTableError(DbWorkError):
    """The name exists in the schema but is held by a non-table object
    (view, index, trigger). Remediation differs from UnknownTableError —
    this is a name collision, not a missing migration."""

    def __init__(self, name: str, found_type: str):
        self.name = name
        self.found_type = found_type
        super().__init__(f"name {name!r} is held by a {found_type}, not a table.")


class IntrospectionError(DbWorkError):
    """An introspection result contradicts a confirmed state (e.g. empty
    table_xinfo after the catalog confirmed a table). Unreachable state
    means our code is wrong, never the user's data."""


class PlanError(DbWorkError):
    """Base: the declared mapping cannot be compiled against the schema."""


class RequiredColumnUncovered(PlanError):
    """A NOT NULL column without default is attributed by no field, fed
    by no FK wiring, and is not a rowid alias. The insert would fail for
    every row — reject at plan time, not per row."""

    def __init__(self, table: str, column: str):
        self.table = table
        self.column = column
        super().__init__(f"required column {table}.{column} is not covered by the mapping.")


class NoIdentifyingKey(PlanError):
    """A parent-role table has no unique constraint to get-or-create by.
    A parent reachable only by rowid cannot be resolved deterministically:
    the next batch would insert a duplicate parent."""


class AmbiguousIdentifyingKey(PlanError):
    """Several unique constraints could serve as the natural key; the
    mapping must declare which one identifies a parent."""


class InvalidIdentifyingKey(PlanError):
    """The declared identifying key is not a unique constraint of the
    table (or names unknown columns)."""


class GeneratedColumnMapped(PlanError):
    """A generated column (hidden=2/3) was attributed; it rejects INSERT
    and UPDATE by definition — map the source columns it derives from."""


class UnknownColumnMapped(PlanError):
    """An attributed column does not exist in the table. Typo class:
    reject at plan time, not once per row."""


class CycleNeedsLiteralKey(PlanError):
    """A resolution-fed (wired) FK column crosses a FK cycle. A key that
    only exists after the parent's insert cannot also precede it in the
    same transaction without a deferred UPDATE pass. Either attribute the
    FK column (a literal key, enforced at COMMIT via defer_foreign_keys)
    or break the cycle with a nullable edge."""


class FkWiringToNonParent(PlanError):
    """An unattributed FK column was to be wired to a table that is not a
    parent-role participant. Explicit keys must travel as attributed
    fields; resolution-fed keys only exist for parents."""


class UniquePolicyWithoutKey(PlanError):
    """A unique policy was declared for a table with no identifying key;
    there is nothing for ON CONFLICT to target."""


class UnknownRegionError(DbWorkError):
    """The region preset name is not in the builtin set."""


class WriterInternalError(DbWorkError):
    """An unreachable state inside the writer (e.g. a confirmed table
    returned an empty projection). This is an assertion by exception: it
    means a bug in dbwork, never bad input data."""


class IssueCode(str, enum.Enum):
    """Row-time issue codes for Reject envelopes. Stable string values:
    quarantine is queried with WHERE code = '...'."""

    UNATTRIBUTED_FIELD = "UNATTRIBUTED_FIELD"      # no table in the plan claims this field
    MISSING_REQUIRED_FIELD = "MISSING_REQUIRED_FIELD"  # attributed, required, absent from the row
    NULL_IN_NOTNULL = "NULL_IN_NOTNULL"            # explicit null into a NOT NULL column
    TYPE_MISMATCH = "TYPE_MISMATCH"                # value's type vs declared column family
    IDENTITY_NULL = "IDENTITY_NULL"                # NULL inside an identifying (natural-key) value
    FIELD_CONFLICT = "FIELD_CONFLICT"              # same identity, divergent non-key fields (first wins)
    UNIQUE_CONFLICT = "UNIQUE_CONFLICT"            # target unique constraint, per declared policy
    UNRESOLVED_PARENT = "UNRESOLVED_PARENT"        # cascaded: this record's parent failed upstream
    CHECK_VIOLATION = "CHECK_VIOLATION"            # table CHECK rejected at write time
    WRITE_REJECTED = "WRITE_REJECTED"              # unclassified IntegrityError backstop


__all__ = [
    "DbWorkError", "UnknownTableError", "TargetNotTableError",
    "IntrospectionError", "PlanError", "RequiredColumnUncovered",
    "NoIdentifyingKey", "AmbiguousIdentifyingKey", "InvalidIdentifyingKey",
    "GeneratedColumnMapped", "UnknownColumnMapped", "CycleNeedsLiteralKey",
    "FkWiringToNonParent", "UniquePolicyWithoutKey",
    "UnknownRegionError", "WriterInternalError", "IssueCode",
]