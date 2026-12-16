"""L1 dates — two conventions, one pivot, two renderings.

The two-convention law:
* Machine-observed instant  -> INTEGER epoch nanoseconds, column named
  *_ns. Enforced by typeof under STRICT tables. os.stat already hands
  exact ns ints on every platform — they pass through untouched.
* Human-declared wall clock -> canonical ISO-8601 UTC TEXT, bare form
  (no trailing 'Z': the bare form is exactly what SQLite's strftime
  emits, so CHECK round-trips are trivial; 'Z' does parse on current
  builds but the bare form is the zero-dependency canonical).

The pivot is a timezone-aware UTC datetime. The integer lane scales
byte->byte — it never touches datetime or float, because float64 is
exact only to 2**53 ≈ 9.0e15 while epoch-ns is ~1.7e18; a float detour
silently drops the low bits. The text lane parses once to the pivot and
renders once — no ISO string round-trips.

Precision ceiling (documented, not hidden): the pivot is µs-resolution,
so ns values pass through exactly but datetime-based inspection of them
truncates to µs; float seconds entering the pivot carry ~µs of truth.

SQLite facts this module relies on (verified 3.54.1):
* strftime('%Y-%m-%dT%H:%M:%S', x) is the CHECK primitive.
* A prefix CHECK must be NULL-safe: strftime returns NULL for
  unparseable text, `NULL = x` is NULL, and CHECK treats NULL as PASS.
  The one-liner CHECK is therefore a trap that admits '02/04/2019'.
  Correct form (verified to reject regional and trailing-garbage forms):
  CHECK (col IS NULL OR (strftime('%Y-%m-%dT%H:%M:%S', col) IS NOT NULL
         AND strftime('%Y-%m-%dT%H:%M:%S', col) = substr(col, 1, 19)))
* SQLite's CURRENT_* clock cannot feed *_ns columns (CURRENT_DATETIME
  does not exist; CURRENT_TIMESTAMP is second-grain TEXT; %f is ms).
  Machine observations are computed in Python at the boundary.
"""
from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from typing import Sequence

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

# Magnitude windows for unit inference. Disjoint by construction; the
# boundary 1e11 is assigned to milliseconds (1973 in ms) rather than
# seconds (5138 in s) — the plausible reading. Explicit unit parameters
# override inference wherever the caller knows the unit.
_UNIT_WINDOWS: tuple[tuple[str, int, int], ...] = (
    ("ns", 10**17, 10**20),
    ("us", 10**14, 10**17),
    ("ms", 10**11, 10**14),
    ("s", 10**8, 10**11),
)
_TO_NS = {"s": 10**9, "ms": 10**6, "us": 10**3, "ns": 1}


def infer_unit(value: int) -> str:
    """Unit by magnitude. Zero is unit-agnostic (0 ns == 0 s == epoch)
    and reported as 'ns'. Below 10**8 the reading is hopelessly ambiguous
    (1e6 is both '12 days after epoch in s' and 'epoch+1ms in ms') —
    refuse rather than guess."""
    if value == 0:
        return "ns"
    m = abs(value)
    for unit, lo, hi in _UNIT_WINDOWS:
        if lo <= m < hi:
            return unit
    raise ValueError(
        f"epoch magnitude {value} is outside the inferable windows "
        f"{_UNIT_WINDOWS}; pass the unit explicitly"
    )


def ns_from_int(value: int, unit: str | None = None) -> int:
    """Integer lane: exact, byte->byte. Never datetime, never float."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"ns_from_int expects int, got {type(value).__name__}")
    u = unit or infer_unit(value)
    if u not in _TO_NS:
        raise ValueError(f"unknown unit {u!r}; expected one of {sorted(_TO_NS)}")
    return value * _TO_NS[u]


def ns_from_float(seconds: float) -> int:
    """Float seconds -> ns through the pivot. Precision ceiling ~µs:
    this is the documented cost of having ever let it be a float."""
    dt = datetime.fromtimestamp(seconds, tz=timezone.utc)
    return ns_from_datetime(dt)


def ns_from_datetime(dt: datetime) -> int:
    """Pivot -> ns, exact at µs resolution. Naive datetimes are read as
    UTC — the documented convention; declaring a wall clock is the TEXT
    lane's business, not this one."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    delta = dt.astimezone(timezone.utc) - EPOCH
    micros = delta.days * 86_400_000_000 + delta.seconds * 1_000_000 + delta.microseconds
    return micros * 1_000


def datetime_from_ns(ns: int) -> datetime:
    """ns -> pivot (µs resolution: sub-µs digits exist only in the int)."""
    return EPOCH + timedelta(microseconds=ns // 1_000)


def ensure_ns(value: int) -> int:
    """Pass-through guard for values already observed as ns (os.stat).
    Rejects bools: SQLite would bind True as integer 1 silently."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"expected an epoch-ns int, got {type(value).__name__}")
    return value


def now_ns() -> int:
    """Machine observation of the current instant — exact, no float."""
    return time.time_ns()


def parse_text(text: str, date_formats: Sequence[str], tz: timezone = timezone.utc) -> datetime:
    """TEXT lane first half: parse with the region's ordered candidate
    formats (first match wins) to the pivot. tz is a *data* attribute —
    the session supplies it when it is known; it never comes from a
    region preset."""
    for fmt in date_formats:
        try:
            dt = datetime.strptime(text, fmt)
        except ValueError:
            continue
        return dt.replace(tzinfo=tz) if dt.tzinfo is None else dt.astimezone(tz)
    raise ValueError(f"no format in {list(date_formats)} matched {text!r}")


def render_iso(dt: datetime) -> str:
    """Pivot -> canonical ISO-8601 UTC TEXT, bare form, microseconds
    kept only when nonzero (a canonical form with two shapes, both
    prefix-CHECK clean)."""
    dt = dt.astimezone(timezone.utc)
    base = f"{dt.year:04d}-{dt.month:02d}-{dt.day:02d}T{dt.hour:02d}:{dt.minute:02d}:{dt.second:02d}"
    return base if dt.microsecond == 0 else f"{base}.{dt.microsecond:06d}"


def canonicalize_text(text: str, date_formats: Sequence[str], tz: timezone = timezone.utc) -> str:
    """TEXT lane whole: parse once to the pivot, render once. This is the
    entry-edge normalization; raw regional forms never reach storage."""
    return render_iso(parse_text(text, date_formats, tz))


DATE_PREFIX_CHECK = (
    "{col} IS NULL OR (strftime('%Y-%m-%dT%H:%M:%S', {col}) IS NOT NULL "
    "AND strftime('%Y-%m-%dT%H:%M:%S', {col}) = substr({col}, 1, 19))"
)


def iso_check_sql(column: str) -> str:
    """NULL-safe CHECK for a canonical ISO TEXT column. Format with a
    column name; the caller is responsible for identifier quoting."""
    q = f'"{column.replace(chr(34), chr(34) * 2)}"'
    return f"CHECK ({DATE_PREFIX_CHECK.format(col=q)})"


__all__ = [
    "EPOCH", "infer_unit", "ns_from_int", "ns_from_float", "ns_from_datetime",
    "datetime_from_ns", "ensure_ns", "now_ns", "parse_text", "render_iso",
    "canonicalize_text", "DATE_PREFIX_CHECK", "iso_check_sql",
]