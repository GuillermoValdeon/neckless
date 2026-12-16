"""L1 regions — file-dialect presets.

Law: presets describe FILES (delimiter, decimal mark, date-format
candidates), never DATA. A timezone belongs to the data or the session;
it never rides in a region profile, because a CSV file does not *have* a
timezone — its timestamp columns might individually have one.

Resolution order at load: explicit override > region preset > builtin
default. Loading a resolved profile again yields the same profile
(idempotent), so callers can resolve once and pass the value around.

'eng' is deliberately absent: US (month-first) and GB (day-first) date
orders are mutually exclusive and unguessable — the caller must declare
us or gb. Guessing wrong silently scrambles every date in a file, which
is a misattribution hazard, not a convenience feature.
"""
from __future__ import annotations

from dataclasses import dataclass, replace

from errors import UnknownRegionError


@dataclass(frozen=True, slots=True)
class RegionProfile:
    name: str
    delimiter: str
    decimal: str
    quotechar: str
    date_formats: tuple[str, ...]   # ordered candidates; first match wins


BUILTIN: dict[str, RegionProfile] = {
    "iso": RegionProfile("iso", ",", ".", '"', ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%d")),
    "de": RegionProfile("de", ";", ",", '"', ("%d.%m.%Y %H:%M:%S", "%d.%m.%Y")),
    "us": RegionProfile("us", ",", ".", '"', ("%m/%d/%Y %H:%M:%S", "%m/%d/%Y")),
    "gb": RegionProfile("gb", ",", ".", '"', ("%d/%m/%Y %H:%M:%S", "%d/%m/%Y")),
}


def resolve(name: str | None = None, **overrides) -> RegionProfile:
    """Region by name with explicit overrides. Unknown region names and
    the forbidden 'eng' both fail loudly."""
    if name == "eng":
        raise UnknownRegionError(
            "region 'eng' is refused: us and gb date orders are mutually "
            "exclusive and unguessable — declare 'us' or 'gb'"
        )
    if name is None:
        base = RegionProfile("default", ",", ".", '"', ("%Y-%m-%dT%H:%M:%S", "%Y-%m-%d"))
    elif name in BUILTIN:
        base = BUILTIN[name]
    else:
        raise UnknownRegionError(f"no builtin region {name!r}; known: {sorted(BUILTIN)}")
    if overrides:
        base = replace(base, name=base.name if "name" not in overrides else overrides["name"], **{
            k: v for k, v in overrides.items() if k != "name"
        })
    return base


__all__ = ["RegionProfile", "BUILTIN", "resolve"]