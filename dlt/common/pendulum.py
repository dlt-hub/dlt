from datetime import datetime, timezone, timedelta, tzinfo  # noqa: I251
from typing import Optional, SupportsIndex, Union
import pendulum  # noqa: I251
from pendulum.tz import UTC, fixed_timezone
from pendulum.tz.timezone import FixedTimezone, Timezone

# force UTC as the local timezone to prevent local dates to be written to dbs
pendulum.set_local_timezone(pendulum.timezone("UTC"))


def __utcnow() -> pendulum.DateTime:
    """
    Use this function instead of datetime.now
    Returns:
        pendulum.DateTime -- current time in UTC timezone
    """
    return pendulum.now()


def to_pendulum_tz(tz: Optional[tzinfo]) -> Optional[Union[Timezone, FixedTimezone]]:
    """Convert a tzinfo to a pendulum Timezone/FixedTimezone"""
    if tz is None:
        return None
    # already a pendulum timezone
    if isinstance(tz, (Timezone, FixedTimezone)):
        return tz
    # Python stdlib fixed offset - use cached fixed_timezone
    if isinstance(tz, timezone):
        offset_seconds = int(tz.utcoffset(None).total_seconds())
        if offset_seconds == 0:
            return UTC
        return fixed_timezone(offset_seconds)
    # named timezone (pytz, dateutil, zoneinfo): resolve by name so DST is applied
    if zone_name := getattr(tz, "key", None) or getattr(tz, "zone", None):
        return pendulum.timezone(zone_name)  # type: ignore[no-any-return]
    # `_safe_timezone` is slow for fixed offsets and cannot resolve `pytz.FixedOffset`, which
    # snowflake returns, as it carries neither a name nor a zone
    utc_offset = tz.utcoffset(None)
    if utc_offset is not None:
        name = tz.tzname(None)
        offset_seconds = int(utc_offset.total_seconds())
        if name == "UTC" or (name is None and offset_seconds == 0):
            return UTC
        return fixed_timezone(offset_seconds)
    return pendulum._safe_timezone(tz)


def create_dt(
    year: SupportsIndex,
    month: SupportsIndex,
    day: SupportsIndex,
    hour: SupportsIndex = 0,
    minute: SupportsIndex = 0,
    second: SupportsIndex = 0,
    microsecond: SupportsIndex = 0,
    tz: tzinfo = None,
    fold: int = 1,
) -> pendulum.DateTime:
    """Creates a new DateTime instance from a specific date and time."""
    pend_tz = to_pendulum_tz(tz)

    if pend_tz is None:
        # naive datetime
        return pendulum.DateTime(year, month, day, hour, minute, second, microsecond, fold=fold)

    if isinstance(pend_tz, FixedTimezone) or pend_tz is UTC:
        # fixed offset or UTC - no DST, no conversion needed
        return pendulum.DateTime(
            year, month, day, hour, minute, second, microsecond, tzinfo=pend_tz, fold=fold
        )

    # named timezone - need convert() for DST handling
    dt = datetime(year, month, day, hour, minute, second, microsecond, fold=fold)
    dt = pend_tz.convert(dt)
    return pendulum.DateTime(
        dt.year,
        dt.month,
        dt.day,
        dt.hour,
        dt.minute,
        dt.second,
        dt.microsecond,
        tzinfo=dt.tzinfo,
        fold=dt.fold,
    )


def ensure_pendulum_dt(dt: datetime) -> pendulum.DateTime:
    """Convert a stdlib datetime to pendulum DateTime preserving timezone."""
    tz = dt.tzinfo
    if tz is None:
        return pendulum.DateTime(
            dt.year, dt.month, dt.day, dt.hour, dt.minute, dt.second, dt.microsecond, fold=dt.fold
        )
    if tz is UTC:
        return pendulum.DateTime(
            dt.year,
            dt.month,
            dt.day,
            dt.hour,
            dt.minute,
            dt.second,
            dt.microsecond,
            tzinfo=UTC,
            fold=dt.fold,
        )
    return create_dt(
        dt.year,
        dt.month,
        dt.day,
        dt.hour,
        dt.minute,
        dt.second,
        dt.microsecond,
        tz=tz,
        fold=dt.fold,
    )


pendulum.utcnow = __utcnow  # type: ignore
