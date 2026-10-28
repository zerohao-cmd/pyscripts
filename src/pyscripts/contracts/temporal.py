"""Millisecond timestamp conversion shared by REST and gRPC."""

from datetime import datetime, timezone, tzinfo


def datetime_from_milliseconds(value: int, tz: tzinfo | None = None) -> datetime:
    # Splitting first avoids float rounding, including before the Unix epoch.
    seconds, milliseconds = divmod(value, 1000)
    return datetime.fromtimestamp(seconds, tz).replace(microsecond=milliseconds * 1000)


def datetime_to_milliseconds(value: datetime) -> int:
    # astimezone treats naive datetimes as local time, matching the gRPC contract.
    delta = value.astimezone(timezone.utc) - datetime(1970, 1, 1, tzinfo=timezone.utc)
    microseconds = (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds
    # Keep the existing truncation-toward-zero policy for sub-millisecond values.
    return microseconds // 1000 if microseconds >= 0 else -(-microseconds // 1000)
