from datetime import UTC, datetime, timedelta

from integration_platform.domain.errors import RetryableError


def parse_timestamp(value, tz=UTC):
    try:
        stamp = datetime.fromisoformat(str(value))
    except ValueError:
        raise RetryableError("External record has an invalid modification time") from None
    return stamp.replace(tzinfo=tz).astimezone(UTC) if stamp.tzinfo is None else stamp.astimezone(UTC)


def cursor_window(cursor, started, config):
    high = parse_timestamp(cursor["watermark"]) if cursor else started
    return high, high - timedelta(seconds=config.overlap_seconds)
