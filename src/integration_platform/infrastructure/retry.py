from random import uniform

from integration_platform.domain.flow import RetryConfig


def exponential(config: RetryConfig, attempt: int) -> float | None:
    if attempt >= config.max_attempts:
        return None
    cap = min(config.max_seconds, config.initial_seconds * 2 ** min(attempt - 1, 1023))
    return uniform(cap / 2, cap)


def fixed(config: RetryConfig, attempt: int) -> float | None:
    return min(config.initial_seconds, config.max_seconds) if attempt < config.max_attempts else None


def none(config: RetryConfig, attempt: int) -> None:
    return None
