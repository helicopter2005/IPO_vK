from integration_platform.domain.fingerprint import fields_hash
from integration_platform.domain.flow import RetryConfig
from integration_platform.infrastructure.connectors.network import retry_after
from integration_platform.infrastructure.retry import exponential, fixed, none


def test_hash_normalizes_equivalent_payloads():
    first = {"amount": 1, "items": [{"name": " chair "}, -0.0]}
    second = {"items": [{"name": "chair"}, 0], "amount": 1.0}
    assert fields_hash(first) == fields_hash(second)
    assert fields_hash(first) != fields_hash({**second, "amount": "1"})


def test_retry_policy_limits_and_retry_after():
    config = RetryConfig(max_attempts=3, initial_seconds=4, max_seconds=5)
    assert 2 <= exponential(config, 1) <= 4
    assert 2.5 <= exponential(config, 2) <= 5
    assert exponential(config, 3) is None
    assert fixed(config, 1) == 4
    assert fixed(config, 3) is None
    assert none(config, 1) is None
    assert retry_after("30") == 30
    assert retry_after("-1") == 0
