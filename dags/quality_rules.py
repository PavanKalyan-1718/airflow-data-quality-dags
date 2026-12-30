"""Pure quality-rule helpers kept independent of Airflow for fast unit tests."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime


def partition_checks(row_count: int, newest: datetime | None, deadline: datetime) -> list[QualityCheck]:
    if deadline.tzinfo is None or (newest is not None and newest.tzinfo is None):
        raise ValueError('Freshness timestamps must be timezone-aware')
    return [QualityCheck('empty_partition', int(row_count == 0), 0),
            QualityCheck('stale_partition', int(newest is None or newest < deadline), 0)]


@dataclass(frozen=True)
class QualityCheck:
    name: str
    observed: int
    expected_maximum: int

    @property
    def passed(self) -> bool:
        return self.observed <= self.expected_maximum


def validate_checks(checks: list[QualityCheck]) -> None:
    """Raise one actionable error that lists every failed contract."""
    failed = [check for check in checks if not check.passed]
    if failed:
        details = ", ".join(
            f"{check.name}={check.observed} (max {check.expected_maximum})"
            for check in failed
        )
        raise ValueError(f"Data-quality contract failed: {details}")

