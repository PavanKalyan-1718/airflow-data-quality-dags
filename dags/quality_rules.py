"""Pure quality-rule helpers kept independent of Airflow for fast unit tests."""

from __future__ import annotations

from dataclasses import dataclass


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

