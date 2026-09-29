import sys
from pathlib import Path

import pytest

sys.path.append(str(Path(__file__).parents[1] / "dags"))

from quality_rules import QualityCheck, validate_checks


def test_quality_checks_pass_when_within_contract() -> None:
    validate_checks([QualityCheck("duplicates", 0, 0), QualityCheck("nulls", 1, 2)])


def test_quality_checks_report_every_failure() -> None:
    with pytest.raises(ValueError, match="duplicates=2.*nulls=1"):
        validate_checks([QualityCheck("duplicates", 2, 0), QualityCheck("nulls", 1, 0)])

