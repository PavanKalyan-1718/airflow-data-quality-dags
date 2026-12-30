import sys
from pathlib import Path
from datetime import datetime, timezone, timedelta
import pytest
sys.path.insert(0,str(Path(__file__).parents[1]/'dags'))
from quality_rules import partition_checks, validate_checks
NOW=datetime(2026,1,2,tzinfo=timezone.utc)
def test_empty_fails():
    with pytest.raises(ValueError,match='empty_partition'):validate_checks(partition_checks(0,None,NOW))
def test_late_fails():
    with pytest.raises(ValueError,match='stale_partition'):validate_checks(partition_checks(10,NOW-timedelta(seconds=1),NOW))
def test_at_deadline_passes():
    validate_checks(partition_checks(10,NOW,NOW))
def test_naive_rejected():
    with pytest.raises(ValueError,match='timezone-aware'):partition_checks(1,NOW.replace(tzinfo=None),NOW)
