"""Unit tests for embedded quality gates, SLA freshness, and 3-sigma anomaly detection."""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"
if str(DAGS_DIR) not in sys.path:
    sys.path.insert(0, str(DAGS_DIR))

from utils.quality_checks import (
    check_freshness_sla,
    detect_zscore_anomalies,
    validate_market_records,
)


def test_validate_market_records_accepts_valid_payload() -> None:
    records = [
        {"symbol": "CL=F", "close": 78.45, "volume": 142000, "date": "2024-10-25"},
        {"symbol": "GC=F", "close": 2745.20, "volume": 89000, "date": "2024-10-25"},
    ]
    assert validate_market_records(records) == records


def test_validate_market_records_rejects_empty_or_invalid_records() -> None:
    with pytest.raises(ValueError, match="Empty market data payload"):
        validate_market_records([])

    with pytest.raises(ValueError, match="missing required schema keys"):
        validate_market_records([{"symbol": "CL=F", "close": 75.0}])

    with pytest.raises(ValueError, match="negative or zero price"):
        validate_market_records([{"symbol": "CL=F", "close": -10.0, "volume": 100, "date": "2024-10-25"}])

    with pytest.raises(ValueError, match="negative volume"):
        validate_market_records([{"symbol": "CL=F", "close": 75.0, "volume": -5, "date": "2024-10-25"}])


def test_check_freshness_sla_passes_and_detects_breach() -> None:
    now = datetime(2026, 1, 15, 12, 0, tzinfo=timezone.utc)
    fresh = check_freshness_sla(
        {"CL=F": now - timedelta(hours=6), "GC=F": now - timedelta(hours=12)},
        reference_time=now,
        max_age_hours=24.0,
    )
    assert fresh["all_fresh"] is True
    assert fresh["breached_symbols"] == []

    stale = check_freshness_sla(
        {"CL=F": now - timedelta(hours=6), "SI=F": now - timedelta(hours=30)},
        reference_time=now,
        max_age_hours=24.0,
    )
    assert stale["all_fresh"] is False
    assert stale["breached_symbols"] == ["SI=F"]
    assert stale["metrics"]["SI=F"]["status"] == "BREACHED"


def test_detect_zscore_anomalies_flags_3sigma_spike() -> None:
    series = {
        "CL=F": [75.0, 75.5, 74.8, 75.2, 75.1, 75.4, 75.3],
        "GC=F": [2000.0, 2005.0, 1998.0, 2002.0, 2001.0, 2003.0, 2600.0],
    }
    res = detect_zscore_anomalies(series, threshold=3.0)
    assert res["anomalies_count"] == 1
    assert res["flagged_symbols"] == ["GC=F"]
    assert res["details"][0]["z_score"] > 3.0
