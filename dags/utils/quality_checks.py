"""Pure data quality, SLA freshness, and statistical anomaly detection utilities."""

from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional


REQUIRED_MARKET_KEYS = {"symbol", "close", "volume", "date"}


def validate_market_records(records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Validates raw market payload integrity before database staging:
    - Non-empty payload
    - Required schema keys present
    - Strictly positive close price and non-negative volume
    """
    if not records:
        raise ValueError("Empty market data payload received from extraction step.")

    for record in records:
        missing = REQUIRED_MARKET_KEYS - set(record.keys())
        if missing:
            raise ValueError(f"Record missing required schema keys: {sorted(missing)}")
        if record["close"] is None or float(record["close"]) <= 0:
            raise ValueError(
                f"Invalid negative or zero price encountered for {record['symbol']}: {record['close']}"
            )
        if record["volume"] is None or float(record["volume"]) < 0:
            raise ValueError(
                f"Invalid negative volume encountered for {record['symbol']}: {record['volume']}"
            )
    return records


def check_freshness_sla(
    last_updated_by_symbol: Dict[str, datetime],
    reference_time: Optional[datetime] = None,
    max_age_hours: float = 24.0,
) -> Dict[str, Any]:
    """Evaluates whether every monitored symbol was updated within `max_age_hours`."""
    now = reference_time or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)

    metrics: Dict[str, Dict[str, Any]] = {}
    breached: List[str] = []

    for symbol, updated_at in last_updated_by_symbol.items():
        ts = updated_at if updated_at.tzinfo is not None else updated_at.replace(tzinfo=timezone.utc)
        age_hours = round((now - ts).total_seconds() / 3600.0, 2)
        passed = age_hours <= max_age_hours
        if not passed:
            breached.append(symbol)
        metrics[symbol] = {
            "last_updated_hours_ago": age_hours,
            "status": "PASSED" if passed else "BREACHED",
        }

    return {
        "all_fresh": len(breached) == 0,
        "breached_symbols": breached,
        "max_age_hours": max_age_hours,
        "metrics": metrics,
    }


def detect_zscore_anomalies(
    series_by_symbol: Dict[str, List[float]],
    threshold: float = 3.0,
) -> Dict[str, Any]:
    """
    Computes population Z-score on the latest observation of each symbol against
    its preceding historical baseline window and flags values exceeding `threshold` sigma.
    """
    flagged: List[Dict[str, Any]] = []

    for symbol, values in series_by_symbol.items():
        if len(values) < 3:
            continue
        baseline = values[:-1]
        latest = values[-1]
        mean = sum(baseline) / len(baseline)
        variance = sum((v - mean) ** 2 for v in baseline) / len(baseline)
        std = math.sqrt(variance)
        if std == 0:
            if latest != mean:
                flagged.append({"symbol": symbol, "latest": latest, "z_score": float("inf")})
            continue
        z_score = round(abs((latest - mean) / std), 2)
        if z_score > threshold:
            flagged.append({"symbol": symbol, "latest": latest, "z_score": z_score})

    return {
        "anomalies_count": len(flagged),
        "threshold_sigma": threshold,
        "flagged_symbols": [item["symbol"] for item in flagged],
        "details": flagged,
    }
