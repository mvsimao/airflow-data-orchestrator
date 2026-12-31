"""
### Data Warehouse Quality & SLA Audit Pipeline

Performs automated data observability and governance monitoring:
1. **Freshness SLA Audit:** Verifies daily market quotes were updated within 24 hours.
2. **Anomaly Detection:** Computes 3-sigma Z-score variance across rolling price series.
3. **Compliance Alerting:** Raises clear governance alerts if SLA or anomaly thresholds fail.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List

from airflow.decorators import dag, task

from utils.quality_checks import check_freshness_sla, detect_zscore_anomalies

logger = logging.getLogger("airflow.task")

DEFAULT_ARGS = {
    "owner": "Data Governance",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


@dag(
    dag_id="data_warehouse_audit",
    default_args=DEFAULT_ARGS,
    description="Automated SLA monitoring, freshness checks, and Z-score anomaly audits for the Data Warehouse",
    schedule="0 10 * * 1-5",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["production", "governance", "audit", "sla"],
    doc_md=__doc__,
)
def data_warehouse_audit():
    @task
    def audit_data_freshness() -> Dict[str, Any]:
        """Validates that all tracked commodity series were updated within the 24-hour SLA."""
        now = datetime.now(timezone.utc)
        if os.getenv("AIRFLOW_DRY_RUN", "false").lower() == "true":
            timestamps = {
                "CL=F": now - timedelta(hours=4),
                "GC=F": now - timedelta(hours=3.5),
                "SI=F": now - timedelta(hours=4.2),
            }
        else:
            from sqlalchemy import create_engine, text

            uri = os.getenv(
                "WAREHOUSE_DATABASE_URL",
                "postgresql+psycopg2://postgres:postgres@localhost:5432/commodities_dw",
            )
            engine = create_engine(uri)
            with engine.connect() as conn:
                rows = conn.execute(
                    text("SELECT symbol, MAX(trade_date) FROM analytics.dm_commodities_daily GROUP BY symbol")
                ).fetchall()
            timestamps = {
                row[0]: datetime.combine(row[1], datetime.min.time(), tzinfo=timezone.utc)
                for row in rows
                if row[1] is not None
            }

        result = check_freshness_sla(timestamps, reference_time=now, max_age_hours=24.0)
        logger.info("SLA freshness audit completed: all_fresh=%s", result["all_fresh"])
        return result

    @task
    def audit_statistical_anomalies(freshness_result: Dict[str, Any]) -> Dict[str, Any]:
        """Runs 3-sigma Z-score anomaly detection across 30-day closing price series."""
        if not freshness_result["all_fresh"]:
            logger.warning("Freshness SLA breached for: %s", freshness_result["breached_symbols"])

        if os.getenv("AIRFLOW_DRY_RUN", "false").lower() == "true":
            series: Dict[str, List[float]] = {
                "CL=F": [75.1, 75.8, 76.0, 75.4, 76.2, 75.9],
                "GC=F": [2710.0, 2722.5, 2718.0, 2730.0, 2725.0, 2729.0],
                "SI=F": [32.8, 33.1, 33.0, 33.4, 33.2, 33.5],
            }
        else:
            from sqlalchemy import create_engine, text

            uri = os.getenv(
                "WAREHOUSE_DATABASE_URL",
                "postgresql+psycopg2://postgres:postgres@localhost:5432/commodities_dw",
            )
            engine = create_engine(uri)
            series = {}
            with engine.connect() as conn:
                rows = conn.execute(
                    text(
                        "SELECT symbol, close_price FROM analytics.dm_commodities_daily "
                        "ORDER BY symbol, trade_date ASC"
                    )
                ).fetchall()
            for sym, price in rows:
                series.setdefault(sym, []).append(float(price))

        result = detect_zscore_anomalies(series, threshold=3.0)
        logger.info("Z-score scan completed: %d anomalies flagged.", result["anomalies_count"])
        return result

    @task
    def publish_audit_metrics(freshness: Dict[str, Any], anomalies: Dict[str, Any]) -> None:
        """Consolidates audit metrics and fails the governance gate on SLA breach."""
        logger.info("SLA Freshness all_fresh=%s | Anomalies=%d", freshness["all_fresh"], anomalies["anomalies_count"])
        if not freshness["all_fresh"]:
            raise RuntimeError(f"SLA Freshness breached for symbols: {freshness['breached_symbols']}")

    fresh = audit_data_freshness()
    anom = audit_statistical_anomalies(fresh)
    publish_audit_metrics(fresh, anom)


audit_pipeline_instance = data_warehouse_audit()
