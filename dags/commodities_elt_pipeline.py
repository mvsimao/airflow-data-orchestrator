"""
### Commodities ELT & Transformation Pipeline

Orchestrates the end-to-end data lifecycle for the Commodities Data Warehouse:
1. **Health Check:** Verifies PostgreSQL Data Warehouse availability via SQLAlchemy.
2. **Extraction:** Ingests market quotes for Crude Oil, Gold, and Silver.
3. **Quality Validation:** Enforces schema contracts and positive price bounds before staging.
4. **Staging & Load:** Persists validated raw quotes into PostgreSQL (`public.commodities`).
5. **dbt Transformation & Testing:** Runs dbt staging, analytics marts, and quality assertions.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta
from typing import Any, Dict, List

from airflow.decorators import dag, task

from utils.quality_checks import validate_market_records

logger = logging.getLogger("airflow.task")

DEFAULT_ARGS = {
    "owner": "Data Engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


def _build_db_uri() -> str:
    return os.getenv(
        "WAREHOUSE_DATABASE_URL",
        (
            f"postgresql+psycopg2://{os.getenv('DB_USER_PROD', 'postgres')}:"
            f"{os.getenv('DB_PASS_PROD', 'postgres')}@"
            f"{os.getenv('DB_HOST_PROD', 'localhost')}:"
            f"{os.getenv('DB_PORT_PROD', '5432')}/"
            f"{os.getenv('DB_NAME_PROD', 'commodities_dw')}"
        ),
    )


@dag(
    dag_id="commodities_elt_pipeline",
    default_args=DEFAULT_ARGS,
    description="End-to-end ELT orchestration: Extraction -> Validation -> Load -> dbt Transformation",
    schedule="0 6 * * 1-5",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["production", "elt", "commodities", "dbt"],
    doc_md=__doc__,
)
def commodities_elt_pipeline():
    @task
    def check_warehouse_connectivity() -> bool:
        """Verifies PostgreSQL Data Warehouse connectivity before beginning ingestion."""
        if os.getenv("AIRFLOW_DRY_RUN", "false").lower() == "true":
            logger.info("[DRY-RUN] Skipping live PostgreSQL health ping.")
            return True

        from sqlalchemy import create_engine, text

        engine = create_engine(_build_db_uri())
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        logger.info("Data Warehouse connectivity verified successfully.")
        return True

    @task
    def extract_commodity_market_data(is_healthy: bool) -> List[Dict[str, Any]]:
        """Extracts recent closing quotes for Crude Oil, Gold, and Silver."""
        if not is_healthy:
            raise ConnectionError("Database health check failed. Aborting extraction.")

        symbols = ["CL=F", "GC=F", "SI=F"]
        if os.getenv("AIRFLOW_DRY_RUN", "false").lower() == "true":
            return [
                {"symbol": "CL=F", "close": 78.45, "volume": 142000, "date": "2024-10-25"},
                {"symbol": "GC=F", "close": 2745.20, "volume": 89000, "date": "2024-10-25"},
                {"symbol": "SI=F", "close": 33.70, "volume": 45000, "date": "2024-10-25"},
            ]

        import yfinance as yf

        records: List[Dict[str, Any]] = []
        for sym in symbols:
            hist = yf.Ticker(sym).history(period="5d", interval="1d")
            if not hist.empty:
                latest = hist.iloc[-1]
                records.append(
                    {
                        "symbol": sym,
                        "close": float(latest["Close"]),
                        "volume": int(latest["Volume"]),
                        "date": str(hist.index[-1].date()),
                    }
                )
        logger.info("Extracted %d commodity quotes.", len(records))
        return records

    @task
    def validate_market_payload(records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Embedded quality gate: rejects malformed schemas or non-positive prices."""
        validated = validate_market_records(records)
        logger.info("Payload validation passed for %d records.", len(validated))
        return validated

    @task
    def load_raw_staging_tables(validated_records: List[Dict[str, Any]]) -> int:
        """Loads validated records into PostgreSQL raw landing table (`public.commodities`)."""
        if os.getenv("AIRFLOW_DRY_RUN", "false").lower() == "true":
            logger.info("[DRY-RUN] Skipping live load of %d records.", len(validated_records))
            return len(validated_records)

        import pandas as pd
        from sqlalchemy import create_engine

        df = pd.DataFrame(validated_records).rename(
            columns={"date": "Date", "close": "Close", "volume": "Volume"}
        )
        engine = create_engine(_build_db_uri())
        df.to_sql("commodities", con=engine, if_exists="append", index=False, schema="public")
        logger.info("Ingested %d validated rows into public.commodities.", len(df))
        return len(df)

    @task.bash
    def dbt_run_staging_models() -> str:
        dbt_dir = os.getenv("DBT_PROJECT_DIR", "/usr/local/airflow/dbt/dw_workshop")
        return f"cd {dbt_dir} && dbt run --select staging"

    @task.bash
    def dbt_run_analytics_marts() -> str:
        dbt_dir = os.getenv("DBT_PROJECT_DIR", "/usr/local/airflow/dbt/dw_workshop")
        return f"cd {dbt_dir} && dbt run --select analytics"

    @task.bash
    def dbt_test_quality_assertions() -> str:
        dbt_dir = os.getenv("DBT_PROJECT_DIR", "/usr/local/airflow/dbt/dw_workshop")
        return f"cd {dbt_dir} && dbt test"

    @task
    def emit_pipeline_summary(loaded_count: int) -> None:
        """Logs completion metrics and telemetry for the pipeline execution."""
        logger.info(
            "Pipeline finished successfully. %d records staged, dbt models materialized, all tests passed.",
            loaded_count,
        )

    healthy = check_warehouse_connectivity()
    raw_data = extract_commodity_market_data(healthy)
    clean_data = validate_market_payload(raw_data)
    loaded_rows = load_raw_staging_tables(clean_data)

    staging = dbt_run_staging_models()
    marts = dbt_run_analytics_marts()
    tests = dbt_test_quality_assertions()
    summary = emit_pipeline_summary(loaded_rows)

    loaded_rows >> staging >> marts >> tests >> summary


pipeline_instance = commodities_elt_pipeline()
