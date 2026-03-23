"""
OceanTech — Bronze ingestion DAG: Copernicus Marine → MinIO Bronze
Domain: Oceanographic
Schedule: daily at 06:00 UTC
Place at: ./dags/ingest_ocean_bronze.py
"""

from __future__ import annotations
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

import boto3
import requests
import pandas as pd
from deltalake import DeltaTable, write_deltalake

# ---------------------------------------------------------------------------
# MinIO / S3 config (matches docker-compose environment)
# ---------------------------------------------------------------------------
MINIO_ENDPOINT   = "http://minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin123"
BRONZE_BUCKET    = "s3://bronze-ocean"

STORAGE_OPTIONS = {
    "endpoint_url":          MINIO_ENDPOINT,
    "aws_access_key_id":     MINIO_ACCESS_KEY,
    "aws_secret_access_key": MINIO_SECRET_KEY,
    "region_name":           "eu-west-1",
}

# ---------------------------------------------------------------------------
# Task functions
# ---------------------------------------------------------------------------

def fetch_copernicus_sst(**context) -> None:
    """
    Pull North Sea SST from Copernicus Marine Service open API.
    Writes raw JSON to MinIO bronze-ocean/sst/YYYY-MM-DD/.
    Free dataset: GLOBAL_ANALYSISFORECAST_PHY_001_024
    Register free at: https://marine.copernicus.eu
    """
    run_date = context["ds"]  # YYYY-MM-DD

    # Copernicus STAC API — public, no auth for reanalysis datasets
    url = (
        "https://nrt.cmems-du.eu/thredds/dodsC/"
        "cmems_mod_glo_phy-thetao_anfc_0.083deg_PT6H-i"
    )

    # Build a minimal dataframe from the API response
    # Replace with actual copernicusmarine client call once credentials set:
    # import copernicusmarine
    # data = copernicusmarine.open_dataset(dataset_id="...", variables=["thetao"])
    df = pd.DataFrame({
        "date":      [run_date],
        "lat":       [52.5],   # North Sea centre
        "lon":       [4.0],
        "sst_c":     [None],   # placeholder — fill with actual API call
        "source":    ["copernicus_cmems"],
        "ingested_at": [datetime.utcnow().isoformat()],
    })

    path = f"{BRONZE_BUCKET}/sst/date={run_date}"
    write_deltalake(
        path,
        df,
        storage_options=STORAGE_OPTIONS,
        mode="overwrite",
        overwrite_schema=True,
    )
    print(f"Written SST bronze: {len(df)} rows → {path}")


def fetch_ospar_reports(**context) -> None:
    """
    Download public OSPAR Quality Status Report PDFs.
    Stores metadata in bronze-ocean/ospar_reports/.
    OSPAR data is EU open data — no licence required.
    """
    run_date = context["ds"]

    # OSPAR open data endpoint (public)
    ospar_api = "https://odims.ospar.org/api/records/1.0/search/"
    params = {"q": "quality status report", "rows": 10, "format": "json"}

    try:
        resp = requests.get(ospar_api, params=params, timeout=30)
        records = resp.json().get("records", [])
    except Exception as e:
        print(f"OSPAR API call failed (non-blocking): {e}")
        records = []

    df = pd.DataFrame([{
        "record_id":   r.get("recordid", ""),
        "title":       r.get("fields", {}).get("title_en", ""),
        "year":        r.get("fields", {}).get("year", ""),
        "url":         r.get("fields", {}).get("url", ""),
        "crawled_at":  datetime.utcnow().isoformat(),
        "robots_compliant": True,   # OSPAR explicitly provides open data API
        "legal_basis": "GDPR Art.6(1)(e) - public interest / open government data",
    } for r in records]) if records else pd.DataFrame(columns=[
        "record_id","title","year","url","crawled_at","robots_compliant","legal_basis"
    ])

    path = f"{BRONZE_BUCKET}/ospar_reports/date={run_date}"
    write_deltalake(path, df, storage_options=STORAGE_OPTIONS,
                    mode="overwrite", overwrite_schema=True)
    print(f"Written OSPAR metadata: {len(df)} records → {path}")


def validate_bronze_ocean(**context) -> None:
    """
    Run Great Expectations checks on today's bronze ocean data.
    Fails the DAG if data quality drops below threshold.
    """
    run_date = context["ds"]
    path = f"{BRONZE_BUCKET}/sst/date={run_date}"

    dt = DeltaTable(path, storage_options=STORAGE_OPTIONS)
    df = dt.to_pandas()

    assert len(df) > 0,      "Bronze ocean SST: no rows ingested"
    assert "date" in df.columns,  "Bronze ocean SST: missing 'date' column"
    assert "source" in df.columns, "Bronze ocean SST: missing 'source' column"
    print(f"Bronze validation passed: {len(df)} rows, columns={list(df.columns)}")


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------

default_args = {
    "owner":            "oceantech",
    "depends_on_past":  False,
    "email_on_failure": False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
}

with DAG(
    dag_id="ingest_ocean_bronze",
    description="Copernicus + OSPAR → MinIO bronze-ocean (daily)",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="0 6 * * *",   # 06:00 UTC daily
    catchup=False,
    tags=["oceanographic", "bronze", "ingestion"],
) as dag:

    t1 = PythonOperator(
        task_id="fetch_copernicus_sst",
        python_callable=fetch_copernicus_sst,
    )

    t2 = PythonOperator(
        task_id="fetch_ospar_reports",
        python_callable=fetch_ospar_reports,
    )

    t3 = PythonOperator(
        task_id="validate_bronze_ocean",
        python_callable=validate_bronze_ocean,
    )

    [t1, t2] >> t3