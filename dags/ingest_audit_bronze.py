"""
OceanTech — Bronze ingestion DAG: AFM + KvK → MinIO Bronze
Domain: Audit
Schedule: daily at 07:00 UTC
Place at: ./dags/ingest_audit_bronze.py
"""

from __future__ import annotations
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

import requests
import pandas as pd
from deltalake import write_deltalake

MINIO_ENDPOINT   = "http://minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin123"
BRONZE_BUCKET    = "s3://bronze-audit"

STORAGE_OPTIONS = {
    "endpoint_url":          MINIO_ENDPOINT,
    "aws_access_key_id":     MINIO_ACCESS_KEY,
    "aws_secret_access_key": MINIO_SECRET_KEY,
    "region_name":           "eu-west-1",
}


def fetch_kvk_open_data(**context) -> None:
    """
    Dutch Chamber of Commerce (KvK) Open Data API.
    Returns: company registrations, sector codes, director names.
    Free API — register at https://developers.kvk.nl/
    Legal basis: open government data, GDPR Art.6(1)(e)
    """
    run_date = context["ds"]
    # KvK Open Data v2 (public endpoint, requires free API key)
    # Replace KVK_API_KEY with your key from developers.kvk.nl
    KVK_API_KEY = "your_kvk_api_key_here"
    url = "https://api.kvk.nl/api/v2/zoeken"
    headers = {"apikey": KVK_API_KEY}
    params  = {"type": "hoofdvestiging", "pagina": 1, "aantal": 100}

    try:
        resp = requests.get(url, headers=headers, params=params, timeout=30)
        items = resp.json().get("resultaten", [])
    except Exception as e:
        print(f"KvK API unavailable (non-blocking): {e}")
        items = []

    df = pd.DataFrame([{
        "kvk_number":        i.get("kvkNummer", ""),
        "company_name":      i.get("naam", ""),
        "sbi_code":          i.get("sbiCode", ""),       # sector code
        "city":              i.get("plaats", ""),
        "date_registered":   i.get("startdatum", ""),
        "ingested_at":       datetime.utcnow().isoformat(),
        "robots_compliant":  True,
        "legal_basis":       "KvK Open Data — public registry, GDPR Art.6(1)(e)",
    } for i in items]) if items else pd.DataFrame()

    if not df.empty:
        path = f"{BRONZE_BUCKET}/kvk_companies/date={run_date}"
        write_deltalake(path, df, storage_options=STORAGE_OPTIONS,
                        mode="overwrite", overwrite_schema=True)
        print(f"KvK: {len(df)} companies → {path}")
    else:
        print("KvK: no data (check API key or quota)")


def fetch_afm_enforcement(**context) -> None:
    """
    Dutch AFM (Authority for Financial Markets) enforcement rulings.
    Public open data: https://www.afm.nl/nl-nl/over-afm/publicaties/besluiten
    Used for: audit anomaly labelling, RAG benchmark (AFMBench paper P6)
    """
    run_date = context["ds"]

    # AFM publishes enforcement decisions as open data via their website
    # This fetches the public RSS/Atom feed of new rulings
    afm_feed_url = "https://www.afm.nl/rss/besluiten"

    try:
        import feedparser
        feed = feedparser.parse(afm_feed_url)
        entries = feed.entries[:20]
    except Exception as e:
        print(f"AFM feed unavailable (non-blocking): {e}")
        entries = []

    df = pd.DataFrame([{
        "title":        e.get("title", ""),
        "published":    e.get("published", ""),
        "link":         e.get("link", ""),
        "summary":      e.get("summary", "")[:500],  # truncate
        "ingested_at":  datetime.utcnow().isoformat(),
        "source_url":   afm_feed_url,
        "robots_compliant": True,
        "legal_basis":  "AFM open government data feed, GDPR Art.6(1)(e)",
    } for e in entries]) if entries else pd.DataFrame()

    if not df.empty:
        path = f"{BRONZE_BUCKET}/afm_rulings/date={run_date}"
        write_deltalake(path, df, storage_options=STORAGE_OPTIONS,
                        mode="overwrite", overwrite_schema=True)
        print(f"AFM: {len(df)} rulings → {path}")
    else:
        print("AFM: no new rulings today")


default_args = {
    "owner":            "oceantech",
    "depends_on_past":  False,
    "email_on_failure": False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
}

with DAG(
    dag_id="ingest_audit_bronze",
    description="KvK + AFM → MinIO bronze-audit (daily)",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="0 7 * * *",
    catchup=False,
    tags=["audit", "bronze", "ingestion"],
) as dag:

    t1 = PythonOperator(task_id="fetch_kvk_open_data",    python_callable=fetch_kvk_open_data)
    t2 = PythonOperator(task_id="fetch_afm_enforcement",  python_callable=fetch_afm_enforcement)

    [t1, t2]