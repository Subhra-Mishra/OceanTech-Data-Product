"""
OceanTech Data Product — FastAPI Gateway
Serves Gold layer from MinIO Delta Lake via DuckDB
Place at: ./api/main.py

Endpoints:
  GET /ocean/sst?date=YYYY-MM-DD
  GET /commerce/sustainability/{product_id}
  GET /health/risk/{postcode}
  GET /audit/anomaly-score/{kvk_number}
  GET /cross/insight/{postcode}       ← cross-domain flagship endpoint
  GET /metrics                        ← Prometheus scrape endpoint
  GET /docs                           ← Auto-generated OpenAPI docs
"""

from __future__ import annotations
import os
from datetime import date, datetime
from typing import Optional

import duckdb
from fastapi import FastAPI, HTTPException, Query, Depends
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
from starlette.responses import Response

# ---------------------------------------------------------------------------
# App setup
# ---------------------------------------------------------------------------
app = FastAPI(
    title="OceanTech Data API",
    description=(
        "Unified EU data intelligence API — oceanographic, health, "
        "e-commerce, and audit signals in one endpoint. "
        "GDPR-compliant by design. Open API."
    ),
    version="0.1.0",
    contact={"name": "OceanTech", "email": "api@oceantech.nl"},
    license_info={"name": "CC BY 4.0"},
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
)

# ---------------------------------------------------------------------------
# Prometheus metrics
# ---------------------------------------------------------------------------
REQUEST_COUNT   = Counter("api_requests_total", "Total API requests", ["endpoint"])
REQUEST_LATENCY = Histogram("api_request_duration_seconds", "Request latency", ["endpoint"])

# ---------------------------------------------------------------------------
# DuckDB connection — reads Delta Lake files directly from MinIO
# ---------------------------------------------------------------------------
MINIO_ENDPOINT   = os.getenv("MINIO_ENDPOINT",   "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin123")


def get_db():
    conn = duckdb.connect(":memory:")
    conn.execute("INSTALL delta; LOAD delta;")
    conn.execute("INSTALL httpfs; LOAD httpfs;")
    conn.execute(f"""
        SET s3_endpoint='{MINIO_ENDPOINT.replace("http://","")}';
        SET s3_access_key_id='{MINIO_ACCESS_KEY}';
        SET s3_secret_access_key='{MINIO_SECRET_KEY}';
        SET s3_use_ssl=false;
        SET s3_url_style='path';
    """)
    return conn


# ---------------------------------------------------------------------------
# Response models
# ---------------------------------------------------------------------------

class OceanSSTResponse(BaseModel):
    date: str
    lat: float
    lon: float
    sst_celsius: Optional[float]
    anomaly_flag: bool
    source: str

class SustainabilityResponse(BaseModel):
    product_id: str
    sustainability_score: float       # 0–100
    nutri_score: Optional[str]
    nova_group: Optional[int]
    carbon_estimate_kg: Optional[float]
    updated_at: str

class HealthRiskResponse(BaseModel):
    postcode: str
    region: str
    risk_index: float                 # 0–1, higher = higher risk
    dominant_indicator: str
    shap_explanation: dict
    model_version: str

class AuditAnomalyResponse(BaseModel):
    kvk_number: str
    company_name: str
    anomaly_score: float              # 0–1
    risk_tier: str                    # low / medium / high / critical
    graph_neighbors_flagged: int
    explanation: str

class CrossDomainInsight(BaseModel):
    postcode: str
    ocean_health_index: float
    health_risk_index: float
    sustainability_score: float
    audit_exposure: float
    composite_risk: float
    generated_at: str


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------

@app.get("/", tags=["meta"])
def root():
    return {
        "product": "OceanTech Data API",
        "version": "0.1.0",
        "docs": "/docs",
        "status": "operational",
    }


@app.get("/metrics", tags=["meta"])
def metrics():
    """Prometheus scrape endpoint."""
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/ocean/sst", response_model=list[OceanSSTResponse], tags=["oceanographic"])
def get_ocean_sst(
    query_date: str = Query(default=str(date.today()), description="YYYY-MM-DD"),
    lat_min: float = Query(default=51.0, description="Bounding box south"),
    lat_max: float = Query(default=56.0, description="Bounding box north"),
    lon_min: float = Query(default=3.0,  description="Bounding box west"),
    lon_max: float = Query(default=8.0,  description="Bounding box east"),
):
    """
    North Sea SST from Copernicus CMEMS, Gold layer.
    Returns grid points within bounding box for the given date.
    """
    REQUEST_COUNT.labels(endpoint="ocean_sst").inc()
    db = get_db()
    try:
        rows = db.execute(f"""
            SELECT date, lat, lon, sst_c AS sst_celsius,
                   (ABS(sst_c - avg_sst_c) > 2.0) AS anomaly_flag,
                   source
            FROM delta_scan('s3://gold-crossdomain/ocean_sst/')
            WHERE date = '{query_date}'
              AND lat BETWEEN {lat_min} AND {lat_max}
              AND lon BETWEEN {lon_min} AND {lon_max}
            LIMIT 500
        """).fetchall()
    except Exception as e:
        raise HTTPException(status_code=404, detail=f"No SST data for {query_date}: {e}")
    return [OceanSSTResponse(
        date=r[0], lat=r[1], lon=r[2], sst_celsius=r[3],
        anomaly_flag=bool(r[4]), source=r[5]
    ) for r in rows]


@app.get("/commerce/sustainability/{product_id}",
         response_model=SustainabilityResponse, tags=["e-commerce"])
def get_sustainability(product_id: str):
    """Composite sustainability score for a product (Open Food Facts ID)."""
    REQUEST_COUNT.labels(endpoint="sustainability").inc()
    db = get_db()
    try:
        row = db.execute(f"""
            SELECT product_id, sustainability_score, nutri_score,
                   nova_group, carbon_estimate_kg, updated_at
            FROM delta_scan('s3://gold-crossdomain/sustainability_scores/')
            WHERE product_id = '{product_id}'
            LIMIT 1
        """).fetchone()
    except Exception as e:
        raise HTTPException(status_code=404, detail=str(e))
    if not row:
        raise HTTPException(status_code=404, detail=f"Product {product_id} not found")
    return SustainabilityResponse(
        product_id=row[0], sustainability_score=row[1], nutri_score=row[2],
        nova_group=row[3], carbon_estimate_kg=row[4], updated_at=str(row[5])
    )


@app.get("/health/risk/{postcode}",
         response_model=HealthRiskResponse, tags=["healthcare"])
def get_health_risk(postcode: str):
    """
    Regional health risk index for a Dutch postcode area.
    Powered by XGBoost + SHAP (EU AI Act compliant — explanations included).
    """
    REQUEST_COUNT.labels(endpoint="health_risk").inc()
    db = get_db()
    try:
        row = db.execute(f"""
            SELECT postcode, region, risk_index, dominant_indicator,
                   shap_json, model_version
            FROM delta_scan('s3://gold-crossdomain/health_risk/')
            WHERE postcode LIKE '{postcode[:4]}%'
            LIMIT 1
        """).fetchone()
    except Exception as e:
        raise HTTPException(status_code=404, detail=str(e))
    if not row:
        raise HTTPException(status_code=404, detail=f"Postcode {postcode} not found")
    import json
    return HealthRiskResponse(
        postcode=row[0], region=row[1], risk_index=row[2],
        dominant_indicator=row[3],
        shap_explanation=json.loads(row[4] or "{}"),
        model_version=row[5]
    )


@app.get("/audit/anomaly-score/{kvk_number}",
         response_model=AuditAnomalyResponse, tags=["audit"])
def get_audit_anomaly(kvk_number: str):
    """
    GNN-based audit anomaly score for a Dutch company (KvK number).
    Includes graph neighbourhood risk propagation.
    """
    REQUEST_COUNT.labels(endpoint="audit_anomaly").inc()
    db = get_db()
    try:
        row = db.execute(f"""
            SELECT kvk_number, company_name, anomaly_score, risk_tier,
                   graph_neighbors_flagged, explanation
            FROM delta_scan('s3://gold-crossdomain/audit_anomaly_scores/')
            WHERE kvk_number = '{kvk_number}'
            LIMIT 1
        """).fetchone()
    except Exception as e:
        raise HTTPException(status_code=404, detail=str(e))
    if not row:
        raise HTTPException(status_code=404, detail=f"KvK {kvk_number} not found")
    return AuditAnomalyResponse(
        kvk_number=row[0], company_name=row[1], anomaly_score=row[2],
        risk_tier=row[3], graph_neighbors_flagged=row[4], explanation=row[5]
    )


@app.get("/cross/insight/{postcode}",
         response_model=CrossDomainInsight, tags=["cross-domain"])
def get_cross_domain_insight(postcode: str):
    """
    Flagship cross-domain endpoint.
    Returns ocean health + health risk + sustainability + audit exposure
    for a Dutch postcode in a single API call.
    This is the unique product differentiator — no other EU API offers this.
    """
    REQUEST_COUNT.labels(endpoint="cross_insight").inc()
    db = get_db()
    try:
        row = db.execute(f"""
            SELECT postcode, ocean_health_index, health_risk_index,
                   avg_sustainability_score, audit_exposure_score,
                   composite_risk_score
            FROM delta_scan('s3://gold-crossdomain/cross_domain_insight/')
            WHERE postcode LIKE '{postcode[:4]}%'
            LIMIT 1
        """).fetchone()
    except Exception as e:
        raise HTTPException(status_code=404, detail=str(e))
    if not row:
        raise HTTPException(status_code=404, detail=f"No cross-domain data for {postcode}")
    return CrossDomainInsight(
        postcode=row[0],
        ocean_health_index=row[1],
        health_risk_index=row[2],
        sustainability_score=row[3],
        audit_exposure=row[4],
        composite_risk=row[5],
        generated_at=datetime.utcnow().isoformat(),
    )