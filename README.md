# OceanTech Data Lakehouse — Fabric-Free Stack

A fully open-source, GDPR-compliant data lakehouse for oceanographic,
e-commerce, health, and audit data. Zero vendor lock-in. Zero cost.

## Architecture

```
MinIO (object store) ← Bronze/Silver/Gold Delta Lake buckets
Airflow              ← Pipeline orchestration (daily ingestion DAGs)
Trino + DuckDB       ← SQL query engines over Delta Lake
Apache Superset      ← Dashboards and maps
MLflow               ← ML experiment tracking + model registry
BentoML              ← Model serving
FastAPI              ← REST API (Gold layer → end users)
Prometheus + Grafana ← Monitoring and alerting
OpenMetadata         ← Data catalogue and GDPR lineage (optional)
```

## Quick Start

### Prerequisites
- Docker Desktop (free) — https://www.docker.com/products/docker-desktop
- Docker Compose v2+ (included with Docker Desktop)
- 8 GB RAM minimum (16 GB recommended)

### 1. Clone and start

```bash
git clone https://github.com/your-org/oceantech-lakehouse
cd oceantech-lakehouse
docker compose up -d
```

First start takes ~5 minutes to pull images. Watch progress:
```bash
docker compose logs -f
```

### 2. Access the UIs

| Service | URL | Credentials |
|---|---|---|
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin123 |
| Airflow | http://localhost:8080 | admin / admin |
| Trino | http://localhost:8081 | — |
| Superset | http://localhost:8088 | admin / admin |
| MLflow | http://localhost:5000 | — |
| JupyterLab | http://localhost:8888 | token: oceantech |
| FastAPI docs | http://localhost:8000/docs | — |
| Grafana | http://localhost:3001 | admin / admin |

### 3. Verify MinIO buckets
Open http://localhost:9001 → login → you should see 11 buckets:
- bronze-ocean, bronze-ecommerce, bronze-health, bronze-audit
- silver-ocean, silver-ecommerce, silver-health, silver-audit
- gold-crossdomain, mlflow-artifacts, feast-offline

### 4. Trigger your first DAG
1. Open Airflow at http://localhost:8080
2. Enable `ingest_ocean_bronze`
3. Click "Trigger DAG"
4. Watch the bronze-ocean bucket fill in MinIO

### 5. Query with DuckDB (Python)

```python
import duckdb
conn = duckdb.connect()
conn.execute("INSTALL delta; LOAD delta; INSTALL httpfs; LOAD httpfs;")
conn.execute("""
    SET s3_endpoint='localhost:9000';
    SET s3_access_key_id='minioadmin';
    SET s3_secret_access_key='minioadmin123';
    SET s3_use_ssl=false;
    SET s3_url_style='path';
""")
df = conn.execute("SELECT * FROM delta_scan('s3://bronze-ocean/sst/')").df()
print(df.head())
```

### 6. Optional — start OpenMetadata (data catalogue)
Requires extra ~2 GB RAM:
```bash
docker compose --profile catalogue up -d openmetadata-server
```
Access at http://localhost:8585 (admin@openmetadata.org / admin)

## Directory Structure

```
.
├── docker-compose.yml          ← Main stack definition
├── init-db.sql                 ← PostgreSQL database initialisation
├── dags/                       ← Airflow DAGs (one per domain)
│   ├── ingest_ocean_bronze.py
│   ├── ingest_audit_bronze.py
│   ├── ingest_health_bronze.py
│   └── ingest_ecommerce_bronze.py
├── api/                        ← FastAPI application
│   └── main.py
├── notebooks/                  ← JupyterLab notebooks (persisted)
├── src/                        ← Shared Python modules
├── trino/
│   ├── config.properties
│   └── catalog/delta.properties
├── monitoring/
│   ├── prometheus.yml
│   └── grafana/
└── bentos/                     ← BentoML model bundles
```

## Data Sources (all free)

| Domain | Source | Access |
|---|---|---|
| Ocean | Copernicus Marine Service CMEMS | Free registration |
| Ocean | OSPAR open data API | Public, no auth |
| E-Commerce | Open Food Facts | Public REST API |
| E-Commerce | Statbel (Belgian statistics) | Free download |
| Health | RIVM StatLine | Free CBS API |
| Health | NIVEL public morbidity reports | Public |
| Audit | KvK Open Data API | Free registration |
| Audit | AFM enforcement feed | Public RSS |

## EU Compliance

All crawlers store:
- `robots_compliant: true/false`
- `legal_basis` (GDPR Article reference)
- `crawled_at` timestamp
- `source_url` + robots.txt hash

Register as data controller with:
**Autoriteit Persoonsgegevens (AP)** — https://autoriteitpersoonsgegevens.nl

## Cost

| Item | Cost |
|---|---|
| All Docker services | €0 |
| MinIO storage | €0 (local disk) |
| Databricks Community (GPU training) | €0 |
| Google Colab (fallback GPU) | €0 |
| .nl domain (optional) | ~€10/yr |
| **Total** | **€0/month** |

## Stopping and Resetting

```bash
# Stop all services (data preserved)
docker compose down

# Stop and delete all data volumes (full reset)
docker compose down -v

# Restart a single service
docker compose restart airflow-scheduler
```

## Production Deployment (Fly.io free tier)

```bash
# Install flyctl
curl -L https://fly.io/install.sh | sh

# Deploy FastAPI
cd api
fly launch --name oceantech-api
fly deploy

# Deploy is live at https://oceantech-api.fly.dev/docs
```
