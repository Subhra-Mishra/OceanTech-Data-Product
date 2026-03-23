-- =============================================================================
-- OceanTech Lakehouse — PostgreSQL database initialisation
-- Runs automatically on first container start
-- =============================================================================

-- Airflow metadata database
CREATE DATABASE airflow;
GRANT ALL PRIVILEGES ON DATABASE airflow TO admin;

-- MLflow experiment tracking backend
CREATE DATABASE mlflow;
GRANT ALL PRIVILEGES ON DATABASE mlflow TO admin;

-- Apache Superset metadata
CREATE DATABASE superset;
GRANT ALL PRIVILEGES ON DATABASE superset TO admin;

-- OpenMetadata (optional, only needed if running --profile catalogue)
CREATE DATABASE openmetadata;
GRANT ALL PRIVILEGES ON DATABASE openmetadata TO admin;

-- Feast feature store registry
CREATE DATABASE feast;
GRANT ALL PRIVILEGES ON DATABASE feast TO admin;

-- Application database for FastAPI / product data
CREATE DATABASE oceantech;
GRANT ALL PRIVILEGES ON DATABASE oceantech TO admin;