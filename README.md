# ETL Kaggle

Brief launch guide for the Airflow + MongoDB + ClickHouse + Grafana stack.

## Requirements

- Docker
- Docker Compose

## Setup

Create the environment file from the example:

```powershell
Copy-Item .env.example .env
```

Edit `.env` if needed. At minimum, replace `FERNET_KEY` / `AIRFLOW__CORE__FERNET_KEY` with a real Fernet key before using this outside local development.

## Launch

Start the full stack:

```powershell
docker compose up -d
```

Open:

- Airflow: http://localhost:8080
- Grafana: http://localhost:3000
- ClickHouse HTTP: http://localhost:8123

In Airflow, enable and trigger the `etl_orders_pipeline` DAG.

## Stop

```powershell
docker compose down
```
