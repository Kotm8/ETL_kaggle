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

Create the MongoDB replica-set keyfile volume before the first launch:

```powershell
docker volume create mongo_keyfile
docker run --rm -u root -v mongo_keyfile:/mongo-keyfile mongo:8 bash -lc 'openssl rand -base64 756 > /mongo-keyfile/keyfile && chmod 400 /mongo-keyfile/keyfile && chown 999:999 /mongo-keyfile/keyfile'
```

## Launch

Start the full stack:

```powershell
docker compose up -d
```

Initialize the single-node MongoDB replica set once after Mongo starts:

```powershell
docker compose exec mongo mongosh -u admin -p password --authenticationDatabase admin --eval "rs.initiate({_id: 'rs0', members: [{ _id: 0, host: 'mongo:27017' }]})"
```

If you changed `MONGO_INITDB_ROOT_USERNAME` or `MONGO_INITDB_ROOT_PASSWORD` in `.env`, use those values instead of `admin` / `password`.

Verify that the node became primary:

```powershell
docker compose exec mongo mongosh -u admin -p password --authenticationDatabase admin --eval "rs.status().members[0].stateStr"
```

Expected output:

```text
PRIMARY
```

Open:

- Airflow: http://localhost:8080
- Grafana: http://localhost:3000

In Airflow, enable and trigger the `etl_orders_pipeline` DAG.

## Stop

```powershell
docker compose down
```
