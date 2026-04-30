from datetime import datetime, timezone
import logging
from typing import Any

import pandas as pd

from config.clickhouse_client import get_clickhouse_client
from config.mongo_client import get_mongo_database


logger = logging.getLogger(__name__)


class LoadService:
    STAGED_COLLECTION = "staged_order_enriched"
    CLICKHOUSE_TABLE = "dwh_order_enriched"
    INVALID_REQUIRED_VALUES = {"", "nan", "nat", "none", "null"}

    CLICKHOUSE_COLUMNS = [
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
        "total_items",
        "total_products",
        "total_price",
        "total_freight",
        "product_categories",
        "avg_review_score",
        "review_count",
        "loaded_at",
    ]

    STRING_COLUMNS = [
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state",
        "product_categories",
    ]

    INTEGER_COLUMNS = [
        "total_items",
        "total_products",
        "review_count",
    ]

    FLOAT_COLUMNS = [
        "total_price",
        "total_freight",
        "avg_review_score",
    ]

    @staticmethod
    def _staged_to_df() -> pd.DataFrame:
        db = get_mongo_database()
        documents = list(db[LoadService.STAGED_COLLECTION].find({}, {"_id": 0}))
        df = pd.DataFrame(documents)
        logger.info("Loaded %s staged rows from Mongo", len(df))
        return df

    @staticmethod
    def _run_date(logical_date: Any = None, **kwargs) -> pd.Timestamp:
        run_date = logical_date or kwargs.get("logical_date")

        if run_date is None:
            run_date = datetime.now(timezone.utc)

        timestamp = pd.Timestamp(run_date)

        if timestamp.tzinfo is not None:
            timestamp = timestamp.tz_convert(None)

        return timestamp.normalize()

    @staticmethod
    def _filter_by_purchase_date(
        df: pd.DataFrame,
        logical_date: Any = None,
        full_reload: bool = False,
        **kwargs,
    ) -> pd.DataFrame:
        filtered = df.copy()
        run_date = LoadService._run_date(logical_date, **kwargs)
        purchase_dates = pd.to_datetime(
            filtered["order_purchase_timestamp"],
            errors="coerce",
        ).dt.normalize()

        if full_reload:
            return filtered[purchase_dates < run_date]

        return filtered[purchase_dates == run_date]

    @staticmethod
    def _prepare_for_clickhouse(df: pd.DataFrame) -> pd.DataFrame:
        prepared = df.copy()

        for column in LoadService.CLICKHOUSE_COLUMNS:
            if column not in prepared.columns:
                prepared[column] = None

        for column in LoadService.STRING_COLUMNS:
            prepared[column] = prepared[column].map(
                lambda value: None if pd.isna(value) else str(value)
            )

        for column in LoadService.INTEGER_COLUMNS:
            prepared[column] = pd.to_numeric(prepared[column], errors="coerce")
            prepared[column] = prepared[column].map(
                lambda value: None if pd.isna(value) else int(value)
            )

        for column in LoadService.FLOAT_COLUMNS:
            prepared[column] = pd.to_numeric(prepared[column], errors="coerce")
            prepared[column] = prepared[column].map(
                lambda value: None if pd.isna(value) else float(value)
            )

        prepared["loaded_at"] = datetime.now(timezone.utc).replace(tzinfo=None)
        prepared = prepared.where(pd.notnull(prepared), None)

        return prepared[LoadService.CLICKHOUSE_COLUMNS]

    @staticmethod
    def _create_clickhouse_table(client) -> None:
        logger.info("Ensuring ClickHouse table exists: %s", LoadService.CLICKHOUSE_TABLE)
        client.command(f"""
        CREATE TABLE IF NOT EXISTS {LoadService.CLICKHOUSE_TABLE} (
            order_id String,
            customer_id String,
            order_status Nullable(String),
            order_purchase_timestamp Nullable(String),
            order_approved_at Nullable(String),
            order_delivered_carrier_date Nullable(String),
            order_delivered_customer_date Nullable(String),
            order_estimated_delivery_date Nullable(String),
            customer_unique_id Nullable(String),
            customer_zip_code_prefix Nullable(String),
            customer_city Nullable(String),
            customer_state Nullable(String),
            total_items Nullable(UInt32),
            total_products Nullable(UInt32),
            total_price Nullable(Float64),
            total_freight Nullable(Float64),
            product_categories Nullable(String),
            avg_review_score Nullable(Float64),
            review_count Nullable(UInt32),
            loaded_at DateTime
        )
        ENGINE = ReplacingMergeTree(loaded_at)
        ORDER BY order_id
        """)

    @staticmethod
    def quality_checks(df: pd.DataFrame | None = None, allow_empty: bool = False) -> None:
        checked = df if df is not None else LoadService._staged_to_df()
        logger.info("Running quality checks for %s rows", len(checked))

        if checked.empty:
            if allow_empty:
                logger.info("Quality checks passed: empty dataset is allowed")
                return
            raise ValueError("Quality check failed: staged_order_enriched is empty")

        required_columns = {"order_id", "customer_id", "order_purchase_timestamp"}
        missing_columns = required_columns - set(checked.columns)

        if missing_columns:
            missing = ", ".join(sorted(missing_columns))
            raise ValueError(f"Quality check failed: missing columns: {missing}")

        for column in required_columns:
            if checked[column].isna().any():
                raise ValueError(f"Quality check failed: {column} contains null values")
            invalid_count = checked[column].map(
                lambda value: (
                    isinstance(value, str)
                    and value.strip().lower() in LoadService.INVALID_REQUIRED_VALUES
                )
            ).sum()
            if invalid_count > 0:
                raise ValueError(
                    f"Quality check failed: {column} contains invalid placeholder values: "
                    f"{invalid_count}"
                )

        duplicate_count = checked["order_id"].duplicated().sum()

        if duplicate_count > 0:
            raise ValueError(
                f"Quality check failed: duplicate order_id rows: {duplicate_count}"
            )

        if "total_price" in checked.columns:
            total_price = pd.to_numeric(checked["total_price"], errors="coerce")

            if (total_price < 0).any():
                raise ValueError("Quality check failed: total_price contains negatives")

        logger.info("Quality checks passed")

    @staticmethod
    def _clickhouse_rows(df: pd.DataFrame) -> list[tuple]:
        rows = []

        for row in df.itertuples(index=False, name=None):
            rows.append(tuple(None if pd.isna(value) else value for value in row))

        return rows

    @staticmethod
    def _quote_clickhouse_string(value: str) -> str:
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"

    @staticmethod
    def _quote_clickhouse_datetime(value) -> str:
        timestamp = pd.Timestamp(value).strftime("%Y-%m-%d %H:%M:%S")
        return LoadService._quote_clickhouse_string(timestamp)

    @staticmethod
    def full_reload_clickhouse(logical_date: Any = None, **kwargs) -> None:
        logger.info("Full reload started")
        staged_df = LoadService._staged_to_df()
        LoadService.quality_checks(staged_df)

        staged_df = LoadService._filter_by_purchase_date(
            staged_df,
            logical_date=logical_date,
            full_reload=True,
            **kwargs,
        )

        LoadService.quality_checks(staged_df)
        logger.info("Full reload will load %s rows", len(staged_df))

        prepared = LoadService._prepare_for_clickhouse(staged_df)
        rows = LoadService._clickhouse_rows(prepared)

        client = get_clickhouse_client()
        LoadService._create_clickhouse_table(client)

        if rows:
            client.insert(
                LoadService.CLICKHOUSE_TABLE,
                rows,
                column_names=LoadService.CLICKHOUSE_COLUMNS,
            )
            logger.info("Inserted %s rows into ClickHouse table %s", len(rows), LoadService.CLICKHOUSE_TABLE)

            loaded_at = LoadService._quote_clickhouse_datetime(prepared["loaded_at"].iloc[0])
            logger.info("Deleting ClickHouse rows older than current full reload")
            client.command(
                f"ALTER TABLE {LoadService.CLICKHOUSE_TABLE} DELETE WHERE loaded_at < {loaded_at}"
            )
        else:
            logger.warning("Full reload had no rows to insert")

        logger.info("Full reload finished")

    @staticmethod
    def incremental_clickhouse(logical_date: Any = None, **kwargs) -> None:
        logger.info("Incremental load started")
        staged_df = LoadService._staged_to_df()
        LoadService.quality_checks(staged_df)

        staged_df = LoadService._filter_by_purchase_date(
            staged_df,
            logical_date=logical_date,
            full_reload=False,
            **kwargs,
        )

        LoadService.quality_checks(staged_df)

        logger.info("Incremental load will upsert %s rows", len(staged_df))
        prepared = LoadService._prepare_for_clickhouse(staged_df)
        rows = LoadService._clickhouse_rows(prepared)

        client = get_clickhouse_client()
        LoadService._create_clickhouse_table(client)

        order_ids = prepared["order_id"].dropna().astype(str).drop_duplicates()
        ids_sql = ", ".join(
            LoadService._quote_clickhouse_string(order_id)
            for order_id in order_ids
        )

        if rows:
            client.insert(
                LoadService.CLICKHOUSE_TABLE,
                rows,
                column_names=LoadService.CLICKHOUSE_COLUMNS,
            )
            logger.info("Inserted %s rows into ClickHouse table %s", len(rows), LoadService.CLICKHOUSE_TABLE)

            if ids_sql:
                loaded_at = LoadService._quote_clickhouse_datetime(prepared["loaded_at"].iloc[0])
                logger.info("Deleting older ClickHouse rows for %s order_ids", len(order_ids))
                client.command(
                    f"ALTER TABLE {LoadService.CLICKHOUSE_TABLE} "
                    f"DELETE WHERE order_id IN ({ids_sql}) AND loaded_at < {loaded_at}"
                )

        logger.info("Incremental load finished")

    @staticmethod
    def load_clickhouse() -> None:
        LoadService.full_reload_clickhouse()
