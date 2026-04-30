from pathlib import Path
from datetime import datetime, timezone
import logging
import pandas as pd
from config.mongo_client import get_mongo_database
from uuid import uuid4


logger = logging.getLogger(__name__)


class ExtractService:
    
    @staticmethod
    def extract_from_csv(download_dir: str):
        target_dir = Path(download_dir)
        db = get_mongo_database()
        client = db.client

        batch_id = str(uuid4())
        ingested_at = datetime.now(timezone.utc)
        logger.info("Extract batch started: batch_id=%s", batch_id)

        csv_files = [
            "olist_customers_dataset.csv",
            "olist_order_items_dataset.csv",
            "olist_order_reviews_dataset.csv",
            "olist_orders_dataset.csv",
            "olist_products_dataset.csv",
            "product_category_name_translation.csv",
        ]
        payloads = []

        for file_name in csv_files:
            csv_path = next(target_dir.rglob(file_name), None)

            if csv_path is None:
                logger.error("Required CSV file was not found: %s", file_name)
                raise FileNotFoundError(f"Could not find {file_name}")

            logger.info("Reading CSV file: %s", csv_path)
            df = pd.read_csv(csv_path)
            logger.info("Read %s rows from %s", len(df), file_name)

            df.columns = df.columns.str.strip().str.strip('"')

            for column in df.select_dtypes(include="object").columns:
                df[column] = df[column].map(
                    lambda value: value.strip().strip('"') if isinstance(value, str) else value
                )

            df = df.where(pd.notnull(df), None)

            df["ingested_at"] = ingested_at
            df["source_file"] = file_name
            df["batch_id"] = batch_id

            collection_name = "raw_" + csv_path.stem.replace("olist_", "")
            records = df.to_dict("records")
            payloads.append((collection_name, file_name, records))

        def refresh_collection(session, collection_name, file_name, records):
            logger.info("Refreshing Mongo collection %s", collection_name)

            if records:
                db[collection_name].insert_many(records, session=session)
                logger.info(
                    "Inserted %s rows into Mongo collection %s",
                    len(records),
                    collection_name,
                )
                db[collection_name].delete_many(
                    {"batch_id": {"$ne": batch_id}},
                    session=session,
                )
            else:
                logger.warning("CSV file %s produced no records", file_name)

        for collection_name, file_name, records in payloads:
            with client.start_session() as session:
                session.with_transaction(
                    lambda session,
                    collection_name=collection_name,
                    file_name=file_name,
                    records=records: refresh_collection(
                        session,
                        collection_name,
                        file_name,
                        records,
                    )
                )

        logger.info("Extract batch finished: batch_id=%s", batch_id)
