from pathlib import Path
from datetime import datetime, timezone
import pandas as pd
from config.mongo_client import get_mongo_database
from uuid import uuid4


class ExtractService:
    
    @staticmethod
    def extract_from_csv(download_dir: str):
        target_dir = Path(download_dir)
        db = get_mongo_database()

        batch_id = str(uuid4())
        ingested_at = datetime.now(timezone.utc)

        csv_files = [
            "olist_customers_dataset.csv",
            "olist_order_items_dataset.csv",
            "olist_order_reviews_dataset.csv",
            "olist_orders_dataset.csv",
            "olist_products_dataset.csv",
            "product_category_name_translation.csv",
        ]

        for file_name in csv_files:
            csv_path = next(target_dir.rglob(file_name), None)

            if csv_path is None:
                raise FileNotFoundError(f"Could not find {file_name}")

            df = pd.read_csv(csv_path)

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
            collection = db[collection_name]

            records = df.to_dict("records")
            collection.delete_many({})

            if records:
                collection.insert_many(records)

