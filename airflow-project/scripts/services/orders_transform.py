from config.mongo_client import get_mongo_database
import logging
import pandas as pd


logger = logging.getLogger(__name__)


def _nullable_string(value):
    if pd.isna(value):
        return None
    return str(value)


def transform(df: pd.DataFrame) -> pd.DataFrame:
    transformed = df.copy()

    if "amount" not in transformed.columns and "revenue" in transformed.columns:
        transformed["amount"] = transformed["revenue"]
    if "status" not in transformed.columns:
        transformed["status"] = "created"

    transformed["amount"] = pd.to_numeric(transformed["amount"], errors="coerce")
    transformed = transformed.dropna(
        subset=["order_id", "customer_id", "order_ts", "status", "amount"]
    )
    transformed = transformed[transformed["amount"] > 0]
    return transformed

def transform_orders_with_users(
    orders_df: pd.DataFrame,
    users_df: pd.DataFrame,
) -> pd.DataFrame:
    orders = orders_df.copy()
    users = users_df.copy()

    orders = transform(orders)

    orders["customer_id"] = orders["customer_id"].astype(str)
    users["id"] = users["id"].astype(str)

    joined = orders.merge(
        users,
        left_on="customer_id",
        right_on="id",
        how="left",
    )

    return joined

class TransformService:
    @staticmethod
    def _collection_to_df(db, collection_name: str) -> pd.DataFrame:
        documents = list(db[collection_name].find({}, {"_id": 0}))
        df = pd.DataFrame(documents)
        logger.info("Loaded %s rows from Mongo collection %s", len(df), collection_name)
        return df

    @staticmethod
    def transform_orders():
        db = get_mongo_database()
        logger.info("Transforming raw Mongo collections into staged_order_enriched")
        '''
        orders_df
            + customers_df by customer_id
            + items_by_order by order_id
            + reviews_by_order by order_id
            + categories_by_order by order_id
        '''
        customers_df = TransformService._collection_to_df(
            db,
            "raw_customers_dataset",# "customer_id","customer_unique_id","customer_zip_code_prefix","customer_city","customer_state
        )

        orders_df = TransformService._collection_to_df(
            db,
            "raw_orders_dataset",#main table #"order_id","customer_id","order_status","order_purchase_timestamp","order_approved_at","order_delivered_carrier_date","order_delivered_customer_date","order_estimated_delivery_date"
        )

        order_items_df = TransformService._collection_to_df(
            db,
            "raw_order_items_dataset",#"order_id","order_item_id"(order amount),"product_id","seller_id","shipping_limit_date","price","freight_value"
        )

        reviews_df = TransformService._collection_to_df(
            db,
            "raw_order_reviews_dataset",#"review_id","order_id","review_score","review_comment_title","review_comment_message","review_creation_date","review_answer_timestamp"
        )

        products_df = TransformService._collection_to_df(
            db,
            "raw_products_dataset",#"product_id","product_category_name","product_name_lenght","product_description_lenght","product_photos_qty","product_weight_g","product_length_cm","product_height_cm","product_width_cm"
        )

        translations_df = TransformService._collection_to_df(
            db,
            "raw_product_category_name_translation",#product_category_name,product_category_name_english
        )

        orders_df["order_id"] = orders_df["order_id"].map(_nullable_string)
        orders_df["customer_id"] = orders_df["customer_id"].map(_nullable_string)
        customers_df["customer_id"] = customers_df["customer_id"].map(_nullable_string)
        order_items_df["order_id"] = order_items_df["order_id"].map(_nullable_string)
        order_items_df["product_id"] = order_items_df["product_id"].map(_nullable_string)
        reviews_df["order_id"] = reviews_df["order_id"].map(_nullable_string)
        products_df["product_id"] = products_df["product_id"].map(_nullable_string)
        products_df["product_category_name"] = products_df["product_category_name"].map(_nullable_string)
        translations_df["product_category_name"] = translations_df["product_category_name"].map(_nullable_string)

        customers_df = customers_df.drop_duplicates(subset=["customer_id"])
        orders_df = orders_df.drop_duplicates(subset=["order_id"])
        order_items_df = order_items_df.drop_duplicates(subset=["order_id", "order_item_id"])
        reviews_df = reviews_df.drop_duplicates(subset=["review_id"])
        products_df = products_df.drop_duplicates(subset=["product_id"])
        translations_df = translations_df.drop_duplicates(subset=["product_category_name"])

        order_items_df["price"] = pd.to_numeric(order_items_df["price"], errors="coerce")
        order_items_df["freight_value"] = pd.to_numeric(
            order_items_df["freight_value"],
            errors="coerce",
        )

        reviews_df["review_score"] = pd.to_numeric(
            reviews_df["review_score"],
            errors="coerce",
        )

        products_with_translations = products_df.merge(
            translations_df,
            on="product_category_name",
            how="left",
        )

        order_items_with_products = order_items_df.merge(
            products_with_translations,
            on="product_id",
            how="left",
        )

        items_by_order = order_items_with_products.groupby("order_id").agg(
            total_items=("order_item_id", "count"),
            total_products=("product_id", "nunique"),
            total_price=("price", "sum"),
            total_freight=("freight_value", "sum"),
            product_categories=(
                "product_category_name_english",
                lambda values: ", ".join(sorted(values.dropna().unique())),
            ),
        ).reset_index()

        reviews_by_order = reviews_df.groupby("order_id").agg(
            avg_review_score=("review_score", "mean"),
            review_count=("review_id", "count"),
        ).reset_index()
        logger.info(
            "Aggregated %s order-item rows and %s review rows",
            len(items_by_order),
            len(reviews_by_order),
        )

        order_enriched = orders_df.merge(
            customers_df,
            on="customer_id",
            how="left",
        )

        order_enriched = order_enriched.merge(
            items_by_order,
            on="order_id",
            how="left",
        )

        order_enriched = order_enriched.merge(
            reviews_by_order,
            on="order_id",
            how="left",
        )

        stage_collection = db["staged_order_enriched"]
        logger.info("Refreshing Mongo collection staged_order_enriched")
        stage_collection.delete_many({})

        records = order_enriched.where(pd.notnull(order_enriched), None).to_dict("records")

        if records:
            stage_collection.insert_many(records)
            logger.info("Inserted %s staged rows", len(records))
        else:
            logger.warning("Transform produced no staged rows")

        return order_enriched
