from pathlib import Path
import kagglehub
import logging
import os


logger = logging.getLogger(__name__)


class DownloadService:
    @staticmethod
    def download_files_if_not_present(download_dir: str) -> str:
        target_dir = Path(download_dir)
        target_dir.mkdir(parents=True, exist_ok=True)
        logger.info("Checking required Kaggle files in %s", target_dir)

        os.environ["KAGGLEHUB_CACHE"] = str(target_dir)
        required_files = [
                "olist_customers_dataset.csv",
                "olist_order_items_dataset.csv",
                "olist_order_reviews_dataset.csv",
                "olist_orders_dataset.csv",
                "olist_products_dataset.csv",
                "product_category_name_translation.csv",
            ]
        all_files_exist = all(
            next(target_dir.rglob(file_name), None) is not None
            for file_name in required_files
        )
    
        if all_files_exist:
            logger.info("All required files already exist, skipping download")
            return str(target_dir)
    
        logger.info("Required files are missing, downloading Kaggle dataset")
        downloaded_path = kagglehub.dataset_download("olistbr/brazilian-ecommerce")
        logger.info("Downloaded Kaggle dataset to %s", downloaded_path)
        return downloaded_path
    
