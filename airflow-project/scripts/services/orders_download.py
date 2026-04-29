from pathlib import Path
import kagglehub
import os

class DownloadService:
    @staticmethod
    def download_files_if_not_present(download_dir: str) -> str:
        target_dir = Path(download_dir)
        target_dir.mkdir(parents=True, exist_ok=True)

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
            return str(target_dir)
    
        downloaded_path = kagglehub.dataset_download("olistbr/brazilian-ecommerce")
        return downloaded_path
    