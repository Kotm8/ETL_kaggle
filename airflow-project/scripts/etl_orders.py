from scripts.services.orders_download import DownloadService
from scripts.services.orders_extract import ExtractService
from scripts.services.orders_load import LoadService
from scripts.services.orders_transform import TransformService

def choose_load_mode(logical_date=None, **kwargs):
    run_date = logical_date or kwargs["logical_date"]
    if run_date.day == 1:
        return "full_reload_task"
    return "incremental_task"

def download_files_if_not_present(download_dir: str) -> None:
    DownloadService.download_files_if_not_present(download_dir)


def extract_from_csv(download_dir: str) -> None:
    ExtractService.extract_from_csv(download_dir)


def transform_orders() -> None:
    TransformService.transform_orders()


def load_clickhouse() -> None:
    LoadService.load_clickhouse()


def full_reload_clickhouse(logical_date=None, **kwargs) -> None:
    LoadService.full_reload_clickhouse(logical_date=logical_date, **kwargs)


def incremental_clickhouse(logical_date=None, **kwargs) -> None:
    LoadService.incremental_clickhouse(logical_date=logical_date, **kwargs)


def quality_checks() -> None:
    LoadService.quality_checks()
