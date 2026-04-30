import logging

from scripts.services.orders_download import DownloadService
from scripts.services.orders_extract import ExtractService
from scripts.services.orders_load import LoadService
from scripts.services.orders_transform import TransformService

logger = logging.getLogger(__name__)


def choose_load_mode(logical_date=None, **kwargs):
    run_date = logical_date or kwargs["logical_date"]
    if run_date.day == 1:
        logger.info("Selected full reload mode for logical_date=%s", run_date)
        return "full_reload_task"
    logger.info("Selected incremental mode for logical_date=%s", run_date)
    return "incremental_task"


def download_files_if_not_present(download_dir: str) -> None:
    logger.info("Starting download stage: download_dir=%s", download_dir)
    DownloadService.download_files_if_not_present(download_dir)
    logger.info("Finished download stage")


def extract_from_csv(download_dir: str) -> None:
    logger.info("Starting extract stage: download_dir=%s", download_dir)
    ExtractService.extract_from_csv(download_dir)
    logger.info("Finished extract stage")


def transform_orders() -> None:
    logger.info("Starting transform stage")
    TransformService.transform_orders()
    logger.info("Finished transform stage")


def load_clickhouse() -> None:
    logger.info("Starting ClickHouse load stage")
    LoadService.load_clickhouse()
    logger.info("Finished ClickHouse load stage")


def full_reload_clickhouse(logical_date=None, **kwargs) -> None:
    logger.info("Starting full reload stage")
    LoadService.full_reload_clickhouse(logical_date=logical_date, **kwargs)
    logger.info("Finished full reload stage")


def incremental_clickhouse(logical_date=None, **kwargs) -> None:
    logger.info("Starting incremental load stage")
    LoadService.incremental_clickhouse(logical_date=logical_date, **kwargs)
    logger.info("Finished incremental load stage")


def quality_checks() -> None:
    logger.info("Starting quality checks")
    LoadService.quality_checks()
    logger.info("Finished quality checks")
