from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import (
    BranchPythonOperator,
    PythonOperator,
)
from airflow.sdk import DAG
from airflow.sdk.definitions.callback import SyncCallback
from airflow.sdk.definitions.deadline import DeadlineAlert, DeadlineReference
from airflow.task.trigger_rule import TriggerRule

from plugins.deadline_callbacks import deadline_missed_callback
from scripts.etl_orders import (
    choose_load_mode,
    download_files_if_not_present,
    extract_from_csv,
    full_reload_clickhouse,
    incremental_clickhouse,
    quality_checks,
    transform_orders,
)

BASE_DIR = Path(__file__).resolve().parent
DOWNLOAD_DIR = BASE_DIR / ".." / "data"


default_args = {
    "owner": "etl",
    "start_date": datetime(2016, 1, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


with DAG(
    dag_id="etl_orders_pipeline",
    default_args=default_args,
    schedule=None,
    catchup=False,
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(minutes=1),
        callback=SyncCallback(deadline_missed_callback),
    ),
) as dag:
    download_files = PythonOperator(
        task_id="download_files",
        python_callable=download_files_if_not_present,
        op_kwargs={
            "download_dir": str(DOWNLOAD_DIR),
        },
    )

    extract_raw = PythonOperator(
        task_id="extract_raw_to_mongodb",
        python_callable=extract_from_csv,
        op_kwargs={
            "download_dir": str(DOWNLOAD_DIR),
        },
    )

    transform_task = PythonOperator(
        task_id="transform_orders",
        python_callable=transform_orders,
    )

    qc_task = PythonOperator(
        task_id="run_quality_checks",
        python_callable=quality_checks,
    )

    branch_task = BranchPythonOperator(
        task_id="choose_load_mode",
        python_callable=choose_load_mode,
    )

    full_reload_task = PythonOperator(
        task_id="full_reload_task",
        python_callable=full_reload_clickhouse,
    )

    incremental_task = PythonOperator(
        task_id="incremental_task",
        python_callable=incremental_clickhouse,
    )

    join_task = EmptyOperator(
        task_id="join_after_load_mode",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    notify_success = BashOperator(
        task_id="notify_success",
        bash_command='echo "ETL completed successfully"',
    )

    download_files >> extract_raw >> transform_task >> qc_task >> branch_task  # type: ignore
    branch_task >> full_reload_task >> join_task  # type: ignore
    branch_task >> incremental_task >> join_task  # type: ignore
    join_task >> notify_success  # type: ignore
