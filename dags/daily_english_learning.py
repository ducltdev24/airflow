from datetime import datetime
import sys

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

if "/opt/airflow" not in sys.path:
    sys.path.append("/opt/airflow")

from scripts.vocabulary_service import EnglishLearningService

LOCAL_TZ = pendulum.timezone("Asia/Ho_Chi_Minh")


def run_daily_english_learning() -> None:
    """Airflow wrapper to trigger the service entry point."""
    service = EnglishLearningService()
    service.execute_daily_task()


with DAG(
    dag_id="daily_english_learning",
    description="Send 1-3 daily English vocabulary words via Telegram.",
    start_date=datetime(2026, 1, 1, tzinfo=LOCAL_TZ),
    schedule="0 8 * * *",
    catchup=False,
    tags=["english", "learning", "telegram"],
) as dag:
    run_daily_pipeline = PythonOperator(
        task_id="run_daily_pipeline",
        python_callable=run_daily_english_learning,
    )
