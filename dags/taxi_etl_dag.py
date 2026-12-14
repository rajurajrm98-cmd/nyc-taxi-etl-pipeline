from datetime import datetime
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

with DAG(
    dag_id="taxi_etl_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["taxi", "etl"],
) as dag:

    bronze = BashOperator(
        task_id="bronze_ingest",
        bash_command="echo 'Auto Loader: loading new files into Bronze'",
    )

    silver = BashOperator(
        task_id="silver_clean",
        bash_command="echo 'Cleaning data and saving rejected rows'",
    )

    gold = BashOperator(
        task_id="gold_reports",
        bash_command="echo 'Building Gold report tables'",
    )

    bronze >> silver >> gold
