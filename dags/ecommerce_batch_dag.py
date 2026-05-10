from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

SCRIPTS_DIR = "/opt/airflow/scripts"

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'ecommerce_batch_dag',
    default_args=default_args,
    description='Daily User Segmentation and Reporting Pipeline',
    schedule_interval=timedelta(days=1),
    catchup=False,
) as dag:

    segment_users_task = BashOperator(
        task_id='segment_users',
        bash_command=f'python {SCRIPTS_DIR}/segment_users.py'
    )

    conversion_analytics_task = BashOperator(
        task_id='conversion_analytics',
        bash_command=f'python {SCRIPTS_DIR}/conversion_analytics.py'
    )

    segment_users_task >> conversion_analytics_task
