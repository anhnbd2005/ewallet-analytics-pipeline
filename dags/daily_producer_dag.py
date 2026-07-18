import os
import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "ewallet_kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "wallet-transactions")
MIN_MESSAGES_PER_RUN = os.getenv("MIN_MESSAGES_PER_RUN", "30")
MAX_MESSAGES_PER_RUN = os.getenv("MAX_MESSAGES_PER_RUN", "60")
SEND_INTERVAL_SECONDS = os.getenv("SEND_INTERVAL_SECONDS", "0.05")
INVALID_RECORD_RATE = os.getenv("INVALID_RECORD_RATE", "0.10")


with DAG(
    dag_id="daily_wallet_transaction_producer",
    start_date=pendulum.datetime(
        2026, 6, 1,
        tz="Asia/Ho_Chi_Minh"
    ),
    schedule_interval="0 0 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["ewallet", "producer", "kafka"],
) as dag:

    run_daily_producer = BashOperator(
        task_id="run_daily_producer",
        bash_command="/usr/local/bin/python -u /opt/airflow/src/producers/producer.py",
        append_env=True,
        env={
            "KAFKA_BOOTSTRAP_SERVERS": KAFKA_BOOTSTRAP_SERVERS,
            "KAFKA_TOPIC": KAFKA_TOPIC,
            "START_DATE": (
                "{{ ("
                "(dag_run.start_date + macros.timedelta(hours=7)).strftime('%Y-%m-%d') "
                "if dag_run.run_id.startswith('manual__') "
                "else data_interval_start"
                ".in_timezone('Asia/Ho_Chi_Minh')"
                ".strftime('%Y-%m-%d')"
                ") }} 00:00:00"
            ),
            "END_DATE": (
                "{{ ("
                "(dag_run.start_date + macros.timedelta(hours=7)).strftime('%Y-%m-%d') "
                "if dag_run.run_id.startswith('manual__') "
                "else data_interval_start"
                ".in_timezone('Asia/Ho_Chi_Minh')"
                ".strftime('%Y-%m-%d')"
                ") }} 23:59:59"
            ),
            "MIN_MESSAGES_PER_RUN": MIN_MESSAGES_PER_RUN,
            "MAX_MESSAGES_PER_RUN": MAX_MESSAGES_PER_RUN,
            "SEND_INTERVAL_SECONDS": SEND_INTERVAL_SECONDS,
            "INVALID_RECORD_RATE": INVALID_RECORD_RATE,
            "PYTHONUNBUFFERED": "1",
        },
    )
