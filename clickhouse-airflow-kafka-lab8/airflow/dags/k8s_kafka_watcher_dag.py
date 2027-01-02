from datetime import datetime, timezone

from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor
from airflow.decorators import task
from airflow.models import DagRun
from airflow.utils.state import DagRunState

from k8s_callbacks import default_args


KAFKA_CONN_ID = "kafka_default"
TOPIC_NAME = "k8s_stream"
ETL_DAG_ID = "k8s_incremental_etl_dag"

with DAG(
    dag_id="k8s_kafka_watcher_dag",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    default_args=default_args,
    schedule="@continuous",
    max_active_runs=1,
    catchup=False,
    tags=["lab8", "k8s", "kafka"],
) as dag:
    wait_for_kafka_stream = AwaitMessageSensor(
        task_id="wait_for_kafka_stream",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        apply_function="k8s_callbacks.check_kafka_message",
        commit_offset=False,
        do_xcom_push=False,
        poll_timeout=5,
        poll_interval=10,
        timeout=7 * 24 * 60 * 60,
    )

    consume_microbatch = ConsumeFromTopicOperator(
        task_id="consume_microbatch",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        apply_function_batch="k8s_callbacks.process_consumed_batch",
        do_xcom_push=False,
        commit_cadence="end_of_operator",
        max_messages=100_000,
        max_batch_size=10_000,
        poll_timeout=10,
    )

    @task.short_circuit()
    def check_etl_queue():
        queued_runs = DagRun.find(
            dag_id=ETL_DAG_ID,
            state=DagRunState.QUEUED,
        )
        return not queued_runs

    trigger_incremental_etl_dag = TriggerDagRunOperator(
        task_id="trigger_incremental_etl_dag",
        trigger_dag_id=ETL_DAG_ID,
        wait_for_completion=False,
    )

    wait_for_kafka_stream >> consume_microbatch >> check_etl_queue() >> trigger_incremental_etl_dag
