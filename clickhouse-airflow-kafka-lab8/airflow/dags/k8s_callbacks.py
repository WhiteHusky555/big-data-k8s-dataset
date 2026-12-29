import logging
from datetime import timedelta


def on_failure_alert(context):
    task = context["task_instance"]
    logging.error(
        "[ALERT] DAG %s, задача %s, запуск %s. Попытки исчерпаны.",
        task.dag_id, task.task_id, task.run_id,
    )


default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "sla": timedelta(minutes=15),
    "on_failure_callback": on_failure_alert,
}


def check_kafka_message(message):
    return message is not None


def process_consumed_batch(messages):
    logging.info("Из топика %s прочитано сообщений: %d", messages[0].topic(), len(messages))
