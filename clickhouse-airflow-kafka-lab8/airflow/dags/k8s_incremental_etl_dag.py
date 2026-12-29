import logging
from datetime import datetime, timezone

from airflow import DAG
from airflow.decorators import task, task_group
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor

from k8s_callbacks import default_args


CLICKHOUSE_CONN_ID = "click_test"


with DAG(
    dag_id="k8s_incremental_etl_dag",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    default_args=default_args,
    schedule=None,
    max_active_runs=1,
    catchup=False,
    tags=["lab8", "k8s", "clickhouse"],
) as dag:
    wait_for_new_raw_data = SqlSensor(
        task_id="wait_for_new_raw_data",
        conn_id=CLICKHOUSE_CONN_ID,
        sql="""
            SELECT count()
            FROM staging.k8s_raw
            WHERE record_inserted_at > (
                SELECT greatest(
                    (SELECT max(raw_record_inserted_at) FROM storage.k8s_clean),
                    (SELECT max(raw_record_inserted_at) FROM staging.k8s_errors)
                )
            )
        """,
        mode="reschedule",
        poke_interval=30,
        timeout=60,
        soft_fail=True,
    )

    @task_group(group_id="load_group")
    def load_group():
        get_max_raw_inserted_at = SQLExecuteQueryOperator(
            task_id="get_max_raw_inserted_at",
            conn_id=CLICKHOUSE_CONN_ID,
            sql="""
                SELECT
                    toString(max(record_inserted_at)) AS max_raw_inserted_at,
                    count() AS raw_rows
                FROM staging.k8s_raw
                WHERE record_inserted_at > (
                    SELECT greatest(
                        (SELECT max(raw_record_inserted_at) FROM storage.k8s_clean),
                        (SELECT max(raw_record_inserted_at) FROM staging.k8s_errors)
                    )
                )
            """,
            do_xcom_push=True,
        )

        @task(task_id="load_valid_data")
        def load_valid_data(**kwargs) -> int:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            ti = kwargs["ti"]
            max_raw_time = ti.xcom_pull(task_ids="load_group.get_max_raw_inserted_at")[0][0]
            max_target_time = hook.get_first(
                "SELECT toString(max(raw_record_inserted_at)) FROM storage.k8s_clean"
            )[0]

            insert_sql = """
                INSERT INTO storage.k8s_clean
                (
                    timestamp, cluster_name,
                    requests_per_second, requests_per_1min, concurrent_users,
                    cpu_utilization_pct, memory_utilization_pct, gpu_utilization_pct,
                    gpus_in_use, active_pods,
                    is_job_churn_spike, is_flash_event_spike, is_outage_event,
                    is_memleak_event, memory_leak_active, is_overload_event,
                    spike_multiplier,
                    raw_record_inserted_at
                )
                SELECT
                    timestamp, cluster_name,
                    requests_per_second, requests_per_1min, concurrent_users,
                    cpu_utilization_pct, memory_utilization_pct, gpu_utilization_pct,
                    gpus_in_use, active_pods,
                    is_job_churn_spike, is_flash_event_spike, is_outage_event,
                    is_memleak_event, memory_leak_active, is_overload_event,
                    spike_multiplier,
                    {param2:DateTime64(3, 'Europe/Moscow')} AS raw_record_inserted_at
                FROM staging.k8s_valid_view(
                    inserted_at_start = {param1:DateTime64(3, 'Europe/Moscow')},
                    inserted_at_end = {param2:DateTime64(3, 'Europe/Moscow')}
                )
            """
            if max_target_time < max_raw_time:
                hook.run(insert_sql, parameters={"param1": max_target_time, "param2": max_raw_time})

            inserted_rows = hook.get_first(
                """
                    SELECT count()
                    FROM storage.k8s_clean
                    WHERE raw_record_inserted_at = {param2:DateTime64(3, 'Europe/Moscow')}
                """,
                parameters={"param2": max_raw_time},
            )[0]
            logging.info("Валидных записей в партии: %d", inserted_rows)
            return inserted_rows

        @task(task_id="load_error_data")
        def load_error_data(**kwargs) -> int:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            ti = kwargs["ti"]
            max_raw_time = ti.xcom_pull(task_ids="load_group.get_max_raw_inserted_at")[0][0]
            max_target_time = hook.get_first(
                "SELECT toString(max(raw_record_inserted_at)) FROM staging.k8s_errors"
            )[0]

            insert_sql = """
                INSERT INTO staging.k8s_errors
                (
                    timestamp, cluster_name,
                    requests_per_second, requests_per_1min, concurrent_users,
                    cpu_utilization_pct, memory_utilization_pct, gpu_utilization_pct,
                    gpus_in_use, active_pods,
                    is_job_churn_spike, is_flash_event_spike, is_outage_event,
                    is_memleak_event, memory_leak_active, is_overload_event,
                    spike_multiplier,
                    _message_timestamp,
                    _topic, _partition, _offset,
                    _error, _raw_message,
                    raw_record_inserted_at, error_reason
                )
                SELECT
                    timestamp, cluster_name,
                    requests_per_second, requests_per_1min, concurrent_users,
                    cpu_utilization_pct, memory_utilization_pct, gpu_utilization_pct,
                    gpus_in_use, active_pods,
                    is_job_churn_spike, is_flash_event_spike, is_outage_event,
                    is_memleak_event, memory_leak_active, is_overload_event,
                    spike_multiplier,
                    _message_timestamp,
                    _topic, _partition, _offset,
                    _error, _raw_message,
                    {param2:DateTime64(3, 'Europe/Moscow')} AS raw_record_inserted_at, error_reason
                FROM staging.k8s_errors_view(
                    inserted_at_start = {param1:DateTime64(3, 'Europe/Moscow')},
                    inserted_at_end = {param2:DateTime64(3, 'Europe/Moscow')}
                )
            """
            if max_target_time < max_raw_time:
                hook.run(insert_sql, parameters={"param1": max_target_time, "param2": max_raw_time})

            inserted_errors = hook.get_first(
                """
                    SELECT count()
                    FROM staging.k8s_errors
                    WHERE raw_record_inserted_at = {param2:DateTime64(3, 'Europe/Moscow')}
                """,
                parameters={"param2": max_raw_time},
            )[0]
            logging.info("Ошибочных записей в партии: %d", inserted_errors)
            return inserted_errors

        valid = load_valid_data()
        errors = load_error_data()
        get_max_raw_inserted_at >> [valid, errors]

        return {"valid": valid, "errors": errors, "max_raw_inserted_at": get_max_raw_inserted_at}

    @task(task_id="check_results", multiple_outputs=True)
    def check_results(inserted_rows: int, inserted_errors: int, **kwargs) -> dict:
        ti = kwargs["ti"]
        raw_rows = ti.xcom_pull(task_ids="load_group.get_max_raw_inserted_at")[0][1]
        logging.info("Баланс партии: raw=%d, clean=%d, errors=%d", raw_rows, inserted_rows, inserted_errors)
        if raw_rows != inserted_rows + inserted_errors:
            raise ValueError("Количество строк в raw не совпадает с суммой строк в clean и errors.")

        return {"inserted_rows": inserted_rows, "inserted_errors": inserted_errors}

    @task(task_id="notify")
    def notify(summary: dict):
        logging.info(
            "Загрузка завершена. В партии валидных записей: %d, ошибок: %d",
            summary["inserted_rows"], summary["inserted_errors"],
        )

    load_result = load_group()
    wait_for_new_raw_data >> load_result["max_raw_inserted_at"]
    check_task = check_results(load_result["valid"], load_result["errors"])
    notify(check_task)
