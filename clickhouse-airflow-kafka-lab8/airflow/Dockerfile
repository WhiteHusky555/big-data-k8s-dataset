FROM apache/airflow:2.11.2

USER airflow

RUN pip install --no-cache-dir \
    apache-airflow==2.11.2 \
    apache-airflow-providers-clickhousedb==1.0.1 \
    apache-airflow-providers-apache-kafka==3.1.0 \
    apache-airflow-providers-common-sql==1.32.0 \
    clickhouse-connect==1.14.0 \
    confluent-kafka==2.16.2
