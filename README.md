# Анализ нагрузки на кластеры Kubernetes

[Отчёт по лабораторной работе № 8 (DOCX)](lab8.docx) · [PDF](lab8.pdf)

Для анализа нагрузки взят датасет [HPA++ Multi-Cluster Synthetic Telemetry Benchmark Suite](https://huggingface.co/datasets/ahmed-farhanur-rashid/hpa-pp-synthetic-telemetry) (Ahmed Farhanur Rashid, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)).

В датасете 2 628 000 записей за 2025 год. Каждая строка описывает минуту работы одного из пяти кластеров Kubernetes. По этим данным можно определить, в какие часы поступает больше всего запросов и сколько минут в день каждый кластер работает с перегрузкой.

<details>
<summary>Описание колонок</summary>

| Колонка | Описание |
|---|---|
| `timestamp` | Дата и время наблюдения |
| `cluster_name` | Имя кластера. Для каждого кластера смоделирована нагрузка одного сервиса (интернет-магазина, университетского портала, стриминговой платформы, экзаменационной системы или сервиса генеративного ИИ) |
| `requests_per_second` | Число входящих запросов в секунду (RPS) |
| `requests_per_1min` | Число запросов за минуту |
| `concurrent_users` | Примерное число одновременных пользовательских сессий |
| `cpu_utilization_pct` | Загрузка CPU, % |
| `memory_utilization_pct` | Доля занятой оперативной памяти, % |
| `gpu_utilization_pct` | Загрузка GPU, % |
| `gpus_in_use` | Число GPU, выделенных кластеру |
| `active_pods` | Число активных подов. Его регулирует Horizontal Pod Autoscaler (HPA) |
| `is_job_churn_spike` | Всплеск нагрузки при запуске пакетных заданий |
| `is_flash_event_spike` | Резкий рост трафика, например при распродаже или публикации результатов экзамена |
| `is_outage_event` | Частичная недоступность сервиса |
| `is_memleak_event` | В симуляции возникла утечка памяти |
| `memory_leak_active` | Утечка памяти превысила заданный порог |
| `is_overload_event` | Кластер работает с перегрузкой |
| `spike_multiplier` | Во сколько раз изменилась нагрузка относительно базовой |

</details>

## Запуск стенда

Для запуска стенда нужно выполнить команду из корня репозитория. Все остальные команды Bash выполняются из той же папки.

```bash
docker compose -f clickhouse-airflow-kafka-lab8/docker-compose-clickhouse-airflow-kafka.yaml up -d --build
```

Состояние контейнеров можно проверить через `docker compose ps -a`. При первом запуске `airflow-init` должен завершиться с кодом `0`, а у `airflow-webserver`, `airflow-scheduler` и `airflow-triggerer` должен появиться статус `healthy`.

```bash
docker compose -f clickhouse-airflow-kafka-lab8/docker-compose-clickhouse-airflow-kafka.yaml ps -a
```

<details>
<summary>Версии сервисов</summary>

| Сервис | Версия |
|---|---|
| Apache Airflow | 2.11.2 |
| Apache Kafka | 3.9.1 |
| ClickHouse Server | 24.8.14.39 |
| ClickHouse Keeper | 26.3.32.14 |
| PostgreSQL | 13.23 |
| Redis | 7.2.17 |

</details>

Если в VirtualBox настроен проброс портов, Airflow доступен по адресу [http://localhost:8080/](http://localhost:8080/). Для подключения к ClickHouse из DBeaver нужны хост `localhost` и порт `8123`.

<details>
<summary>Как подключиться из Windows через VirtualBox</summary>

IP-адрес виртуальной машины можно узнать в её терминале.

```bash
ip -br -4 addr
```

Для подключения нужен адрес из сети Host-Only без маски. Например, если команда вывела `192.168.56.101/24`, Airflow будет доступен по адресу `http://192.168.56.101:8080`. В DBeaver нужно указать хост `192.168.56.101` и порт `8123`.

Для доступа через `localhost` нужно добавить три правила в настройках виртуальной машины. В VirtualBox они находятся в разделе **Сеть → Адаптер 1 (NAT) → Дополнительно → Проброс портов**. Поле «IP гостя» остаётся пустым.

| Имя | Протокол | IP хоста | Порт хоста | Порт гостя |
|---|---|---|---:|---:|
| lab8-airflow | TCP | 127.0.0.1 | 8080 | 8080 |
| lab8-clickhouse-http | TCP | 127.0.0.1 | 8123 | 8123 |
| lab8-clickhouse-native | TCP | 127.0.0.1 | 9000 | 9000 |

Проверить доступность портов из Windows можно в PowerShell.

```powershell
curl.exe --noproxy "*" http://localhost:8080/health
curl.exe --noproxy "*" http://localhost:8123/ping
Test-NetConnection 127.0.0.1 -Port 9000
```

</details>

## Подготовка данных

Для работы [генератора](stream_generator.py) нужен общий CSV с данными пяти кластеров. Команды ниже создают папку `data` и скачивают в неё файл с Hugging Face.

```bash
mkdir -p data
curl -fL --retry 3 --remove-on-error \
  -o data/synthetic_hpa_traffic_all_clusters_365d.csv \
  "https://huggingface.co/datasets/ahmed-farhanur-rashid/hpa-pp-synthetic-telemetry/resolve/45f236fce1da6084f66fe4f06a7273e6c092764f/data/synthetic_hpa_traffic_all_clusters_365d.csv"
```

## Kafka и ClickHouse

Kafka запускается вместе со стендом. До выполнения [init.sql](init.sql) нужно создать топик `k8s_stream` с тремя партициями.

```bash
docker exec kafka-kraft-single /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --create --if-not-exists \
  --topic k8s_stream \
  --partitions 3 \
  --replication-factor 1
```

<details>
<summary>Как проверить топик и смещения</summary>

```bash
docker exec kafka-kraft-single /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:9092 \
  --describe --topic k8s_stream
```

В описании топика должны быть `PartitionCount: 3` и `ReplicationFactor: 1`. На стенде один брокер, поэтому для каждой партиции (`0`, `1`, `2`) выводятся `Leader: 1` и `Isr: 1`.

```bash
docker exec kafka-kraft-single /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server kafka:9092 \
  --topic k8s_stream --time latest
```

До первой отправки сообщений смещение в каждой партиции равно нулю.

```text
k8s_stream:0:0
k8s_stream:1:0
k8s_stream:2:0
```

Если топик уже создан, команда с `--if-not-exists` не изменит число партиций.

</details>

<details>
<summary>Как запустить Kafka отдельно, если брокер остановлен</summary>

```bash
docker compose -f clickhouse-airflow-kafka-lab8/docker-compose-clickhouse-airflow-kafka.yaml up -d kafka
```

</details>

Скрипт [init.sql](init.sql) создаёт базы `staging`, `storage` и `data_marts`, а также таблицы и представления. В DBeaver его нужно выполнить целиком.

## Настройка Airflow

Для входа в Airflow на учебном стенде используются логин `airflow` и пароль `airflow`.

Для работы DAG нужны два подключения. Их можно создать в Airflow в разделе **Admin → Connections**. Внутри сети Docker сервисы доступны по именам.

### ClickHouse

Для подключения `click_test` нужно выбрать тип ClickHouse, указать хост `clickhouse-single-node`, порт `8123` и базу `default` в поле **Schema**. В поле **Login** нужно указать `admin`, в поле **Password** тоже `admin`. Эти же данные подходят для подключения к ClickHouse из DBeaver.

![Настройки подключения click_test к ClickHouse в Airflow](images/click_test.png)

### Kafka

Для подключения `kafka_default` нужно выбрать тип Apache Kafka и вставить в поле **Config Dict** следующий JSON.

```json
{
  "bootstrap.servers": "kafka:9092",
  "group.id": "airflow_kafka_watcher_group",
  "security.protocol": "PLAINTEXT",
  "auto.offset.reset": "earliest",
  "enable.auto.commit": false
}
```

![Настройки подключения kafka_default к Kafka в Airflow](images/kafka_default.png)

### Включение DAG

На странице **DAGs** сначала нужно включить [k8s_incremental_etl_dag](clickhouse-airflow-kafka-lab8/airflow/dags/k8s_incremental_etl_dag.py), затем [k8s_kafka_watcher_dag](clickhouse-airflow-kafka-lab8/airflow/dags/k8s_kafka_watcher_dag.py). Когда в Kafka появятся сообщения, `k8s_kafka_watcher_dag` запустит загрузку.

## Запуск генератора

```bash
python3 stream_generator.py
```

При каждом запуске генератор отправляет в Kafka весь CSV. Для проверки обработки ошибок он также отправляет копии строк с изменёнными данными.

- В копии каждой 20-й строки указана неверная дата или отрицательный RPS.
- В копии каждой 25-й строки обрезан JSON.

Исходные сообщения хранятся в `staging.k8s_raw`. После проверки корректные записи попадают в `storage.k8s_clean`. Записи с ошибками попадают в `staging.k8s_errors`, где в колонке `error_reason` указана причина отбраковки.

## Результаты обработки

В `data_marts.k8s_hourly_view` собрана статистика запросов по часам для каждого кластера.

В `data_marts.k8s_daily_resources_view` по каждому кластеру видны загрузка CPU, памяти и GPU за сутки, а также длительность перегрузок и сбоев.

## Остановка стенда

```bash
docker compose -f clickhouse-airflow-kafka-lab8/docker-compose-clickhouse-airflow-kafka.yaml down
```
