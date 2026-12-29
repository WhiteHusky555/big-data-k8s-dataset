#!/usr/bin/env python3
import csv
import json
import subprocess
from pathlib import Path

CSV_PATH = Path(__file__).parent / "data" / "synthetic_hpa_traffic_all_clusters_365d.csv"

cmd = [
    "docker", "exec", "-i", "kafka-kraft-single",
    "/opt/kafka/bin/kafka-console-producer.sh",
    "--bootstrap-server", "kafka:9092",
    "--topic", "k8s_stream",
    "--producer-property", "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner"
]

clean = 0
business_errors = 0
broken_json = 0

with open(CSV_PATH, "r", encoding="utf-8", newline="") as file:
    reader = csv.DictReader(file)

    proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, text=True)
    print("Генератор Python запущен (Ctrl+C для остановки)...")

    try:
        for i, msg in enumerate(reader, start=1):
            line = json.dumps(msg)
            proc.stdin.write(line + "\n")
            clean += 1

            if i % 20 == 0:
                if i % 40 == 0:
                    msg["requests_per_second"] = "-150"
                else:
                    msg["timestamp"] = "not_a_date"
                proc.stdin.write(json.dumps(msg) + "\n")
                business_errors += 1

            if i % 25 == 0:
                proc.stdin.write(line[:-1] + "\n")
                broken_json += 1

            if i % 10_000 == 0:
                proc.stdin.flush()
    except KeyboardInterrupt:
        print("\nОстановка генератора...")
    finally:
        try:
            proc.stdin.close()
        finally:
            return_code = proc.wait()

    if return_code != 0:
        raise SystemExit(f"Консольный продюсер завершился с кодом {return_code}")

dirty = business_errors + broken_json

print()
print("Передано консольному продюсеру:")
print(f"Чистых сообщений: {clean}")
print(f"Грязных сообщений: {dirty}")
print(f"Из них бизнес-ошибки: {business_errors}")
print(f"Из них не распознан JSON: {broken_json}")
print(f"Всего сообщений: {clean + dirty}")
