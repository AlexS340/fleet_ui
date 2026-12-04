"""Экспорт представления Benchboard. Исполняется Python из закреплённой ревизии fleet."""

import json
import os
from pathlib import PurePosixPath
import sys
from uuid import uuid4


def check_measurement(measured, expected):
    """Старые записи журнала содержат score с точностью до двух знаков."""
    summaries = {f"{r.summary.benchmark}/{r.summary.framework}": r.summary for r in measured}
    if not expected or set(summaries) != {row["leaf"] for row in expected}:
        raise ValueError("Состав результатов в S3 изменился. Выполните «Замер заново»")
    for row in expected:
        item = summaries[row["leaf"]]
        counts = {"planned": item.planned_tasks, "infra_errors": item.error_tasks, "timeouts": item.timeout_tasks,
                  "unattempted": item.no_attempt_tasks, "succeeded": item.resolved_tasks, "reward_sum": item.reward_sum}
        if (any(row.get(k) is not None and row[k] != value for k, value in counts.items())
                or abs(row["score"] - item.score) > 0.005001):
            raise ValueError("Результаты в S3 изменились. Выполните «Замер заново»")


def public_summaries(result, target_uri):
    """Подготавливает файлы viewer с публичными путями и возвращает строки каталога."""
    viewer = f"{target_uri}/_viewer"
    result.artifacts.items.clear()
    summaries = []
    for item, tasks in [(result.summary, result.tasks), *result.derived]:
        item.s3_run_path = target_uri
        item.summary_path = f"{viewer}/{PurePosixPath(item.summary_path).name}"
        item.tasks_path = f"{viewer}/{PurePosixPath(item.tasks_path).name}"
        item.artifacts_path = None
        item.config = {}
        for task in tasks:
            task.raw_result_path = ""
            task.error_reason = None
            task.error_type = None
        summaries.append(item)
    return summaries


def publish(source, catalog_uri, framework_version, expected, source_settings, catalog_settings):
    from benchboard.catalog import catalog_bytes, read_catalog, upsert
    from benchboard.measure import measure_run
    from benchboard.producer import write_result
    from benchboard.storage import is_missing_object, store_from_uri
    from botocore.exceptions import ClientError

    measured = measure_run(source, settings=source_settings, framework_version=framework_version, read_only=True)
    check_measurement(measured, expected)
    catalog = store_from_uri(catalog_uri, catalog_settings)
    key = f"{catalog.prefix}/catalog/runs.parquet"
    try:
        current = catalog.client.get_object(Bucket=catalog.bucket, Key=key)
        rows = read_catalog(current["Body"].read())
        condition = {"IfMatch": current["ETag"]}
    except ClientError as exc:
        if not is_missing_object(exc):
            raise
        rows = []
        condition = {"IfNoneMatch": "*"}

    # У опубликованной версии свои объекты. Старая карточка остаётся целой до записи каталога.
    snapshot = uuid4().hex
    for result in measured:
        summary = result.summary
        target = store_from_uri(f"{catalog_uri}/published/{snapshot}/{summary.model}/{summary.run_id}/"
                                f"{summary.benchmark}/{summary.framework}", catalog_settings)
        for item in public_summaries(result, target.root_uri):
            rows = upsert(rows, item)
        write_result(target, result)

    # Один условный PUT: при конкурентном обновлении S3 отклоняет эту версию каталога.
    catalog.client.put_object(Bucket=catalog.bucket, Key=key, Body=catalog_bytes(rows),
                              ContentType="application/octet-stream", **condition)


if __name__ == "__main__":
    from benchboard.settings import Settings

    def settings_for(role):
        return Settings(endpoint_url=os.environ["AWS_ENDPOINT_URL"], region=os.environ["AWS_DEFAULT_REGION"],
                        access_key=os.environ[f"{role}_ACCESS_KEY"], secret_key=os.environ[f"{role}_SECRET_KEY"])

    publish(*json.load(sys.stdin), settings_for("SOURCE"), settings_for("CATALOG"))
