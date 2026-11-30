"""Проверки DocVault для MinIO из задания. Запуск: helper check [сценарий]."""

import csv
import io
import json
import re
import urllib.request
from collections import Counter
from contextlib import closing

from botocore.exceptions import BotoCoreError, ClientError

from course import check as course


def check_lifecycle(s3):
    print("\n=== 6. Lifecycle ===")
    try:
        result = s3.get_bucket_lifecycle_configuration(Bucket=course.BUCKET)
    except (BotoCoreError, ClientError) as exc:
        course.bad(f"чтение lifecycle: {exc}")
        return

    rules = {rule["ID"]: rule for rule in result["Rules"] if "ID" in rule}
    expected = {
        "ExpireOldVersions": {
            "Filter": {"Prefix": "docs/"},
            "NoncurrentVersionExpiration": {"NoncurrentDays": 7},
        },
        "TransitionConverted": {
            "Filter": {"And": {"Prefix": "docs/", "Tags": [{"Key": "type", "Value": "converted"}]}},
            "Transitions": [{"Days": 1, "StorageClass": "COLD"}],
        },
        "ExpireTemporary": {"Filter": {"Prefix": "tmp/"}, "Expiration": {"Days": 30}},
    }
    for rule_id, fields in expected.items():
        actual = rules.get(rule_id, {})
        for field, wanted in {"Status": "Enabled", **fields}.items():
            if actual.get(field) != wanted:
                course.bad(
                    f"{rule_id}.{field}: получено {actual.get(field)!r}, ожидалось {wanted!r}"
                )
                break
        else:
            course.ok(f"{rule_id}: {fields}")
    try:
        tier_list = json.loads(course.mc("--json", "ilm", "tier", "ls", "local"))
    except ValueError as exc:
        course.bad(f"чтение списка уровней хранения: {exc}")
        return
    if any(tier.get("Name") == "COLD" for tier in tier_list.get("tiers", [])):
        course.ok("уровень хранения COLD зарегистрирован")
    else:
        course.bad("уровень хранения COLD отсутствует")


def select_rows(s3, bucket, key, sql):
    response = s3.select_object_content(
        Bucket=bucket,
        Key=key,
        Expression=sql,
        ExpressionType="SQL",
        InputSerialization={"CSV": {"FileHeaderInfo": "USE"}},
        OutputSerialization={"JSON": {"RecordDelimiter": "\n"}},
    )
    with closing(response["Payload"]) as stream:
        data = b"".join(event["Records"]["Payload"] for event in stream if "Records" in event)
    return [json.loads(line) for line in data.splitlines() if line.strip()]


def verified_aggregates(s3, bucket, key):
    """Сверить каждую группу S3 Select с независимым подсчётом по исходному CSV."""
    counts, sizes = Counter(), Counter()
    with closing(s3.get_object(Bucket=bucket, Key=key)["Body"]) as body:
        rows = csv.DictReader(io.StringIO(body.read().decode(), newline=""), strict=True)
        if rows.fieldnames != ["owner", "type", "size_bytes"]:
            raise ValueError(f"неверный заголовок CSV: {rows.fieldnames}")
        for row in rows:
            counts[row["owner"]] += 1
            sizes[row["type"]] += int(row["size_bytes"])
    if not counts:
        raise ValueError("в отчёте нет объектов")

    projected = select_rows(s3, bucket, key, 'SELECT s.owner, s."type" FROM S3Object s')
    for field, aggregate, expected in (
        ("owner", "COUNT(*)", counts),
        ("type", "SUM(CAST(s.size_bytes AS INT))", sizes),
    ):
        groups = {row[field] for row in projected}
        if groups != set(expected):
            raise ValueError(
                f"{field}: группы S3 Select {groups} отличаются от групп CSV {set(expected)}"
            )
        totals = {}
        for group in sorted(groups):
            value = group.replace("'", "''")
            sql = f"""SELECT {aggregate} AS total FROM S3Object s WHERE s."{field}" = '{value}'"""
            rows = select_rows(s3, bucket, key, sql)
            if len(rows) != 1 or rows[0].get("total") != expected[group]:
                raise ValueError(
                    f"{field}={group!r}: S3 Select вернул {rows}, в CSV {expected[group]}"
                )
            totals[group] = rows[0]["total"]
        yield field, aggregate, totals


def check_select(s3):
    print("\n=== 9. S3 Select ===")
    req = urllib.request.Request(
        f"{course.REST_API}/api/v1/analytics/rebuild",
        method="POST",
        headers={"X-API-Key": "user-12345"},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as response:
            report = json.load(response)
        key = report["key"]
        if report.get("status") != "ok" or not re.fullmatch(
            r"analytics/\d{4}-\d{2}-\d{2}/audit_report\.csv", key
        ):
            raise ValueError(f"неожиданный ответ API: {report}")
        course.ok(f"POST /api/v1/analytics/rebuild → {key}")
        for field, aggregate, totals in verified_aggregates(s3, course.BUCKET, key):
            course.ok(f"{aggregate} по {field}: {totals}, все значения совпали с CSV")
    except (OSError, BotoCoreError, ClientError, ValueError, KeyError, TypeError, csv.Error) as exc:
        course.bad(f"проверка отчёта: {exc}")


if __name__ == "__main__":
    course.SCENARIOS.update(lifecycle=check_lifecycle, select=check_select)
    course.main()
