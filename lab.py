# /// script
# requires-python = ">=3.10"
# dependencies = ["boto3==1.40.61", "requests==2.32.5", "pymupdf==1.26.5"]
# ///
"""Демонстрации недели 12. Запуск с хоста: uv run lab.py --help."""

import argparse
import hashlib
import io
import json
import random
import subprocess
import time
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from uuid import UUID, uuid4

import boto3
import pymupdf
import requests
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
from botocore.exceptions import ClientError

from check import verified_aggregates

ROOT = Path(__file__).resolve().parent
BUCKET = "docvault"
OWNER = "user-12345"
ORIGINALS = f"docs/{OWNER}/originals/"
CONTRACT = ORIGINALS + "contract.pdf"
API = "http://localhost:8000/api/v1"
ENDPOINT = "http://localhost:9000"
ARN = "arn:minio:sqs::primary:webhook"
MIB = 1024 * 1024
s3 = boto3.client(
    "s3",
    endpoint_url=ENDPOINT,
    aws_access_key_id="minioadmin",
    aws_secret_access_key="minioadmin",
    region_name="ru-central1",
    config=Config(signature_version="s3v4"),
)


def mc(*args):
    return subprocess.check_output(
        ["docker", "compose", "exec", "-T", "worker", "mc", *args], cwd=ROOT, text=True
    ).strip()


def pdf(text, attachment=False):
    with pymupdf.open() as doc:
        doc.new_page().insert_text((72, 72), text)
        if attachment:
            doc.embfile_add("payload.bin", random.Random(12).randbytes(50 * MIB - 65536))
        return doc.tobytes()


def original_metadata(filename):
    return {
        "ContentType": "application/pdf",
        "Metadata": {"owner": OWNER, "filename": filename},
        "Tagging": "type=original&visibility=private",
    }


def configure():
    print(mc("alias", "set", "local", "http://minio:9000", "minioadmin", "minioadmin"))
    if ARN not in json.loads(mc("admin", "info", "--json", "local"))["info"].get("sqsARN", []):
        print(
            mc(
                "admin",
                "config",
                "set",
                "local",
                "notify_webhook:primary",
                "enable=on",
                "endpoint=http://worker:8090",
            )
        )
        subprocess.run(["docker", "compose", "restart", "minio"], cwd=ROOT, check=True)
        s3.get_waiter("bucket_exists").wait(
            Bucket=BUCKET, WaiterConfig={"Delay": 1, "MaxAttempts": 30}
        )
    print(mc("alias", "set", "cold", "http://cold:9000", "minioadmin", "minioadmin"))
    print(mc("mb", "--ignore-existing", "cold/docvault-cold"))
    if "COLD" not in mc("ilm", "tier", "ls", "local"):
        print(
            mc(
                "ilm",
                "tier",
                "add",
                "minio",
                "local",
                "COLD",
                "--endpoint",
                "http://cold:9000",
                "--access-key",
                "minioadmin",
                "--secret-key",
                "minioadmin",
                "--bucket",
                "docvault-cold",
                "--region",
                "ru-central1",
            )
        )
    if ARN not in mc("event", "list", "local/docvault"):
        print(
            mc(
                "event",
                "add",
                "local/docvault",
                ARN,
                "--event",
                "put",
                "--prefix",
                "docs/",
                "--suffix",
                ".pdf",
            )
        )
    s3.put_bucket_versioning(Bucket=BUCKET, VersioningConfiguration={"Status": "Enabled"})
    s3.put_bucket_policy(Bucket=BUCKET, Policy=(ROOT / "public-policy.json").read_text())
    s3.put_bucket_lifecycle_configuration(
        Bucket=BUCKET, LifecycleConfiguration=json.loads((ROOT / "lifecycle.json").read_text())
    )
    print("docvault: versioning, bucket policy, lifecycle configured")


def seed():
    s3.put_object(
        Bucket=BUCKET, Key="public/example.txt", Body=b"Public example\n", ContentType="text/plain"
    )
    versions = s3.list_object_versions(Bucket=BUCKET, Prefix=CONTRACT)
    count = sum(v["Key"] == CONTRACT for v in versions.get("Versions", []))
    for revision in range(count + 1, 4):
        s3.put_object(
            Bucket=BUCKET,
            Key=CONTRACT,
            Body=pdf(f"Contract revision {revision}"),
            **original_metadata("contract.pdf"),
        )
    key = ORIGINALS + "big.pdf"
    try:
        existing = s3.head_object(Bucket=BUCKET, Key=key)
    except ClientError as exc:
        if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 404:
            raise
        existing = {}
    if existing.get("ContentLength", 0) < 49 * MIB or "-" not in existing.get("ETag", ""):
        s3.upload_fileobj(
            io.BytesIO(pdf("Multipart document", attachment=True)),
            BUCKET,
            key,
            ExtraArgs=original_metadata("big.pdf"),
            Config=TransferConfig(multipart_threshold=5 * MIB, multipart_chunksize=5 * MIB),
        )
    print("Fixtures ready:", CONTRACT, key, "public/example.txt", sep="\n")


def call(method, path, status, owner=OWNER, **kwargs):
    headers = {} if owner is None else {"X-API-Key": owner}
    response = requests.request(method, API + path, headers=headers, timeout=45, **kwargs)
    print(f"{method} {path}  owner={owner!r}  HTTP {response.status_code}")
    assert response.status_code == status, response.text
    return response.json()


def api():
    owner = "demo-api"
    filename = "Договор.pdf"
    data = pdf("DocVault API")
    result = call(
        "POST", "/documents", 201, owner, files={"file": (filename, data, "application/pdf")}
    )
    identifier = str(UUID(result["doc_id"]))
    listed = call("GET", "/documents", 200, owner)["documents"]
    item = next(d for d in listed if d["doc_id"] == identifier)
    print(json.dumps(item, ensure_ascii=False))
    assert (
        item["size"] == len(data)
        and item["filename"] == result["filename"] == filename
        and item["uploaded_at"]
    )
    path = f"/documents/{identifier}/url"
    signed = call("GET", path, 200, owner)
    response = requests.get(signed["url"], timeout=10)
    assert response.status_code == 200 and response.content == data
    call("GET", path, 404, "demo-other")
    assert identifier not in {
        d["doc_id"] for d in call("GET", "/documents", 200, "demo-other")["documents"]
    }
    for invalid in [None, "bad/key", "two words"]:
        call("GET", "/documents", 401, invalid)
    for name, mime in [("test.txt", "application/pdf"), ("test.pdf", "text/plain")]:
        error = call("POST", "/documents", 415, owner, files={"file": (name, data, mime)})
        assert error == {"error": "UNSUPPORTED_FORMAT"}
        print(name, mime, error)


def tags(key):
    return {t["Key"]: t["Value"] for t in s3.get_object_tagging(Bucket=BUCKET, Key=key)["TagSet"]}


def structure():
    info = s3.head_object(Bucket=BUCKET, Key=CONTRACT)
    actual_tags = tags(CONTRACT)
    print(CONTRACT, info["ContentType"], info["Metadata"], actual_tags, sep="\n")
    assert info["ContentType"] == "application/pdf"
    assert info["Metadata"] == {"owner": OWNER, "filename": "contract.pdf"}
    assert actual_tags == {"type": "original", "visibility": "private"}
    print(
        "public/example.txt:",
        s3.head_object(Bucket=BUCKET, Key="public/example.txt")["ContentLength"],
        "bytes",
    )


def versioning():
    history = s3.list_object_versions(Bucket=BUCKET, Prefix=CONTRACT)
    versions = [v for v in history.get("Versions", []) if v["Key"] == CONTRACT]
    for version in versions:
        print("Version", version["VersionId"], "latest:", version["IsLatest"])
    assert len(versions) >= 3
    before = s3.get_object(Bucket=BUCKET, Key=CONTRACT, VersionId=versions[0]["VersionId"])[
        "Body"
    ].read()
    marker = next(
        (m for m in history.get("DeleteMarkers", []) if m["Key"] == CONTRACT and m["IsLatest"]),
        None,
    )
    if marker is None:
        marker = s3.delete_object(Bucket=BUCKET, Key=CONTRACT)
        assert marker["DeleteMarker"]
    print("Delete marker", marker["VersionId"], flush=True)
    subprocess.run(
        ["docker", "compose", "run", "--rm", "-T", "helper", "check", "versioning"], check=True
    )
    after = s3.get_object(Bucket=BUCKET, Key=CONTRACT)["Body"].read()
    assert before == after
    print("Restored PDF, SHA256:", hashlib.sha256(after).hexdigest())


def multipart():
    key = ORIGINALS + "big.pdf"
    info = s3.head_object(Bucket=BUCKET, Key=key)
    parts = int(info["ETag"].strip('"').split("-")[1])
    print(
        key,
        f"{info['ContentLength']:,} bytes",
        f"ETag={info['ETag']}",
        f"{parts} parts, part size 5 MiB",
        sep="\n",
    )
    assert 49 * MIB <= info["ContentLength"] <= 51 * MIB and parts == 10


def access():
    for key, status in [("public/example.txt", 200), (CONTRACT, 403)]:
        response = requests.get(f"{ENDPOINT}/{BUCKET}/{key}", timeout=10)
        print("anonymous GET", key, response.status_code)
        assert response.status_code == status
    signed = call("GET", "/documents/contract/url", 200)
    params = parse_qs(urlsplit(signed["url"]).query)
    response = requests.get(signed["url"], timeout=10)
    assert (
        params["X-Amz-Signature"]
        and params["X-Amz-Expires"] == ["3600"]
        and signed["expires_in"] == 3600
    )
    assert (
        response.status_code == 200
        and response.content == s3.get_object(Bucket=BUCKET, Key=CONTRACT)["Body"].read()
    )
    print(
        "signed GET",
        CONTRACT,
        response.status_code,
        "X-Amz-Expires=3600, signature verified by MinIO",
    )


def lifecycle():
    actual = s3.get_bucket_lifecycle_configuration(Bucket=BUCKET)["Rules"]
    expected = json.loads((ROOT / "lifecycle.json").read_text())["Rules"]
    by_id = {r["ID"]: r for r in actual}
    assert len(by_id) == len(expected)
    for rule in expected:
        got = by_id[rule["ID"]]
        print(json.dumps(got, ensure_ascii=False))
        assert all(got.get(k) == v for k, v in rule.items())
    tiers = mc("ilm", "tier", "ls", "local")
    print(tiers)
    assert "COLD" in tiers


def events():
    print(mc("event", "list", "local/docvault"))
    token = uuid4().hex[:12]
    text = f"DocVault event {token}"
    result = call(
        "POST", "/documents", 201, files={"file": ("event.pdf", pdf(text), "application/pdf")}
    )
    doc_id = result["doc_id"]
    key = f"docs/{OWNER}/converted/text/{doc_id}.txt"
    print("PDF:", ORIGINALS + doc_id + ".pdf")
    s3.get_waiter("object_exists").wait(
        Bucket=BUCKET, Key=key, WaiterConfig={"Delay": 1, "MaxAttempts": 30}
    )
    info = s3.get_object(Bucket=BUCKET, Key=key)
    content = info["Body"].read().decode().strip()
    for _ in range(20):
        actual_tags = tags(key)
        if actual_tags.get("type") == "converted":
            break
        time.sleep(0.2)
    print("TXT:", key, repr(content), info["Metadata"], actual_tags, sep="\n")
    assert content == text and info["Metadata"] == {"owner": OWNER, "source": doc_id}
    assert actual_tags == {"type": "converted", "visibility": "private"}


def resilience(source):
    expected = source.read_bytes()
    key = "docs/erasure-test/originals/test.pdf"
    data = s3.get_object(Bucket=BUCKET, Key=key)["Body"].read()
    assert expected.startswith(b"%PDF-") and data == expected
    print(f"Original PDF: {len(expected)} bytes, MD5 {hashlib.md5(expected).hexdigest()}")
    print(f"S3 after disk loss: {len(data)} bytes, MD5 {hashlib.md5(data).hexdigest()}")


def select():
    key = call("POST", "/analytics/rebuild", 200)["key"]
    groups = list(verified_aggregates(s3, BUCKET, key))
    print(key, "owner,type,size_bytes", sep="\n")
    for field, agg, totals in groups:
        print(f"{field}: {agg}")
        for group, total in totals.items():
            print(f"  {group or '(empty)'}: {total}")
    print("S3 Select results match independent CSV counts and sums.")


def verify():
    for check in (lifecycle, select):
        check()
        print(f"[OK] {check.__name__}", flush=True)
    print("Additional checks: PASS=2 FAIL=0")


if __name__ == "__main__":
    actions = {
        fn.__name__: fn
        for fn in (
            configure,
            seed,
            api,
            structure,
            versioning,
            multipart,
            access,
            lifecycle,
            events,
            select,
            verify,
        )
    }
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=[*actions, "resilience"])
    parser.add_argument("--source", type=Path, help="исходный e.pdf из helper erasure")
    args = parser.parse_args()
    if args.stage == "resilience":
        if not args.source:
            parser.error("resilience requires --source /path/to/e.pdf")
        resilience(args.source)
    else:
        actions[args.stage]()
