import csv
import io
import os
import re
from datetime import datetime, timezone
from typing import Annotated
from urllib.parse import quote, unquote
from uuid import uuid4

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from fastapi import Depends, FastAPI, Header, HTTPException, UploadFile
from fastapi.responses import JSONResponse

app = FastAPI(title="DocVault")
BUCKET = "docvault"
TTL = 3600
config = Config(signature_version="s3v4", s3={"addressing_style": "path"})
s3 = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"], config=config)
signer = boto3.client("s3", endpoint_url=os.environ["S3_PUBLIC_ENDPOINT"], config=config)


def require_owner(x_api_key: Annotated[str | None, Header()] = None) -> str:
    if not x_api_key or not re.fullmatch(r"[A-Za-z0-9_-]+", x_api_key):
        raise HTTPException(401, "INVALID_API_KEY")
    return x_api_key


Owner = Annotated[str, Depends(require_owner)]


def current_objects(prefix=""):
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix)
    for page in pages:
        yield from page.get("Contents", [])


def head(key):
    try:
        return s3.head_object(Bucket=BUCKET, Key=key)
    except ClientError as exc:
        if exc.response["ResponseMetadata"]["HTTPStatusCode"] == 404:
            return None
        raise


@app.post("/api/v1/documents", status_code=201)
def upload(owner: Owner, file: UploadFile):
    filename = file.filename or ""
    if file.content_type != "application/pdf" or not filename.lower().endswith(".pdf"):
        return JSONResponse({"error": "UNSUPPORTED_FORMAT"}, status_code=415)
    doc_id = str(uuid4())
    metadata = {"owner": owner, "filename": filename}
    if not filename.isascii() or not filename.isprintable() or filename != filename.strip():
        metadata["filename"] = quote(filename, safe="")
        metadata["filename-encoding"] = "percent"
    s3.upload_fileobj(
        file.file,
        BUCKET,
        f"docs/{owner}/originals/{doc_id}.pdf",
        ExtraArgs={
            "ContentType": "application/pdf",
            "Metadata": metadata,
            "Tagging": "type=original&visibility=private",
        },
    )
    return {"doc_id": doc_id, "filename": filename}


@app.get("/api/v1/documents")
def documents(owner: Owner):
    result = []
    prefix = f"docs/{owner}/originals/"
    for obj in current_objects(prefix):
        name = obj["Key"][len(prefix) :]
        if "/" in name or not name.endswith(".pdf"):
            continue
        info = head(obj["Key"])
        if info is None or info["Metadata"].get("owner") != owner:
            continue
        meta = info["Metadata"]
        filename = meta.get("filename", name)
        if meta.get("filename-encoding") == "percent":
            filename = unquote(filename)
        result.append(
            {
                "doc_id": name[:-4],
                "filename": filename,
                "size": info["ContentLength"],
                "uploaded_at": info["LastModified"],
            }
        )
    return {"documents": result}


@app.get("/api/v1/documents/{doc_id}/url")
def download(owner: Owner, doc_id: str):
    key = f"docs/{owner}/originals/{doc_id}.pdf"
    info = head(key)
    if info is None:
        raise HTTPException(404, "DOCUMENT_NOT_FOUND")
    if info["Metadata"].get("owner") != owner:
        raise HTTPException(403, "FORBIDDEN")
    url = signer.generate_presigned_url(
        "get_object", Params={"Bucket": BUCKET, "Key": key}, ExpiresIn=TTL
    )
    return {"url": url, "expires_in": TTL}


@app.post("/api/v1/analytics/rebuild")
def rebuild(owner: Owner):
    data = io.StringIO(newline="")
    rows = csv.writer(data, lineterminator="\n")
    rows.writerow(["owner", "type", "size_bytes"])
    for obj in current_objects():
        key = obj["Key"]
        info = head(key)
        if info is None:
            continue
        params = {"Bucket": BUCKET, "Key": key}
        if "VersionId" in info:
            params["VersionId"] = info["VersionId"]
        try:
            tags = s3.get_object_tagging(**params)["TagSet"]
        except ClientError as exc:
            if exc.response["ResponseMetadata"]["HTTPStatusCode"] == 404:
                continue
            raise
        parts = key.split("/")
        path_owner = parts[1] if len(parts) >= 3 and parts[0] == "docs" else ""
        kind = next((t["Value"] for t in tags if t["Key"] == "type"), "")
        rows.writerow([info["Metadata"].get("owner", path_owner), kind, info["ContentLength"]])
    key = f"analytics/{datetime.now(timezone.utc):%Y-%m-%d}/audit_report.csv"
    s3.put_object(
        Bucket=BUCKET, Key=key, Body=data.getvalue().encode(), ContentType="text/csv; charset=utf-8"
    )
    return {"status": "ok", "key": key}
