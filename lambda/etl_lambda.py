import os
import json
import gzip
import io
import time
import datetime
import base64
import boto3
import logging

logger = logging.getLogger()
logger.setLevel(logging.INFO)

s3 = boto3.client("s3")
BUCKET = os.getenv("BUCKET")


def flatten(record):
    out = {}
    loc = record.get("location", {})
    cur = record.get("current", {})
    # pick key fields
    out["city"] = loc.get("name")
    out["country"] = loc.get("country")
    out["lat"] = loc.get("lat")
    out["lon"] = loc.get("lon")
    out["tz_id"] = loc.get("tz_id")
    out["temp_c"] = cur.get("temp_c")
    out["humidity"] = cur.get("humidity")
    out["cloud"] = cur.get("cloud")
    out["wind_kph"] = cur.get("wind_kph")
    out["pressure_mb"] = cur.get("pressure_mb")
    out["uv"] = cur.get("uv")
    out["event_ts"] = cur.get("last_updated_epoch") or int(time.time())
    return out


def write_batch(objs):
    if not objs:
        return
    dt = datetime.datetime.utcfromtimestamp(objs[0]["event_ts"])
    key_prefix = f"curated/year={dt.year}/month={dt:%m}/day={dt:%d}/hour={dt:%H}/"
    body = "\n".join(json.dumps(o) for o in objs).encode("utf-8")
    gzbuf = io.BytesIO()
    with gzip.GzipFile(fileobj=gzbuf, mode="wb") as gzf:
        gzf.write(body)
    key = key_prefix + f"part-{int(time.time()*1000)}.json.gz"
    s3.put_object(Bucket=BUCKET, Key=key, Body=gzbuf.getvalue(),
                  ContentType="application/json", ContentEncoding="gzip")


def handler(event, context):
    batch = []
    for rec in event["Records"]:
        raw_data = base64.b64decode(rec["kinesis"]["data"]).decode("utf-8")
        logger.info(f"Raw record: {raw_data[:200]}")  # log first 200 chars
        try:
            payload = json.loads(raw_data)
        except Exception as e:
            logger.error(f"JSON decode failed: {e}")
            continue
        if "current" not in payload or "location" not in payload:
            logger.warning("Skipping record without expected keys")
            continue
        batch.append(flatten(payload))
    logger.info(f"Batch size: {len(batch)}")
    write_batch(batch)
    return {"processed": len(batch)}
