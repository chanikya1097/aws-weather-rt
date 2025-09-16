import os
import json
import time
import urllib.request
import urllib.parse
import boto3

KINESIS_STREAM = os.getenv("KINESIS_STREAM", "weather-stream")
CITY = os.getenv("CITY", "Philadelphia")
COUNTRY = os.getenv("COUNTRY", "US")

ssm = boto3.client("ssm")
kinesis = boto3.client("kinesis")


def get_api_key():
    resp = ssm.get_parameter(Name="/weather/api_key", WithDecryption=True)
    return resp["Parameter"]["Value"]


def fetch_weather(api_key):
    q = urllib.parse.quote_plus(f"{CITY},{COUNTRY}")
    url = f"https://api.weatherapi.com/v1/current.json?key={api_key}&q={q}&aqi=no"
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.loads(r.read().decode("utf-8"))


def handler(event, context):
    api_key = get_api_key()
    payload = fetch_weather(api_key)
    payload["_meta"] = {
        "capture_ts": int(time.time()),
        "source": "weatherapi.com",
        "city": CITY, "country": COUNTRY
    }
    data = json.dumps(payload).encode("utf-8")
    resp = kinesis.put_record(
        StreamName=KINESIS_STREAM, Data=data, PartitionKey=CITY)
    return {"status": "ok", "shard": resp["ShardId"]}
