import os
import requests
from fastapi import FastAPI, Query

ES_URL = os.getenv("ES_URL", "http://elasticsearch:9200")
ES_INDEX = os.getenv("ES_INDEX", "sensor_anomalies")

app = FastAPI(title="Anomaly Query API")

@app.get("/health")
def health():
    return {"ok": True}

@app.get("/anomalies/recent")
def recent_anomalies(
    minutes: int = Query(10, ge=1, le=1440),
    limit: int = Query(50, ge=1, le=500),
    sensor_id: str | None = None,
):
    must = [
        {"term": {"is_anomaly": True}},
        {"range": {"ts": {"gte": f"now-{minutes}m"}}}
    ]
    if sensor_id:
        must.append({"term": {"sensor_id": sensor_id}})

    body = {
        "size": limit,
        "sort": [{"ts": "desc"}],
        "query": {"bool": {"must": must}}
    }

    r = requests.get(f"{ES_URL}/{ES_INDEX}/_search", json=body, timeout=10)
    r.raise_for_status()
    hits = r.json().get("hits", {}).get("hits", [])
    return [h["_source"] for h in hits]

@app.get("/anomalies/stats")
def anomaly_stats(minutes: int = Query(60, ge=1, le=10080)):
    body = {
        "size": 0,
        "query": {
            "bool": {
                "must": [
                    {"term": {"is_anomaly": True}},
                    {"range": {"ts": {"gte": f"now-{minutes}m"}}}
                ]
            }
        },
        "aggs": {
            "by_sensor": {"terms": {"field": "sensor_id", "size": 50}}
        }
    }
    r = requests.get(f"{ES_URL}/{ES_INDEX}/_search", json=body, timeout=10)
    r.raise_for_status()
    return r.json()["aggregations"]["by_sensor"]["buckets"]
