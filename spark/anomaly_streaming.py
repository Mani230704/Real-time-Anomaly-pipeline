import os
import json
import numpy as np
import pandas as pd
import requests

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

ES_URL = os.getenv("ES_URL", "http://localhost:9200")
ES_INDEX = os.getenv("ES_INDEX", "sensor_anomalies")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "sensor-data")

schema = StructType([
    StructField("sensor_id", StringType(), True),
    StructField("ts", StringType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("pressure", DoubleType(), True),
    StructField("vibration", DoubleType(), True),
])

FEATURES = ["temperature", "pressure", "vibration"]

# Running stats for z-score normalization (Welford)
running = {
    "count": 0,
    "mean": np.zeros(len(FEATURES), dtype=float),
    "m2": np.zeros(len(FEATURES), dtype=float),
}

def update_running_stats(x: np.ndarray):
    running["count"] += 1
    n = running["count"]
    delta = x - running["mean"]
    running["mean"] += delta / n
    delta2 = x - running["mean"]
    running["m2"] += delta * delta2

def current_std():
    n = running["count"]
    if n < 2:
        return np.ones(len(FEATURES), dtype=float)
    var = running["m2"] / (n - 1)
    return np.sqrt(np.maximum(var, 1e-6))

def zscore(x: np.ndarray):
    return (x - running["mean"]) / current_std()

def bulk_index(docs):
    if not docs:
        return
    lines = []
    for d in docs:
        lines.append(json.dumps({ "index": { "_index": ES_INDEX } }))
        lines.append(json.dumps(d))
    payload = "\n".join(lines) + "\n"
    r = requests.post(
        f"{ES_URL}/_bulk",
        data=payload,
        headers={"Content-Type": "application/x-ndjson"},
        timeout=10,
    )
    r.raise_for_status()

def process_batch(batch_df, batch_id: int):
    pdf = batch_df.select("sensor_id", "ts", *FEATURES).toPandas()
    if pdf.empty:
        return

    anomalies = []

    for _, row in pdf.iterrows():
        x = np.array([row[f] for f in FEATURES], dtype=float)
        update_running_stats(x)
        xz = zscore(x)

        # Simple anomaly score: max absolute z-score across features
        score = float(np.max(np.abs(xz)))

        # Threshold (tune this). 3.5 is a common robust threshold.
        is_anomaly = score >= 3.5

        if is_anomaly:
            anomalies.append({
                "sensor_id": row["sensor_id"],
                "ts": row["ts"],
                "temperature": float(row["temperature"]),
                "pressure": float(row["pressure"]),
                "vibration": float(row["vibration"]),
                "score": score,
                "is_anomaly": True,
                "raw": {"batch_id": int(batch_id)}
            })

    bulk_index(anomalies)

def main():
    spark = (
        SparkSession.builder
        .appName("AnomalyDetectionStreaming")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = (
        kafka_df.select(from_json(col("value").cast("string"), schema).alias("j"))
        .select("j.*")
        .dropna()
    )

    query = (
        parsed.writeStream
        .foreachBatch(process_batch)
        .outputMode("update")
        .start()
    )

    query.awaitTermination()

if __name__ == "__main__":
    main()
