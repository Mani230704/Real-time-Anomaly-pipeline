# Real-time Anomaly Detection Pipeline (Kafka + Spark + Elasticsearch + FastAPI)

## What this project does
- Produces simulated sensor events to Kafka (`sensor-data` topic)
- Spark Structured Streaming consumes Kafka, normalizes features, applies a simple online anomaly detector
- Anomalies are indexed into Elasticsearch (`sensor_anomalies`)
- FastAPI provides endpoints to query recent anomalies
- Kibana can visualize anomalies

> Note: The anomaly detector is implemented as a lightweight online z-score + threshold model (robust + easy to demo).
> You can swap this out for skmultiflow/river later if you want.

---

## Prerequisites (install these)
1) **Docker Desktop** (includes Docker Compose)
2) **Python 3.11+** (for running producer + spark job locally)
3) Optional: **Git**

---

## Quickstart

### 1) Start infrastructure
```bash
docker compose up -d
```

### 2) Create Elasticsearch index + mapping
```bash
chmod +x elastic/init_index.sh
./elastic/init_index.sh
```

### 3) Create Kafka topic
```bash
docker exec -it $(docker ps -qf name=kafka) \
  kafka-topics --bootstrap-server kafka:29092 \
  --create --topic sensor-data --partitions 1 --replication-factor 1
```

### 4) Run producer (host machine)
```bash
cd producer
pip install -r requirements.txt
python producer.py
```

### 5) Run Spark streaming anomaly job (host machine)
Open a new terminal:
```bash
cd spark
pip install -r requirements.txt
# point spark job to host Kafka and Elasticsearch
set KAFKA_BOOTSTRAP=localhost:9092
set ES_URL=http://localhost:9200

# (Mac/Linux)
# export KAFKA_BOOTSTRAP=localhost:9092
# export ES_URL=http://localhost:9200

python anomaly_streaming.py
```

### 6) Query API (running in Docker)
```bash
curl "http://localhost:8000/health"
curl "http://localhost:8000/anomalies/recent?minutes=10&limit=20"
curl "http://localhost:8000/anomalies/stats?minutes=60"
```

### 7) Kibana
- Open: http://localhost:5601
- Create Data View: `sensor_anomalies` (time field `ts`)
- Explore anomalies in Discover

---

## Endpoints
- `GET /health`
- `GET /anomalies/recent?minutes=10&limit=50&sensor_id=S005`
- `GET /anomalies/stats?minutes=60`

---

## Troubleshooting
- If Spark can't connect to Kafka, ensure producer uses `localhost:9092` and topic exists.
- If Elasticsearch is slow to start, wait ~20–30s and rerun `elastic/init_index.sh`.
