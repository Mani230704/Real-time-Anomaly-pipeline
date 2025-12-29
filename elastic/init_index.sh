#!/usr/bin/env bash
set -e

ES="http://localhost:9200"
INDEX="sensor_anomalies"

echo "Waiting for Elasticsearch..."
until curl -s "$ES" >/dev/null; do
  sleep 2
done

echo "Creating index (if not exists)..."
curl -s -o /dev/null -w "%{http_code}\n" -X PUT "$ES/$INDEX" \
  -H "Content-Type: application/json" \
  --data-binary @mapping.json || true

echo "Done."
