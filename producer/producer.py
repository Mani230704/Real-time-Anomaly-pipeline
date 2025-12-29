import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

BOOTSTRAP = "localhost:9092"
TOPIC = "sensor-data"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

def gen_event(sensor_id: str):
    # Normal ranges
    temperature = random.gauss(30, 2)
    pressure = random.gauss(101.3, 0.8)
    vibration = abs(random.gauss(0.5, 0.2))

    # Inject anomaly ~2% of time
    if random.random() < 0.02:
        temperature += random.choice([15, 20, 25])
        vibration += random.choice([2.5, 3.0, 4.0])

    return {
        "sensor_id": sensor_id,
        "ts": datetime.now(timezone.utc).isoformat(),
        "temperature": float(temperature),
        "pressure": float(pressure),
        "vibration": float(vibration),
    }

if __name__ == "__main__":
    sensors = [f"S{i:03d}" for i in range(1, 11)]
    print(f"Producing to topic '{TOPIC}' on {BOOTSTRAP} ... Ctrl+C to stop.")
    while True:
        evt = gen_event(random.choice(sensors))
        producer.send(TOPIC, evt)
        producer.flush()
        time.sleep(0.1)  # ~10 msgs/sec
