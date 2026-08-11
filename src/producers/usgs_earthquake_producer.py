import json
import os
import time
from typing import Any, Dict, Iterable

import requests
from dotenv import load_dotenv
from kafka import KafkaProducer


load_dotenv()

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "usgs_earthquakes")
USGS_FEED_URL = os.getenv(
    "USGS_FEED_URL",
    "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson",
)
POLL_SECONDS = int(os.getenv("PRODUCER_POLL_SECONDS", "30"))


def build_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        key_serializer=lambda value: value.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        retries=5,
    )


def fetch_usgs_features() -> Iterable[Dict[str, Any]]:
    response = requests.get(USGS_FEED_URL, timeout=20)
    response.raise_for_status()
    payload = response.json()
    return payload.get("features", [])


def normalize_feature(feature: Dict[str, Any]) -> Dict[str, Any]:
    properties = feature.get("properties") or {}
    geometry = feature.get("geometry") or {}
    coordinates = geometry.get("coordinates") or [None, None, None]

    return {
        "id": feature.get("id"),
        "place": properties.get("place"),
        "magnitude": properties.get("mag"),
        "time": properties.get("time"),
        "updated": properties.get("updated"),
        "longitude": coordinates[0],
        "latitude": coordinates[1],
        "depth": coordinates[2],
        "alert": properties.get("alert") or "none",
        "tsunami": properties.get("tsunami", 0),
        "source": properties.get("net"),
    }


def main() -> None:
    producer = build_producer()
    sent_ids = set()

    print(f"Streaming USGS earthquakes to Kafka topic '{KAFKA_TOPIC}'")

    while True:
        try:
            features = fetch_usgs_features()
            new_count = 0

            for feature in features:
                event = normalize_feature(feature)
                event_id = event.get("id")

                if not event_id or event_id in sent_ids:
                    continue

                producer.send(KAFKA_TOPIC, key=event_id, value=event)
                sent_ids.add(event_id)
                new_count += 1

            producer.flush()
            print(f"Fetched {len(features)} records, sent {new_count} new records")

        except Exception as exc:
            print(f"Producer error: {exc}")

        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()

