import os
import json
import time
import logging
import requests
from dotenv import load_dotenv
from kafka import KafkaProducer
from typing import List
import csv
import io
import zipfile

load_dotenv()

logging.basicConfig(
    format="%(asctime)s - %(message)s",
    level=logging.INFO
)

URL_API = "https://dane.um.warszawa.pl/api/action/get_ztm_odjazdy_linii_z_przystanku"
GTFS_URL = "https://mkuran.pl/gtfs/warsaw.zip"
TOPIC = "timetable_data"

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS")

headers = {
    "Authorization": os.getenv("WTP_API_KEY"),
    "Content-Type": "application/json"
}

payload = {
    "busstopId": "7009",
    "busstopNr": "01",
    "line": "151"
}

def query_stop_coordinates() -> dict:
    response = requests.get(GTFS_URL, timeout=60)
    response.raise_for_status()

    stop_id = payload["busstopId"] + payload["busstopNr"]

    with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
        with archive.open("stops.txt") as file:
            reader = csv.DictReader(
                io.TextIOWrapper(file, encoding="utf-8-sig")
            )

            for stop in reader:
                if stop["stop_id"] == stop_id:
                    return {
                        "stop_lat": float(stop["stop_lat"]),
                        "stop_lon": float(stop["stop_lon"])
                    }
    raise ValueError(f"Stop {stop_id} not found")

def query_data() -> List[dict]:
    response = requests.post(
        URL_API,
        headers=headers,
        json=payload,
        timeout=15
    )
    response.raise_for_status()
    data = response.json()
    if not isinstance(data, list):
        raise ValueError("Unexpected API response")
    stop_coordinates = query_stop_coordinates()
    logging.info(f"Downloaded {len(data)} departures")
    return [
        {
            **{item["key"]: item["value"] for item in record},
            **payload,
            **stop_coordinates
        }
        for record in data
    ]

def create_kafka_producer():
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
        acks="all")

def stream():
    producer = create_kafka_producer()
    try:
        while True:
            try:
                results = query_data()
                futures = []
                for departure in results:
                    future = producer.send(
                        TOPIC,
                        key=f'{payload["line"]}_{payload["busstopId"]}_{payload["busstopNr"]}',
                        value=departure)
                    futures.append(future)
                for future in futures:
                    future.get(timeout=30)
                logging.info(
                    f"Sent {len(results)} records to Kafka")
            except Exception:
                logging.exception("Streaming error")
                time.sleep(60)
                continue
            time.sleep(86400)
    finally:
        producer.close()

if __name__ == "__main__":
    stream()