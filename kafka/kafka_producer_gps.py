import os
import json
import time
import logging
import requests
from dotenv import load_dotenv
from kafka import KafkaProducer
from typing import List

load_dotenv()

logging.basicConfig(
    format="%(asctime)s - %(message)s",
    level=logging.INFO
)

URL_API = "https://dane.um.warszawa.pl/api/action/get_ztm_lokalizacja_pojazdow"

TOPIC = "gps_positions"

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS")

headers = {
    "Authorization": os.getenv("WTP_API_KEY"),
    "Content-Type": "application/json"
}

# payload = {
#     "type": 1
# }

def query_data() -> List[dict]:
    vehicles = []  
    for vehicle_type in [1, 2]:  
        response = requests.post(
            URL_API,
            headers=headers,
            json={"type": vehicle_type},
            timeout=15
        )
        response.raise_for_status()
        data = response.json()
        if not isinstance(data, list):
            raise ValueError("Unexpected API response")
        logging.info(f"Downloaded {len(data)} vehicles of type {vehicle_type}")
        for vehicle in data:
            vehicle["vehicle_type"] = vehicle_type
            vehicles.append(vehicle)    
        # return [
    #     vehicle for vehicle in data
    #     if vehicle["Lines"] == "151"
    # ]
    return vehicles #data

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
                for vehicle in results:
                    future = producer.send(
                        TOPIC,
                        key=f'{vehicle["vehicle_type"]}_{vehicle["VehicleNumber"]}',
                        value=vehicle)
                    futures.append(future)
                for future in futures:
                    future.get(timeout=30)
                logging.info(
                    f"Sent {len(results)} records to Kafka")
            except Exception:
                logging.exception("Streaming error")
            time.sleep(10)
    finally:
        producer.close()

if __name__ == "__main__":
    stream()