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
from datetime import datetime
from zoneinfo import ZoneInfo

load_dotenv()
logging.basicConfig(format="%(asctime)s - %(message)s", level=logging.INFO)
URL_API = "https://dane.um.warszawa.pl/api/action/get_ztm_odjazdy_linii_z_przystanku"
GTFS_URL = "https://mkuran.pl/gtfs/warsaw.zip"
TOPIC = "timetable_data"
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
headers = {
    "Authorization": os.getenv("WTP_API_KEY"),
    "Content-Type": "application/json"
}
VEHICLE_TYPES = {
    "3": 1,
    "0": 2
}

def query_stops() -> List[dict]:
    logging.info("Downloading GTFS...")
    response = requests.get(GTFS_URL, timeout=60)
    response.raise_for_status()
    results = []
    logging.info("GTFS downloaded successfully")
    with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
        def read_file(filename):
            with archive.open(filename) as file:
                return list(csv.DictReader(io.TextIOWrapper(file, encoding="utf-8-sig")))
        routes = read_file("routes.txt")
        trips = read_file("trips.txt")
        stop_times = read_file("stop_times.txt")
        stops = read_file("stops.txt")
        logging.info(f"Routes: {len(routes)}")
        logging.info(f"Trips: {len(trips)}")
        logging.info(f"Stop times: {len(stop_times)}")
        logging.info(f"Stops: {len(stops)}")
        logging.info("Processing GTFS data...")        
        route_groups = {}
        for route in routes:
            line = route["route_short_name"]
            route_type = route["route_type"]
            if route_type not in VEHICLE_TYPES:
                continue
            vehicle_type = VEHICLE_TYPES[route_type]
            route_groups.setdefault(
                (line, vehicle_type), set()
            ).add(route["route_id"])
        for (line, vehicle_type), route_ids in route_groups.items():
            logging.info(f"Processing line {line}")    
            trip_ids = {
                trip["trip_id"]
                for trip in trips
                if trip["route_id"] in route_ids
            }
            stop_ids = {
                stop_time["stop_id"]
                for stop_time in stop_times
                if stop_time["trip_id"] in trip_ids
            }
            for stop in stops:
                if stop["stop_id"] not in stop_ids:
                    continue
                stop_id = stop["stop_id"]
                if len(stop_id) != 6 or not stop_id.isdigit():
                    continue
                results.append({
                    "busstopId": stop_id[:4],
                    "busstopNr": stop_id[4:],
                    "line": line,
                    "vehicle_type": vehicle_type,
                    "stop_lat": float(stop["stop_lat"]),
                    "stop_lon": float(stop["stop_lon"])
                })
    logging.info(f"Found {len(results)} line-stop combinations")
    return results        

def query_data(stop: dict) -> List[dict]:
    service_date = datetime.now(
        ZoneInfo("Europe/Warsaw")
    ).strftime("%Y-%m-%d")    
    payload = {
        "busstopId": stop["busstopId"],
        "busstopNr": stop["busstopNr"],
        "line": stop["line"]
    }    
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
    logging.info(
        f"Downloaded {len(data)} departures "
        f"for line {stop['line']} "
        f"at stop {stop['busstopId']}/{stop['busstopNr']}"
    )    
    return [
        {
            **{item["key"]: item["value"] for item in record},
            **stop,
            "service_date": service_date            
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
                stops = query_stops()
            except Exception:
                logging.exception("GTFS download error")
                time.sleep(60)
                continue
            for stop in stops:
                try:
                    results = query_data(stop)
                    futures = []
                    for departure in results:
                        key = (
                            f"{stop['vehicle_type']}_"
                            f"{stop['line']}_"
                            f"{stop['busstopId']}_"
                            f"{stop['busstopNr']}"
                        )
                        future = producer.send(
                            TOPIC,
                            key=key,
                            value=departure
                        )
                        futures.append(future)
                    for future in futures:
                        future.get(timeout=30)
                    logging.info(f"Sent {len(results)} records to Kafka")
                except Exception:
                    logging.exception("Streaming error")
                time.sleep(1)
            time.sleep(86400)          
    finally:
        producer.close()

if __name__ == "__main__":
    stream()