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
import math
import re
from collections import defaultdict
from bisect import bisect_right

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

SHAPE_LOOKBACK = 20
SHAPE_END_OFFSET = 2
MAX_SHAPE_DISTANCE = 50

def calculate_bearing(lat1, lon1, lat2, lon2):
    lat1 = math.radians(lat1)
    lat2 = math.radians(lat2)
    delta_lon = math.radians(lon2 - lon1)
    x = math.sin(delta_lon) * math.cos(lat2)
    y = (math.cos(lat1) * math.sin(lat2) - math.sin(lat1) * math.cos(lat2) * math.cos(delta_lon))
    bearing = math.degrees(math.atan2(x, y))
    return (bearing + 360) % 360

def normalize_direction(direction):
    return re.sub(r"[\W_]+", " ", (direction or "").casefold()).strip()

def prepare_shape(rows):
    rows = sorted(
        rows,
        key=lambda r: int(r["shape_pt_sequence"])
    )
    if len(rows) < 2:
        return None
    coordinates = [(float(row["shape_pt_lat"]), float(row["shape_pt_lon"])) for row in rows]
    origin_lat, origin_lon = coordinates[0]
    scale_x = 111320 * math.cos(math.radians(origin_lat))
    scale_y = 111320
    points = [((lon - origin_lon) * scale_x, (lat - origin_lat) * scale_y) for lat, lon in coordinates]
    cumulative = [0.0]

    for i in range(1, len(points)):
        x1, y1 = points[i - 1]
        x2, y2 = points[i]
        length = math.hypot(x2 - x1, y2 - y1)
        cumulative.append(cumulative[-1] + length)
    try:
        gtfs_distances = [float(row["shape_dist_traveled"])for row in rows]
        if any(b <= a for a, b in zip(gtfs_distances,gtfs_distances[1:])):
            gtfs_distances = None
    except (KeyError, ValueError, TypeError):
        gtfs_distances = None
    if cumulative[-1] == 0:
        return None
    return {
        "points": points,
        "cumulative": cumulative,
        "origin_lat": origin_lat,
        "origin_lon": origin_lon,
        "scale_x": scale_x,
        "scale_y": scale_y,
        "gtfs_distances": gtfs_distances
    }

def point_at_distance(shape, distance):
    points = shape["points"]
    cumulative = shape["cumulative"]
    distance = max(0, min(distance, cumulative[-1]))
    i = min(bisect_right(cumulative, distance) - 1, len(points) - 2)

    x1, y1 = points[i]
    x2, y2 = points[i + 1]

    segment_length = (cumulative[i + 1] - cumulative[i])

    if segment_length == 0:
        return x1, y1

    fraction = (distance - cumulative[i]) / segment_length

    return (x1 + fraction * (x2 - x1), y1 + fraction * (y2 - y1))

def locate_stop_on_shape(shape,lat,lon,gtfs_distance,previous_distance):
    px = (lon - shape["origin_lon"]) * shape["scale_x"]
    py = (lat - shape["origin_lat"]) * shape["scale_y"]
    points = shape["points"]
    cumulative = shape["cumulative"]
    gtfs_distances = shape["gtfs_distances"]
    if gtfs_distances is not None:
        try:
            target = float(gtfs_distance)
        except (ValueError, TypeError):
            target = None
        if (target is not None and gtfs_distances[0] <= target <= gtfs_distances[-1]):
            i = min(bisect_right(gtfs_distances, target) - 1, len(gtfs_distances) - 2)
            fraction = (target - gtfs_distances[i]) / (gtfs_distances[i + 1] - gtfs_distances[i])
            position = cumulative[i] + fraction * (cumulative[i + 1] - cumulative[i])
            x, y = point_at_distance(shape, position)
            distance = math.hypot(px - x, py - y)
            if (distance <= MAX_SHAPE_DISTANCE and position >= previous_distance):
                return position, False
    candidates = []
    for i in range(len(points) - 1):
        start = cumulative[i]
        end = cumulative[i + 1]
        if end < previous_distance:
            continue
        x1, y1 = points[i]
        x2, y2 = points[i + 1]
        dx = x2 - x1
        dy = y2 - y1
        length_squared = dx * dx + dy * dy
        if length_squared == 0:
            continue
        segment_length = end - start
        fraction = ((px - x1) * dx + (py - y1) * dy) / length_squared
        min_fraction = max(0, (previous_distance - start)/ segment_length)
        fraction = max(min_fraction, min(1, fraction))
        x = x1 + fraction * dx
        y = y1 + fraction * dy
        distance = math.hypot(px - x, py - y)
        position = start + fraction * segment_length
        if distance <= MAX_SHAPE_DISTANCE:
            candidates.append((distance, position))
    if not candidates:
        return None, False
    best_distance = min(distance for distance, position in candidates)
    nearby_positions = [
        position
        for distance, position in candidates
        if distance <= best_distance + 3
    ]
    ambiguous = (max(nearby_positions) - min(nearby_positions) > 60)
    return min(nearby_positions), ambiguous

def get_shape_bearings(shape,trip_times,stop_index):
    bearings = []
    previous_distance = 0
    for index, stop_time in enumerate(trip_times):
        stop = stop_index.get(stop_time["stop_id"])
        if stop is None:
            bearings.append(None)
            continue
        try:
            lat = float(stop["stop_lat"])
            lon = float(stop["stop_lon"])
        except (ValueError, TypeError):
            bearings.append(None)
            continue
        position, ambiguous = locate_stop_on_shape(
            shape,
            lat,
            lon,
            stop_time.get("shape_dist_traveled"),
            previous_distance
        )

        if position is None:
            bearings.append(None)
            continue

        previous_distance = position

        if index == 0 or ambiguous or position < 5:
            bearings.append(None)
            continue
        x1, y1 = point_at_distance(shape, position - SHAPE_LOOKBACK)
        x2, y2 = point_at_distance(shape, position - SHAPE_END_OFFSET)
        dx = x2 - x1
        dy = y2 - y1
        if math.hypot(dx, dy) < 1:
            bearings.append(None)
            continue
        bearing = (math.degrees(math.atan2(dx, dy)) + 360) % 360
        bearings.append(round(bearing) % 360)
    return bearings

def build_line_stops(routes,trips,stop_times,stops,shapes):
    route_index = {}
    for route in routes:
        route_type = route["route_type"]
        if route_type not in VEHICLE_TYPES:
            continue
        route_index[route["route_id"]] = (route["route_short_name"],VEHICLE_TYPES[route_type])
    trip_index = {
        trip["trip_id"]: trip
        for trip in trips
        if trip["route_id"] in route_index
    }
    stop_index = {stop["stop_id"]: stop for stop in stops}
    times_by_trip = defaultdict(list)
    for stop_time in stop_times:
        trip_id = stop_time["trip_id"]
        if trip_id in trip_index:
            times_by_trip[trip_id].append(stop_time)
    shapes_by_id = defaultdict(list)
    for row in shapes:
        shapes_by_id[row["shape_id"]].append(row)
    shape_cache = {}
    bearing_cache = {}
    combinations = {}
    for trip_id, trip_times in times_by_trip.items():
        trip = trip_index[trip_id]
        line, vehicle_type = route_index[trip["route_id"]]
        trip_times.sort(key=lambda row: int(row["stop_sequence"]))
        shape_id = trip.get("shape_id")
        if shape_id not in shape_cache:
            shape_cache[shape_id] = (prepare_shape(shapes_by_id[shape_id])
                if shape_id in shapes_by_id
                else None)
        shape = shape_cache[shape_id]
        pattern_key = (shape_id,tuple((row["stop_id"],row.get("shape_dist_traveled"))for row in trip_times))
        if shape is not None:
            if pattern_key not in bearing_cache:
                bearing_cache[pattern_key] = (get_shape_bearings(shape,trip_times,stop_index))
            shape_bearings = bearing_cache[pattern_key]
        else:
            shape_bearings = None
        previous_coordinates = None
        for index, stop_time in enumerate(trip_times):
            stop_id = stop_time["stop_id"]
            stop = stop_index.get(stop_id)
            if stop is None:
                previous_coordinates = None
                continue
            try:
                coordinates = (float(stop["stop_lat"]),float(stop["stop_lon"]))
            except (ValueError, TypeError):
                previous_coordinates = None
                continue
            stop_bearing = None
            if shape_bearings is not None:
                stop_bearing = shape_bearings[index]
            elif (previous_coordinates is not None and previous_coordinates != coordinates):
                stop_bearing = round(calculate_bearing(
                        *previous_coordinates,
                        *coordinates
                    )
                ) % 360
            previous_coordinates = coordinates
            if (len(stop_id) != 6 or not stop_id.isdigit()):
                continue
            direction = normalize_direction(stop_time.get("stop_headsign") or trip.get("trip_headsign"))
            key = (line,vehicle_type,stop_id)
            result = combinations.setdefault(key, {
                "busstopId": stop_id[:4],
                "busstopNr": stop_id[4:],
                "line": line,
                "vehicle_type": vehicle_type,
                "stop_lat": coordinates[0],
                "stop_lon": coordinates[1],
                "bearing_candidates": {}})
            result["bearing_candidates"].setdefault(direction, set()).add(stop_bearing)
    return list(combinations.values())

def query_stops() -> List[dict]:
    logging.info("Downloading GTFS...")
    response = requests.get(GTFS_URL, timeout=60)
    response.raise_for_status()
    logging.info("GTFS downloaded successfully")
    with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
        def read_file(filename):
            with archive.open(filename) as file:
                return list(csv.DictReader(
                    io.TextIOWrapper(file,encoding="utf-8-sig")))
        routes = read_file("routes.txt")
        trips = read_file("trips.txt")
        stop_times = read_file("stop_times.txt")
        stops = read_file("stops.txt")
        shapes = (
            read_file("shapes.txt")
            if "shapes.txt" in archive.namelist()
            else []
        )
        results = build_line_stops(
            routes,
            trips,
            stop_times,
            stops,
            shapes)
    logging.info(f"Found {len(results)} line-stop combinations")
    return results       

def select_stop_bearing(candidates, direction):
    direction = normalize_direction(direction)
    if direction and direction in candidates:
        bearings = candidates[direction]
    else:
        bearings = set().union(*candidates.values())
    if not bearings or None in bearings:
        return None
    sin_sum = sum(
        math.sin(math.radians(b))
        for b in bearings)
    cos_sum = sum(
        math.cos(math.radians(b))
        for b in bearings)
    mean_bearing = (
        math.degrees(math.atan2(sin_sum, cos_sum))
        + 360
    ) % 360
    for bearing in bearings:
        difference = abs(
            (bearing - mean_bearing + 180)
            % 360 - 180)
        if difference > 20:
            return None
    return mean_bearing

def query_data(stop: dict) -> List[dict]:
    service_date = datetime.now(ZoneInfo("Europe/Warsaw")).strftime("%Y-%m-%d")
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
    results = []
    for record in data:
        departure = {
            item["key"]: item["value"]
            for item in record
        }
        stop_bearing = select_stop_bearing(
            stop["bearing_candidates"],
            departure.get("kierunek"))
        stop_metadata = {
            key: value
            for key, value in stop.items()
            if key != "bearing_candidates"
        }
        results.append({
            **departure,
            **stop_metadata,
            "service_date": service_date,
            "stop_bearing": stop_bearing})
    logging.info(f"Downloaded {len(results)} departures " f"for line {stop['line']}")
    return results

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