from geopy.distance import geodesic
from pyspark.sql import SparkSession
from pyspark.sql.functions import udf, col, when, to_date, concat, regexp_replace, trim, from_json, to_timestamp, expr
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
from src.constants import POSTGRES_URL, POSTGRES_PROPERTIES
import logging
from datetime import datetime, timedelta
import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_values
import math
import json
import pandas as pd

from pyspark.sql.functions import to_json, struct
from pyspark.sql.types import BooleanType
from pyspark.sql.streaming.state import GroupStateTimeout

logging.basicConfig(level=logging.INFO, format="%(asctime)s:%(funcName)s:%(levelname)s:%(message)s")

TIME_BEFORE = 10
TIME_AFTER = 30

DISTANCE_OFFSET = 25
MOVEMENT_TOLERANCE = 5
AWAY_CONFIRMATIONS = 2
MAX_MEASUREMENT_GAP = 90

DIRECTION_OFFSET = 45
MIN_BEARING_MOVEMENT = 10
ALLOW_UNKNOWN_DIRECTION = False

STATE_TIMEOUT = 60 * 60 * 1000

CANDIDATES_TOPIC = "departure_candidates"

GPS_SCHEMA = StructType([
    StructField("vehicle_type", IntegerType(), True),
    StructField("VehicleNumber", StringType(), True),
    StructField("Lines", StringType(), True),
    StructField("Brigade", StringType(), True),
    StructField("Lat", DoubleType(), True),
    StructField("Lon", DoubleType(), True),
    StructField("Time", StringType(), True)
])
TIMETABLE_SCHEMA = StructType([
    StructField("vehicle_type", IntegerType(), True),
    StructField("service_date", StringType(), True),    
    StructField("line", StringType(), True),
    StructField("brygada", StringType(), True),
    StructField("kierunek", StringType(), True),
    StructField("trasa", StringType(), True),
    StructField("czas", StringType(), True),
    StructField("busstopId", StringType(), True),
    StructField("busstopNr", StringType(), True),
    StructField("symbol_1", StringType(), True),
    StructField("symbol_2", StringType(), True),
    StructField("stop_lat", DoubleType(), True),
    StructField("stop_lon", DoubleType(), True),
    StructField("stop_bearing", DoubleType(), True)
])

DEPARTURE_KEY = [
    "service_date",
    "vehicle_type",
    "line",
    "brygada",
    "busstopId",
    "busstopNr",
    "czas",    
    "VehicleNumber"
]

def calculate_angle_difference(vehicle_bearing, stop_bearing):
    return abs((vehicle_bearing - stop_bearing + 180) % 360 - 180)

def calculate_bearing(lat1, lon1, lat2, lon2):
    lat1 = math.radians(lat1)
    lat2 = math.radians(lat2)
    delta_lon = math.radians(lon2 - lon1)
    x = math.sin(delta_lon) * math.cos(lat2)
    y = (math.cos(lat1) * math.sin(lat2) - math.sin(lat1) * math.cos(lat2) * math.cos(delta_lon))
    bearing = math.degrees(math.atan2(x, y))
    return (bearing + 360) % 360

@udf(DoubleType())
def calculate_distance(lat, lon, stop_lat, stop_lon):
    if None in (lat, lon, stop_lat, stop_lon):
        return None
    vehicle_gps = (lat, lon)
    stop_gps = (stop_lat, stop_lon)
    return geodesic(vehicle_gps, stop_gps).meters

def create_spark_session() -> SparkSession:
    spark = (
        SparkSession.builder.appName("PostgreSQL Connection with PySpark")
        .config("spark.jars.packages",
            "org.postgresql:postgresql:42.5.4,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "Europe/Warsaw")
        .getOrCreate()
    )
    logging.info("Spark session created successfully")
    return spark

def detect_departure(key, pdf_iter, state):
    if state.hasTimedOut:
        state.remove()
        return
    parts = list(pdf_iter)
    if not parts:
        return
    pdf = pd.concat(parts, ignore_index=True)
    pdf = pdf.sort_values("Time", kind="stable")
    if pdf.empty:
        return
    yield pdf.assign(is_departure=False)
    if any(pd.isna(value) for value in key):
        return
    if state.exists:
        s = json.loads(state.get[0])
    else:
        s = {
            "previous": None,
            "candidate": None,
            "away_count": 0,
            "confirmed": False,
            "vehicle_bearing": None
        }
    if s["confirmed"]:
        state.setTimeoutDuration(STATE_TIMEOUT)
        return
    confirmed_departures = []
    for row in pdf.to_dict("records"):
        row = {
            k: None if pd.isna(v) else v
            for k, v in row.items()
        }
        if any(
            row[field] is None
            for field in [
                "Time", "Lat", "Lon", "distance_m"
            ]):
            continue
        if (row.get("stop_bearing") is None and not ALLOW_UNKNOWN_DIRECTION):
            continue
        previous = s["previous"]
        distance = row["distance_m"]

        if previous is not None:
            current_time = datetime.strptime(row["Time"], "%Y-%m-%d %H:%M:%S")
            previous_time = datetime.strptime(previous["Time"], "%Y-%m-%d %H:%M:%S")
            gap = (current_time - previous_time).total_seconds()
            if gap <= 0:
                continue
            if gap > MAX_MEASUREMENT_GAP:
                previous = None
                s["candidate"] = None
                s["away_count"] = 0
                s["vehicle_bearing"] = None
        if previous is not None:
            previous_distance = previous["distance_m"]
            movement = geodesic((previous["Lat"], previous["Lon"]), (row["Lat"], row["Lon"])).meters
            if(movement >= MIN_BEARING_MOVEMENT and distance < previous_distance):
                s["vehicle_bearing"] = calculate_bearing(
                    previous["Lat"],
                    previous["Lon"],
                    row["Lat"],
                    row["Lon"])
            if(distance <= DISTANCE_OFFSET and previous_distance <= DISTANCE_OFFSET and movement <= MOVEMENT_TOLERANCE):
                vehicle_bearing = s["vehicle_bearing"]
                stop_bearing = row["stop_bearing"]
                if(vehicle_bearing is None or stop_bearing is None):
                    direction_ok = ALLOW_UNKNOWN_DIRECTION
                else:
                    angle_difference = (calculate_angle_difference(vehicle_bearing, stop_bearing))
                    direction_ok = (angle_difference <= DIRECTION_OFFSET)
                if direction_ok:
                    s["candidate"] = row
                else:
                    s["candidate"] = None
                s["away_count"] = 0
            elif s["candidate"] is not None:
                if(distance - previous_distance >= MOVEMENT_TOLERANCE):
                    s["away_count"] += 1
                else:
                    s["away_count"] = 0
                    if(previous_distance - distance >= MOVEMENT_TOLERANCE):
                        s["candidate"] = None
                if(s["candidate"] is not None and s["away_count"] >= AWAY_CONFIRMATIONS and distance > DISTANCE_OFFSET):
                    departure = s["candidate"].copy()
                    departure["is_departure"] = True
                    confirmed_departures.append(departure)
                    s["confirmed"] = True
                    s["candidate"] = None
                    s["previous"] = None
                    break
        s["previous"] = {
            "Time": row["Time"],
            "Lat": row["Lat"],
            "Lon": row["Lon"],
            "distance_m": distance
        }
    state.update((json.dumps(s),))
    state.setTimeoutDuration(STATE_TIMEOUT)
    if confirmed_departures:
        yield pd.DataFrame(confirmed_departures, columns=list(pdf.columns) + ["is_departure"])

def detect_departures_stream(df):
    output_schema = StructType(
        df.schema.fields + [StructField("is_departure", BooleanType(), False)])
    return (
        df.groupBy(*DEPARTURE_KEY)
        .applyInPandasWithState(
            detect_departure,
            outputStructType=output_schema,
            stateStructType="data string",
            outputMode="Append",
            timeoutConf=GroupStateTimeout.ProcessingTimeTimeout
        )
    )

def publish_candidates(df):
    return (
        df.select(
            to_json(struct(*DEPARTURE_KEY)).alias("key"),
            to_json(struct(*df.columns)).alias("value"))
        .writeStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            "kafka:9092")
        .option("topic", CANDIDATES_TOPIC)
        .option(
            "checkpointLocation",
            "/opt/spark-checkpoints/candidates_v1")
        .outputMode("append")
        .trigger(processingTime="10 seconds")
        .start())

def create_initial_dataframe(spark_session, topic):
    try:
        df = (
            spark_session.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", "kafka:9092")
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", "10000")
            # .option("failOnDataLoss", "false")
            .load())
        logging.info("Initial dataframe created successfully")
    except Exception as e:
        logging.warning(f"Initial dataframe couldn't be created due to exception: {e}")
        raise
    return df

GPS_WATERMARK = "2 hours"
TIMETABLE_WATERMARK = "2 hours"

def join_dataframes(gps_df, timetable_df):
    gps_df = gps_df.withColumn("brigade_normalized", regexp_replace(trim(col("Brigade")), r"^0+(?=\d+$)", ""))
    timetable_df = timetable_df.withColumn("brygada_normalized", regexp_replace(trim(col("brygada")),r"^0+(?=\d+$)", ""))
    gps_df = gps_df.withColumn("gps_event_time", to_timestamp(col("Time"),"yyyy-MM-dd HH:mm:ss"))
    timetable_df = timetable_df.withColumn(
        "scheduled_event_time",
        expr("""
            to_timestamp(service_date, 'yyyy-MM-dd')
            + make_interval(
                0, 0, 0, 0,
                CAST(split(czas, ':')[0] AS INT),
                CAST(split(czas, ':')[1] AS INT),
                CAST(split(czas, ':')[2] AS INT))
        """)
    )
    gps_df = (
        gps_df
        .filter(col("gps_event_time").isNotNull())
        .withWatermark(
            "gps_event_time",
            GPS_WATERMARK)
        .alias("g"))

    timetable_df = (
        timetable_df
        .filter(col("scheduled_event_time").isNotNull())
        .withWatermark(
            "scheduled_event_time",
            TIMETABLE_WATERMARK)
        .alias("t"))

    time_condition = expr(f"""
        g.gps_event_time BETWEEN
            t.scheduled_event_time
                - INTERVAL {TIME_BEFORE} MINUTES
        AND
            t.scheduled_event_time
                + INTERVAL {TIME_AFTER} MINUTES
    """)

    joined_df = gps_df.join(
        timetable_df,
        (
            (gps_df["vehicle_type"] ==
             timetable_df["vehicle_type"])
            &
            (gps_df["Lines"] ==
             timetable_df["line"])
            &
            (gps_df["brigade_normalized"] ==
             timetable_df["brygada_normalized"])
            &
            time_condition),
        "inner")
    joined_df = joined_df.drop(timetable_df["vehicle_type"]).drop(
        "brigade_normalized",
        "brygada_normalized")
    return joined_df

def create_final_dataframe(df, schema):
    df_out = (
        df.selectExpr("CAST(value AS STRING)")
        .select(from_json(col("value"), schema).alias("data"))
        .select("data.*")
    )
    return df_out

def start_streaming_test(df):
    query = (
        df.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option(
            "checkpointLocation",
            "/opt/spark-checkpoints/joined")
        .trigger(processingTime="10 seconds")
        .start()
    )
    query.awaitTermination()

def save_transport_data(batch_df, cursor):
    columns = batch_df.columns
    query = sql.SQL("""
        INSERT INTO transport_data ({})
        VALUES %s
        ON CONFLICT ON CONSTRAINT unique_transport_measurement
        DO NOTHING
    """).format(
        sql.SQL(", ").join(
            sql.Identifier(column) for column in columns
        )
    )
    rows = []
    for row in batch_df.toLocalIterator():
        rows.append(tuple(row))
        if len(rows) >= 1000:
            execute_values(cursor, query, rows) #execute_values() pozwala zapisywać wiele rekordów jednocześnie, zamiast wykonywać osobne zapytanie dla każdego wiersza
            rows.clear()
    if rows:
        execute_values(cursor, query, rows)

def save_completed_departures(batch_df, cursor):
    arrivals_df = (
        batch_df
        .filter(col("delay_minutes").isNotNull())
        .withColumn(
            "service_date",
            to_date(col("service_date")))
        .withColumn(
            "stop_id",
            concat(
                col("busstopId"),
                col("busstopNr")))
        .select(
            "service_date",
            "vehicle_type",
            "line",
            "brygada",
            "stop_id",
            "czas",
            "VehicleNumber",
            "Time",
            "delay_minutes",
            "status",
            "distance_m")
        .orderBy("Time"))

    for row in arrivals_df.toLocalIterator():
        cursor.execute("""
            INSERT INTO completed_departures (
                service_date,
                vehicle_type,
                line,
                brygada,
                stop_id,
                scheduled_time,
                vehicle_number,
                actual_time,
                delay_minutes,
                status,
                distance_m,
                departure_confirmed
            )
            VALUES (
                %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, TRUE)
            ON CONFLICT (
                service_date,
                vehicle_type,
                line,
                brygada,
                stop_id,
                scheduled_time)
            DO UPDATE SET
                vehicle_number = EXCLUDED.vehicle_number,
                actual_time = EXCLUDED.actual_time,
                delay_minutes = EXCLUDED.delay_minutes,
                status = EXCLUDED.status,
                distance_m = EXCLUDED.distance_m,
                departure_confirmed = TRUE
            WHERE NOT completed_departures.departure_confirmed
        """, tuple(row))

def start_streaming(df):
    def write_batch(batch_df, batch_id):
        batch_df.persist()
        connection = None
        try:
            connection = psycopg2.connect(
                host="postgres",
                port=5432,
                database="transport_db",
                user=POSTGRES_PROPERTIES["user"],
                password=POSTGRES_PROPERTIES["password"]
            )
            with connection:
                with connection.cursor() as cursor:
                    measurements = (
                        batch_df
                        .filter(col("is_departure") == False)
                        .drop("is_departure"))
                    departures = (
                        batch_df
                        .filter(col("is_departure") == True)
                        .drop("is_departure"))
                    save_transport_data(
                        measurements,
                        cursor)
                    save_completed_departures(
                        departures,
                        cursor)
            logging.info(f"Batch {batch_id} saved to PostgreSQL")
        except Exception:
            logging.exception(f"Batch {batch_id} failed")
            raise
        finally:
            if connection is not None:
                connection.close()
            batch_df.unpersist()
    query = (
        df.writeStream
        .foreachBatch(write_batch)
        .outputMode("append")
        .option(
            "checkpointLocation",
            "/opt/spark-checkpoints/postgres_departures_v4")
        .trigger(processingTime="10 seconds")
        .start())
    return query

def main():
    spark = create_spark_session()
    gps_df = create_initial_dataframe(spark, "gps_positions")
    timetable_df = create_initial_dataframe(spark, "timetable_data")
    gps_parsed = create_final_dataframe(
        gps_df,
        GPS_SCHEMA)
    timetable_parsed = create_final_dataframe(
        timetable_df,
        TIMETABLE_SCHEMA)
    joined_df = join_dataframes(
        gps_parsed,
        timetable_parsed)
    joined_df = joined_df.withColumn(
        "time_difference",
        (
            col("gps_event_time").cast("long")
            - col("scheduled_event_time").cast("long")
        ) / 60.0
    )
    joined_df = joined_df.withColumn(
        "distance_m",
        calculate_distance(
            col("Lat"),
            col("Lon"),
            col("stop_lat"),
            col("stop_lon")))
    joined_df = joined_df.filter(
        col("distance_m") <= 1000)
    joined_df = joined_df.withColumn(
        "delay_minutes",
        when(
            col("distance_m") <= DISTANCE_OFFSET,
            col("time_difference")).otherwise(None))

    joined_df = joined_df.withColumn(
        "status",
        when(col("delay_minutes").isNull(), None)
        .when(col("delay_minutes") < -1, "early")
        .when(col("delay_minutes") <= 1, "on_time")
        .otherwise("delayed"))

    joined_df = joined_df.drop(
    "time_difference",
    "gps_event_time",
    "scheduled_event_time")

    join_query = publish_candidates(joined_df)

    departure_query = None

    try:
        candidates_df = (
            spark.readStream
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                "kafka:9092")
            .option(
                "subscribe",
                CANDIDATES_TOPIC)
            .option("startingOffsets", "earliest")
            .option("maxOffsetsPerTrigger", "5000")
            .option("failOnDataLoss", "true")
            .load())
        candidates_parsed = create_final_dataframe(candidates_df, joined_df.schema)
        departures_df = detect_departures_stream(candidates_parsed)
        departure_query = start_streaming(departures_df)
        spark.streams.awaitAnyTermination()
    finally:
        if join_query.isActive:
            join_query.stop()
        if(departure_query is not None and departure_query.isActive):
            departure_query.stop()

if __name__ == "__main__":
    main()