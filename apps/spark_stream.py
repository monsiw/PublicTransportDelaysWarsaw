from geopy.distance import geodesic
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    udf, col, when, to_date, concat, regexp_replace, trim, from_json,
    struct, to_json
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, BooleanType
)
from pyspark.sql.streaming.state import GroupStateTimeout
from src.constants import POSTGRES_PROPERTIES
import json
import pandas as pd
import logging
from datetime import datetime, timedelta
import psycopg2
from psycopg2 import sql
from psycopg2.extras import execute_values

logging.basicConfig(level=logging.INFO, format="%(asctime)s:%(funcName)s:%(levelname)s:%(message)s")
TIME_BEFORE = 10
TIME_AFTER = 30
DISTANCE_OFFSET = 25           # promień przystanku [m]
MOVEMENT_TOLERANCE = 5          # maksymalny ruch między pomiarami podczas postoju [m]
AWAY_CONFIRMATIONS = 2          # liczba kolejnych wzrostów odległości
MAX_MEASUREMENT_GAP = 90        # maksymalna przerwa między pomiarami [s]
STATE_TIMEOUT = 60 * 60 * 1000  # usuwanie nieaktywnego stanu po 1 h [ms]

CANDIDATES_TOPIC = "departure_candidates"
DEPARTURE_KEY = [
    "service_date", "vehicle_type", "line", "brygada",
    "busstopId", "busstopNr", "czas", "VehicleNumber"
]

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
    StructField("stop_lon", DoubleType(), True)
])

@udf(DoubleType())
def calculate_distance(lat, lon, stop_lat, stop_lon):
    if None in (lat, lon, stop_lat, stop_lon):
        return None
    vehicle_gps = (lat, lon)
    stop_gps = (stop_lat, stop_lon)
    return geodesic(vehicle_gps, stop_gps).meters

@udf(DoubleType())
def calculate_time(time_set, real_time, service_date):
    if None in (time_set, real_time, service_date):
        return None
    actual = datetime.strptime(real_time, "%Y-%m-%d %H:%M:%S")
    scheduled_date = datetime.strptime(service_date, "%Y-%m-%d")
    hours, minutes, seconds = map(int, time_set.split(":"))
    scheduled = scheduled_date + timedelta(hours=hours, minutes=minutes, seconds=seconds)    
    delay = (actual - scheduled).total_seconds()
    return delay/60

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
            .load()
        )
        logging.info("Initial dataframe created successfully")
    except Exception as e:
        logging.warning(f"Initial dataframe couldn't be created due to exception: {e}")
        raise
    return df


def join_dataframes(gps_df, timetable_df):
    gps_df = gps_df.withColumn(
        "brigade_normalized",
        regexp_replace(trim(col("Brigade")), r"^0+(?=\d+$)", "")
    )
    timetable_df = timetable_df.withColumn(
        "brygada_normalized",
        regexp_replace(trim(col("brygada")), r"^0+(?=\d+$)", "")
    )
    joined_df = gps_df.join(
        timetable_df,
        (
            (gps_df["vehicle_type"] == timetable_df["vehicle_type"])
            &
            (gps_df["Lines"] == timetable_df["line"])
            &
            (
                gps_df["brigade_normalized"] ==
                timetable_df["brygada_normalized"]
            )
        ),
        "inner"
    )
    joined_df = joined_df.drop(
        timetable_df["vehicle_type"]
    ).drop(
        "brigade_normalized",
        "brygada_normalized"
    )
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

def publish_candidates(df):
    # Kafka przekazuje dopasowane pomiary do drugiego zapytania streamingowego.
    # Jeden klucz reprezentuje kandydata na odjazd konkretnego pojazdu.
    return (
        df.select(
            to_json(struct(*[col(c) for c in DEPARTURE_KEY])).alias("key"),
            to_json(struct(*[col(c) for c in df.columns])).alias("value")
        )
        .writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("topic", CANDIDATES_TOPIC)
        .option("checkpointLocation", "/opt/spark-checkpoints/candidates_no_bearing_v1")
        .outputMode("append")
        .trigger(processingTime="10 seconds")
        .start()
    )


def detect_departure(key, pdf_iter, state):
    """
    Wykrywa odjazd z pomiarów GPS, bez sprawdzania azymutu.
    Stan jest utrzymywany pomiędzy micro-batchami dla jednego DEPARTURE_KEY.
    """
    if state.hasTimedOut:
        state.remove()
        return

    frames = list(pdf_iter)
    if not frames:
        return

    pdf = pd.concat(frames, ignore_index=True)
    if pdf.empty:
        return

    # Zachowujemy wszystkie dopasowane pomiary w transport_data.
    # Oddzielny rekord z is_departure=True będzie potwierdzonym odjazdem.
    yield pdf.assign(is_departure=False)

    if any(pd.isna(value) or str(value).strip() == "" for value in key):
        return

    current = json.loads(state.get[0]) if state.exists else {
        "previous": None,
        "candidate": None,
        "away_count": 0,
        "confirmed": False
    }

    if current["confirmed"]:
        state.setTimeoutDuration(STATE_TIMEOUT)
        return

    # Czas GPS, a nie timestamp wiadomości Kafka, określa kolejność.
    pdf = pdf.sort_values("Time", kind="stable", na_position="last")
    confirmed_row = None

    for raw_row in pdf.to_dict("records"):
        row = {k: None if pd.isna(v) else v for k, v in raw_row.items()}
        if any(row.get(c) is None for c in ("Time", "Lat", "Lon", "distance_m")):
            continue

        try:
            now = datetime.strptime(row["Time"], "%Y-%m-%d %H:%M:%S")
        except (ValueError, TypeError):
            continue

        previous = current["previous"]
        distance = row["distance_m"]

        if previous is not None:
            old_time = datetime.strptime(previous["Time"], "%Y-%m-%d %H:%M:%S")
            gap = (now - old_time).total_seconds()

            # Duplikat czasu GPS lub pomiar starszy od poprzedniego.
            if gap <= 0:
                continue

            # Nie łączymy pomiarów odległych od siebie w czasie.
            if gap > MAX_MEASUREMENT_GAP:
                current["candidate"] = None
                current["away_count"] = 0
                previous = None

        if previous is not None:
            movement = geodesic(
                (previous["Lat"], previous["Lon"]),
                (row["Lat"], row["Lon"])
            ).meters
            previous_distance = previous["distance_m"]
            distance_change = distance - previous_distance

            if (
                previous_distance <= DISTANCE_OFFSET
                and distance <= DISTANCE_OFFSET
                and movement <= MOVEMENT_TOLERANCE
            ):
                # Dwa bliskie pomiary z niewielką zmianą położenia:
                # pojazd prawdopodobnie stoi przy przystanku.
                # Zapamiętujemy ostatni pomiar w czasie postoju.
                if row.get("delay_minutes") is not None:
                    current["candidate"] = row
                else:
                    current["candidate"] = None
                current["away_count"] = 0

            elif current["candidate"] is not None:
                if distance_change >= MOVEMENT_TOLERANCE:
                    current["away_count"] += 1
                else:
                    current["away_count"] = 0
                    if distance_change <= -MOVEMENT_TOLERANCE:
                        # Pojazd ponownie wyraźnie zbliża się do przystanku.
                        current["candidate"] = None

                if (
                    current["away_count"] >= AWAY_CONFIRMATIONS
                    and distance > DISTANCE_OFFSET
                ):
                    # Odjazd potwierdzony. Czas przybliżamy ostatnim
                    # pomiarem wykonanym podczas postoju.
                    confirmed_row = current["candidate"]
                    current["confirmed"] = True
                    current["candidate"] = None
                    current["previous"] = None
                    current["away_count"] = 0
                    break

        current["previous"] = {
            "Time": row["Time"],
            "Lat": row["Lat"],
            "Lon": row["Lon"],
            "distance_m": distance
        }

    # Nie tworzymy długotrwałego stanu dla pojazdu,
    # który nie zatrzymał się w pobliżu przystanku.
    if (
        not current["confirmed"]
        and current["candidate"] is None
        and (
            current["previous"] is None
            or current["previous"]["distance_m"] > DISTANCE_OFFSET
        )
    ):
        if state.exists:
            state.remove()
    else:
        state.update((json.dumps(current, allow_nan=False),))
        state.setTimeoutDuration(STATE_TIMEOUT)

    if confirmed_row is not None:
        yield pd.DataFrame(
            [confirmed_row], columns=pdf.columns
        ).assign(is_departure=True)


def detect_departures_stream(df):
    # Osobne zapytanie streamingowe z własnym stanem i checkpointem.
    output_schema = StructType(
        list(df.schema.fields) + [StructField("is_departure", BooleanType(), False)]
    )
    return df.groupBy(*DEPARTURE_KEY).applyInPandasWithState(
        func=detect_departure,
        outputStructType=output_schema,
        stateStructType="data string",
        outputMode="append",
        timeoutConf=GroupStateTimeout.ProcessingTimeTimeout
    )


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
        .withColumn("service_date", to_date(col("service_date")))
        .withColumn("stop_id", concat(col("busstopId"), col("busstopNr")))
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
        .orderBy("distance_m", "Time")
    )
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
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, TRUE)

            ON CONFLICT (
                service_date,
                vehicle_type,
                line,
                brygada,
                stop_id,
                scheduled_time
            )
            DO UPDATE SET
                vehicle_number = EXCLUDED.vehicle_number,
                actual_time = EXCLUDED.actual_time,
                delay_minutes = EXCLUDED.delay_minutes,
                status = EXCLUDED.status,
                distance_m = EXCLUDED.distance_m,
                departure_confirmed = TRUE

            -- Nowy potwierdzony odjazd może zastąpić wcześniejsze oszacowanie.
            -- Powtórne przetworzenie nie nadpisze już potwierdzonego odjazdu.
            WHERE completed_departures.departure_confirmed IS DISTINCT FROM TRUE
        """, tuple(row))

def start_streaming(df):
    def write_batch(batch_df, batch_id):
        batch_df.persist() #Zapobiega niepotrzebnemu ponownemu obliczaniu DataFrame przy dwóch zapisach
        connection = None
        try:
            connection = psycopg2.connect(
                host="postgres",
                port=5432,
                database="transport_db",
                user=POSTGRES_PROPERTIES["user"],
                password=POSTGRES_PROPERTIES["password"]
            )
            with connection: #Zarządza wspólną transakcją
                with connection.cursor() as cursor: #	Udostępnia wspólny kursor obu funkcjom
                    measurements = batch_df.filter(
                        ~col("is_departure")
                    ).drop("is_departure")
                    departures = batch_df.filter(
                        col("is_departure")
                    ).drop("is_departure")

                    save_transport_data(measurements, cursor)
                    save_completed_departures(departures, cursor)
            logging.info(f"Batch {batch_id} saved to PostgreSQL")
        except Exception:
            logging.exception(f"Batch {batch_id} failed")
            raise
        finally:
            if connection is not None:
                connection.close()
            batch_df.unpersist() #	Zwalnia pamięć zajmowaną przez DataFrame
    query = (
        df.writeStream
        .foreachBatch(write_batch)
        .outputMode("append")
        .option("checkpointLocation",
            "/opt/spark-checkpoints/postgres_departures_no_bearing_v1")
        .trigger(processingTime="10 seconds")
        .start()
    )
    return query

def main():
    spark = create_spark_session()

    gps_df = create_initial_dataframe(spark, "gps_positions")

    timetable_df = create_initial_dataframe(spark, "timetable_data")
    
    gps_parsed = create_final_dataframe(gps_df, GPS_SCHEMA)
    timetable_parsed = create_final_dataframe(timetable_df, TIMETABLE_SCHEMA)

    joined_df = join_dataframes(gps_parsed, timetable_parsed)

    joined_df = joined_df.withColumn(
        "time_difference",
        calculate_time(col("czas"), col("Time"), col("service_date")))

    time_condition = col("time_difference").between(-TIME_BEFORE, TIME_AFTER)

    joined_df = joined_df.filter(time_condition)

    joined_df = joined_df.withColumn(
        "distance_m",
        calculate_distance(
            col("Lat"),
            col("Lon"),
            col("stop_lat"),
            col("stop_lon")))

    joined_df = joined_df.filter(col("distance_m") <= 1000)

    joined_df = joined_df.withColumn(
        "delay_minutes",
        when(
            col("distance_m") <= DISTANCE_OFFSET,
            col("time_difference")
        ).otherwise(None))

    joined_df = joined_df.withColumn(
        "status",
        when(col("delay_minutes").isNull(), None)
        .when(col("delay_minutes") < -1, "early")
        .when(col("delay_minutes") <= 1, "on_time")
        .otherwise("delayed"))

    joined_df = joined_df.drop("time_difference")   

    # Pierwsze zapytanie: GPS + rozkład -> Kafka.
    candidate_query = publish_candidates(joined_df)
    departure_query = None
    try:
        # Drugie zapytanie: kolejne pomiary -> wykrywanie postoju/odjazdu -> PostgreSQL.
        candidates_raw = create_initial_dataframe(spark, CANDIDATES_TOPIC)
        candidates = create_final_dataframe(candidates_raw, joined_df.schema)

        detected = detect_departures_stream(candidates)
        departure_query = start_streaming(detected)
        spark.streams.awaitAnyTermination()
    finally:
        if departure_query is not None:
            departure_query.stop()
        candidate_query.stop()

if __name__ == "__main__":
    main()