from geopy.distance import geodesic
from pyspark.sql import SparkSession
from pyspark.sql.functions import udf, col
from pyspark.sql.types import (StructType, StructField, StringType, DoubleType)
from pyspark.sql.functions import from_json, col
#from src.constants import POSTGRES_URL, POSTGRES_PROPERTIES, DB_FIELDS
from src.constants import POSTGRES_URL, POSTGRES_PROPERTIES
import logging
from datetime import datetime
from pyspark.sql.functions import col, when
import psycopg2
from pyspark.sql.functions import to_date, concat
logging.basicConfig(level=logging.INFO, format="%(asctime)s:%(funcName)s:%(levelname)s:%(message)s")

TIME_BEFORE = 10
TIME_AFTER = 30
DISTANCE_OFFSET = 50

GPS_SCHEMA = StructType([
    StructField("VehicleNumber", StringType(), True),
    StructField("Lines", StringType(), True),
    StructField("Brigade", StringType(), True),
    StructField("Lat", DoubleType(), True),
    StructField("Lon", DoubleType(), True),
    StructField("Time", StringType(), True)
])

TIMETABLE_SCHEMA = StructType([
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

#stop_gps = (52.210800, 21.162300)
@udf(DoubleType())
def calculate_distance(lat, lon, stop_lat, stop_lon):
    if None in (lat, lon, stop_lat, stop_lon):
        return None
    vehicle_gps = (lat, lon)
    stop_gps = (stop_lat, stop_lon)
    return geodesic(vehicle_gps, stop_gps).meters

@udf(DoubleType())
def calculate_time(time_set, real_time):
    if None in (time_set, real_time):
        return None
    actual = datetime.strptime(real_time, "%Y-%m-%d %H:%M:%S")
    scheduled = datetime.strptime(time_set, "%H:%M:%S")
    scheduled = datetime.combine(actual.date(), scheduled.time())
    delay = (actual - scheduled).total_seconds()
    return delay/60

def create_spark_session() -> SparkSession:
    spark = (
        SparkSession.builder.appName("PostgreSQL Connection with PySpark")
        .config(
            "spark.jars.packages",
            "org.postgresql:postgresql:42.5.4,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
        )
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
            .load()
        )
        logging.info("Initial dataframe created successfully")
    except Exception as e:
        logging.warning(f"Initial dataframe couldn't be created due to exception: {e}")
        raise
    return df


def join_dataframes(gps_df, timetable_df):
    joined_df = gps_df.join(
        timetable_df,
        (
            (gps_df["Lines"] == timetable_df["line"])
            &
            (
                gps_df["Brigade"].cast("int") ==
                timetable_df["brygada"].cast("int")
            )
        ),
        "inner"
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
            "/opt/spark-checkpoints/joined"
        )
        .trigger(processingTime="10 seconds")
        .start()
    )
    query.awaitTermination()

def save_completed_departures(batch_df):
    arrivals_df = (
        batch_df
        .filter(col("delay_minutes").isNotNull())
        .withColumn("service_date", to_date(col("Time")))
        .withColumn(
            "stop_id",
            concat(col("busstopId"), col("busstopNr"))
        )
        .select(
            "service_date",
            "line",
            "brygada",
            "stop_id",
            "czas",
            "VehicleNumber",
            "Time",
            "delay_minutes",
            "status"
        )
        .orderBy("Time")
    )

    connection = psycopg2.connect(
        host="postgres",
        port=5432,
        database="transport_db",
        user=POSTGRES_PROPERTIES["user"],
        password=POSTGRES_PROPERTIES["password"]
    )

    try:
        with connection:
            with connection.cursor() as cursor:
                for row in arrivals_df.toLocalIterator():
                    cursor.execute("""
                        INSERT INTO completed_departures (
                            service_date,
                            line,
                            brygada,
                            stop_id,
                            scheduled_time,
                            vehicle_number,
                            actual_time,
                            delay_minutes,
                            status
                        )
                        VALUES (%s, %s, %s, %s, %s,
                                %s, %s, %s, %s)
                        ON CONFLICT DO NOTHING
                    """, tuple(row))
    finally:
        connection.close()

def start_streaming(df):
    def write_batch(batch_df, batch_id):
        (
            batch_df.write
            .jdbc(
                url=POSTGRES_URL,
                table="transport_data",
                mode="append",
                properties=POSTGRES_PROPERTIES
            )
        )
        save_completed_departures(batch_df)
        logging.info(f"Batch {batch_id} saved to PostgreSQL")
    query = (
        df.writeStream
        .foreachBatch(write_batch)
        .outputMode("append")
        .option(
            "checkpointLocation",
            "/opt/spark-checkpoints/postgres"
        )
        .trigger(processingTime="10 seconds")
        .start()
    )
    query.awaitTermination()

def main():
    spark = create_spark_session()

    gps_df = create_initial_dataframe(spark, "gps_positions")
    #################
    
    timetable_df = create_initial_dataframe(spark, "timetable_data")
    
    gps_parsed = create_final_dataframe(gps_df, GPS_SCHEMA)
    timetable_parsed = create_final_dataframe(timetable_df, TIMETABLE_SCHEMA)

    joined_df = join_dataframes(gps_parsed, timetable_parsed)

    joined_df = joined_df.withColumn(
        "time_difference",
        calculate_time(col("czas"), col("Time")))

    time_condition = col("time_difference").between(-TIME_BEFORE, TIME_AFTER)

    joined_df = joined_df.filter(time_condition)

    joined_df = joined_df.withColumn(
        "distance_m",
        calculate_distance(
            col("Lat"),
            col("Lon"),
            col("stop_lat"),
            col("stop_lon")
        )
    )

    joined_df = joined_df.filter(col("distance_m") <= 1000)

    joined_df = joined_df.withColumn(
        "delay_minutes",
        when(
            col("distance_m") <= DISTANCE_OFFSET,
            col("time_difference")
        ).otherwise(None)
    )

    joined_df = joined_df.withColumn(
        "delay_minutes",
        when(
            time_condition &
            (col("distance_m") <= DISTANCE_OFFSET),
            col("time_difference")
        ).otherwise(None)
    )

    joined_df = joined_df.withColumn(
        "status",
        when(col("delay_minutes").isNull(), None)
        .when(col("delay_minutes") < -1, "early")
        .when(col("delay_minutes") <= 1, "on_time")
        .otherwise("delayed")
    )

    joined_df = joined_df.drop("time_difference")   

    #start_streaming_test(joined_df)
    start_streaming(joined_df)

if __name__ == "__main__":
    main()