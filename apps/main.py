import os
import psycopg2
from fastapi import FastAPI
from psycopg2.extras import RealDictCursor

app = FastAPI()


@app.get("/analytics/top-delayed-lines")
def top_delayed_lines(limit: int = 5):

    connection = psycopg2.connect(
        host="postgres",
        port=5432,
        database="transport_db",
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD")
    )

    try:
        with connection.cursor(
            cursor_factory=RealDictCursor
        ) as cursor:

            cursor.execute("""
                SELECT
                    line,
                    vehicle_type,
                    COUNT(*) AS delayed_count,
                    ROUND(
                        AVG(delay_minutes)::numeric, 2
                    ) AS avg_delay
                FROM completed_departures
                WHERE delay_minutes > 0
                GROUP BY line, vehicle_type
                ORDER BY delayed_count DESC
                LIMIT %s
            """, (limit,))

            return cursor.fetchall()

    finally:
        connection.close()

@app.get("/analytics/average-delay")
def average_delay(limit: int = 5):
    pass

@app.get("/analytics/delays-by-hour")
def delays_by_hour(limit: int = 5):
    pass

@app.get("/analytics/delays-by-stop")
def delays_by_stop(limit: int = 5):
    pass

@app.get("/analytics/delays-by-day")
def delays_by_day(limit: int = 5):
    pass

@app.get("/analytics/punctuality")
def punctuality(limit: int = 5):
    pass

@app.get("/lines/151/history")###################
def lines_history(limit: int = 5):
    pass

@app.get("/analytics/bus-vs-tram")
def bus_vs_tram(limit: int = 5):
    pass

@app.get("/departures/latest")
def latest(limit: int = 5):
    pass

@app.get("/vehicles/2066/history")###########################
def vehicles_history(limit: int = 5):
    pass