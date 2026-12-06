import os

POSTGRES_URL = "jdbc:postgresql://postgres:5432/transport_db"

POSTGRES_PROPERTIES = {
    "user": "transport",
    "password": os.getenv("POSTGRES_PASSWORD"),
    "driver": "org.postgresql.Driver"
}

