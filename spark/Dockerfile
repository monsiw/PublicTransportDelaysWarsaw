FROM apache/spark:3.5.1

USER root

RUN pip3 install --no-cache-dir \
    geopy \
    python-dotenv \
    psycopg2-binary \
    numpy==1.24.4 \
    pandas==2.0.3 \
    pyarrow==14.0.2

USER spark