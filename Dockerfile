FROM apache/spark:4.0.1

USER root

RUN python3 -m pip install --no-cache-dir psycopg2-binary

USER spark
