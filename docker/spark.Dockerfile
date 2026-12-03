# Spark + the Postgres driver our foreachBatch sink needs.
FROM apache/spark:4.0.1-python3

USER root
RUN python3 -m pip install --no-cache-dir "psycopg[binary]>=3.2,<4"
