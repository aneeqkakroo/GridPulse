# Spark + the Postgres driver our foreachBatch sink needs (+ pytest, so tests can run in the same image).
FROM apache/spark:4.0.1-python3

USER root
RUN python3 -m pip install --no-cache-dir "psycopg[binary]>=3.2,<4" "pytest>=8,<9"

# Make the bundled PySpark importable by plain `python3` (spark-submit does this itself; pytest doesn't)
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip
