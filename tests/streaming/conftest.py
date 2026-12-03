import pytest

pyspark = pytest.importorskip("pyspark", reason="PySpark + Java needed: run via `make test` or in CI")
from pyspark.sql import SparkSession  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    """One small local Spark session shared by every test (starting Spark is the slow part)."""
    session = (
        SparkSession.builder.master("local[1]")
        .appName("gridpulse-tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def kafka_df(spark):
    """Build a DataFrame shaped like Spark's Kafka source (binary key/value + coordinates)."""

    def make(values, topic="grid.generation.raw"):
        rows = [(None if k is None else k.encode(), v.encode(), topic, 0, i)
                for i, (k, v) in enumerate(values)]
        return spark.createDataFrame(rows, "key binary, value binary, topic string, partition int, offset long")

    return make
