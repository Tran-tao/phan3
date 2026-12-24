"""Job kiểm thử: Redpanda -> Flink (Python UDF dùng VADER) -> PostgreSQL. Tự kết thúc khi đọc hết topic."""
import os

from pyflink.table import DataTypes, EnvironmentSettings, TableEnvironment
from pyflink.table.udf import udf


@udf(result_type=DataTypes.DOUBLE())
def sentiment(text):
    from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

    return SentimentIntensityAnalyzer().polarity_scores(text)["compound"]


env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
env.get_config().set("parallelism.default", "1")
env.create_temporary_function("sentiment", sentiment)

env.execute_sql("""
    CREATE TABLE src (id STRING, body STRING) WITH (
        'connector' = 'kafka',
        'topic' = 'smoke.test',
        'properties.bootstrap.servers' = 'redpanda:9092',
        'scan.startup.mode' = 'earliest-offset',
        'scan.bounded.mode' = 'latest-offset',
        'format' = 'json'
    )
""")
env.execute_sql(f"""
    CREATE TABLE sink (id STRING, score DOUBLE, PRIMARY KEY (id) NOT ENFORCED) WITH (
        'connector' = 'jdbc',
        'url' = 'jdbc:postgresql://postgres:5432/{os.environ["POSTGRES_DB"]}',
        'table-name' = 'smoke_test',
        'username' = '{os.environ["POSTGRES_USER"]}',
        'password' = '{os.environ["POSTGRES_PASSWORD"]}'
    )
""")
env.execute_sql("INSERT INTO sink SELECT id, sentiment(body) FROM src")
