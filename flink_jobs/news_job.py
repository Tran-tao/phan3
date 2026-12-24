"""crypto.news.raw -> news, news_symbols, news_sentiment: gắn mã đồng và chấm cảm xúc bằng VADER."""
from pyflink.table import DataTypes
from pyflink.table.udf import udf, udtf

import sentiment
from tables import create_env, kafka_options, postgres_options


@udf(result_type=DataTypes.DOUBLE())
def vader_score(title, summary):
    return sentiment.score_text(sentiment.news_text(title, summary))


@udf(result_type=DataTypes.STRING())
def sentiment_label(score):
    return sentiment.label_of(score)


@udtf(result_types=[DataTypes.STRING()])
def news_symbol(title, summary):
    yield from sentiment.find_symbols(sentiment.news_text(title, summary))


env = create_env("news_job")
env.create_temporary_function("vader_score", vader_score)
env.create_temporary_function("sentiment_label", sentiment_label)
env.create_temporary_function("news_symbol", news_symbol)

env.execute_sql(f"""
    CREATE TABLE news_raw (
        news_id STRING, source STRING, title STRING, summary STRING, url STRING,
        published_at BIGINT, fetched_at BIGINT, `mode` STRING
    ) {kafka_options("crypto.news.raw")}
""")
env.execute_sql(f"""
    CREATE TABLE news (
        news_id STRING, `mode` STRING, source STRING, title STRING, summary STRING, url STRING,
        published_at TIMESTAMP(3), fetched_at TIMESTAMP(3), PRIMARY KEY (news_id) NOT ENFORCED
    ) {postgres_options("news")}
""")
env.execute_sql(f"""
    CREATE TABLE news_symbols (news_id STRING, symbol STRING, PRIMARY KEY (news_id, symbol) NOT ENFORCED)
    {postgres_options("news_symbols")}
""")
env.execute_sql(f"""
    CREATE TABLE news_sentiment (
        news_id STRING, `model` STRING, score DOUBLE, label STRING, PRIMARY KEY (news_id, `model`) NOT ENFORCED
    ) {postgres_options("news_sentiment")}
""")

statements = env.create_statement_set()
statements.add_insert_sql("""
    INSERT INTO news
    SELECT news_id, `mode`, source, title, summary, url,
           CAST(TO_TIMESTAMP_LTZ(published_at, 3) AS TIMESTAMP(3)),
           CAST(TO_TIMESTAMP_LTZ(fetched_at, 3) AS TIMESTAMP(3))
    FROM news_raw
""")
statements.add_insert_sql("""
    INSERT INTO news_symbols
    SELECT news_id, s.symbol FROM news_raw, LATERAL TABLE(news_symbol(title, summary)) AS s(symbol)
""")
statements.add_insert_sql("""
    INSERT INTO news_sentiment
    SELECT news_id, 'vader', score, sentiment_label(score)
    FROM (SELECT news_id, vader_score(title, summary) AS score FROM news_raw)
""")
statements.execute()
