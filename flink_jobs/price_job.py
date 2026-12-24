"""crypto.bars.1s -> price_bars: ghi nến 1s và tổng hợp nến 5s, 1 phút theo event time.

Dữ liệu replay đi qua topic và nhánh xử lý riêng để watermark của nó không làm dữ liệu thật bị coi là trễ.
"""
from tables import create_bars_source, create_env, postgres_options, window_query

env = create_env("price_job")
env.execute_sql(f"""
    CREATE TABLE price_bars (
        symbol STRING, timeframe STRING, window_start TIMESTAMP(3), window_end TIMESTAMP(3), `mode` STRING,
        `open` DOUBLE, high DOUBLE, low DOUBLE, `close` DOUBLE, volume DOUBLE,
        trade_count BIGINT, bar_count BIGINT, backfilled BOOLEAN,
        PRIMARY KEY (symbol, timeframe, `mode`, window_start) NOT ENFORCED
    ) {postgres_options("price_bars")}
""")

statements = env.create_statement_set()
for source, topic in (("bars_live", "crypto.bars.1s"), ("bars_replay", "crypto.bars.replay")):
    create_bars_source(env, source, topic)
    statements.add_insert_sql(f"""
        INSERT INTO price_bars
        SELECT symbol, '1s',
               CAST(TO_TIMESTAMP_LTZ(open_time, 3) AS TIMESTAMP(3)),
               CAST(TO_TIMESTAMP_LTZ(open_time + 1000, 3) AS TIMESTAMP(3)),
               `mode`, `open`, high, low, `close`, volume, trade_count, CAST(1 AS BIGINT), origin = 'rest'
        FROM {source}
    """)
    statements.add_insert_sql(f"INSERT INTO price_bars {window_query(source, '5s', 5)}")
    statements.add_insert_sql(f"INSERT INTO price_bars {window_query(source, '1m', 60)}")
statements.execute()
