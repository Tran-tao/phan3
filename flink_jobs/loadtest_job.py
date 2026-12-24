"""Thử tải: chạy đúng phép tính cửa sổ của price_job trên topic crypto.loadtest rồi bỏ kết quả. Tự kết thúc."""
from tables import create_bars_source, create_env, window_query

env = create_env("loadtest_job")
create_bars_source(env, "bars", "crypto.loadtest", bounded=True)
env.execute_sql("""
    CREATE TABLE discard (
        symbol STRING, timeframe STRING, window_start TIMESTAMP(3), window_end TIMESTAMP(3), `mode` STRING,
        `open` DOUBLE, high DOUBLE, low DOUBLE, `close` DOUBLE, volume DOUBLE,
        trade_count BIGINT, bar_count BIGINT, backfilled BOOLEAN
    ) WITH ('connector' = 'blackhole')
""")
statements = env.create_statement_set()
statements.add_insert_sql(f"INSERT INTO discard {window_query('bars', '5s', 5)}")
statements.add_insert_sql(f"INSERT INTO discard {window_query('bars', '1m', 60)}")
statements.execute()
