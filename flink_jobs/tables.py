"""Cấu hình Flink và khai báo bảng dùng chung cho hai job."""
import os

from pyflink.table import EnvironmentSettings, TableEnvironment


def create_env(job_name):
    env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    for key, value in {
        "pipeline.name": job_name,
        "parallelism.default": "1",
        "table.local-time-zone": "UTC",
        "execution.checkpointing.interval": "10s",
        "restart-strategy.type": "fixed-delay",
        "restart-strategy.fixed-delay.attempts": "2147483647",
        "restart-strategy.fixed-delay.delay": "5s",
        "python.fn-execution.bundle.time": "200",
    }.items():
        env.get_config().set(key, value)
    return env


def kafka_options(topic):
    """Luôn đọc từ đầu topic: nộp lại job sẽ tính lại toàn bộ, và upsert nên không tạo bản trùng."""
    return f"""WITH (
        'connector' = 'kafka',
        'topic' = '{topic}',
        'properties.bootstrap.servers' = 'redpanda:9092',
        'properties.group.id' = 'flink-{topic}',
        'scan.startup.mode' = 'earliest-offset',
        'format' = 'json',
        'json.ignore-parse-errors' = 'true'
    )"""


def postgres_options(table):
    return f"""WITH (
        'connector' = 'jdbc',
        'url' = 'jdbc:postgresql://postgres:5432/{os.environ["POSTGRES_DB"]}?reWriteBatchedInserts=true',
        'table-name' = '{table}',
        'username' = '{os.environ["POSTGRES_USER"]}',
        'password' = '{os.environ["POSTGRES_PASSWORD"]}',
        'sink.buffer-flush.interval' = '200ms',
        'sink.buffer-flush.max-rows' = '1000'
    )"""


def create_bars_source(env, name, topic, bounded=False):
    options = kafka_options(topic)
    if bounded:
        options = options.replace("'format'", "'scan.bounded.mode' = 'latest-offset', 'format'")
    env.execute_sql(f"""
        CREATE TABLE {name} (
            symbol STRING, open_time BIGINT, close_time BIGINT,
            `open` DOUBLE, high DOUBLE, low DOUBLE, `close` DOUBLE, volume DOUBLE, trade_count BIGINT,
            origin STRING, `mode` STRING,
            event_time AS TO_TIMESTAMP_LTZ(close_time, 3),
            WATERMARK FOR event_time AS event_time - INTERVAL '1' SECOND
        ) {options}
    """)


def window_query(source, timeframe, seconds):
    # Chỉ ghi cửa sổ đủ nến. Nhờ vậy khi đọc lại từ đầu topic, cửa sổ đầu tiên bị cắt dở
    # (nến cũ đã hết hạn lưu) không ghi đè lên cửa sổ đủ đã có trong PostgreSQL.
    return f"""
        SELECT symbol, '{timeframe}', window_start, window_end, `mode`,
               FIRST_VALUE(`open`), MAX(high), MIN(low), LAST_VALUE(`close`), SUM(volume),
               SUM(trade_count), COUNT(*), MAX(CASE WHEN origin = 'rest' THEN 1 ELSE 0 END) = 1
        FROM TABLE(TUMBLE(TABLE {source}, DESCRIPTOR(event_time), INTERVAL '{seconds}' SECOND(2)))
        GROUP BY symbol, `mode`, window_start, window_end
        HAVING COUNT(*) = {seconds}
    """
