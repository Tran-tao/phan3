"""Phần dùng chung của hai producer: cấu hình, kết nối Redpanda, đọc lại dữ liệu đã gửi."""
import json
import logging
import os
import sys

from confluent_kafka import Consumer, Producer, TopicPartition

BROKER = os.getenv("REDPANDA_BROKER", "localhost:19092")
BARS_TOPIC = "crypto.bars.1s"
REPLAY_TOPIC = "crypto.bars.replay"
NEWS_TOPIC = "crypto.news.raw"
SYMBOLS = ("BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT")


def setup_logging(name):
    sys.stdout.reconfigure(encoding="utf-8")
    logging.basicConfig(stream=sys.stdout, level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
                        datefmt="%H:%M:%S")
    return logging.getLogger(name)


class Publisher:
    """Gửi JSON vào một topic, không mất và không đảo thứ tự khi Redpanda gián đoạn tạm thời."""

    def __init__(self, topic, log):
        self.topic = topic
        self.log = log
        self.producer = Producer({
            "bootstrap.servers": BROKER, "broker.address.family": "v4",
            "enable.idempotence": True,
            "message.timeout.ms": 0,           # chờ Redpanda sống lại, không bỏ message
            "partitioner": "murmur2_random",   # AD-7: 5 mã trải đủ trên 2 partition
            "linger.ms": 5,
        })
        if topic not in self.producer.list_topics(timeout=10).topics:
            raise SystemExit(f"Chưa có topic {topic}. Hãy chạy: docker compose up -d")

    def send(self, key, value):
        payload = json.dumps(value, ensure_ascii=False).encode("utf-8")
        while True:
            try:
                self.producer.produce(self.topic, payload, key=key.encode(), on_delivery=self._on_delivery)
                break
            except BufferError:
                self.producer.poll(1)
        self.producer.poll(0)

    def _on_delivery(self, err, _msg):
        if err:
            self.log.error("Gửi thất bại: %s", err)

    def close(self):
        left = self.producer.flush(10)
        if left:
            self.log.error("Còn %d message chưa gửi được khi thoát", left)


def read_topic(topic, tail=None, since_ms=None):
    """Đọc các message đang có trong topic: toàn bộ, `tail` message cuối mỗi partition, hoặc từ mốc `since_ms`.

    Trả về các cặp (message, nội dung JSON). Dừng ở cuối topic tính tại lúc gọi.
    """
    consumer = Consumer({"bootstrap.servers": BROKER, "broker.address.family": "v4", "group.id": "cryptopulse-reader",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    try:
        partitions = consumer.list_topics(topic, timeout=10).topics[topic].partitions
        ends, starts = {}, []
        for p in partitions:
            low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            start = low
            if tail is not None:
                start = max(low, high - tail)
            elif since_ms is not None:
                offset = consumer.offsets_for_times([TopicPartition(topic, p, since_ms)], timeout=10)[0].offset
                start = offset if offset >= 0 else high
            if start < high:
                ends[p] = high
                starts.append(TopicPartition(topic, p, start))
        if not starts:
            return
        consumer.assign(starts)
        while ends:
            msg = consumer.poll(10)
            if msg is None:
                raise TimeoutError(f"Không đọc được {topic} từ {BROKER}")
            if msg.error():
                raise RuntimeError(msg.error())
            if msg.partition() in ends:
                if msg.offset() < ends[msg.partition()]:
                    yield msg, json.loads(msg.value())
                if msg.offset() >= ends[msg.partition()] - 1:
                    del ends[msg.partition()]
    finally:
        consumer.close()
