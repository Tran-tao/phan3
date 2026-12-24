"""Producer giá: nến 1 giây của 5 đồng từ Binance -> topic crypto.bars.1s.

Nguồn chính là WebSocket. Khi mất WebSocket, producer hỏi REST mỗi giây và định kỳ thử nối lại.
Nến bị thiếu được lấy bù qua REST và luôn gửi theo thứ tự thời gian (thiết kế, mục 3).

Chạy: python producers/price_producer.py [--source auto|rest]
"""
import argparse
import json
import math
import os
import statistics
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import requests
from websockets.exceptions import WebSocketException
from websockets.sync.client import connect

from common import BARS_TOPIC, SYMBOLS, Publisher, read_topic, setup_logging

REST_URL = "https://data-api.binance.vision/api/v3"
WS_URL = os.getenv("BINANCE_WS_URL", "wss://data-stream.binance.vision")
SECOND = 1000
REST_LIMIT = 1000                 # số nến tối đa Binance trả về mỗi lần gọi
MAX_GAP_MS = 24 * 3600 * SECOND   # dài hơn thời gian giữ của topic thì không bù qua luồng trực tiếp
LATE_MS = 5 * SECOND              # nến REST cũ hơn mức này được coi là tải bù
SETTLE_MS = 2500                  # REST chỉ chốt nến sau khoảng 2 giây; lấy sớm hơn sẽ nhận giá trị sai
MAX_RETRY_DELAY = 60

log = setup_logging("price")


def bar_from_ws(k):
    return {"symbol": k["s"], "open_time": k["t"], "close_time": k["T"],
            "open": float(k["o"]), "high": float(k["h"]), "low": float(k["l"]), "close": float(k["c"]),
            "volume": float(k["v"]), "trade_count": k["n"], "origin": "ws", "mode": "live"}


def bar_from_rest(symbol, k, now_ms):
    return {"symbol": symbol, "open_time": k[0], "close_time": k[6],
            "open": float(k[1]), "high": float(k[2]), "low": float(k[3]), "close": float(k[4]),
            "volume": float(k[5]), "trade_count": k[8],
            "origin": "rest" if now_ms - k[6] > LATE_MS else "poll", "mode": "live"}


def is_valid(bar):
    prices = [bar[f] for f in ("open", "high", "low", "close")]
    return (bar["symbol"] in SYMBOLS
            and bar["close_time"] == bar["open_time"] + 999
            and all(math.isfinite(p) and p > 0 for p in prices)
            and bar["low"] <= min(bar["open"], bar["close"])
            and bar["high"] >= max(bar["open"], bar["close"])
            and math.isfinite(bar["volume"]) and bar["volume"] >= 0 and bar["trade_count"] >= 0)


class PriceProducer:
    def __init__(self, publisher, http):
        self.publisher = publisher
        self.http = http
        self.pool = ThreadPoolExecutor(len(SYMBOLS))
        self.last = {}            # symbol -> open_time của nến mới nhất đã gửi
        self.clock_offset = 0     # giờ Binance trừ giờ máy
        self.counts = Counter()
        self.delays = []
        self.next_report = time.time() + 60

    def now(self):
        return int(time.time() * 1000) + self.clock_offset

    def last_closed(self):
        """open_time của nến mới nhất mà REST đã chốt."""
        return (self.now() - SETTLE_MS) // SECOND * SECOND - SECOND

    def sync_clock(self):
        sent = time.time() * 1000
        res = self.http.get(f"{REST_URL}/time", timeout=10)
        res.raise_for_status()
        self.clock_offset = round(res.json()["serverTime"] - (sent + time.time() * 1000) / 2)
        if abs(self.clock_offset) > 500:
            log.warning("Đồng hồ máy lệch %d ms so với Binance; số đo độ trễ sẽ sai. Hãy đồng bộ giờ Windows.",
                        self.clock_offset)

    def resume(self):
        """Nối tiếp từ nến cuối đã có trong Redpanda để lần chạy lại không để hở dữ liệu."""
        for _, bar in read_topic(BARS_TOPIC, tail=200):
            if bar["mode"] == "live":
                self.last[bar["symbol"]] = max(self.last.get(bar["symbol"], 0), bar["open_time"])
        start = self.last_closed() - SECOND
        for symbol in SYMBOLS:
            last = self.last.get(symbol)
            if last is None:
                self.last[symbol] = start
            elif start - last > MAX_GAP_MS:
                log.warning("%s: ngừng thu quá 24 giờ, phần thiếu cần tải bù riêng", symbol)
                self.last[symbol] = start
            else:
                log.info("%s: nối tiếp, cách hiện tại %d giây", symbol, (start - last) // SECOND)

    def publish(self, bar):
        if bar["open_time"] <= self.last[bar["symbol"]]:
            return
        if not is_valid(bar):
            self.counts["invalid"] += 1
            log.warning("Loại nến sai quy tắc: %s", bar)
            return
        self.publisher.send(bar["symbol"], bar)
        self.last[bar["symbol"]] = bar["open_time"]
        self.counts[bar["origin"]] += 1
        if bar["origin"] != "rest":
            self.delays.append(self.now() - bar["close_time"])

    def fetch(self, symbol, start, end):
        if start > end:
            return []
        for attempt in range(3):
            try:
                res = self.http.get(f"{REST_URL}/klines", timeout=10, params={
                    "symbol": symbol, "interval": "1s", "startTime": start, "endTime": end, "limit": REST_LIMIT})
                res.raise_for_status()
                now = self.now()
                return [bar_from_rest(symbol, k, now) for k in res.json() if k[0] <= end]
            except requests.RequestException as err:
                if attempt == 2:
                    raise
                log.warning("REST lỗi (%s), thử lại", err)
                time.sleep(2 ** attempt)

    def fill(self, until):
        """Gửi mọi nến còn thiếu của cả 5 đồng đến hết `until`, trộn theo thời gian."""
        start = min(self.last.values()) + SECOND
        while start <= until:
            end = min(start + (REST_LIMIT - 1) * SECOND, until)
            time.sleep(max(0, end + SECOND + SETTLE_MS - self.now()) / 1000)
            jobs = [self.pool.submit(self.fetch, s, max(start, self.last[s] + SECOND), end) for s in SYMBOLS]
            bars = [bar for job in jobs for bar in job.result()]
            for bar in sorted(bars, key=lambda b: (b["open_time"], b["symbol"])):
                self.publish(bar)
            start = end + SECOND

    def run_ws(self):
        """Đọc WebSocket đến khi mất kết nối. Mỗi nến đóng được gửi ngay."""
        streams = "/".join(f"{s.lower()}@kline_1s" for s in SYMBOLS)
        with connect(f"{WS_URL}/stream?streams={streams}", open_timeout=10, close_timeout=2) as ws:
            log.info("Đã nối WebSocket")
            while True:
                event = json.loads(ws.recv(timeout=10)).get("data", {})
                if event.get("e") != "kline" or not event["k"]["x"]:
                    continue
                bar = bar_from_ws(event["k"])
                if bar["open_time"] > self.last[bar["symbol"]] + SECOND:
                    try:
                        self.fill(bar["open_time"] - SECOND)
                    except requests.RequestException as err:
                        log.error("Không tải bù được, dữ liệu bị hở trước %d: %s", bar["open_time"], err)
                self.publish(bar)
                self.report()

    def poll_rest(self, seconds):
        """Hỏi REST mỗi giây trong khoảng `seconds`."""
        stop = time.time() + seconds
        while time.time() < stop:
            try:
                self.fill(self.last_closed())
            except requests.RequestException as err:
                log.warning("REST không phản hồi: %s", err)
                time.sleep(2)
            self.report()
            time.sleep((SECOND - (self.now() - SETTLE_MS) % SECOND) / 1000)

    def report(self):
        if time.time() < self.next_report:
            return
        delay = f"{statistics.median(self.delays):.0f} ms" if self.delays else "chưa có"
        log.info("60 giây qua: %s, độ trễ thu thập trung vị %s", dict(self.counts), delay)
        self.counts.clear()
        self.delays.clear()
        self.next_report = time.time() + 60

    def run(self, source):
        retry_delay = 2
        while True:
            if source == "auto":
                started = time.time()
                try:
                    self.run_ws()
                except (OSError, TimeoutError, WebSocketException) as err:
                    if time.time() - started > 60:
                        retry_delay = 2
                    log.warning("Mất WebSocket (%s: %s), tạm dùng REST %d giây", type(err).__name__, err, retry_delay)
            self.poll_rest(retry_delay)
            retry_delay = min(retry_delay * 2, MAX_RETRY_DELAY)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", choices=("auto", "rest"), default="auto", help="rest: bỏ qua WebSocket")
    args = parser.parse_args()

    publisher = Publisher(BARS_TOPIC, log)
    producer = PriceProducer(publisher, requests.Session())
    try:
        producer.sync_clock()
        producer.resume()
        log.info("Bắt đầu thu giá %s (Ctrl+C để dừng)", ", ".join(SYMBOLS))
        producer.run(args.source)
    except KeyboardInterrupt:
        log.info("Đang dừng")
    except requests.RequestException as err:
        raise SystemExit(f"Không kết nối được Binance: {err}")
    finally:
        publisher.close()


if __name__ == "__main__":
    main()
