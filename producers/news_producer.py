"""Producer tin tức: quét RSS mỗi 60 giây -> topic crypto.news.raw.

Chạy: python producers/news_producer.py [--once]
"""
import argparse
import calendar
import hashlib
import html
import re
import time
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import feedparser
import requests

from common import NEWS_TOPIC, Publisher, read_topic, setup_logging

FEEDS = {
    "cointelegraph": "https://cointelegraph.com/rss",
    "decrypt": "https://decrypt.co/feed",
    "cryptoslate": "https://cryptoslate.com/feed/",
    "cryptopotato": "https://cryptopotato.com/feed/",
    "bitcoinist": "https://bitcoinist.com/feed/",
    "newsbtc": "https://www.newsbtc.com/feed/",
    "coindesk": "https://www.coindesk.com/arc/outboundfeeds/rss/",
}
INTERVAL = 60
MAX_BACKOFF = 1800
SUMMARY_LIMIT = 1000
USER_AGENT = "Mozilla/5.0 (compatible; rss-reader)"
TRACKING = re.compile(r"^(utm_|fbclid|gclid|ref$)")

log = setup_logging("news")


def clean_url(url):
    parts = urlsplit(url.strip())
    query = urlencode([(k, v) for k, v in parse_qsl(parts.query) if not TRACKING.match(k)])
    return urlunsplit((parts.scheme, parts.netloc.lower(), parts.path, query, ""))


def clean_text(text):
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", text or ""))).strip()


def parse_entry(source, entry, now_ms):
    """Chuyển một mục RSS thành message theo data contract; trả None nếu thiếu tiêu đề hoặc đường dẫn."""
    title, link = clean_text(entry.get("title")), entry.get("link")
    if not title or not link:
        return None
    url = clean_url(link)
    published = entry.get("published_parsed") or entry.get("updated_parsed")
    published_ms = calendar.timegm(published) * 1000 if published else now_ms
    return {"news_id": hashlib.sha256(url.encode()).hexdigest()[:16], "source": source, "title": title,
            "summary": clean_text(entry.get("summary"))[:SUMMARY_LIMIT], "url": url,
            "published_at": min(published_ms, now_ms), "fetched_at": now_ms, "mode": "live"}


class Feed:
    """Một nguồn RSS: chỉ tải khi có thay đổi, tự giãn nhịp khi bị giới hạn hoặc lỗi."""

    def __init__(self, source, url, http):
        self.source, self.url, self.http = source, url, http
        self.validators = {}
        self.failures = 0
        self.next_try = 0

    def fetch(self):
        if time.time() < self.next_try:
            return []
        try:
            res = self.http.get(self.url, headers={"User-Agent": USER_AGENT, **self.validators}, timeout=15)
            if res.status_code == 304:
                self.failures = 0
                return []
            res.raise_for_status()
        except requests.RequestException as err:
            self.failures += 1
            wait = min(INTERVAL * 2 ** self.failures, MAX_BACKOFF)
            retry_after = err.response.headers.get("Retry-After", "") if err.response is not None else ""
            if retry_after.isdigit():
                wait = max(wait, min(int(retry_after), MAX_BACKOFF))
            self.next_try = time.time() + wait
            log.warning("%s: %s; thử lại sau %d giây", self.source, err, wait)
            return []
        self.failures = 0
        self.validators = {header: res.headers[name] for name, header in
                           (("ETag", "If-None-Match"), ("Last-Modified", "If-Modified-Since")) if name in res.headers}
        now_ms = int(time.time() * 1000)
        items = [parse_entry(self.source, e, now_ms) for e in feedparser.parse(res.content).entries]
        if not items:
            log.warning("%s: phản hồi không có tin nào", self.source)
        return [item for item in items if item]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="quét một lượt rồi thoát")
    args = parser.parse_args()

    publisher = Publisher(NEWS_TOPIC, log)
    try:
        seen = {item["news_id"] for _, item in read_topic(NEWS_TOPIC)}
        log.info("Đã có %d tin trong Redpanda. Quét %d nguồn mỗi %d giây (Ctrl+C để dừng)",
                 len(seen), len(FEEDS), INTERVAL)
        http = requests.Session()
        feeds = [Feed(source, url, http) for source, url in FEEDS.items()]
        while True:
            started = time.time()
            for feed in feeds:
                fresh = [item for item in feed.fetch() if item["news_id"] not in seen]
                for item in sorted(fresh, key=lambda i: i["published_at"]):
                    if item["news_id"] not in seen:
                        seen.add(item["news_id"])
                        publisher.send(item["news_id"], item)
                if fresh:
                    log.info("%s: %d tin mới, mới nhất: %s", feed.source, len(fresh),
                             max(fresh, key=lambda i: i["published_at"])["title"])
            if args.once:
                break
            time.sleep(max(0, INTERVAL - (time.time() - started)))
    except KeyboardInterrupt:
        log.info("Đang dừng")
    finally:
        publisher.close()


if __name__ == "__main__":
    main()
