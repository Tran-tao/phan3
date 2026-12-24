"""Quy tắc cảm xúc và gắn mã. Thuần Python, dùng chung cho job Flink, script đánh giá và test."""
import re
from functools import lru_cache

POSITIVE_FROM = 0.05
NEGATIVE_FROM = -0.05

# Bổ sung cho VADER, thang [-4, 4]. Từ điển gốc không có hầu hết các từ này.
CRYPTO_LEXICON = {
    "bullish": 2.5, "bull": 1.5, "bulls": 1.5, "surge": 2.2, "surges": 2.2, "surged": 2.2, "soar": 2.4,
    "soars": 2.4, "soared": 2.4, "rally": 2.0, "rallies": 2.0, "rallied": 2.0, "climbs": 1.5, "jumps": 1.7,
    "rises": 1.4, "rebound": 1.6, "rebounds": 1.6, "breakout": 1.6, "inflow": 1.4, "inflows": 1.4,
    "adoption": 1.3, "upgrade": 1.2, "approve": 1.8,
    "bearish": -2.5, "bear": -1.5, "bears": -1.5, "plunge": -2.5, "plunges": -2.5, "plunged": -2.5,
    "plummets": -2.6, "slump": -2.0, "slumps": -2.0, "tumbles": -2.0, "drops": -1.5, "falls": -1.4, "fell": -1.4,
    "selloff": -2.0, "sell-off": -2.0, "correction": -1.2, "outflow": -1.4, "outflows": -1.4,
    "liquidation": -1.6, "liquidations": -1.6, "liquidated": -1.8, "hack": -2.4, "exploit": -2.2, "drain": -1.8,
    "crashes": -2.2, "crashed": -2.2, "slides": -1.5, "sliding": -1.5, "hacks": -2.4,
    "sues": -1.6, "delist": -1.8, "delisting": -1.8, "bankruptcy": -2.6, "bans": -2.2,
    # Trong tin tài chính đây là danh từ trung tính, nhưng VADER chấm là tích cực.
    "share": 0.0, "shares": 0.0, "interest": 0.0, "security": 0.0, "securities": 0.0, "trust": 0.0,
}

# Mã viết tắt chỉ nhận chữ hoa để không nhầm với từ thường; tên đầy đủ không phân biệt hoa thường.
SYMBOL_PATTERNS = {
    "BTCUSDT": re.compile(r"\b(?:BTC|(?i:bitcoin))\b"),
    "ETHUSDT": re.compile(r"\b(?:ETH|(?i:ethereum|ether))\b"),
    "SOLUSDT": re.compile(r"\b(?:SOL|(?i:solana))\b"),
    "BNBUSDT": re.compile(r"\b(?:BNB|(?i:binance coin))\b"),
    "XRPUSDT": re.compile(r"\b(?:XRP|(?i:ripple))\b"),
}
BOILERPLATE = re.compile(r"\s*The post .{0,300}? (?:appeared first on|first appeared on) .*$", re.S)


def news_text(title, summary):
    """Tiêu đề và tóm tắt, bỏ câu quảng bá mà nhiều blog tự thêm vào cuối RSS."""
    summary = BOILERPLATE.sub("", summary or "").strip()
    return f"{title}. {summary}" if summary else title


def find_symbols(text):
    return [s for s, pattern in SYMBOL_PATTERNS.items() if pattern.search(text)] or ["MARKET"]


def label_of(score):
    return "positive" if score >= POSITIVE_FROM else "negative" if score <= NEGATIVE_FROM else "neutral"


@lru_cache(maxsize=2)
def analyzer(with_crypto_lexicon=True):
    from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

    vader = SentimentIntensityAnalyzer()
    if with_crypto_lexicon:
        vader.lexicon.update(CRYPTO_LEXICON)
    return vader


def score_text(text, with_crypto_lexicon=True):
    return analyzer(with_crypto_lexicon).polarity_scores(text)["compound"]
