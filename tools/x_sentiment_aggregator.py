"""x.com Chinese market-discussion aggregation for A_Stock.

This module summarizes user-supplied x.com samples into a research report. It
does not scrape a broker, place orders, or grant trade permission.
"""

from __future__ import annotations

import csv
import hashlib
import json
import math
import re
from collections import Counter, defaultdict
from datetime import datetime, time, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote
from zoneinfo import ZoneInfo


ROOT = Path(__file__).resolve().parents[1]
CHINA_TZ = ZoneInfo("Asia/Shanghai")
REPORT_DIR = Path("research_system/reports")
DATASET_DIR = Path("data/x_sentiment")
LATEST_REPORT_NAME = "x_sentiment_latest.json"
LATEST_DATASET_NAME = "x_posts_latest.jsonl"
LATEST_DATASET_META_NAME = "x_posts_latest_meta.json"
LATEST_COLLECTION_STATUS_NAME = "collection_status_latest.json"
LATEST_COLLECTION_QUEUE_NAME = "collection_queue_latest.json"
DEFAULT_WINDOW_DAYS = 7

CHINESE_RE = re.compile(r"[\u4e00-\u9fff]")
URL_RE = re.compile(r"https?://\S+")
X_POST_ID_RE = re.compile(r"(?:x|twitter)\.com/(?:i/web/status|[^/\s]+/(?:status|statuses|article))/(\d+)", re.IGNORECASE)
A_SHARE_CODE_RE = re.compile(r"(?<!\d)(?:[036]\d{5})(?:\.(?:SH|SZ))?(?!\d)", re.IGNORECASE)
CASHTAG_RE = re.compile(r"\$([A-Z]{1,6})(?:\b|[._-])")

KNOWN_US_TICKERS = {
    "AAPL",
    "AMD",
    "AMZN",
    "AVGO",
    "GOOG",
    "GOOGL",
    "META",
    "MSFT",
    "MU",
    "NFLX",
    "NVDA",
    "ORCL",
    "PLTR",
    "SMCI",
    "TSLA",
    "TSM",
}

MARKET_KEYWORDS = (
    "A股",
    "a股",
    "美股",
    "AI",
    "ai",
    "算力",
    "CPO",
    "cpo",
    "光模块",
    "光互联",
    "PCB",
    "pcb",
    "HBM",
    "hbm",
    "半导体",
    "存储",
    "机器人",
    "港股",
    "股票",
    "股市",
    "大盘",
    "沪指",
    "深成指",
    "创业板",
    "科创",
    "纳指",
    "标普",
    "道指",
    "板块",
    "题材",
    "主线",
    "主升",
    "龙头",
    "涨停",
    "跌停",
    "放量",
    "缩量",
    "回调",
    "反弹",
    "上涨",
    "突破",
    "资金",
    "北向",
    "量能",
    "财报",
    "业绩",
)

A_SHARE_KEYWORDS = (
    "A股",
    "a股",
    "沪指",
    "深成指",
    "创业板",
    "科创",
    "北向",
    "涨停",
    "跌停",
    "龙虎榜",
    "主板",
)

US_MARKET_KEYWORDS = (
    "美股",
    "纳指",
    "标普",
    "道指",
    "英伟达",
    "微软",
    "苹果",
    "特斯拉",
    "博通",
    "超微",
    "台积电",
)

TOPIC_RULES: tuple[dict[str, Any], ...] = (
    {
        "key": "ai_compute",
        "label": "AI算力链",
        "keywords": ("AI", "ai", "算力", "CPO", "cpo", "光模块", "PCB", "pcb", "液冷", "服务器", "交换机", "高速铜缆", "英伟达", "NVDA", "AVGO"),
    },
    {
        "key": "semiconductor_memory",
        "label": "半导体与存储",
        "keywords": ("半导体", "芯片", "存储", "HBM", "hbm", "晶圆", "封测", "先进封装", "中芯", "寒武纪", "台积电", "TSM", "MU"),
    },
    {
        "key": "robot_ev",
        "label": "机器人/智能车",
        "keywords": ("机器人", "具身", "智能车", "自动驾驶", "人形", "电车", "新能源车", "特斯拉", "TSLA"),
    },
    {
        "key": "us_mega_cap",
        "label": "美股AI龙头",
        "keywords": ("美股", "纳指", "标普", "NVDA", "英伟达", "MSFT", "微软", "AVGO", "博通", "META", "PLTR", "SMCI"),
    },
    {
        "key": "rare_earth_metals",
        "label": "有色/稀土/黄金",
        "keywords": ("有色", "稀土", "黄金", "铜", "铝", "钼", "钨", "锂", "资源股", "大宗"),
    },
    {
        "key": "broker_finance",
        "label": "券商/金融",
        "keywords": ("券商", "金融", "银行", "保险", "互金", "牛市旗手", "成交额放大"),
    },
    {
        "key": "biotech_pharma",
        "label": "创新药/医药",
        "keywords": ("创新药", "医药", "药明", "CXO", "cxo", "减肥药", "医疗器械", "临床"),
    },
    {
        "key": "macro_liquidity",
        "label": "宏观/流动性",
        "keywords": ("降息", "美联储", "利率", "汇率", "美元指数", "流动性", "国债", "关税", "通胀"),
    },
    {
        "key": "market_structure",
        "label": "市场结构/情绪",
        "keywords": ("主升", "右侧", "退潮", "轮动", "抱团", "分歧", "缩量", "放量", "赚钱效应", "亏钱效应", "高低切"),
    },
)

POSITIVE_TERMS = (
    "看多",
    "主升",
    "右侧",
    "突破",
    "放量",
    "新高",
    "强势",
    "回流",
    "修复",
    "反包",
    "超预期",
    "利好",
    "赚钱效应",
    "牛市",
    "爆发",
    "加速",
    "上车",
    "走强",
)
NEGATIVE_TERMS = (
    "看空",
    "退潮",
    "跌",
    "杀",
    "砸",
    "崩",
    "亏钱效应",
    "利空",
    "接盘",
    "套",
    "风险",
    "不及预期",
    "高位",
    "出货",
    "破位",
    "恐慌",
)
CAUTION_TERMS = (
    "分歧",
    "震荡",
    "观望",
    "不追",
    "等回踩",
    "兑现",
    "拥挤",
    "谨慎",
    "仓位",
    "高低切",
    "轮动",
    "等待",
)

DEFAULT_SEARCH_QUERIES = (
    "A股 OR 股票 OR 主线 OR 涨停 lang:zh",
    "美股 OR 纳指 OR 英伟达 OR NVDA lang:zh",
    "AI 算力 CPO PCB 光模块 lang:zh",
)


class XSentimentError(RuntimeError):
    """Raised for expected x.com sentiment aggregation failures."""


def china_now() -> datetime:
    return datetime.now(CHINA_TZ)


def parse_datetime_text(value: Any) -> datetime | None:
    if value in ("", None):
        return None
    if isinstance(value, (int, float)):
        number = float(value)
        if number > 10_000_000_000:
            number = number / 1000
        return datetime.fromtimestamp(number, CHINA_TZ)

    text = str(value).strip()
    if not text:
        return None
    normalized = text.replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError:
        parsed = None
    if parsed is None:
        for fmt in (
            "%Y-%m-%d %H:%M:%S",
            "%Y/%m/%d %H:%M:%S",
            "%Y-%m-%d %H:%M",
            "%Y/%m/%d %H:%M",
            "%Y-%m-%d",
            "%Y/%m/%d",
        ):
            try:
                parsed = datetime.strptime(text, fmt)
                break
            except ValueError:
                continue
    if parsed is None:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=CHINA_TZ)
    return parsed.astimezone(CHINA_TZ)


def normalize_as_of(value: str | None = None) -> datetime:
    parsed = parse_datetime_text(value) if value else china_now()
    if parsed is None:
        raise XSentimentError(f"Invalid as-of datetime: {value}")
    if value and len(str(value).strip()) <= 10:
        parsed = datetime.combine(parsed.date(), time(23, 59, 59), tzinfo=CHINA_TZ)
    return parsed.astimezone(CHINA_TZ)


def first_text(*values: Any) -> str:
    for value in values:
        if value in ("", None):
            continue
        text = str(value).strip()
        if text:
            return text
    return ""


def stable_id(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def extract_x_post_id(*values: Any) -> str:
    for value in values:
        text = first_text(value)
        if not text:
            continue
        if text.isdigit() and 5 <= len(text) <= 24:
            return text
        match = X_POST_ID_RE.search(text)
        if match:
            return match.group(1)
    return ""


def engagement_weight(item: dict[str, Any]) -> float:
    engagement = item.get("engagement")
    if not isinstance(engagement, dict):
        engagement = {}
    likes = numeric(first_text(engagement.get("likes"), item.get("likes"), item.get("favorite_count")))
    reposts = numeric(first_text(engagement.get("reposts"), item.get("reposts"), item.get("retweet_count")))
    replies = numeric(first_text(engagement.get("replies"), item.get("replies"), item.get("reply_count")))
    views = numeric(first_text(engagement.get("views"), item.get("views"), item.get("view_count")))
    raw = likes + reposts * 2 + replies + min(views, 100_000) / 1000
    return round(1 + math.log1p(max(raw, 0)), 3)


def numeric(value: Any) -> float:
    if value in ("", None):
        return 0.0
    text = str(value).replace(",", "").strip()
    try:
        return float(text)
    except ValueError:
        return 0.0


def load_items(input_file: Path) -> list[dict[str, Any]]:
    if not input_file.exists():
        raise XSentimentError(f"x.com input file does not exist: {input_file}")
    suffix = input_file.suffix.lower()
    if suffix == ".json":
        raw = json.loads(input_file.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            records = raw.get("items") or raw.get("posts") or raw.get("tweets") or raw.get("data") or []
        else:
            records = raw
        if not isinstance(records, list):
            raise XSentimentError("JSON input must be a list or an object with items/posts/tweets/data")
        return [normalize_item(item, index) for index, item in enumerate(records, start=1)]
    if suffix == ".jsonl":
        items = []
        for index, line in enumerate(input_file.read_text(encoding="utf-8").splitlines(), start=1):
            if line.strip():
                items.append(normalize_item(json.loads(line), index))
        return items
    if suffix == ".csv":
        with input_file.open("r", encoding="utf-8-sig", newline="") as handle:
            return [normalize_item(row, index) for index, row in enumerate(csv.DictReader(handle), start=1)]
    return load_plain_text_items(input_file)


def load_plain_text_items(input_file: Path) -> list[dict[str, Any]]:
    text = input_file.read_text(encoding="utf-8")
    blocks = [block.strip() for block in re.split(r"\n\s*\n", text) if block.strip()]
    return [normalize_item({"text": block}, index) for index, block in enumerate(blocks, start=1)]


def normalize_item(raw: Any, index: int) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raw = {"text": str(raw)}
    text = first_text(
        raw.get("text"),
        raw.get("full_text"),
        raw.get("content"),
        raw.get("body"),
        raw.get("raw_text"),
        raw.get("tweet"),
    )
    url = first_text(raw.get("url"), raw.get("link"), raw.get("permalink"), raw.get("source_url"))
    if not url:
        match = URL_RE.search(text)
        url = match.group(0) if match else ""
    created_at = first_text(raw.get("created_at"), raw.get("published_at"), raw.get("time"), raw.get("date"))
    captured_at = first_text(raw.get("captured_at"), raw.get("collected_at"), raw.get("scraped_at"))
    external_id = first_text(raw.get("id"), raw.get("tweet_id"), raw.get("status_id"), url)
    if not external_id:
        external_id = f"sample_{index}_{stable_id(text)}"
    engagement = raw.get("engagement") if isinstance(raw.get("engagement"), dict) else {}
    parent_id = first_text(raw.get("parent_id"), raw.get("in_reply_to_status_id"), raw.get("in_reply_to_id"))
    conversation_id = first_text(raw.get("conversation_id"), raw.get("thread_id"), parent_id, external_id)
    record_type = first_text(raw.get("record_type"), raw.get("type"))
    if not record_type:
        record_type = "reply" if parent_id else "post"
    raw_metadata = {
        key: value
        for key, value in raw.items()
        if key not in {"text", "full_text", "content", "body", "raw_text", "tweet"}
    }
    return {
        "id": str(external_id),
        "author": first_text(raw.get("author"), raw.get("username"), raw.get("screen_name")),
        "author_id": first_text(raw.get("author_id"), raw.get("user_id")),
        "author_handle": first_text(raw.get("author_handle"), raw.get("screen_name"), raw.get("username")),
        "url": url,
        "text": text,
        "created_at": created_at,
        "captured_at": captured_at,
        "lang": first_text(raw.get("lang"), raw.get("language")),
        "record_type": record_type,
        "conversation_id": conversation_id,
        "parent_id": parent_id,
        "in_reply_to": first_text(raw.get("in_reply_to"), raw.get("reply_to"), raw.get("reply_to_user")),
        "reply_depth": raw.get("reply_depth") or raw.get("depth") or (1 if parent_id else 0),
        "source_method": first_text(raw.get("source_method"), raw.get("source"), "manual_or_import"),
        "source_query": first_text(raw.get("source_query"), raw.get("query")),
        "source_url": first_text(raw.get("source_url"), raw.get("search_url"), url),
        "search_rank": raw.get("search_rank") or raw.get("rank"),
        "fetch_status": first_text(raw.get("fetch_status"), "sample_only"),
        "fetch_error": first_text(raw.get("fetch_error"), raw.get("error")),
        "engagement": engagement,
        "likes": raw.get("likes") or raw.get("favorite_count"),
        "reposts": raw.get("reposts") or raw.get("retweet_count"),
        "replies": raw.get("replies") or raw.get("reply_count"),
        "views": raw.get("views") or raw.get("view_count"),
        "raw_metadata": raw_metadata,
    }


def has_chinese_text(text: str, lang: str = "") -> bool:
    return "zh" in lang.lower() or bool(CHINESE_RE.search(text))


def is_market_relevant(text: str) -> bool:
    if any(keyword in text for keyword in MARKET_KEYWORDS):
        return True
    if A_SHARE_CODE_RE.search(text) or CASHTAG_RE.search(text):
        return True
    return any(ticker in text.upper() for ticker in KNOWN_US_TICKERS)


def market_scope(text: str) -> str:
    upper = text.upper()
    has_a = any(keyword in text for keyword in A_SHARE_KEYWORDS) or bool(A_SHARE_CODE_RE.search(text))
    has_us = any(keyword in text for keyword in US_MARKET_KEYWORDS) or any(ticker in upper for ticker in KNOWN_US_TICKERS)
    if has_a and has_us:
        return "a_share_and_us"
    if has_a:
        return "a_share"
    if has_us:
        return "us_stock"
    return "market_general"


def extract_symbols(text: str) -> list[str]:
    symbols = {match.group(0).upper().replace(".SH", "").replace(".SZ", "") for match in A_SHARE_CODE_RE.finditer(text)}
    upper = text.upper()
    symbols.update(match.group(1) for match in CASHTAG_RE.finditer(upper) if match.group(1) in KNOWN_US_TICKERS)
    for ticker in KNOWN_US_TICKERS:
        if re.search(rf"(?<![A-Z]){re.escape(ticker)}(?![A-Z])", upper):
            symbols.add(ticker)
    return sorted(symbols)


def topic_matches(text: str) -> list[dict[str, Any]]:
    matches = []
    for rule in TOPIC_RULES:
        hit_keywords = [keyword for keyword in rule["keywords"] if keyword in text]
        if hit_keywords:
            matches.append({**rule, "hit_keywords": sorted(set(hit_keywords))})
    if not matches:
        matches.append({"key": "market_general", "label": "泛市场讨论", "keywords": (), "hit_keywords": []})
    return matches


def term_count(text: str, terms: tuple[str, ...]) -> int:
    return sum(text.count(term) for term in terms)


def classify_item_sentiment(text: str) -> dict[str, Any]:
    positive = term_count(text, POSITIVE_TERMS)
    negative = term_count(text, NEGATIVE_TERMS)
    caution = term_count(text, CAUTION_TERMS)
    score = positive - negative
    if score >= 2 or (score > 0 and negative == 0 and caution <= 1):
        label = "bullish"
    elif score <= -2 or (score < 0 and positive == 0):
        label = "bearish"
    elif caution > 0 or (positive and negative):
        label = "cautious"
    else:
        label = "neutral"
    return {
        "label": label,
        "score": score,
        "positive_terms": positive,
        "negative_terms": negative,
        "caution_terms": caution,
    }


def emotion_state(sentiment_counter: Counter[str], weighted_score: float) -> dict[str, Any]:
    total = sum(sentiment_counter.values()) or 1
    bullish_ratio = sentiment_counter["bullish"] / total
    bearish_ratio = sentiment_counter["bearish"] / total
    cautious_ratio = sentiment_counter["cautious"] / total
    if weighted_score >= 0.7 and bearish_ratio <= 0.2:
        key = "risk_on"
        label = "偏乐观，风险偏好回升"
    elif weighted_score <= -0.5 and bullish_ratio <= 0.25:
        key = "risk_off"
        label = "偏谨慎，风险规避升高"
    elif cautious_ratio >= 0.35 or (bullish_ratio > 0.2 and bearish_ratio > 0.2):
        key = "split_cautious"
        label = "分歧偏高，观望和兑现并存"
    elif bullish_ratio > bearish_ratio:
        key = "constructive"
        label = "建设性偏多，但需要量价验证"
    elif bearish_ratio > bullish_ratio:
        key = "defensive"
        label = "偏防守，担忧回撤"
    else:
        key = "neutral"
        label = "中性，缺少一致方向"
    return {
        "key": key,
        "label": label,
        "weighted_score": round(weighted_score, 3),
        "bullish_ratio": round(bullish_ratio, 3),
        "bearish_ratio": round(bearish_ratio, 3),
        "cautious_ratio": round(cautious_ratio, 3),
    }


def x_search_urls(as_of: datetime, days: int, queries: list[str] | None = None) -> list[dict[str, str]]:
    start = (as_of - timedelta(days=days)).date().isoformat()
    until = (as_of + timedelta(days=1)).date().isoformat()
    planned = []
    for query in queries or list(DEFAULT_SEARCH_QUERIES):
        query_text = f"({query}) since:{start} until:{until}"
        planned.append({
            "query": query_text,
            "url": f"https://x.com/search?q={quote(query_text)}&src=typed_query&f=live",
        })
    return planned


def analyze_items(
    items: list[dict[str, Any]],
    *,
    as_of: str | None = None,
    days: int = DEFAULT_WINDOW_DAYS,
    queries: list[str] | None = None,
    include_undated: bool = True,
    max_evidence: int = 12,
) -> dict[str, Any]:
    as_of_dt = normalize_as_of(as_of)
    window_start = as_of_dt - timedelta(days=days)
    seen: set[str] = set()
    included: list[dict[str, Any]] = []
    excluded = Counter()
    for item in items:
        text = str(item.get("text") or "").strip()
        dedupe_key = first_text(item.get("url"), item.get("id"), stable_id(text))
        if dedupe_key in seen:
            excluded["duplicate"] += 1
            continue
        seen.add(dedupe_key)
        if not text:
            excluded["empty_text"] += 1
            continue
        if not has_chinese_text(text, str(item.get("lang") or "")):
            excluded["non_chinese"] += 1
            continue
        if not is_market_relevant(text):
            excluded["not_market_relevant"] += 1
            continue
        item_dt = parse_datetime_text(item.get("created_at")) or parse_datetime_text(item.get("captured_at"))
        if item_dt is None and not include_undated:
            excluded["missing_time"] += 1
            continue
        if item_dt is not None and (item_dt < window_start or item_dt > as_of_dt + timedelta(minutes=1)):
            excluded["outside_window"] += 1
            continue
        sentiment = classify_item_sentiment(text)
        enriched = dict(item)
        enriched.update({
            "time_confidence": "exact_or_captured" if item_dt else "missing_time_included",
            "effective_time": item_dt.isoformat() if item_dt else "",
            "market_scope": market_scope(text),
            "symbols": extract_symbols(text),
            "topics": topic_matches(text),
            "sentiment": sentiment,
            "weight": engagement_weight(item),
        })
        included.append(enriched)

    topic_stats: dict[str, dict[str, Any]] = {}
    scope_counter: Counter[str] = Counter()
    sentiment_counter: Counter[str] = Counter()
    total_weight = 0.0
    weighted_sentiment = 0.0
    symbol_counter: Counter[str] = Counter()
    for item in included:
        weight = float(item["weight"])
        total_weight += weight
        weighted_sentiment += float(item["sentiment"]["score"]) * weight
        scope_counter[item["market_scope"]] += 1
        sentiment_counter[item["sentiment"]["label"]] += 1
        symbol_counter.update(item["symbols"])
        for topic in item["topics"]:
            key = topic["key"]
            if key not in topic_stats:
                topic_stats[key] = {
                    "key": key,
                    "label": topic["label"],
                    "mentions": 0,
                    "weighted_mentions": 0.0,
                    "sentiment_score_sum": 0.0,
                    "sentiment": Counter(),
                    "scopes": Counter(),
                    "symbols": Counter(),
                    "keywords": Counter(),
                    "sample_ids": [],
                }
            stats = topic_stats[key]
            stats["mentions"] += 1
            stats["weighted_mentions"] += weight
            stats["sentiment_score_sum"] += float(item["sentiment"]["score"]) * weight
            stats["sentiment"].update([item["sentiment"]["label"]])
            stats["scopes"].update([item["market_scope"]])
            stats["symbols"].update(item["symbols"])
            stats["keywords"].update(topic.get("hit_keywords") or [])
            if len(stats["sample_ids"]) < 5:
                stats["sample_ids"].append(item["id"])

    hot_topics = []
    for stats in topic_stats.values():
        weighted_mentions = float(stats["weighted_mentions"])
        avg_sentiment = stats["sentiment_score_sum"] / weighted_mentions if weighted_mentions else 0.0
        top_scope = stats["scopes"].most_common(1)[0][0] if stats["scopes"] else "market_general"
        hot_topics.append({
            "key": stats["key"],
            "label": stats["label"],
            "mentions": stats["mentions"],
            "weighted_mentions": round(weighted_mentions, 3),
            "avg_sentiment": round(avg_sentiment, 3),
            "dominant_scope": top_scope,
            "sentiment_mix": dict(stats["sentiment"]),
            "top_symbols": [symbol for symbol, _count in stats["symbols"].most_common(8)],
            "top_keywords": [keyword for keyword, _count in stats["keywords"].most_common(10)],
            "sample_ids": stats["sample_ids"],
        })
    hot_topics.sort(key=lambda item: (item["weighted_mentions"], item["mentions"]), reverse=True)

    weighted_score = weighted_sentiment / total_weight if total_weight else 0.0
    timed_count = sum(1 for item in included if item["effective_time"])
    missing_time_count = len(included) - timed_count
    source_limitations = [
        "X/中文论坛内容属于二手社媒样本，只能反映讨论热度与情绪，不能作为公司级证据。",
        "推荐流、搜索结果和 Chrome 可见页面会受登录、算法和反爬影响，样本不代表全市场。",
    ]
    if missing_time_count:
        source_limitations.append("部分样本缺少可核验发布时间，已按低时间置信度纳入。")
    if len(included) < 10:
        source_limitations.append("样本数偏少，热点排序只能作为线索，不宜做强结论。")

    result = {
        "module": "x_sentiment",
        "generated_at": china_now().isoformat(),
        "as_of": as_of_dt.isoformat(),
        "window": {
            "days": days,
            "start": window_start.isoformat(),
            "end": as_of_dt.isoformat(),
        },
        "input": {
            "raw_count": len(items),
            "included_count": len(included),
            "timed_count": timed_count,
            "missing_time_count": missing_time_count,
            "excluded": dict(excluded),
        },
        "coverage_state": "empty" if not included else "thin_sample" if len(included) < 10 else "sampled",
        "source_quality": "secondary_social_sample",
        "direct_order_eligible": False,
        "requires_discovery_gate": True,
        "boundary": "X中文讨论只能进入信息线索、情绪观察或研究任务；不能直接写成买入观察、正T或反T。",
        "search_plan": x_search_urls(as_of_dt, days, queries),
        "emotion_state": emotion_state(sentiment_counter, weighted_score),
        "scope_counts": dict(scope_counter),
        "sentiment_counts": dict(sentiment_counter),
        "top_symbols": [symbol for symbol, _count in symbol_counter.most_common(20)],
        "hot_topics": hot_topics,
        "samples": [sample_public_view(item) for item in included[: max(0, max_evidence)]],
        "source_limitations": source_limitations,
    }
    result["suggested_information_leads"] = suggested_information_leads(result)
    return result


def sample_public_view(item: dict[str, Any]) -> dict[str, Any]:
    text = str(item.get("text") or "")
    return {
        "id": item.get("id"),
        "author": item.get("author", ""),
        "url": item.get("url", ""),
        "effective_time": item.get("effective_time", ""),
        "time_confidence": item.get("time_confidence", ""),
        "market_scope": item.get("market_scope", ""),
        "symbols": item.get("symbols", []),
        "topics": [topic["label"] for topic in item.get("topics", [])],
        "sentiment": item.get("sentiment", {}),
        "weight": item.get("weight", 1),
        "snippet": snippet(text, 110),
    }


def snippet(text: str, length: int = 120) -> str:
    clean = " ".join(str(text or "").split())
    if len(clean) <= length:
        return clean
    return clean[: max(0, length - 1)] + "…"


def suggested_information_leads(result: dict[str, Any], limit: int = 5) -> list[dict[str, Any]]:
    as_of_date = str(result["as_of"])[:10].replace("-", "")
    leads = []
    for index, topic in enumerate(result.get("hot_topics", [])[:limit], start=1):
        lead_id = f"X{as_of_date}-{index:03d}"
        leads.append({
            "lead_id": lead_id,
            "source_type": "x_com_discussion",
            "source_title": f"X中文讨论热点：{topic['label']}",
            "source_url_or_path": str(REPORT_DIR / LATEST_REPORT_NAME),
            "captured_at": result.get("generated_at", ""),
            "raw_claim": (
                f"近{result['window']['days']}日X中文样本中，{topic['label']}讨论热度靠前；"
                f"情绪均值 {topic['avg_sentiment']}，提及 {topic['mentions']} 条。"
            ),
            "claimed_symbols": topic.get("top_symbols", []),
            "claimed_theme": topic["label"],
            "verification_question": f"{topic['label']}的讨论热度是否能被成交额、板块强度、公司公告或独立市场数据确认？",
            "verification_status": "research_task",
            "source_quality": "secondary",
            "next_step": "只转主动研究任务或市场情绪观察；未补官方/独立证据前不得升级为买入观察。",
        })
    return leads


def build_research_report_payload(result: dict[str, Any], source_path: str = "") -> dict[str, Any]:
    date_text = str(result["as_of"])[:10]
    hot_labels = [item["label"] for item in result.get("hot_topics", [])[:3]]
    summary = (
        f"样本 {result['input']['included_count']}/{result['input']['raw_count']} 条；"
        f"热点 {', '.join(hot_labels) if hot_labels else '不足'}；"
        f"情绪：{result['emotion_state']['label']}。"
    )
    payload = {
        "report": {
            "report_key": f"x_sentiment_{date_text}_{result['window']['days']}d",
            "report_date": date_text,
            "title": f"X中文投资讨论近{result['window']['days']}日热点与情绪",
            "theme": "x.com中文论坛 / A股 / 美股",
            "status": result["coverage_state"],
            "decision": "研究观察；不生成交易许可",
            "summary": summary,
            "source_path": source_path,
            "source_url": "",
            "fields": {
                "module": "x_sentiment",
                "boundary": result["boundary"],
                "direct_order_eligible": False,
                "requires_discovery_gate": True,
                "emotion_state": result["emotion_state"],
                "scope_counts": result["scope_counts"],
                "sentiment_counts": result["sentiment_counts"],
                "search_plan": result["search_plan"],
                "source_limitations": result["source_limitations"],
                "suggested_information_leads": result["suggested_information_leads"],
            },
        },
        "metrics": [
            {"metric_key": "included_samples", "label": "样本", "value": result["input"]["included_count"], "unit": "条", "sort_order": 1},
            {"metric_key": "hot_topics", "label": "热点", "value": len(result.get("hot_topics", [])), "unit": "个", "sort_order": 2},
            {"metric_key": "sentiment_score", "label": "情绪分", "value": result["emotion_state"]["weighted_score"], "unit": "", "sort_order": 3},
            {"metric_key": "missing_time_samples", "label": "缺时间", "value": result["input"]["missing_time_count"], "unit": "条", "sort_order": 4},
        ],
        "assets": [],
        "evidence": [],
        "loopholes": default_loopholes(),
        "x_sentiment": result,
    }
    for index, topic in enumerate(result.get("hot_topics", []), start=1):
        payload["assets"].append({
            "bucket": "hot_topic",
            "symbol": ",".join(topic.get("top_symbols", [])[:4]),
            "name": topic["label"],
            "role": topic["dominant_scope"],
            "signal_status": emotion_topic_label(topic),
            "action_state": "信息线索/等待核验",
            "leader_label": ",".join(topic.get("top_keywords", [])[:5]),
            "evidence_ids": topic.get("sample_ids", []),
            "notes": f"提及 {topic['mentions']} 条，加权 {topic['weighted_mentions']}；不可直接交易。",
            "sort_order": index,
            "fields": topic,
        })
    for index, sample in enumerate(result.get("samples", []), start=1):
        payload["evidence"].append({
            "evidence_id": f"XSAMPLE{index:03d}",
            "source_type": "x_com_sample_secondary",
            "source_url": sample.get("url", ""),
            "claim": f"样本讨论：{', '.join(sample.get('topics', [])[:3])}",
            "summary": sample.get("snippet", ""),
            "confidence": "low" if sample.get("time_confidence") == "missing_time_included" else "medium",
            "limitations": "社媒二手样本；只用于热点/情绪，不是公司级证据。",
            "tickers": sample.get("symbols", []),
            "themes": sample.get("topics", []),
            "sort_order": index,
            "fields": sample,
        })
    return payload


def emotion_topic_label(topic: dict[str, Any]) -> str:
    score = float(topic.get("avg_sentiment") or 0)
    if score >= 0.6:
        return "讨论偏多"
    if score <= -0.4:
        return "讨论偏空"
    return "分歧/中性"


def default_loopholes() -> list[dict[str, Any]]:
    return [
        {
            "loophole": "X热度被当成买入理由。",
            "fix_or_guardrail": "所有热点只能生成 information_leads 或 research_tasks，必须补官方/独立证据、建仓卡和 pre-trade-check。",
            "status": "guarded",
            "severity": "high",
            "sort_order": 1,
        },
        {
            "loophole": "搜索流样本受推荐算法、登录状态和反爬影响。",
            "fix_or_guardrail": "报告必须保留样本数、时间置信度、搜索URL和样本限制；样本偏少时降级为 thin_sample。",
            "status": "guarded",
            "severity": "medium",
            "sort_order": 2,
        },
        {
            "loophole": "中文讨论把美股强势机械映射到A股。",
            "fix_or_guardrail": "美股讨论只能作为次日映射观察，A股动作仍需本地板块强度、量价和公司证据确认。",
            "status": "guarded",
            "severity": "high",
            "sort_order": 3,
        },
    ]


def dataset_paths(root: Path = ROOT) -> dict[str, Path]:
    data_dir = root / DATASET_DIR
    return {
        "dir": data_dir,
        "latest_jsonl": data_dir / LATEST_DATASET_NAME,
        "latest_meta": data_dir / LATEST_DATASET_META_NAME,
        "latest_status": data_dir / LATEST_COLLECTION_STATUS_NAME,
        "latest_queue": data_dir / LATEST_COLLECTION_QUEUE_NAME,
    }


def dataset_record(item: dict[str, Any], collection: dict[str, Any] | None = None) -> dict[str, Any]:
    text = str(item.get("text") or "")
    item_dt = parse_datetime_text(item.get("created_at")) or parse_datetime_text(item.get("captured_at"))
    topics = topic_matches(text) if text else []
    sentiment = classify_item_sentiment(text) if text else {"label": "neutral", "score": 0}
    record_id = stable_id("|".join([
        first_text(item.get("url")),
        first_text(item.get("id")),
        text,
    ]))
    collection = collection or {}
    return {
        "dataset_record_id": record_id,
        "id": first_text(item.get("id"), item.get("post_id"), record_id),
        "post_id": first_text(item.get("id")),
        "x_post_id": first_text(
            item.get("x_post_id"),
            extract_x_post_id(item.get("id"), item.get("url"), item.get("source_url")),
        ),
        "record_type": first_text(item.get("record_type"), "post"),
        "conversation_id": first_text(item.get("conversation_id"), item.get("id")),
        "parent_id": first_text(item.get("parent_id")),
        "in_reply_to": first_text(item.get("in_reply_to")),
        "reply_depth": int(numeric(item.get("reply_depth"))),
        "url": first_text(item.get("url")),
        "author": first_text(item.get("author")),
        "author_id": first_text(item.get("author_id")),
        "author_handle": first_text(item.get("author_handle")),
        "text": text,
        "lang": first_text(item.get("lang")),
        "created_at": first_text(item.get("created_at")),
        "captured_at": first_text(item.get("captured_at"), collection.get("captured_at")),
        "effective_time": item_dt.isoformat() if item_dt else "",
        "time_confidence": "exact_or_captured" if item_dt else "missing_time",
        "source_method": first_text(item.get("source_method"), collection.get("source_method"), "manual_or_import"),
        "source_query": first_text(item.get("source_query"), collection.get("source_query")),
        "source_url": first_text(item.get("source_url"), collection.get("source_url"), item.get("url")),
        "search_rank": item.get("search_rank"),
        "fetch_status": first_text(item.get("fetch_status"), collection.get("fetch_status"), "sample_only"),
        "fetch_error": first_text(item.get("fetch_error"), collection.get("fetch_error")),
        "market_relevant": is_market_relevant(text) if text else False,
        "has_chinese": has_chinese_text(text, first_text(item.get("lang"))) if text else False,
        "market_scope": market_scope(text) if text else "",
        "symbols": extract_symbols(text),
        "topics": [
            {"key": topic["key"], "label": topic["label"], "hit_keywords": topic.get("hit_keywords", [])}
            for topic in topics
        ],
        "sentiment": sentiment,
        "engagement": {
            "likes": numeric(first_text(item.get("likes"), (item.get("engagement") or {}).get("likes") if isinstance(item.get("engagement"), dict) else "")),
            "reposts": numeric(first_text(item.get("reposts"), (item.get("engagement") or {}).get("reposts") if isinstance(item.get("engagement"), dict) else "")),
            "replies": numeric(first_text(item.get("replies"), (item.get("engagement") or {}).get("replies") if isinstance(item.get("engagement"), dict) else "")),
            "views": numeric(first_text(item.get("views"), (item.get("engagement") or {}).get("views") if isinstance(item.get("engagement"), dict) else "")),
        },
        "raw_metadata": item.get("raw_metadata") if isinstance(item.get("raw_metadata"), dict) else {},
    }


def read_dataset(root: Path = ROOT, dataset_file: Path | None = None) -> list[dict[str, Any]]:
    path = dataset_file or dataset_paths(root)["latest_jsonl"]
    if not path.exists():
        return []
    rows: list[dict[str, Any]] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(item, dict):
            if not item.get("id"):
                item["id"] = first_text(item.get("post_id"), item.get("dataset_record_id"), item.get("url"))
            if not item.get("x_post_id"):
                item["x_post_id"] = extract_x_post_id(item.get("post_id"), item.get("id"), item.get("url"), item.get("source_url"))
            rows.append(item)
    return rows


def dataset_metadata(
    rows: list[dict[str, Any]],
    *,
    root: Path = ROOT,
    target_count: int = 1000,
    run: dict[str, Any] | None = None,
) -> dict[str, Any]:
    record_types = Counter(str(item.get("record_type") or "post") for item in rows)
    methods = Counter(str(item.get("source_method") or "unknown") for item in rows)
    fetch_statuses = Counter(str(item.get("fetch_status") or "unknown") for item in rows)
    conversations = {str(item.get("conversation_id") or item.get("post_id") or "") for item in rows if item.get("conversation_id") or item.get("post_id")}
    complete_reply_threads = sum(
        1
        for item in rows
        if str(item.get("fetch_status") or "") in {"thread_complete", "conversation_complete", "complete"}
    )
    query_counts = Counter(str(item.get("source_query") or "") for item in rows if item.get("source_query"))
    return {
        "dataset_id": f"x_posts_{china_now().strftime('%Y%m%d')}",
        "updated_at": china_now().isoformat(),
        "target_count": target_count,
        "collected_count": len(rows),
        "remaining_count": max(0, target_count - len(rows)),
        "reply_count": int(record_types.get("reply", 0)),
        "post_count": int(record_types.get("post", 0)),
        "conversation_count": len(conversations),
        "complete_reply_thread_count": complete_reply_threads,
        "all_replies_complete": bool(rows) and complete_reply_threads >= len(conversations),
        "record_type_counts": dict(record_types),
        "source_method_counts": dict(methods),
        "fetch_status_counts": dict(fetch_statuses),
        "top_queries": [{"query": query, "count": count} for query, count in query_counts.most_common(12)],
        "dataset_path": str(dataset_paths(root)["latest_jsonl"]),
        "metadata_path": str(dataset_paths(root)["latest_meta"]),
        "run": run or {},
        "boundary": "数据集保留社媒原始样本和采集元数据；只有 fetch_status 标为 thread_complete/conversation_complete 的会话才可视为评论区回复完整。",
    }


def write_dataset(
    items: list[dict[str, Any]],
    *,
    root: Path = ROOT,
    source_file: Path | None = None,
    target_count: int = 1000,
    append: bool = True,
    collection: dict[str, Any] | None = None,
) -> dict[str, Any]:
    paths = dataset_paths(root)
    paths["dir"].mkdir(parents=True, exist_ok=True)
    existing = read_dataset(root) if append else []
    records_by_id = {str(item.get("dataset_record_id")): item for item in existing if item.get("dataset_record_id")}
    duplicate_count = 0
    new_count = 0
    collection = {
        "captured_at": china_now().isoformat(),
        **(collection or {}),
    }
    for item in items:
        record = dataset_record(item, collection)
        record_id = str(record["dataset_record_id"])
        if record_id in records_by_id:
            duplicate_count += 1
            continue
        records_by_id[record_id] = record
        new_count += 1
    rows = sorted(
        records_by_id.values(),
        key=lambda item: (str(item.get("effective_time") or item.get("captured_at") or ""), str(item.get("dataset_record_id") or "")),
        reverse=True,
    )
    text = "\n".join(json.dumps(item, ensure_ascii=False, sort_keys=True) for item in rows)
    paths["latest_jsonl"].write_text(text + ("\n" if text else ""), encoding="utf-8")
    archive = paths["dir"] / f"x_posts_{china_now().strftime('%Y%m%d_%H%M%S')}.jsonl"
    archive.write_text(text + ("\n" if text else ""), encoding="utf-8")
    run = {
        "source_file": str(source_file) if source_file else "",
        "append": append,
        "input_count": len(items),
        "new_count": new_count,
        "duplicate_count": duplicate_count,
        "collection": collection,
        "archive_path": str(archive),
    }
    meta = dataset_metadata(rows, root=root, target_count=target_count, run=run)
    paths["latest_meta"].write_text(json.dumps(meta, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return {
        "dataset": meta,
        "latest_jsonl": str(paths["latest_jsonl"]),
        "latest_meta": str(paths["latest_meta"]),
        "archived_jsonl": str(archive),
        "new_count": new_count,
        "duplicate_count": duplicate_count,
    }


def write_collection_status(status: dict[str, Any], root: Path = ROOT) -> dict[str, str]:
    paths = dataset_paths(root)
    paths["dir"].mkdir(parents=True, exist_ok=True)
    payload = {
        "checked_at": china_now().isoformat(),
        **status,
    }
    date_text = china_now().strftime("%Y-%m-%d")
    archived = paths["dir"] / f"collection_status_{date_text}.json"
    text = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    paths["latest_status"].write_text(text, encoding="utf-8")
    archived.write_text(text, encoding="utf-8")
    return {
        "latest_status": str(paths["latest_status"]),
        "archived_status": str(archived),
    }


def read_collection_status(root: Path = ROOT) -> dict[str, Any]:
    paths = dataset_paths(root)
    candidates = [paths["latest_status"]]
    candidates.extend(sorted(paths["dir"].glob("collection_status_*.json"), reverse=True))
    for path in candidates:
        if not path.exists():
            continue
        try:
            payload = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            continue
        if isinstance(payload, dict):
            payload.setdefault("source_path", str(path))
            return payload
    return {}


def build_collection_queue(
    rows: list[dict[str, Any]],
    *,
    root: Path = ROOT,
    target_count: int = 1000,
    queries: list[str] | None = None,
) -> dict[str, Any]:
    complete_statuses = {"thread_complete", "conversation_complete", "complete"}
    conversations: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in rows:
        if str(item.get("record_type") or "post") != "post":
            continue
        x_post_id = first_text(
            item.get("x_post_id"),
            extract_x_post_id(item.get("post_id"), item.get("id"), item.get("url"), item.get("source_url")),
        )
        queue_key = first_text(x_post_id, item.get("conversation_id"), item.get("post_id"), item.get("dataset_record_id"))
        if not queue_key or queue_key in seen:
            continue
        seen.add(queue_key)
        fetch_status = str(item.get("fetch_status") or "")
        status = "complete" if fetch_status in complete_statuses else "pending_replies" if x_post_id else "needs_numeric_x_id"
        conversations.append({
            "dataset_record_id": item.get("dataset_record_id", ""),
            "post_id": item.get("post_id", ""),
            "x_post_id": x_post_id,
            "conversation_id": first_text(x_post_id, item.get("conversation_id"), item.get("post_id")),
            "url": item.get("url", ""),
            "source_method": item.get("source_method", ""),
            "source_query": item.get("source_query", ""),
            "fetch_status": fetch_status,
            "queue_status": status,
            "next_action": (
                f"fetch replies with conversation_id:{x_post_id} is:reply"
                if status == "pending_replies"
                else "resolve numeric X post id from URL before fetching replies"
                if status == "needs_numeric_x_id"
                else "no action"
            ),
        })
    counts = Counter(item["queue_status"] for item in conversations)
    remaining = max(0, target_count - len(rows))
    query_items = [
        {
            "query": query,
            "queue_status": "pending_seed_search" if remaining else "not_needed",
            "next_action": "fetch recent posts, then enqueue every conversation for reply completion",
        }
        for query in (queries or list(DEFAULT_SEARCH_QUERIES))
    ]
    return {
        "generated_at": china_now().isoformat(),
        "target_count": target_count,
        "collected_count": len(rows),
        "remaining_count": remaining,
        "dataset_path": str(dataset_paths(root)["latest_jsonl"]),
        "queue_path": str(dataset_paths(root)["latest_queue"]),
        "queries": query_items,
        "conversations": conversations,
        "queue_counts": dict(counts),
        "boundary": "队列只表示后续采集任务；只有数据集记录达到目标且会话标记 thread_complete/conversation_complete 才算完成。",
    }


def write_collection_queue(
    rows: list[dict[str, Any]] | None = None,
    *,
    root: Path = ROOT,
    target_count: int = 1000,
    queries: list[str] | None = None,
) -> dict[str, str]:
    paths = dataset_paths(root)
    paths["dir"].mkdir(parents=True, exist_ok=True)
    queue = build_collection_queue(rows if rows is not None else read_dataset(root), root=root, target_count=target_count, queries=queries)
    date_text = china_now().strftime("%Y-%m-%d")
    archived = paths["dir"] / f"collection_queue_{date_text}.json"
    text = json.dumps(queue, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    paths["latest_queue"].write_text(text, encoding="utf-8")
    archived.write_text(text, encoding="utf-8")
    return {
        "latest_queue": str(paths["latest_queue"]),
        "archived_queue": str(archived),
    }


def read_collection_queue(root: Path = ROOT) -> dict[str, Any]:
    path = dataset_paths(root)["latest_queue"]
    if not path.exists():
        return {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return {}
    if isinstance(payload, dict):
        payload.setdefault("source_path", str(path))
        return payload
    return {}


def write_reports(result: dict[str, Any], root: Path = ROOT) -> dict[str, str]:
    report_dir = root / REPORT_DIR
    report_dir.mkdir(parents=True, exist_ok=True)
    date_text = str(result["as_of"])[:10]
    archived_json = report_dir / f"x_sentiment_{date_text}_{result['window']['days']}d.json"
    latest_json = report_dir / LATEST_REPORT_NAME
    archived_md = report_dir / f"x_sentiment_{date_text}_{result['window']['days']}d.md"
    payload = build_research_report_payload(
        result,
        source_path=str(REPORT_DIR / LATEST_REPORT_NAME),
    )
    text = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True)
    latest_json.write_text(text + "\n", encoding="utf-8")
    archived_json.write_text(text + "\n", encoding="utf-8")
    archived_md.write_text(markdown_report(result), encoding="utf-8")
    return {
        "latest": str(latest_json),
        "archived_json": str(archived_json),
        "archived_markdown": str(archived_md),
    }


def markdown_report(result: dict[str, Any]) -> str:
    lines = [
        f"# X中文投资讨论近{result['window']['days']}日热点与情绪",
        "",
        f"生成时间：{result['generated_at']}",
        f"窗口：{result['window']['start']} -> {result['window']['end']}",
        "",
        "## 证据边界",
        "",
        result["boundary"],
        "",
    ]
    for item in result.get("source_limitations", []):
        lines.append(f"- {item}")
    lines.extend([
        "",
        "## 总览",
        "",
        f"- 样本：{result['input']['included_count']} / {result['input']['raw_count']}",
        f"- 情绪：{result['emotion_state']['label']}（score={result['emotion_state']['weighted_score']}）",
        f"- A股/美股范围：{json.dumps(result['scope_counts'], ensure_ascii=False, sort_keys=True)}",
        "",
        "## 热点",
        "",
        "| 排名 | 主题 | 提及 | 情绪 | 范围 | 高频标的/代码 | 关键词 |",
        "|---|---|---:|---:|---|---|---|",
    ])
    for index, topic in enumerate(result.get("hot_topics", []), start=1):
        lines.append(
            f"| {index} | {topic['label']} | {topic['mentions']} | {topic['avg_sentiment']} | "
            f"{topic['dominant_scope']} | {', '.join(topic.get('top_symbols', [])[:6]) or '-'} | "
            f"{', '.join(topic.get('top_keywords', [])[:8]) or '-'} |"
        )
    lines.extend([
        "",
        "## 建议转线索",
        "",
    ])
    for lead in result.get("suggested_information_leads", []):
        lines.append(f"- {lead['lead_id']}：{lead['source_title']}；{lead['next_step']}")
    lines.extend([
        "",
        "## Chrome 搜索入口",
        "",
    ])
    for item in result.get("search_plan", []):
        lines.append(f"- {item['query']}: {item['url']}")
    lines.extend([
        "",
        "## 100% 信心循环",
        "",
        "Are we factually 100% confident in this strategy?",
        "",
        "- 对“把X中文讨论作为热点/情绪观察接入”：是，前提是保留二手来源边界。",
        "- 对“样本覆盖近一周全部中文投资讨论”：否，搜索和Chrome可见页面不可能证明全覆盖。",
        "- 对“热点可直接交易”：否，必须进入信息线索 -> 主动研究任务 -> 证据核验 -> 建仓卡 -> pre-trade-check。",
        "",
    ])
    return "\n".join(lines)


def analyze_file(
    input_file: Path | None,
    *,
    as_of: str | None = None,
    days: int = DEFAULT_WINDOW_DAYS,
    queries: list[str] | None = None,
    include_undated: bool = True,
    max_evidence: int = 12,
) -> dict[str, Any]:
    items = load_items(input_file) if input_file else []
    return analyze_items(
        items,
        as_of=as_of,
        days=days,
        queries=queries,
        include_undated=include_undated,
        max_evidence=max_evidence,
    )
