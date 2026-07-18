"""Executable market mining strategies for A_Stock.

The miner turns an upstream strategy into measurable filters. It never grants
trade permission; hits are research candidates that must pass the discovery to
trade gates in ``a_stock_harness``.
"""

from __future__ import annotations

import json
import hashlib
import math
import time
import contextlib
import io
import re
import warnings
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

from tools import a_stock_harness as harness


ROOT = Path(__file__).resolve().parents[1]
CHINA_TZ = ZoneInfo("Asia/Shanghai")

MIMIWFTT_STRATEGY = "mimiwftt_cycle_capital_low_absorb"

STRATEGIES: dict[str, dict[str, Any]] = {
    MIMIWFTT_STRATEGY: {
        "label": "@mimiwftt 大周期资金低吸",
        "source_report": "research_system/reports/mimiwftt_x_strategy_2026-06-16.md",
        "boundary": "只生成研究候选；不能替代公司公告、证据核验、建仓卡和 pre-trade-check。",
    },
}

EASTMONEY_UT = "fa5fd1943c7b386f172d6893dbfba10b"
EASTMONEY_REALTIME_HOSTS = ("push2.eastmoney.com", "82.push2.eastmoney.com")
EASTMONEY_DELAY_HOSTS = (
    "push2delay.eastmoney.com",
    "4.push2delay.eastmoney.com",
    "82.push2delay.eastmoney.com",
)
EASTMONEY_HOSTS = EASTMONEY_REALTIME_HOSTS + EASTMONEY_DELAY_HOSTS
EASTMONEY_HIS_HOSTS = (
    "push2his.eastmoney.com",
    "82.push2his.eastmoney.com",
    "83.push2his.eastmoney.com",
)
EASTMONEY_FIELDS = (
    "f12,f14,f2,f3,f4,f5,f6,f7,f8,f9,f10,f15,f16,f17,f18,"
    "f20,f21,f23,f62,f100,f124"
)
EASTMONEY_STOCK_FIELDS = (
    "f43,f44,f45,f46,f47,f48,f50,f57,f58,f60,f84,f85,f107,"
    "f116,f117,f168,f169,f170,f171,f124"
)
INDEPENDENT_QUOTE_BATCH_SIZE = 200
INDEPENDENT_QUOTE_MAX_WORKERS = 8
EASTMONEY_MARKET_PAGE_MAX_WORKERS = 6
EASTMONEY_MARKET_PARALLEL_MIN_REMAINING = 4
STRATEGY_KLINE_MAX_WORKERS = 8
UNIVERSE_REALTIME_MIN_COVERAGE = 0.98
UNIVERSE_REALTIME_MAX_MISMATCH_RATIO = 0.01
UNIVERSE_FS = {
    "mainboard": "m:0+t:6,m:1+t:2",
    "all_a": "m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23",
}
SORT_FIELDS = {
    "amount": "f6",
    "pct_change": "f3",
    "main_net_inflow": "f62",
    "turnover": "f8",
}


class StrategyMinerError(RuntimeError):
    """Raised for expected market-mining failures."""


def china_now() -> datetime:
    return datetime.now(CHINA_TZ)


def normalize_china_time(value: datetime | None = None) -> datetime:
    if value is None:
        return china_now()
    if value.tzinfo is None:
        return value.replace(tzinfo=CHINA_TZ)
    return value.astimezone(CHINA_TZ)


def now_text() -> str:
    return china_now().strftime("%Y-%m-%d %H:%M:%S")


def strategy_input_params(
    strategy: str = MIMIWFTT_STRATEGY,
    universe: str = "mainboard",
    symbols: list[str] | None = None,
    market_limit: int = 30,
    result_limit: int = 20,
    page_size: int = 100,
    max_pages: int = 0,
    sort: str = "amount",
    require_trade_grade: bool = True,
) -> dict[str, Any]:
    return {
        "strategy": strategy,
        "universe": universe,
        "symbols": sorted(harness.normalize_symbol(symbol) for symbol in symbols or [] if harness.normalize_symbol(symbol)),
        "market_limit": market_limit,
        "result_limit": result_limit,
        "page_size": page_size,
        "max_pages": max_pages,
        "sort": sort,
        "require_trade_grade": bool(require_trade_grade),
    }


def strategy_cache_key(params: dict[str, Any]) -> str:
    text = json.dumps(params, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def clean_number(value: Any) -> float | None:
    number = harness.as_number(value)
    if number is None or not math.isfinite(number):
        return None
    return number


def round_number(value: float | None, digits: int = 2) -> float | None:
    if value is None or not math.isfinite(value):
        return None
    return round(value, digits)


def eastmoney_secid(symbol: str) -> str:
    normalized = harness.normalize_symbol(symbol)
    if normalized.startswith(("6", "9")):
        return f"1.{normalized}"
    return f"0.{normalized}"


def provider_symbol(symbol: str) -> str:
    normalized = harness.normalize_symbol(symbol)
    prefix = "sh" if normalized.startswith(("6", "9")) else "sz"
    return f"{prefix}{normalized}"


def eastmoney_host_tier(host: str) -> str:
    return "delayed" if "delay" in host else "realtime"


def timestamp_text(timestamp: Any) -> str:
    number = clean_number(timestamp)
    if number is None:
        return ""
    try:
        return datetime.fromtimestamp(number, CHINA_TZ).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return ""


def latest_quote_time(rows: list[dict[str, Any]]) -> str:
    values = [str(row.get("quote_time") or "") for row in rows if row.get("quote_time")]
    return max(values) if values else ""


def ratio_or_zero(numerator: int, denominator: int) -> float:
    return numerator / denominator if denominator else 0.0


def universe_realtime_quarantine_allowed(mismatch_count: int, evaluated_count: int) -> bool:
    return bool(
        mismatch_count > 0
        and evaluated_count > 0
        and ratio_or_zero(mismatch_count, evaluated_count) <= UNIVERSE_REALTIME_MAX_MISMATCH_RATIO
    )


def universe_live_state_trade_grade(state: str, mismatch_count: int, evaluated_count: int) -> bool:
    if state == "live":
        return mismatch_count == 0
    if state == "live_quarantined":
        return universe_realtime_quarantine_allowed(mismatch_count, evaluated_count)
    return False


def sina_code_to_symbol(code: str) -> str:
    return harness.normalize_symbol(code[-6:])


def fetch_sina_quotes(symbols: list[str]) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    valid = [harness.normalize_symbol(symbol) for symbol in symbols if harness.normalize_symbol(symbol)]
    if not valid:
        return {}, {"provider": "sina", "quote_count": 0, "errors": ["no symbols supplied"]}
    codes = ",".join(provider_symbol(symbol) for symbol in valid)
    url = f"https://hq.sinajs.cn/list={codes}"
    req = Request(url, headers={
        "User-Agent": "Mozilla/5.0",
        "Referer": "https://finance.sina.com.cn/",
        "Accept": "*/*",
    })
    started = time.time()
    with urlopen(req, timeout=10) as resp:
        text = resp.read().decode("gbk", errors="ignore")
    quotes: dict[str, dict[str, Any]] = {}
    for match in re.finditer(r'var hq_str_([a-z]{2}\d{6})="([^"]*)";', text):
        code, payload = match.groups()
        parts = payload.split(",")
        if len(parts) < 32 or not parts[0]:
            continue
        symbol = sina_code_to_symbol(code)
        quote_date = parts[30]
        quote_time = parts[31]
        quotes[symbol] = {
            "symbol": symbol,
            "name": parts[0],
            "open": clean_number(parts[1]),
            "prev_close": clean_number(parts[2]),
            "price": clean_number(parts[3]),
            "high": clean_number(parts[4]),
            "low": clean_number(parts[5]),
            "volume_shares": clean_number(parts[8]),
            "amount": clean_number(parts[9]),
            "quote_time": f"{quote_date} {quote_time}" if quote_date and quote_time else "",
            "provider": "sina_quote",
        }
    return quotes, {
        "provider": "sina_quote",
        "quote_count": len(quotes),
        "elapsed_seconds": round(time.time() - started, 3),
        "errors": [],
    }


def parse_tencent_datetime(value: str) -> str:
    if len(value) < 14:
        return ""
    return f"{value[0:4]}-{value[4:6]}-{value[6:8]} {value[8:10]}:{value[10:12]}:{value[12:14]}"


def fetch_tencent_quotes(symbols: list[str]) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    valid = [harness.normalize_symbol(symbol) for symbol in symbols if harness.normalize_symbol(symbol)]
    if not valid:
        return {}, {"provider": "tencent", "quote_count": 0, "errors": ["no symbols supplied"]}
    codes = ",".join(provider_symbol(symbol) for symbol in valid)
    url = f"https://qt.gtimg.cn/q={codes}"
    req = Request(url, headers={
        "User-Agent": "Mozilla/5.0",
        "Referer": "https://gu.qq.com/",
        "Accept": "*/*",
    })
    started = time.time()
    with urlopen(req, timeout=10) as resp:
        text = resp.read().decode("gbk", errors="ignore")
    quotes: dict[str, dict[str, Any]] = {}
    for match in re.finditer(r'v_([a-z]{2}\d{6})="([^"]*)";', text):
        code, payload = match.groups()
        parts = payload.split("~")
        if len(parts) < 39 or not parts[1]:
            continue
        symbol = harness.normalize_symbol(parts[2] or code[-6:])
        quotes[symbol] = {
            "symbol": symbol,
            "name": parts[1],
            "price": clean_number(parts[3]),
            "prev_close": clean_number(parts[4]),
            "open": clean_number(parts[5]),
            "volume_hands": clean_number(parts[6]),
            "high": clean_number(parts[33]),
            "low": clean_number(parts[34]),
            "amount": (clean_number(parts[37]) or 0) * 10000 if clean_number(parts[37]) is not None else None,
            "turnover_rate": clean_number(parts[38]),
            "quote_time": parse_tencent_datetime(parts[30]),
            "provider": "tencent_quote",
        }
    return quotes, {
        "provider": "tencent_quote",
        "quote_count": len(quotes),
        "elapsed_seconds": round(time.time() - started, 3),
        "errors": [],
    }


def parse_datetime_text(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.strptime(str(value), "%Y-%m-%d %H:%M:%S").replace(tzinfo=CHINA_TZ)
    except Exception:
        return None


def market_session_state(now: datetime | None = None) -> str:
    current = normalize_china_time(now)
    if current.weekday() >= 5:
        return "closed_day"
    minutes = current.hour * 60 + current.minute
    if 9 * 60 + 15 <= minutes <= 11 * 60 + 30 or 13 * 60 <= minutes <= 15 * 60:
        return "live_session"
    if 11 * 60 + 30 < minutes < 13 * 60:
        return "midday_break"
    if minutes > 15 * 60:
        return "post_close"
    return "pre_open"


def assess_market_freshness(market_status: dict[str, Any], now: datetime | None = None) -> dict[str, Any]:
    current = normalize_china_time(now)
    quote_dt = parse_datetime_text(market_status.get("latest_quote_time"))
    age_seconds = None
    if quote_dt:
        age_seconds = round((current - quote_dt).total_seconds())
    session = market_session_state(current)
    host_tiers = set(market_status.get("host_tiers") or [])
    source_quality = str(market_status.get("data_quality") or "")
    realtime_source = source_quality == "fresh" and "delayed" not in host_tiers
    live_fresh = bool(realtime_source and session == "live_session" and age_seconds is not None and 0 <= age_seconds <= 180)
    close_fresh = bool(
        quote_dt
        and quote_dt.date() == current.date()
        and quote_dt.hour * 60 + quote_dt.minute >= 15 * 60
        and session in ("post_close", "pre_open", "closed_day")
    )
    return {
        "session": session,
        "latest_quote_time": market_status.get("latest_quote_time") or "",
        "quote_age_seconds": age_seconds,
        "realtime_source": realtime_source,
        "live_fresh": live_fresh,
        "close_fresh": close_fresh,
        "market_data_trade_grade": live_fresh,
        "freshness_rule": "live session requires non-delayed Eastmoney quote age <= 180s; post-close scans may be close_fresh but not trade-grade.",
    }


def dedupe_symbols(symbols: list[str]) -> list[str]:
    seen: set[str] = set()
    valid: list[str] = []
    for symbol in symbols:
        normalized = harness.normalize_symbol(symbol)
        if not normalized or normalized in seen:
            continue
        seen.add(normalized)
        valid.append(normalized)
    return valid


def fetch_provider_quotes_batched(
    provider: str,
    fetcher: Any,
    symbols: list[str],
    batch_size: int = INDEPENDENT_QUOTE_BATCH_SIZE,
    max_workers: int = INDEPENDENT_QUOTE_MAX_WORKERS,
) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    valid = dedupe_symbols(symbols)
    if not valid:
        return {}, {"provider": provider, "quote_count": 0, "batch_count": 0, "errors": ["no symbols supplied"]}
    started = time.time()
    merged: dict[str, dict[str, Any]] = {}
    ordered_statuses: dict[int, dict[str, Any]] = {}
    errors: list[str] = []
    chunks = [(index // batch_size, valid[index:index + batch_size]) for index in range(0, len(valid), batch_size)]

    def fetch_chunk(batch_no: int, chunk: list[str]) -> tuple[int, dict[str, dict[str, Any]], dict[str, Any], str | None]:
        try:
            quotes, status = fetcher(chunk)
            return batch_no, quotes, status, None
        except Exception as exc:
            return batch_no, {}, {}, f"{provider} batch {batch_no + 1}: {type(exc).__name__}: {exc}"

    worker_count = max(1, min(max_workers, len(chunks)))
    with ThreadPoolExecutor(max_workers=worker_count) as executor:
        futures = [executor.submit(fetch_chunk, batch_no, chunk) for batch_no, chunk in chunks]
        for future in as_completed(futures):
            batch_no, quotes, status, error = future.result()
            if error:
                errors.append(error)
                continue
            merged.update(quotes)
            ordered_statuses[batch_no] = status
            errors.extend(status.get("errors", []))
    batch_statuses = [ordered_statuses[index] for index in sorted(ordered_statuses)]
    return merged, {
        "provider": provider,
        "quote_count": len(merged),
        "requested_count": len(valid),
        "coverage_ratio": round(len(merged) / len(valid), 4) if valid else None,
        "batch_count": len(chunks),
        "max_workers": worker_count,
        "execution": "parallel_batch",
        "elapsed_seconds": round(time.time() - started, 3),
        "errors": errors,
        "batches": batch_statuses[:5],
    }


def fetch_independent_quotes(symbols: list[str]) -> tuple[dict[str, dict[str, dict[str, Any]]], dict[str, Any]]:
    providers: dict[str, dict[str, dict[str, Any]]] = {}
    statuses: list[dict[str, Any]] = []
    for provider, fetcher in (("sina_quote", fetch_sina_quotes), ("tencent_quote", fetch_tencent_quotes)):
        try:
            quotes, status = fetch_provider_quotes_batched(provider, fetcher, symbols)
            providers[provider] = quotes
            statuses.append(status)
        except Exception as exc:
            providers[provider] = {}
            statuses.append({
                "provider": provider,
                "quote_count": 0,
                "errors": [f"{type(exc).__name__}: {exc}"],
            })
    return providers, {
        "providers": statuses,
        "provider_count": len([item for item in statuses if item.get("quote_count")]),
        "errors": [error for item in statuses for error in item.get("errors", [])],
    }


def validate_independent_quote_consensus(
    quote: dict[str, Any],
    independent_quotes: dict[str, dict[str, dict[str, Any]]],
    max_price_diff_pct: float = 0.2,
) -> dict[str, Any]:
    symbol = harness.normalize_symbol(quote.get("symbol"))
    base_price = clean_number(quote.get("price"))
    base = {
        "base_symbol": symbol,
        "base_price": round_number(base_price),
        "base_quote_time": quote.get("quote_time") or "",
        "base_provider": quote.get("provider") or "",
    }
    if not symbol or base_price is None:
        return {"status": "missing_quote", "validated_provider_count": 0, "providers": [], **base}
    providers = []
    mismatches = []
    for provider, quotes in independent_quotes.items():
        item = quotes.get(symbol)
        if not item:
            continue
        other_price = clean_number(item.get("price"))
        if other_price is None:
            continue
        diff_pct = abs((base_price - other_price) / base_price * 100) if base_price else None
        provider_result = {
            "provider": provider,
            "price": round_number(other_price),
            "quote_time": item.get("quote_time") or "",
            "diff_pct": round_number(diff_pct, 4),
            "status": "validated" if diff_pct is not None and diff_pct <= max_price_diff_pct else "mismatch",
        }
        providers.append(provider_result)
        if provider_result["status"] != "validated":
            mismatches.append(provider_result)
    validated = [item for item in providers if item["status"] == "validated"]
    if mismatches:
        status = "mismatch"
    elif len(validated) >= 2:
        status = "validated"
    elif len(validated) == 1:
        status = "weak"
    else:
        status = "missing"
    return {
        "status": status,
        "validated_provider_count": len(validated),
        "provider_count": len(providers),
        "providers": providers,
        "max_price_diff_pct": max_price_diff_pct,
        **base,
    }


def independent_quote_items(
    symbol: str,
    independent_quotes: dict[str, dict[str, dict[str, Any]]],
) -> list[dict[str, Any]]:
    normalized = harness.normalize_symbol(symbol)
    items: list[dict[str, Any]] = []
    for provider, quotes in independent_quotes.items():
        item = quotes.get(normalized)
        if not item:
            continue
        price = clean_number(item.get("price"))
        if price is None:
            continue
        copied = dict(item)
        copied["provider"] = copied.get("provider") or provider
        items.append(copied)
    return items


def realtime_quote_consensus(
    quote: dict[str, Any],
    independent_quotes: dict[str, dict[str, dict[str, Any]]],
    max_price_diff_pct: float = 0.2,
    max_live_age_seconds: int = 180,
    now: datetime | None = None,
) -> dict[str, Any]:
    current = normalize_china_time(now)
    symbol = harness.normalize_symbol(quote.get("symbol"))
    providers = []
    prices: list[float] = []
    parsed_datetimes: list[datetime] = []
    for item in independent_quote_items(symbol, independent_quotes):
        price = clean_number(item.get("price"))
        if price is None:
            continue
        quote_dt = parse_datetime_text(item.get("quote_time"))
        age_seconds = round((current - quote_dt).total_seconds()) if quote_dt else None
        prices.append(price)
        if quote_dt:
            parsed_datetimes.append(quote_dt)
        providers.append({
            "provider": item.get("provider") or "",
            "price": round_number(price),
            "quote_time": item.get("quote_time") or "",
            "age_seconds": age_seconds,
        })

    if len(prices) < 2:
        status = "weak" if prices else "missing"
        return {
            "status": status,
            "provider_count": len(prices),
            "providers": providers,
            "validated_provider_count": 0,
            "price": round_number(prices[0]) if prices else None,
            "max_price_diff_pct": max_price_diff_pct,
            "live_fresh": False,
            "close_fresh": False,
            "latest_quote_time": max((item.get("quote_time") or "" for item in providers), default=""),
        }

    reference = sum(prices) / len(prices)
    diff_pct = ((max(prices) - min(prices)) / reference * 100) if reference else None
    price_validated = diff_pct is not None and diff_pct <= max_price_diff_pct
    session = market_session_state(current)
    all_live_fresh = bool(
        price_validated
        and session == "live_session"
        and len(parsed_datetimes) == len(prices)
        and all(0 <= round((current - item).total_seconds()) <= max_live_age_seconds for item in parsed_datetimes)
    )
    all_close_fresh = bool(
        price_validated
        and session in ("post_close", "pre_open", "closed_day")
        and len(parsed_datetimes) == len(prices)
        and all(item.date() == current.date() and item.hour * 60 + item.minute >= 15 * 60 for item in parsed_datetimes)
    )
    status = "validated" if price_validated else "mismatch"
    latest_quote_time = max((item.get("quote_time") or "" for item in providers), default="")
    return {
        "status": status,
        "provider_count": len(prices),
        "providers": providers,
        "validated_provider_count": len(prices) if price_validated else 0,
        "price": round_number(reference),
        "diff_pct": round_number(diff_pct, 4),
        "max_price_diff_pct": max_price_diff_pct,
        "live_fresh": all_live_fresh,
        "close_fresh": all_close_fresh,
        "latest_quote_time": latest_quote_time,
        "session": session,
    }


def report_live_quote_freshness(
    latest_quote_time: str,
    now: datetime | None = None,
    max_live_age_seconds: int = 180,
) -> dict[str, Any]:
    current = normalize_china_time(now)
    quote_dt = parse_datetime_text(latest_quote_time)
    age_seconds = round((current - quote_dt).total_seconds()) if quote_dt else None
    session = market_session_state(current)
    live_fresh = bool(
        session == "live_session"
        and age_seconds is not None
        and 0 <= age_seconds <= max_live_age_seconds
    )
    return {
        "session": session,
        "latest_quote_time": latest_quote_time or "",
        "quote_age_seconds": age_seconds,
        "max_live_age_seconds": max_live_age_seconds,
        "live_fresh": live_fresh,
        "checked_at": current.strftime("%Y-%m-%d %H:%M:%S"),
        "rule": "report generation must still be within the live quote age window; slow runs cannot emit trade-grade signals.",
    }


def first_provider_value(items: list[dict[str, Any]], key: str) -> float | None:
    for preferred in ("tencent_quote", "sina_quote"):
        for item in items:
            if item.get("provider") == preferred:
                value = clean_number(item.get(key))
                if value is not None:
                    return value
    for item in items:
        value = clean_number(item.get(key))
        if value is not None:
            return value
    return None


def refresh_quote_with_realtime_consensus(
    quote: dict[str, Any],
    independent_quotes: dict[str, dict[str, dict[str, Any]]],
) -> dict[str, Any]:
    symbol = harness.normalize_symbol(quote.get("symbol"))
    consensus = realtime_quote_consensus(quote, independent_quotes)
    refreshed = dict(quote)
    refreshed["realtime_quote_consensus"] = consensus
    if consensus.get("status") != "validated":
        return refreshed

    items = independent_quote_items(symbol, independent_quotes)
    price = clean_number(consensus.get("price"))
    if price is None:
        return refreshed
    prev_close = first_provider_value(items, "prev_close") or clean_number(refreshed.get("prev_close"))
    high = first_provider_value(items, "high") or clean_number(refreshed.get("high"))
    low = first_provider_value(items, "low") or clean_number(refreshed.get("low"))
    open_price = first_provider_value(items, "open") or clean_number(refreshed.get("open"))
    amount = first_provider_value(items, "amount")
    turnover = first_provider_value(items, "turnover_rate")
    volume_hands = first_provider_value(items, "volume_hands")
    if volume_hands is None:
        volume_shares = first_provider_value(items, "volume_shares")
        volume_hands = volume_shares / 100 if volume_shares is not None else None

    refreshed.update({
        "price": price,
        "quote_time": consensus.get("latest_quote_time") or refreshed.get("quote_time"),
        "provider": f"{refreshed.get('provider') or 'market'}+realtime_quote_consensus",
        "realtime_quote_refreshed": True,
    })
    for key, value in (
        ("prev_close", prev_close),
        ("high", high),
        ("low", low),
        ("open", open_price),
        ("amount", amount),
        ("turnover_rate", turnover),
        ("volume_hands", volume_hands),
    ):
        if value is not None:
            refreshed[key] = value
    if prev_close not in (None, 0):
        refreshed["change"] = price - prev_close
        refreshed["pct_change"] = (price - prev_close) / prev_close * 100
        if high is not None and low is not None:
            refreshed["amplitude"] = (high - low) / prev_close * 100
    return refreshed


def realtime_audit_eligible_quote(quote: dict[str, Any]) -> bool:
    symbol = harness.normalize_symbol(quote.get("symbol"))
    name = str(quote.get("name") or "")
    price = clean_number(quote.get("price"))
    amount = clean_number(quote.get("amount"))
    pct = clean_number(quote.get("pct_change"))
    if not symbol or "ST" in name.upper():
        return False
    return bool(price is not None and price > 0 and amount is not None and amount > 0 and pct is not None)


def refresh_market_quotes_with_independent_consensus(
    quotes: list[dict[str, Any]],
    independent_quotes: dict[str, dict[str, dict[str, Any]]],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    refreshed_quotes: list[dict[str, Any]] = []
    for quote in quotes:
        eastmoney_quote = dict(quote)
        refreshed = refresh_quote_with_realtime_consensus(quote, independent_quotes)
        refreshed["eastmoney_quote_consensus"] = validate_independent_quote_consensus(eastmoney_quote, independent_quotes)
        refreshed["independent_quote_consensus"] = validate_independent_quote_consensus(refreshed, independent_quotes)
        refreshed_quotes.append(refreshed)

    audit_quotes = [item for item in refreshed_quotes if realtime_audit_eligible_quote(item)]
    evaluated = len(audit_quotes)
    live_validated = sum(1 for item in audit_quotes if (item.get("realtime_quote_consensus") or {}).get("live_fresh"))
    close_validated = sum(1 for item in audit_quotes if (item.get("realtime_quote_consensus") or {}).get("close_fresh"))
    stale_validated = sum(
        1 for item in audit_quotes
        if (
            (item.get("realtime_quote_consensus") or {}).get("status") == "validated"
            and not (item.get("realtime_quote_consensus") or {}).get("live_fresh")
        )
    )
    mismatches = sum(1 for item in audit_quotes if (item.get("realtime_quote_consensus") or {}).get("status") == "mismatch")
    missing = sum(1 for item in audit_quotes if (item.get("realtime_quote_consensus") or {}).get("status") in ("missing", "weak"))
    refreshed_count = sum(1 for item in audit_quotes if item.get("realtime_quote_refreshed"))
    mismatch_samples = [
        {
            "symbol": item.get("symbol"),
            "name": item.get("name"),
            "providers": (item.get("realtime_quote_consensus") or {}).get("providers") or [],
        }
        for item in audit_quotes
        if (item.get("realtime_quote_consensus") or {}).get("status") == "mismatch"
    ][:20]
    missing_samples = [
        {
            "symbol": item.get("symbol"),
            "name": item.get("name"),
            "status": (item.get("realtime_quote_consensus") or {}).get("status"),
        }
        for item in audit_quotes
        if (item.get("realtime_quote_consensus") or {}).get("status") in ("missing", "weak")
    ][:20]
    coverage_ratio = round(ratio_or_zero(refreshed_count, evaluated), 4)
    live_coverage_ratio = round(ratio_or_zero(live_validated, evaluated), 4)
    close_coverage_ratio = round(ratio_or_zero(close_validated, evaluated), 4)
    mismatch_ratio = round(ratio_or_zero(mismatches, evaluated), 4)
    quarantine_allowed = universe_realtime_quarantine_allowed(mismatches, evaluated)
    latest_quote_time = max(
        ((item.get("realtime_quote_consensus") or {}).get("latest_quote_time") or item.get("quote_time") or "")
        for item in refreshed_quotes
    ) if refreshed_quotes else ""
    if live_coverage_ratio >= UNIVERSE_REALTIME_MIN_COVERAGE and mismatches == 0:
        state = "live"
    elif live_coverage_ratio >= UNIVERSE_REALTIME_MIN_COVERAGE and quarantine_allowed:
        state = "live_quarantined"
    elif close_coverage_ratio >= UNIVERSE_REALTIME_MIN_COVERAGE and mismatches == 0:
        state = "close"
    elif coverage_ratio >= UNIVERSE_REALTIME_MIN_COVERAGE and mismatches == 0:
        state = "validated_stale"
    elif refreshed_count:
        state = "partial"
    else:
        state = "missing"
    return refreshed_quotes, {
        "state": state,
        "raw_evaluated_count": len(refreshed_quotes),
        "evaluated_count": evaluated,
        "excluded_from_realtime_audit_count": len(refreshed_quotes) - evaluated,
        "refreshed_count": refreshed_count,
        "coverage_ratio": coverage_ratio,
        "min_coverage_ratio": UNIVERSE_REALTIME_MIN_COVERAGE,
        "max_mismatch_ratio": UNIVERSE_REALTIME_MAX_MISMATCH_RATIO,
        "live_validated_count": live_validated,
        "live_coverage_ratio": live_coverage_ratio,
        "close_validated_count": close_validated,
        "close_coverage_ratio": close_coverage_ratio,
        "stale_validated_count": stale_validated,
        "mismatch_count": mismatches,
        "mismatch_ratio": mismatch_ratio,
        "quarantined_count": mismatches if quarantine_allowed else 0,
        "quarantine_allowed": quarantine_allowed,
        "missing_count": missing,
        "mismatch_samples": mismatch_samples,
        "missing_samples": missing_samples,
        "latest_quote_time": latest_quote_time,
        "rule": "Eastmoney universe snapshot is refreshed with Sina/Tencent consensus before strategy prefiltering; mismatched symbols are quarantined and excluded from candidates.",
    }


def eastmoney_request_json(hosts: tuple[str, ...], path: str, params: dict[str, Any],
                           timeout: int = 12, retries: int = 2) -> tuple[dict[str, Any], dict[str, Any]]:
    request_params = {"ut": EASTMONEY_UT, **params}
    query = urlencode(request_params)
    errors: list[str] = []
    for attempt in range(retries):
        for host in hosts:
            url = f"https://{host}{path}?{query}"
            req = Request(url, headers={
                "User-Agent": "Mozilla/5.0",
                "Referer": "https://quote.eastmoney.com/",
                "Accept": "application/json,text/plain,*/*",
            })
            started = time.time()
            try:
                with urlopen(req, timeout=timeout) as resp:
                    payload = json.loads(resp.read().decode("utf-8"))
                return payload, {
                    "host": host,
                    "host_tier": eastmoney_host_tier(host),
                    "url": url,
                    "latency_seconds": round(time.time() - started, 3),
                    "attempt": attempt + 1,
                }
            except Exception as exc:  # network routes are intentionally retried
                errors.append(f"{host}: {type(exc).__name__}: {exc}")
        time.sleep(0.25)
    raise StrategyMinerError("; ".join(errors[-4:]) or "Eastmoney request failed")


def normalize_market_row(item: dict[str, Any]) -> dict[str, Any]:
    symbol = harness.normalize_symbol(item.get("f12"))
    volume_hands = clean_number(item.get("f5"))
    amount = clean_number(item.get("f6"))
    avg_price = None
    if amount is not None and volume_hands not in (None, 0):
        avg_price = amount / (volume_hands * 100)
    return {
        "symbol": symbol,
        "name": str(item.get("f14") or "").strip(),
        "price": clean_number(item.get("f2")),
        "pct_change": clean_number(item.get("f3")),
        "change": clean_number(item.get("f4")),
        "volume_hands": volume_hands,
        "amount": amount,
        "amplitude": clean_number(item.get("f7")),
        "turnover_rate": clean_number(item.get("f8")),
        "pe_dynamic": clean_number(item.get("f9")),
        "volume_ratio": clean_number(item.get("f10")),
        "high": clean_number(item.get("f15")),
        "low": clean_number(item.get("f16")),
        "open": clean_number(item.get("f17")),
        "prev_close": clean_number(item.get("f18")),
        "market_cap": clean_number(item.get("f20")),
        "float_market_cap": clean_number(item.get("f21")),
        "pb": clean_number(item.get("f23")),
        "main_net_inflow": clean_number(item.get("f62")),
        "industry": str(item.get("f100") or "").strip(),
        "quote_timestamp": clean_number(item.get("f124")),
        "quote_time": timestamp_text(item.get("f124")),
        "avg_price": round_number(avg_price, 3),
        "provider": "eastmoney_clist",
    }


def normalize_ulist_row(item: dict[str, Any]) -> dict[str, Any]:
    row = normalize_market_row(item)
    row["provider"] = "eastmoney_ulist"
    return row


def normalize_stock_get_row(item: dict[str, Any]) -> dict[str, Any]:
    symbol = harness.normalize_symbol(item.get("f57"))
    volume_hands = clean_number(item.get("f47"))
    amount = clean_number(item.get("f48"))
    avg_price = None
    if amount is not None and volume_hands not in (None, 0):
        avg_price = amount / (volume_hands * 100)
    return {
        "symbol": symbol,
        "name": str(item.get("f58") or "").strip(),
        "price": clean_number(item.get("f43")),
        "pct_change": clean_number(item.get("f170")),
        "change": clean_number(item.get("f169")),
        "volume_hands": volume_hands,
        "amount": amount,
        "amplitude": clean_number(item.get("f171")),
        "turnover_rate": clean_number(item.get("f168")),
        "pe_dynamic": None,
        "volume_ratio": clean_number(item.get("f50")),
        "high": clean_number(item.get("f44")),
        "low": clean_number(item.get("f45")),
        "open": clean_number(item.get("f46")),
        "prev_close": clean_number(item.get("f60")),
        "market_cap": clean_number(item.get("f116")),
        "float_market_cap": clean_number(item.get("f117")),
        "pb": None,
        "main_net_inflow": None,
        "industry": "",
        "quote_timestamp": clean_number(item.get("f124")),
        "quote_time": timestamp_text(item.get("f124")),
        "avg_price": round_number(avg_price, 3),
        "provider": "eastmoney_stock_get",
    }


def fetch_eastmoney_symbol_snapshot(symbols: list[str]) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    valid = [harness.normalize_symbol(symbol) for symbol in symbols if harness.normalize_symbol(symbol)]
    if not valid:
        return [], {
            "provider": "eastmoney_ulist",
            "total": 0,
            "quote_count": 0,
            "data_quality": "blocked",
            "errors": ["no symbols supplied"],
            "fetched_at": now_text(),
        }
    route_warnings: list[str] = []
    blocking_errors: list[str] = []
    rows: list[dict[str, Any]] = []
    tiers: set[str] = set()
    started = time.time()
    for index in range(0, len(valid), 60):
        chunk = valid[index:index + 60]
        params = {
            "fltt": "2",
            "invt": "2",
            "fields": EASTMONEY_FIELDS,
            "secids": ",".join(eastmoney_secid(symbol) for symbol in chunk),
        }
        try:
            payload, meta = eastmoney_request_json(EASTMONEY_HOSTS, "/api/qt/ulist.np/get", params)
            tiers.add(str(meta.get("host_tier") or "unknown"))
            diff = ((payload.get("data") or {}).get("diff") or [])
            for item in diff:
                if not isinstance(item, dict):
                    continue
                row = normalize_ulist_row(item)
                if meta.get("host_tier") == "delayed":
                    row["provider"] = "eastmoney_delay_ulist"
                rows.append(row)
        except StrategyMinerError as exc:
            route_warnings.append(f"ulist symbols {chunk[0]}..{chunk[-1]}: {exc}")
    fetched = {row.get("symbol") for row in rows}
    for symbol in [item for item in valid if item not in fetched]:
        params = {
            "fltt": "2",
            "invt": "2",
            "secid": eastmoney_secid(symbol),
            "fields": EASTMONEY_STOCK_FIELDS,
        }
        try:
            payload, meta = eastmoney_request_json(EASTMONEY_HOSTS, "/api/qt/stock/get", params)
            tiers.add(str(meta.get("host_tier") or "unknown"))
            data = payload.get("data") or {}
            if not data:
                blocking_errors.append(f"stock/get {symbol}: empty data")
                continue
            row = normalize_stock_get_row(data)
            if meta.get("host_tier") == "delayed":
                row["provider"] = "eastmoney_delay_stock_get"
            rows.append(row)
        except StrategyMinerError as exc:
            blocking_errors.append(f"stock/get {symbol}: {exc}")
    fallback_used = any("stock_get" in str(row.get("provider") or "") for row in rows)
    delay_used = "delayed" in tiers or any("delay" in str(row.get("provider") or "") for row in rows)
    data_quality = "blocked" if not rows else "partial" if fallback_used or blocking_errors or len(rows) < len(valid) else "delayed" if delay_used else "fresh"
    return rows, {
        "provider": "eastmoney_ulist+stock_get" if fallback_used else "eastmoney_delay_ulist" if delay_used else "eastmoney_ulist",
        "total": len(valid),
        "quote_count": len(rows),
        "coverage_ratio": round(len(rows) / len(valid), 4) if valid else None,
        "latest_quote_time": latest_quote_time(rows),
        "data_quality": data_quality,
        "host_tiers": sorted(tiers),
        "errors": route_warnings + blocking_errors,
        "route_warnings": route_warnings,
        "elapsed_seconds": round(time.time() - started, 3),
        "fetched_at": now_text(),
    }


def load_mock_market(path: Path) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(data, list):
        rows = data
        total = len(rows)
    elif isinstance(data, dict):
        rows = data.get("quotes") or (data.get("data") or {}).get("diff") or data.get("items") or []
        total = int((data.get("data") or {}).get("total") or len(rows))
    else:
        rows = []
        total = 0
    normalized = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        if "f12" in row:
            normalized_row = normalize_market_row(row)
            normalized_row["provider"] = "mock_market"
            normalized.append(normalized_row)
        else:
            item = dict(row)
            item["symbol"] = harness.normalize_symbol(item.get("symbol"))
            item.setdefault("provider", "mock_market")
            normalized.append(item)
    return normalized, {
        "provider": str(path),
        "total": total,
        "quote_count": len(normalized),
        "coverage_ratio": round(len(normalized) / total, 4) if total else None,
        "pages": 1,
        "errors": [],
    }


def fetch_eastmoney_market_snapshot(universe: str = "mainboard", page_size: int = 100,
                                    max_pages: int = 0, sort: str = "amount",
                                    mock_market: Path | None = None,
                                    symbols: list[str] | None = None,
                                    progress_callback: Callable[[dict[str, Any]], None] | None = None,
                                    ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    def report_progress(payload: dict[str, Any]) -> None:
        if progress_callback is None:
            return
        try:
            progress_callback(payload)
        except Exception:
            pass

    if mock_market:
        rows, status = load_mock_market(mock_market)
        status.update({"fetched_at": now_text(), "universe": universe, "data_quality": "mock"})
        report_progress({
            "phase": "fetching",
            "pages_completed": 1,
            "total_pages": 1,
            "rows_fetched": len(rows),
            "total_rows": status.get("total") or len(rows),
        })
        return rows, status
    if symbols:
        rows, status = fetch_eastmoney_symbol_snapshot(symbols)
        status.update({"universe": "symbols", "sort": "manual"})
        report_progress({
            "phase": "fetching",
            "pages_completed": 1,
            "total_pages": 1,
            "rows_fetched": len(rows),
            "total_rows": status.get("total") or len(rows),
        })
        return rows, status
    fs = UNIVERSE_FS.get(universe)
    if not fs:
        raise StrategyMinerError(f"Unsupported universe: {universe}")
    fid = SORT_FIELDS.get(sort, "f6")
    rows: list[dict[str, Any]] = []
    errors: list[str] = []
    tiers: set[str] = set()
    total: int | None = None
    effective_page_size: int | None = None
    page = 1
    pages_fetched = 0
    page_limit = 9999 if max_pages == 0 else max_pages
    host_order = EASTMONEY_HOSTS
    started = time.time()
    execution = "sequential_pages"

    def page_params(page_no: int) -> dict[str, str]:
        return {
            "pn": str(page_no),
            "pz": str(page_size),
            "po": "1",
            "np": "1",
            "fltt": "2",
            "invt": "2",
            "fid": fid,
            "fs": fs,
            "fields": EASTMONEY_FIELDS,
        }

    def parse_market_page(payload: dict[str, Any], meta: dict[str, Any]) -> tuple[list[dict[str, Any]], int | None]:
        data = payload.get("data") or {}
        page_total = int(data.get("total") or 0) or None
        diff = data.get("diff") or []
        page_rows: list[dict[str, Any]] = []
        for item in diff:
            if not isinstance(item, dict):
                continue
            row = normalize_market_row(item)
            if meta.get("host_tier") == "delayed":
                row["provider"] = "eastmoney_delay_clist"
            page_rows.append(row)
        return page_rows, page_total

    def fetch_market_page(page_no: int, hosts: tuple[str, ...]) -> tuple[int, list[dict[str, Any]], int | None, dict[str, Any], str | None]:
        try:
            payload, meta = eastmoney_request_json(hosts, "/api/qt/clist/get", page_params(page_no))
            page_rows, page_total = parse_market_page(payload, meta)
            return page_no, page_rows, page_total, meta, None
        except StrategyMinerError as exc:
            return page_no, [], None, {}, str(exc)

    while page <= page_limit:
        params = {
            "pn": str(page),
            "pz": str(page_size),
            "po": "1",
            "np": "1",
            "fltt": "2",
            "invt": "2",
            "fid": fid,
            "fs": fs,
            "fields": EASTMONEY_FIELDS,
        }
        try:
            payload, meta = eastmoney_request_json(host_order, "/api/qt/clist/get", params)
        except StrategyMinerError as exc:
            errors.append(f"page {page}: {exc}")
            break
        tiers.add(str(meta.get("host_tier") or "unknown"))
        if meta.get("host_tier") == "delayed":
            host_order = EASTMONEY_DELAY_HOSTS
        page_rows, page_total = parse_market_page(payload, meta)
        total = page_total or total or 0
        if not page_rows:
            break
        effective_page_size = len(page_rows) if effective_page_size is None else effective_page_size
        pages_fetched += 1
        rows.extend(page_rows)
        total_pages = math.ceil(total / max(1, effective_page_size or page_size)) if total else pages_fetched
        total_pages = min(page_limit, total_pages)
        report_progress({
            "phase": "fetching",
            "pages_completed": pages_fetched,
            "total_pages": total_pages,
            "rows_fetched": len(rows),
            "total_rows": total or len(rows),
        })
        if len(rows) >= total:
            break

        if total:
            final_page = total_pages
            remaining_pages = list(range(page + 1, final_page + 1))
            if len(remaining_pages) >= EASTMONEY_MARKET_PARALLEL_MIN_REMAINING:
                execution = "parallel_pages"
                worker_count = min(EASTMONEY_MARKET_PAGE_MAX_WORKERS, len(remaining_pages))
                page_results = []
                with ThreadPoolExecutor(max_workers=worker_count) as executor:
                    futures = [
                        executor.submit(fetch_market_page, page_no, host_order)
                        for page_no in remaining_pages
                    ]
                    for future in as_completed(futures):
                        page_result = future.result()
                        page_results.append(page_result)
                        page_no, fetched_rows, page_total, _page_meta, page_error = page_result
                        report_progress({
                            "phase": "fetching",
                            "pages_completed": 1 + len(page_results),
                            "total_pages": final_page,
                            "rows_fetched": len(rows) + sum(len(item[1]) for item in page_results),
                            "total_rows": page_total or total or len(rows),
                            "last_page": page_no,
                            "last_page_error": page_error,
                        })
                for page_no, fetched_rows, page_total, page_meta, page_error in sorted(page_results, key=lambda item: item[0]):
                    if page_error:
                        errors.append(f"page {page_no}: {page_error}")
                        continue
                    tiers.add(str(page_meta.get("host_tier") or "unknown"))
                    total = page_total or total
                    if fetched_rows:
                        rows.extend(fetched_rows)
                        pages_fetched += 1
                break

        page += 1
        time.sleep(0.05)
    delay_used = "delayed" in tiers or any("delay" in str(row.get("provider") or "") for row in rows)
    expected_rows = min(total, (effective_page_size or page_size) * page_limit) if total else len(rows)
    data_quality = "blocked" if not rows else "partial" if errors or (total and len(rows) < expected_rows) else "delayed" if delay_used else "fresh"
    return rows, {
        "provider": "eastmoney_delay_clist" if delay_used else "eastmoney_clist",
        "universe": universe,
        "sort": sort,
        "total": total or len(rows),
        "quote_count": len(rows),
        "pages": pages_fetched,
        "page_size": page_size,
        "effective_page_size": effective_page_size or page_size,
        "max_pages": max_pages,
        "coverage_ratio": round(len(rows) / total, 4) if total else None,
        "latest_quote_time": latest_quote_time(rows),
        "data_quality": data_quality,
        "host_tiers": sorted(tiers),
        "errors": errors,
        "execution": execution,
        "elapsed_seconds": round(time.time() - started, 3),
        "fetched_at": now_text(),
    }


def parse_kline(raw: str) -> dict[str, Any] | None:
    parts = raw.split(",")
    if len(parts) < 11:
        return None
    return {
        "date": parts[0],
        "open": clean_number(parts[1]),
        "close": clean_number(parts[2]),
        "high": clean_number(parts[3]),
        "low": clean_number(parts[4]),
        "volume_hands": clean_number(parts[5]),
        "amount": clean_number(parts[6]),
        "amplitude": clean_number(parts[7]),
        "pct_change": clean_number(parts[8]),
        "change": clean_number(parts[9]),
        "turnover_rate": clean_number(parts[10]),
    }


def parse_tencent_kline_row(row: list[Any]) -> dict[str, Any] | None:
    if len(row) < 6:
        return None
    return {
        "date": row[0],
        "open": clean_number(row[1]),
        "close": clean_number(row[2]),
        "high": clean_number(row[3]),
        "low": clean_number(row[4]),
        "volume_hands": clean_number(row[5]),
        "amount": None,
        "amplitude": None,
        "pct_change": None,
        "change": None,
        "turnover_rate": None,
    }


def baostock_code(symbol: str) -> str:
    normalized = harness.normalize_symbol(symbol)
    prefix = "sh" if normalized.startswith(("6", "9")) else "sz"
    return f"{prefix}.{normalized}"


def parse_baostock_row(row: dict[str, Any]) -> dict[str, Any]:
    volume_shares = clean_number(row.get("volume"))
    volume_hands = volume_shares / 100 if volume_shares is not None else None
    return {
        "date": row.get("date"),
        "open": clean_number(row.get("open")),
        "close": clean_number(row.get("close")),
        "high": clean_number(row.get("high")),
        "low": clean_number(row.get("low")),
        "volume_hands": volume_hands,
        "amount": clean_number(row.get("amount")),
        "amplitude": None,
        "pct_change": clean_number(row.get("pctChg")),
        "change": None,
        "turnover_rate": clean_number(row.get("turn")),
    }


def open_baostock_session() -> Any:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        try:
            import baostock as bs
        except Exception as exc:
            raise StrategyMinerError(f"baostock unavailable: {exc}") from exc

    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        login = bs.login()
    if getattr(login, "error_code", "") != "0":
        raise StrategyMinerError(f"baostock login failed: {getattr(login, 'error_msg', '')}")
    return bs


def close_baostock_session(bs_module: Any) -> None:
    with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
        bs_module.logout()


def fetch_baostock_klines(symbol: str, days: int = 420,
                          session_holder: dict[str, Any] | None = None) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    owns_session = session_holder is None
    if session_holder is None:
        session_holder = {}
    if session_holder.get("bs") is None:
        session_holder["bs"] = open_baostock_session()
    bs = session_holder["bs"]

    normalized = harness.normalize_symbol(symbol)
    current = china_now()
    end = current.strftime("%Y-%m-%d")
    begin = (current - timedelta(days=max(days * 2, 700))).strftime("%Y-%m-%d")
    rows: list[dict[str, Any]] = []
    try:
        fields = "date,code,open,high,low,close,volume,amount,turn,pctChg"
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            result = bs.query_history_k_data_plus(
                baostock_code(normalized),
                fields,
                start_date=begin,
                end_date=end,
                frequency="d",
                adjustflag="2",
            )
        if getattr(result, "error_code", "") != "0":
            raise StrategyMinerError(f"baostock query failed: {getattr(result, 'error_msg', '')}")
        field_names = fields.split(",")
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            while result.next():
                rows.append(parse_baostock_row(dict(zip(field_names, result.get_row_data()))))
    finally:
        if owns_session:
            close_baostock_session(bs)
    return rows[-days:], {
        "provider": "baostock_qfq",
        "symbol": normalized,
        "days": len(rows[-days:]),
        "begin": begin,
        "end": end,
        "fallback": True,
    }


def merge_quote_into_klines(klines: list[dict[str, Any]], quote: dict[str, Any] | None) -> tuple[list[dict[str, Any]], bool]:
    if not quote:
        return klines, False
    quote_date = ""
    quote_time = str(quote.get("quote_time") or "")
    if quote_time:
        quote_date = quote_time[:10]
    elif quote.get("quote_timestamp"):
        quote_date = timestamp_text(quote.get("quote_timestamp"))[:10]
    if not quote_date:
        return klines, False
    close = clean_number(quote.get("price"))
    if close is None:
        return klines, False
    merged_bar = {
        "date": quote_date,
        "open": clean_number(quote.get("open")) or close,
        "close": close,
        "high": clean_number(quote.get("high")) or close,
        "low": clean_number(quote.get("low")) or close,
        "volume_hands": clean_number(quote.get("volume_hands")),
        "amount": clean_number(quote.get("amount")),
        "amplitude": clean_number(quote.get("amplitude")),
        "pct_change": clean_number(quote.get("pct_change")),
        "change": clean_number(quote.get("change")),
        "turnover_rate": clean_number(quote.get("turnover_rate")),
    }
    if klines and str(klines[-1].get("date")) == quote_date:
        updated = list(klines)
        updated[-1] = {**updated[-1], **{k: v for k, v in merged_bar.items() if v is not None}}
        return updated, True
    if not klines or str(klines[-1].get("date")) < quote_date:
        return [*klines, merged_bar], True
    return klines, False


def validate_quote_against_kline(klines: list[dict[str, Any]], quote: dict[str, Any] | None) -> dict[str, Any]:
    if not quote:
        return {"status": "no_quote"}
    if not klines:
        return {"status": "no_kline"}
    quote_time = str(quote.get("quote_time") or "")
    quote_date = quote_time[:10] if quote_time else timestamp_text(quote.get("quote_timestamp"))[:10]
    quote_price = clean_number(quote.get("price"))
    if not quote_date or quote_price is None:
        return {"status": "missing_quote_fields"}
    last = klines[-1]
    kline_date = str(last.get("date") or "")
    kline_close = clean_number(last.get("close"))
    if kline_date != quote_date:
        return {
            "status": "date_mismatch",
            "quote_date": quote_date,
            "kline_date": kline_date,
            "diff_pct": None,
        }
    diff_pct = abs((quote_price - kline_close) / kline_close * 100) if kline_close not in (None, 0) else None
    status = "validated" if diff_pct is not None and diff_pct <= 1.0 else "mismatch"
    return {
        "status": status,
        "quote_date": quote_date,
        "kline_date": kline_date,
        "quote_price": round_number(quote_price),
        "kline_close": round_number(kline_close),
        "diff_pct": round_number(diff_pct, 4),
    }


def load_mock_klines(symbol: str, mock_kline_dir: Path | None) -> list[dict[str, Any]] | None:
    if not mock_kline_dir:
        return None
    path = mock_kline_dir / f"{harness.normalize_symbol(symbol)}.json"
    if not path.exists():
        return []
    data = json.loads(path.read_text(encoding="utf-8"))
    raw_rows = data.get("klines") if isinstance(data, dict) else data
    rows = []
    for item in raw_rows or []:
        if isinstance(item, str):
            parsed = parse_kline(item)
            if parsed:
                rows.append(parsed)
        elif isinstance(item, dict):
            rows.append(item)
    return rows


def fetch_eastmoney_klines(symbol: str, days: int = 420,
                           mock_kline_dir: Path | None = None) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    mock_rows = load_mock_klines(symbol, mock_kline_dir)
    if mock_rows is not None:
        return mock_rows, {"provider": "mock_kline", "symbol": harness.normalize_symbol(symbol), "days": len(mock_rows)}
    current = china_now()
    end = current.strftime("%Y%m%d")
    begin = (current - timedelta(days=max(days * 2, 700))).strftime("%Y%m%d")
    params = {
        "secid": eastmoney_secid(symbol),
        "fields1": "f1,f2,f3,f4,f5,f6",
        "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
        "klt": "101",
        "fqt": "1",
        "beg": begin,
        "end": end,
        "lmt": str(days),
    }
    payload, meta = eastmoney_request_json(EASTMONEY_HIS_HOSTS, "/api/qt/stock/kline/get", params)
    klines = ((payload.get("data") or {}).get("klines") or [])[-days:]
    rows = [parsed for raw in klines if (parsed := parse_kline(raw))]
    meta.update({"provider": "eastmoney_kline", "symbol": harness.normalize_symbol(symbol), "days": len(rows)})
    return rows, meta


def fetch_tencent_klines(symbol: str, days: int = 420) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    normalized = harness.normalize_symbol(symbol)
    code = provider_symbol(normalized)
    limit = max(days, 260)
    url = f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={code},day,,,{limit},qfq"
    req = Request(url, headers={
        "User-Agent": "Mozilla/5.0",
        "Referer": "https://gu.qq.com/",
        "Accept": "application/json,text/plain,*/*",
    })
    started = time.time()
    with urlopen(req, timeout=12) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    node = (payload.get("data") or {}).get(code) or {}
    raw_rows = node.get("qfqday") or node.get("day") or []
    rows = [parsed for raw in raw_rows[-days:] if isinstance(raw, list) and (parsed := parse_tencent_kline_row(raw))]
    return rows, {
        "provider": "tencent_qfq_kline",
        "symbol": normalized,
        "days": len(rows),
        "url": url,
        "fallback": False,
        "elapsed_seconds": round(time.time() - started, 3),
    }


def fetch_strategy_klines(symbol: str, days: int = 420,
                          mock_kline_dir: Path | None = None,
                          quote: dict[str, Any] | None = None,
                          baostock_session: dict[str, Any] | None = None,
                          eastmoney_disabled_error: str | None = None) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    eastmoney_error = eastmoney_disabled_error
    if not eastmoney_error:
        try:
            rows, meta = fetch_eastmoney_klines(symbol, days=days, mock_kline_dir=mock_kline_dir)
            validation = validate_quote_against_kline(rows, quote)
            merged, quote_merged = merge_quote_into_klines(rows, quote)
            meta.update({"quote_merged": quote_merged, "quote_kline_validation": validation})
            return merged[-days:], meta
        except Exception as eastmoney_exc:
            if mock_kline_dir:
                raise
            eastmoney_error = f"{type(eastmoney_exc).__name__}: {eastmoney_exc}"
    try:
        rows, meta = fetch_tencent_klines(symbol, days=days)
        validation = validate_quote_against_kline(rows, quote)
        merged, quote_merged = merge_quote_into_klines(rows, quote)
        meta.update({
            "quote_merged": quote_merged,
            "quote_kline_validation": validation,
            "eastmoney_error": eastmoney_error,
            "route_note": "Eastmoney K-line unavailable; Tencent qfq daily K-line used after quote/K-line validation.",
        })
        return merged[-days:], meta
    except Exception as tencent_exc:
        tencent_error = f"{type(tencent_exc).__name__}: {tencent_exc}"
    rows, meta = fetch_baostock_klines(symbol, days=days, session_holder=baostock_session)
    validation = validate_quote_against_kline(rows, quote)
    merged, quote_merged = merge_quote_into_klines(rows, quote)
    meta.update({
        "provider": "baostock_qfq_fallback",
        "quote_merged": quote_merged,
        "quote_kline_validation": validation,
        "eastmoney_error": eastmoney_error,
        "tencent_error": tencent_error,
    })
    return merged[-days:], meta


def moving_average(values: list[float], window: int) -> float | None:
    if len(values) < window:
        return None
    subset = values[-window:]
    return sum(subset) / window


def pct_change(current: float | None, previous: float | None) -> float | None:
    if current is None or previous in (None, 0):
        return None
    return (current - previous) / previous * 100


def technical_profile(klines: list[dict[str, Any]]) -> dict[str, Any]:
    closes = [clean_number(item.get("close")) for item in klines]
    closes = [value for value in closes if value is not None]
    highs = [clean_number(item.get("high")) for item in klines]
    highs = [value for value in highs if value is not None]
    lows = [clean_number(item.get("low")) for item in klines]
    lows = [value for value in lows if value is not None]
    close = closes[-1] if closes else None
    ma20 = moving_average(closes, 20)
    ma60 = moving_average(closes, 60)
    ma250 = moving_average(closes, 250)
    high120 = max(highs[-120:]) if len(highs) >= 20 else None
    low120 = min(lows[-120:]) if len(lows) >= 20 else None
    position120 = None
    if close is not None and high120 not in (None, low120) and low120 is not None:
        position120 = (close - low120) / (high120 - low120) * 100
    return {
        "kline_days": len(closes),
        "last_close": close,
        "ma20": round_number(ma20),
        "ma60": round_number(ma60),
        "ma250": round_number(ma250),
        "price_vs_ma250_pct": round_number(pct_change(close, ma250)),
        "pct_5d": round_number(pct_change(close, closes[-6] if len(closes) >= 6 else None)),
        "pct_20d": round_number(pct_change(close, closes[-21] if len(closes) >= 21 else None)),
        "pct_60d": round_number(pct_change(close, closes[-61] if len(closes) >= 61 else None)),
        "position_120d_pct": round_number(position120),
        "high_120d": round_number(high120),
        "low_120d": round_number(low120),
    }


def score_band(value: float | None, good_low: float, good_high: float,
               soft_low: float, soft_high: float) -> float:
    if value is None:
        return 0
    if good_low <= value <= good_high:
        return 1
    if soft_low <= value <= soft_high:
        return 0.55
    return 0


def audit_item(category: str, rule: str, status: str, observed: Any,
               threshold: str, impact: str) -> dict[str, Any]:
    return {
        "category": category,
        "rule": rule,
        "status": status,
        "observed": observed,
        "threshold": threshold,
        "impact": impact,
    }


def band_status(value: float | None, good_low: float, good_high: float,
                soft_low: float, soft_high: float) -> str:
    if value is None:
        return "missing"
    if good_low <= value <= good_high:
        return "pass"
    if soft_low <= value <= soft_high:
        return "soft_pass"
    return "fail"


def build_mimiwftt_rule_audit(
    quote: dict[str, Any],
    profile: dict[str, Any],
    scores: dict[str, Any],
) -> list[dict[str, Any]]:
    price = clean_number(quote.get("price"))
    amount = clean_number(quote.get("amount"))
    pct = clean_number(quote.get("pct_change"))
    amplitude = clean_number(quote.get("amplitude"))
    turnover = clean_number(quote.get("turnover_rate"))
    volume_ratio = clean_number(quote.get("volume_ratio"))
    main_flow = clean_number(quote.get("main_net_inflow"))
    float_cap = clean_number(quote.get("float_market_cap"))
    ma20 = clean_number(profile.get("ma20"))
    ma60 = clean_number(profile.get("ma60"))
    ma250 = clean_number(profile.get("ma250"))
    price_vs_ma250 = clean_number(profile.get("price_vs_ma250_pct"))
    position_120d = clean_number(profile.get("position_120d_pct"))
    pct_20d = clean_number(profile.get("pct_20d"))
    pct_60d = clean_number(profile.get("pct_60d"))
    validation = profile.get("quote_kline_validation") or {}
    independent = quote.get("independent_quote_consensus") or {}
    realtime = quote.get("realtime_quote_consensus") or {}
    kline_days = int(profile.get("kline_days") or 0)
    name = str(quote.get("name") or "")

    audit = [
        audit_item("hard_gate", "代码和价格存在", "pass" if quote.get("symbol") and price is not None else "block", price, "symbol and price required", "缺失则不能评分"),
        audit_item("hard_gate", "排除 ST", "block" if "ST" in name.upper() else "pass", name, "name must not contain ST", "ST 标的排除"),
        audit_item("hard_gate", "成交额底线", "pass" if amount is not None and amount >= 80_000_000 else "block", round_number((amount or 0) / 100000000, 2) if amount is not None else None, ">=0.8 亿", "低流动性不生成候选"),
        audit_item("hard_gate", "长期 K 线样本", "pass" if kline_days >= 250 else "block", kline_days, ">=250 trading days", "不足则不能执行250日线规则"),
        audit_item("hard_gate", "250日线存在", "pass" if ma250 is not None else "block", ma250, "ma250 required", "缺失则长期趋势不可判定"),
        audit_item("hard_gate", "行情与K线同日一致", "pass" if validation.get("status") in ("validated", None, "") else "block", validation.get("status"), "validated", "不一致则可能混用价格体系"),
        audit_item("hard_gate", "独立行情源一致", "pass" if independent.get("status") in ("validated", "weak", "missing", None, "") else "block", independent.get("status"), "no mismatch", "不一致则价格不可信"),
        audit_item("hard_gate", "实时独立源内部一致", "pass" if realtime.get("status") in ("validated", "weak", "missing", None, "") else "block", realtime.get("status"), "no mismatch", "不一致则实时价格不可信"),
        audit_item("risk_gate", "禁止接近涨停追高", "block" if pct is not None and pct >= 9.8 else "pass", round_number(pct), "<9.8%", "涨停附近不符合低吸"),
        audit_item("risk_gate", "当日振幅不过大", "block" if amplitude is not None and amplitude >= 14 else "pass", round_number(amplitude), "<14%", "高分歧日降级"),
        audit_item("trend", "价格站上250日线", "pass" if ma250 is not None and price is not None and price > ma250 else "fail", round_number(price_vs_ma250), ">0%", "长期趋势基础"),
        audit_item("trend", "20/60日均线转强", "pass" if ma20 is not None and ma60 is not None and price is not None and price >= ma20 >= ma60 else "fail", {"price": round_number(price), "ma20": ma20, "ma60": ma60}, "price >= ma20 >= ma60", "中期趋势确认"),
        audit_item("trend", "250日线附近不过度偏离", "pass" if price_vs_ma250 is not None and -3 <= price_vs_ma250 <= 35 else "fail", round_number(price_vs_ma250), "-3% to 35%", "避免高位一致性"),
        audit_item("position", "120日区间位置", band_status(position_120d, 25, 75, 10, 88), round_number(position_120d), "25%-75% best, 10%-88% soft", "低吸位置质量"),
        audit_item("slope", "20/60日涨幅不过陡", "pass" if pct_20d is not None and pct_60d is not None and pct_20d <= 25 and pct_60d <= 70 else "soft_pass" if pct_20d is not None and pct_60d is not None and pct_20d <= 35 and pct_60d <= 95 else "fail", {"pct_20d": round_number(pct_20d), "pct_60d": round_number(pct_60d)}, "20d<=25 and 60d<=70 best", "斜率过陡降级"),
        audit_item("fund_flow", "主力净流入为正", "pass" if main_flow is not None and main_flow > 0 else "fail", round_number((main_flow or 0) / 100000000, 2) if main_flow is not None else None, ">0", "资金确认"),
        audit_item("liquidity", "成交额质量", "pass" if amount is not None and amount >= 500_000_000 else "soft_pass" if amount is not None and amount >= 150_000_000 else "fail", round_number((amount or 0) / 100000000, 2) if amount is not None else None, ">=5 亿 best, >=1.5 亿 soft", "可交易性"),
        audit_item("liquidity", "换手率区间", band_status(turnover, 1.0, 8.0, 0.5, 12.0), round_number(turnover), "1%-8% best, 0.5%-12% soft", "过冷或过热均降级"),
        audit_item("liquidity", "量比区间", band_status(volume_ratio, 0.8, 2.5, 0.5, 4.0), round_number(volume_ratio), "0.8-2.5 best, 0.5-4.0 soft", "异常量能降级"),
        audit_item("liquidity", "流通市值区间", band_status(float_cap, 5_000_000_000, 120_000_000_000, 3_000_000_000, 250_000_000_000), round_number((float_cap or 0) / 100000000, 2) if float_cap is not None else None, "50-1200 亿 best, 30-2500 亿 soft", "太小/太大都会影响弹性"),
    ]
    audit.append(audit_item("score", "模块分数汇总", "info", scores, "weighted score components", "解释最终分数来源"))
    return audit


def score_mimiwftt_candidate(quote: dict[str, Any], profile: dict[str, Any]) -> dict[str, Any]:
    price = clean_number(quote.get("price"))
    pct = clean_number(quote.get("pct_change"))
    amount = clean_number(quote.get("amount"))
    turnover = clean_number(quote.get("turnover_rate"))
    volume_ratio = clean_number(quote.get("volume_ratio"))
    main_flow = clean_number(quote.get("main_net_inflow"))
    float_cap = clean_number(quote.get("float_market_cap"))
    amplitude = clean_number(quote.get("amplitude"))
    price_vs_ma250 = clean_number(profile.get("price_vs_ma250_pct"))
    position_120d = clean_number(profile.get("position_120d_pct"))
    pct_20d = clean_number(profile.get("pct_20d"))
    pct_60d = clean_number(profile.get("pct_60d"))
    ma20 = clean_number(profile.get("ma20"))
    ma60 = clean_number(profile.get("ma60"))
    ma250 = clean_number(profile.get("ma250"))

    hard_blocks: list[str] = []
    if not quote.get("symbol") or price is None:
        hard_blocks.append("缺少价格或代码。")
    if "ST" in str(quote.get("name") or "").upper():
        hard_blocks.append("ST 标的排除。")
    if amount is None or amount < 80_000_000:
        hard_blocks.append("成交额低于 8000 万，实时信号可靠性不足。")
    if profile.get("kline_days", 0) < 250:
        hard_blocks.append("东方财富历史K线不足250日，不能执行长期趋势/250日线规则。")
    if ma250 is None:
        hard_blocks.append("缺少250日均线，不能确认长期趋势。")
    validation = profile.get("quote_kline_validation") or {}
    if validation.get("status") == "mismatch":
        hard_blocks.append(f"行情价格与历史K线同日收盘价偏差 {validation.get('diff_pct')}%，数据体系不一致。")
    if validation.get("status") == "date_mismatch":
        hard_blocks.append("行情日期与历史K线最新日期不一致，不能确认当日价格体系。")
    consensus = quote.get("independent_quote_consensus") or {}
    if consensus.get("status") == "mismatch":
        hard_blocks.append("东方财富行情与独立行情源价格不一致。")
    realtime_consensus = quote.get("realtime_quote_consensus") or {}
    if realtime_consensus.get("status") == "mismatch":
        hard_blocks.append("实时独立行情源之间价格不一致。")
    if pct is not None and pct >= 9.8:
        hard_blocks.append("接近或达到涨停，不符合低吸策略，禁止追高。")
    if amplitude is not None and amplitude >= 14:
        hard_blocks.append("当日振幅过大，可能是高分歧或冲高回落。")

    trend_score = 0
    if ma250 is not None and price is not None and price > ma250:
        trend_score += 10
    if ma20 is not None and ma60 is not None and price is not None and price >= ma20 >= ma60:
        trend_score += 6
    if price_vs_ma250 is not None and -3 <= price_vs_ma250 <= 35:
        trend_score += 4

    position_score = 20 * score_band(position_120d, 25, 75, 10, 88)
    slope_score = 15
    if pct_20d is None or pct_60d is None:
        slope_score = 0
    elif pct_20d > 35 or pct_60d > 95:
        slope_score = 3
    elif pct_20d > 25 or pct_60d > 70:
        slope_score = 9

    fund_score = 0
    if main_flow is not None and main_flow > 0:
        fund_score += 8
    if amount is not None:
        fund_score += 6 if amount >= 500_000_000 else 3 if amount >= 150_000_000 else 0
    if turnover is not None:
        fund_score += 4 * score_band(turnover, 1.0, 8.0, 0.5, 12.0)
    if volume_ratio is not None:
        fund_score += 2 * score_band(volume_ratio, 0.8, 2.5, 0.5, 4.0)

    liquidity_score = 0
    if amount is not None:
        liquidity_score += 8 if amount >= 300_000_000 else 4 if amount >= 80_000_000 else 0
    if float_cap is not None:
        liquidity_score += 7 * score_band(float_cap, 5_000_000_000, 120_000_000_000, 3_000_000_000, 250_000_000_000)

    risk_score = 10
    if pct is not None and pct > 7:
        risk_score -= 4
    if turnover is not None and turnover > 12:
        risk_score -= 3
    if amplitude is not None and amplitude > 10:
        risk_score -= 3
    if position_120d is not None and position_120d > 88:
        risk_score -= 4
    risk_score = max(0, risk_score)

    total = round(trend_score + position_score + slope_score + fund_score + liquidity_score + risk_score, 1)
    scores = {
        "trend": round_number(trend_score, 1),
        "position": round_number(position_score, 1),
        "slope": round_number(slope_score, 1),
        "fund_flow": round_number(fund_score, 1),
        "liquidity": round_number(liquidity_score, 1),
        "risk": round_number(risk_score, 1),
    }
    data_quality_block = any(
        marker in block
        for block in hard_blocks
        for marker in ("数据体系不一致", "历史K线", "价格体系", "独立行情源")
    )
    status = "blocked_data_quality" if hard_blocks and (profile.get("kline_days", 0) < 250 or data_quality_block) else "rejected"
    if not hard_blocks and total >= 70:
        status = "mining_hit"
    elif not hard_blocks and total >= 55:
        status = "watch_only"

    evidence_gaps = [
        "公司级订单、收入、毛利、现金流和客户认证尚未核验。",
        "需要与基金/ETF/指数替代做比较。",
        "需要确认低配低估不是价值陷阱。",
    ]
    if status != "mining_hit":
        evidence_gaps.insert(0, "技术/资金/位置至少一项未满足策略硬条件。")

    return {
        "score": total,
        "status": status,
        "hard_blocks": hard_blocks,
        "scores": scores,
        "rule_audit": build_mimiwftt_rule_audit(quote, profile, scores),
        "strategy_reasons": [
            f"长期趋势：现价相对250日线 {profile.get('price_vs_ma250_pct')}%，20/60/250日线用于判断是否已转强。",
            f"位置：120日区间位置 {profile.get('position_120d_pct')}%，避免高位一致性追涨。",
            f"斜率：20日 {profile.get('pct_20d')}%，60日 {profile.get('pct_60d')}%，过陡则降级。",
            f"资金：成交额 {round_number((quote.get('amount') or 0) / 100000000, 2)} 亿，主力净流入 {round_number((quote.get('main_net_inflow') or 0) / 100000000, 2)} 亿。",
        ],
        "evidence_gaps": evidence_gaps,
        "next_step": "写入信息线索和主动研究任务，补公告/财报/订单/现金流证据；未过建仓卡前不买入。",
    }


def quote_source_route(quote: dict[str, Any]) -> str:
    provider = str(quote.get("provider") or "")
    realtime = quote.get("realtime_quote_consensus") or {}
    if "mock" in provider:
        return "测试夹具行情"
    if "realtime_quote_consensus" in provider:
        if realtime.get("live_fresh"):
            return "Sina/Tencent盘中实时共识行情（东方财富截面保留原始校验）"
        if realtime.get("close_fresh"):
            return "Sina/Tencent收盘共识行情（东方财富截面保留原始校验）"
        return "Sina/Tencent独立行情共识价（非盘中实时）"
    if "delay" in provider:
        return "东方财富延迟行情"
    return "东方财富实时行情"


def candidate_record(quote: dict[str, Any], profile: dict[str, Any], score: dict[str, Any]) -> dict[str, Any]:
    quote_route = quote_source_route(quote)
    source_routes = [quote_route, "东方财富前复权日K", "公司公告", "定期报告", "Go/UZI调研输出"]
    evidence_gaps = list(score["evidence_gaps"])
    if "realtime_quote_consensus" in str(quote.get("provider") or ""):
        evidence_gaps.insert(0, "候选价已由 Sina/Tencent 独立行情共识刷新；东方财富原始截面仅作市场池/初筛并保留校验。")
    kline_provider = str(profile.get("kline_provider") or "")
    if kline_provider.startswith("tencent"):
        source_routes[1] = "腾讯前复权日K二级校验"
        evidence_gaps.insert(0, "东方财富日K当前不可用，本次长期位置使用腾讯前复权日K并已做行情/K线同日校验；需继续跟踪东财历史路由恢复。")
    if kline_provider.startswith("baostock"):
        source_routes.insert(2, "Baostock前复权日K兜底")
        evidence_gaps.insert(0, "东方财富日K当前不可用，本次长期位置使用 baostock 前复权日K兜底，需继续复核东财历史路由。")
    return {
        "symbol": quote.get("symbol"),
        "name": quote.get("name"),
        "industry": quote.get("industry"),
        "strategy": MIMIWFTT_STRATEGY,
        "score": score["score"],
        "status": score["status"],
        "quote": {
            key: quote.get(key)
            for key in (
                "price", "pct_change", "amount", "turnover_rate", "volume_ratio",
                "amplitude", "main_net_inflow", "float_market_cap", "market_cap",
                "provider", "quote_time", "quote_timestamp", "eastmoney_quote_consensus",
                "independent_quote_consensus", "realtime_quote_consensus", "realtime_quote_refreshed",
            )
        },
        "technical": profile,
        "scores": score["scores"],
        "rule_audit": score.get("rule_audit") or [],
        "hard_blocks": score["hard_blocks"],
        "strategy_reasons": score["strategy_reasons"],
        "evidence_gaps": evidence_gaps,
        "next_step": score["next_step"],
        "action_permission": "not_allowed_without_entry_card",
        "source_routes": source_routes,
    }


def build_signal_permission(
    data_quality: str,
    market_status: dict[str, Any],
    freshness: dict[str, Any],
    kline_fallback_count: int,
    kline_errors: list[str],
    quote_kline_mismatch_count: int = 0,
    independent_validated_count: int = 0,
    independent_mismatch_count: int = 0,
    live_quote_validated_count: int = 0,
    live_quote_stale_count: int = 0,
    evaluated_count: int = 0,
    universe_realtime_evaluated_count: int = 0,
    universe_live_validated_count: int = 0,
    universe_close_validated_count: int = 0,
    universe_realtime_refreshed_count: int = 0,
    universe_realtime_mismatch_count: int = 0,
    universe_realtime_state: str = "",
    report_live_freshness: dict[str, Any] | None = None,
    independent_route_errors: list[str] | None = None,
) -> dict[str, Any]:
    reasons: list[str] = []
    independent_route_error_count = len(independent_route_errors or [])
    if market_status.get("data_quality") == "mock" and kline_fallback_count == 0 and not kline_errors and quote_kline_mismatch_count == 0:
        return {
            "market_data_trade_grade": True,
            "market_data_close_grade": True,
            "market_data_live_quote_grade": True,
            "market_data_trade_grade_source": "test_fixture",
            "eastmoney_realtime_trade_grade": True,
            "independent_universe_live_grade": True,
            "independent_shortlist_live_grade": True,
            "signal_scope": "test_fixture_trade_grade",
            "reasons": ["测试夹具数据视为交易级，用于验证策略命中路径。"],
        }
    universe_live_grade = bool(
        universe_realtime_evaluated_count
        and universe_live_state_trade_grade(
            universe_realtime_state,
            universe_realtime_mismatch_count,
            universe_realtime_evaluated_count,
        )
        and universe_live_validated_count / universe_realtime_evaluated_count >= UNIVERSE_REALTIME_MIN_COVERAGE
    )
    report_live_ready = bool(not universe_live_grade or (report_live_freshness or {}).get("live_fresh"))
    universe_close_grade = bool(
        universe_realtime_evaluated_count
        and universe_realtime_state in ("close", "validated_stale")
        and universe_realtime_mismatch_count == 0
        and universe_realtime_refreshed_count / universe_realtime_evaluated_count >= UNIVERSE_REALTIME_MIN_COVERAGE
    )
    live_quote_grade = bool(
        evaluated_count > 0
        and live_quote_validated_count == evaluated_count
        and live_quote_stale_count == 0
        and independent_mismatch_count == 0
        and independent_route_error_count == 0
        and universe_realtime_evaluated_count > 0
        and universe_live_grade
        and report_live_ready
    )
    close_grade = bool(
        freshness.get("close_fresh")
        and evaluated_count > 0
        and independent_validated_count == evaluated_count
        and independent_mismatch_count == 0
        and quote_kline_mismatch_count == 0
        and not kline_errors
        and independent_route_error_count == 0
        and (not universe_realtime_evaluated_count or universe_close_grade)
    )
    eastmoney_trade_grade = bool(freshness.get("market_data_trade_grade"))
    trade_grade_source = "none"
    if eastmoney_trade_grade and live_quote_grade:
        trade_grade_source = "eastmoney_realtime_with_independent_live_consensus"
    elif live_quote_grade:
        trade_grade_source = "independent_full_universe_live_consensus"
    if data_quality != "fresh":
        reasons.append(f"整体数据质量为 {data_quality}，不是 fresh。")
    if universe_realtime_evaluated_count and not universe_live_grade:
        reasons.append(
            f"全市场扫描截面未达到盘中实时覆盖：刷新 {universe_realtime_refreshed_count}/{universe_realtime_evaluated_count}，"
            f"实时 {universe_live_validated_count}/{universe_realtime_evaluated_count}，状态 {universe_realtime_state}。"
        )
    if universe_live_grade and not report_live_ready:
        reasons.append(
            "报告生成时行情已超过实时年龄窗口："
            f"最新报价 {((report_live_freshness or {}).get('latest_quote_time') or '-')}，"
            f"年龄 {((report_live_freshness or {}).get('quote_age_seconds'))} 秒，"
            f"上限 {((report_live_freshness or {}).get('max_live_age_seconds'))} 秒。"
        )
    if not eastmoney_trade_grade and not live_quote_grade:
        reasons.append("行情未达到盘中实时交易级：需要非延迟东财源且报价年龄不超过180秒，或全市场 Sina/Tencent 双源实时一致性达到覆盖阈值。")
    if kline_fallback_count:
        reasons.append(f"{kline_fallback_count} 个候选使用历史K线兜底，不能直接升级交易级信号。")
    if kline_errors:
        reasons.append("存在历史K线错误。")
    if independent_route_error_count:
        reasons.append(f"独立行情批次存在 {independent_route_error_count} 个错误，不能升级交易级。")
    if quote_kline_mismatch_count:
        reasons.append(f"{quote_kline_mismatch_count} 个候选的行情价格与历史K线收盘价不一致。")
    if independent_mismatch_count:
        reasons.append(f"{independent_mismatch_count} 个候选的独立行情源价格不一致。")
    if evaluated_count and independent_validated_count < evaluated_count:
        reasons.append(f"独立行情源仅验证 {independent_validated_count}/{evaluated_count} 个候选。")
    trade_grade = not reasons
    if close_grade and not trade_grade:
        reasons.append("收盘价已通过独立行情源和K线交叉校验，可作为次日挖掘观察，不等同盘中实时交易级。")
    return {
        "market_data_trade_grade": trade_grade,
        "market_data_close_grade": close_grade,
        "market_data_live_quote_grade": live_quote_grade or bool(freshness.get("market_data_trade_grade")),
        "market_data_trade_grade_source": trade_grade_source if trade_grade else "none",
        "eastmoney_realtime_trade_grade": eastmoney_trade_grade,
        "independent_universe_live_grade": universe_live_grade,
        "independent_shortlist_live_grade": live_quote_grade,
        "signal_scope": "trade_grade_research_candidate" if trade_grade else "close_grade_research_candidate" if close_grade else "research_observation_only",
        "reasons": reasons or ["行情和历史K线均达到交易级数据门槛；仍需建仓卡和 pre-trade-check。"],
    }


def apply_signal_permission(candidates: list[dict[str, Any]], permission: dict[str, Any]) -> None:
    trade_grade = bool(permission.get("market_data_trade_grade"))
    close_grade = bool(permission.get("market_data_close_grade"))
    live_quote_grade = bool(permission.get("market_data_live_quote_grade"))
    strategy_grade = trade_grade or close_grade
    for item in candidates:
        item["market_data_trade_grade"] = trade_grade
        item["market_data_close_grade"] = close_grade
        item["market_data_live_quote_grade"] = live_quote_grade
        item["market_data_trade_grade_source"] = permission.get("market_data_trade_grade_source") or "none"
        item["signal_scope"] = permission.get("signal_scope")
        item["signal_permission_reasons"] = permission.get("reasons") or []
        if strategy_grade:
            continue
        if item.get("status") == "mining_hit":
            item["status"] = "watch_only_data_quality"
            item["action_permission"] = "research_only_due_to_data_quality"
            item.setdefault("evidence_gaps", []).insert(0, "数据质量未达到交易级，本次只能作为研究观察，不能作为明确交易信号。")


def build_data_readiness(
    data_quality: str,
    market_status: dict[str, Any],
    freshness: dict[str, Any],
    signal_permission: dict[str, Any],
    kline_fallback_count: int,
    kline_errors: list[str],
    quote_kline_mismatch_count: int,
    independent_validated_count: int,
    independent_mismatch_count: int,
    live_quote_validated_count: int,
    live_quote_stale_count: int,
    evaluated_count: int,
    universe_realtime_evaluated_count: int = 0,
    universe_live_validated_count: int = 0,
    universe_close_validated_count: int = 0,
    universe_realtime_refreshed_count: int = 0,
    universe_realtime_mismatch_count: int = 0,
    universe_realtime_state: str = "",
    report_live_freshness: dict[str, Any] | None = None,
    independent_route_errors: list[str] | None = None,
) -> dict[str, Any]:
    independent_route_errors = independent_route_errors or []
    independent_route_error_count = len(independent_route_errors)
    universe_mismatch_ratio = round(ratio_or_zero(universe_realtime_mismatch_count, universe_realtime_evaluated_count), 4)
    universe_quarantine_allowed = universe_realtime_quarantine_allowed(
        universe_realtime_mismatch_count,
        universe_realtime_evaluated_count,
    )
    universe_refresh_status = "block"
    if universe_realtime_evaluated_count:
        universe_live_coverage = universe_live_validated_count / universe_realtime_evaluated_count
        universe_close_coverage = universe_close_validated_count / universe_realtime_evaluated_count
        universe_refresh_coverage = universe_realtime_refreshed_count / universe_realtime_evaluated_count
        if (
            universe_live_coverage >= UNIVERSE_REALTIME_MIN_COVERAGE
            and (
                universe_realtime_mismatch_count == 0
                or universe_quarantine_allowed
            )
        ):
            universe_refresh_status = "pass"
        elif universe_realtime_mismatch_count == 0 and (
            universe_close_coverage >= UNIVERSE_REALTIME_MIN_COVERAGE
            or universe_refresh_coverage >= UNIVERSE_REALTIME_MIN_COVERAGE
        ):
            universe_refresh_status = "soft"
    else:
            universe_refresh_status = "pass" if market_status.get("data_quality") == "mock" else "block"
    shortlist_live_grade = bool(
        evaluated_count
        and live_quote_validated_count == evaluated_count
        and live_quote_stale_count == 0
        and independent_mismatch_count == 0
    )
    independent_full_universe_live_grade = bool(
        universe_realtime_evaluated_count
        and universe_live_state_trade_grade(
            universe_realtime_state,
            universe_realtime_mismatch_count,
            universe_realtime_evaluated_count,
        )
        and universe_live_validated_count / universe_realtime_evaluated_count >= UNIVERSE_REALTIME_MIN_COVERAGE
        and shortlist_live_grade
        and independent_route_error_count == 0
        and (report_live_freshness or {}).get("live_fresh")
    )
    report_age_status = "pass"
    if universe_realtime_state in ("live", "live_quarantined"):
        report_age_status = "pass" if (report_live_freshness or {}).get("live_fresh") else "block"
    price_freshness_grade = bool(
        market_status.get("data_quality") == "mock"
        or freshness.get("market_data_trade_grade")
        or independent_full_universe_live_grade
    )
    checks = [
        {
            "name": "eastmoney_universe_scan",
            "status": "pass" if market_status.get("quote_count") else "block",
            "observed": {
                "provider": market_status.get("provider"),
                "data_quality": market_status.get("data_quality"),
                "quote_count": market_status.get("quote_count"),
                "latest_quote_time": market_status.get("latest_quote_time"),
            },
            "required_for_trade_grade": "Eastmoney universe membership/initial ranking route; live price can be Eastmoney realtime or full-universe independent consensus",
        },
        {
            "name": "universe_freshness",
            "status": "pass" if price_freshness_grade else "block",
            "observed": {
                "session": freshness.get("session"),
                "quote_age_seconds": freshness.get("quote_age_seconds"),
                "realtime_source": freshness.get("realtime_source"),
                "trade_grade_source": signal_permission.get("market_data_trade_grade_source") or "none",
                "independent_full_universe_live_grade": independent_full_universe_live_grade,
            },
            "required_for_trade_grade": "live session with either non-delayed Eastmoney age <=180s or >=98% full-universe Sina/Tencent live consensus",
        },
        {
            "name": "independent_quote_routes",
            "status": "pass" if independent_route_error_count == 0 else "block",
            "observed": {
                "error_count": independent_route_error_count,
                "errors": independent_route_errors[:5],
            },
            "required_for_trade_grade": "Sina/Tencent independent quote batches must complete without explicit route errors",
        },
        {
            "name": "independent_quote_consensus",
            "status": "pass" if evaluated_count and independent_validated_count == evaluated_count and independent_mismatch_count == 0 else "block",
            "observed": {
                "validated": independent_validated_count,
                "mismatch": independent_mismatch_count,
                "evaluated": evaluated_count,
            },
            "required_for_trade_grade": "all evaluated candidates validated by independent quotes",
        },
        {
            "name": "universe_realtime_refresh",
            "status": universe_refresh_status,
            "observed": {
                "state": universe_realtime_state or "not_run",
                "evaluated": universe_realtime_evaluated_count,
                "refreshed": universe_realtime_refreshed_count,
                "live_validated": universe_live_validated_count,
                "close_validated": universe_close_validated_count,
                "mismatch": universe_realtime_mismatch_count,
                "mismatch_ratio": universe_mismatch_ratio,
                "max_mismatch_ratio": UNIVERSE_REALTIME_MAX_MISMATCH_RATIO,
                "quarantined_count": universe_realtime_mismatch_count if universe_quarantine_allowed else 0,
                "quarantine_allowed": universe_quarantine_allowed,
            },
            "required_for_trade_grade": ">=98% strategy-active scanned universe refreshed by independent live quotes before prefiltering",
        },
        {
            "name": "live_shortlist_refresh",
            "status": "pass" if evaluated_count and live_quote_validated_count == evaluated_count and live_quote_stale_count == 0 else "soft" if evaluated_count and live_quote_stale_count == evaluated_count else "block",
            "observed": {
                "live_validated": live_quote_validated_count,
                "stale_validated": live_quote_stale_count,
                "evaluated": evaluated_count,
            },
            "required_for_trade_grade": "all evaluated shortlist quotes live-fresh",
        },
        {
            "name": "report_live_age",
            "status": report_age_status,
            "observed": report_live_freshness or {},
            "required_for_trade_grade": "report generation time must remain within live quote age window",
        },
        {
            "name": "kline_route",
            "status": "pass" if kline_fallback_count == 0 and not kline_errors else "soft" if not kline_errors else "block",
            "observed": {
                "fallback_count": kline_fallback_count,
                "error_count": len(kline_errors),
            },
            "required_for_trade_grade": "Eastmoney K-line preferred; validated Tencent K-line alternative accepted; no fallback/errors",
        },
        {
            "name": "quote_kline_alignment",
            "status": "pass" if quote_kline_mismatch_count == 0 else "block",
            "observed": {"mismatch_count": quote_kline_mismatch_count},
            "required_for_trade_grade": "same-day quote and K-line close aligned",
        },
    ]
    blocking = [item for item in checks if item["status"] == "block"]
    soft = [item for item in checks if item["status"] == "soft"]
    if signal_permission.get("market_data_trade_grade"):
        state = "trade_grade"
    elif signal_permission.get("market_data_close_grade"):
        state = "close_grade"
    elif soft and not blocking:
        state = "partial"
    else:
        state = "research_only"
    return {
        "state": state,
        "data_quality": data_quality,
        "checks": checks,
        "blocking_checks": [item["name"] for item in blocking],
        "soft_checks": [item["name"] for item in soft],
        "summary": "交易级" if state == "trade_grade" else "收盘级" if state == "close_grade" else "仅研究观察",
    }


def trade_grade_gate(
    require_trade_grade: bool,
    signal_permission: dict[str, Any],
    data_readiness: dict[str, Any],
) -> dict[str, Any]:
    passed = bool(signal_permission.get("market_data_trade_grade"))
    return {
        "required": bool(require_trade_grade),
        "passed": passed,
        "state": "passed" if passed else "blocked" if require_trade_grade else "not_required",
        "signal_scope": signal_permission.get("signal_scope"),
        "market_data_trade_grade_source": signal_permission.get("market_data_trade_grade_source") or "none",
        "blocking_checks": data_readiness.get("blocking_checks") or [],
        "soft_checks": data_readiness.get("soft_checks") or [],
        "reasons": signal_permission.get("reasons") or [],
        "rule": "When require_trade_grade is true, no hits/watch candidates are exposed unless market_data_trade_grade is true.",
    }


def candidate_exposure_policy(result: dict[str, Any]) -> dict[str, Any]:
    gate = result.get("trade_grade_gate") or {}
    strict = bool(gate.get("required"))
    passed = bool(gate.get("passed"))
    visible_count = int(result.get("hit_count") or 0) + int(result.get("watch_count") or 0)
    if strict and not passed:
        scope = "hidden_by_trade_grade_gate"
    elif strict and passed:
        scope = "trade_grade_visible"
    else:
        scope = "research_visible"
    manual_plan_candidate_eligible = bool(
        strict
        and passed
        and result.get("market_data_trade_grade")
    )
    trade_signal_eligible = manual_plan_candidate_eligible
    direct_order_eligible = False
    warnings: list[str] = []
    if not strict:
        warnings.append("研究模式显式放开候选显示；结果不能作为明确交易信号。")
    if strict and not passed:
        warnings.append("交易级强制已启用且闸门未通过；候选已隐藏。")
    if manual_plan_candidate_eligible:
        warnings.append("数据达到交易级；只允许作为人工交易计划候选，仍需建仓卡、证据核验和 pre-trade-check。")
    else:
        warnings.append("未形成可进入人工计划的交易级候选；不得绕过建仓卡、证据核验和 pre-trade-check。")
    universe_consensus = result.get("universe_realtime_consensus") or {}
    if universe_consensus.get("state") == "live_quarantined":
        warnings.append(
            f"全市场有 {universe_consensus.get('quarantined_count') or 0} 个源间价差标的已隔离；隔离标的不得进入候选或人工计划。"
        )
    return {
        "mode": result.get("execution_mode"),
        "visible_candidate_scope": scope,
        "visible_candidate_count": visible_count,
        "suppressed_candidate_count": 0,
        "trade_signal_eligible": trade_signal_eligible,
        "manual_plan_candidate_eligible": manual_plan_candidate_eligible,
        "direct_order_eligible": direct_order_eligible,
        "requires_entry_card": True,
        "requires_pre_trade_check": True,
        "market_data_trade_grade_source": result.get("market_data_trade_grade_source") or "none",
        "permission_boundary": "research_candidate_to_manual_plan_only",
        "warnings": warnings,
    }


def apply_required_trade_grade_gate(result: dict[str, Any]) -> dict[str, Any]:
    gate = result.get("trade_grade_gate") or {}
    if not gate.get("required") or gate.get("passed"):
        return result
    suppressed = {
        "hit_count": result.get("hit_count", 0),
        "watch_count": result.get("watch_count", 0),
        "blocked_count": len(result.get("blocked") or []),
        "candidate_count": len(result.get("all_candidates") or []),
        "symbols": [
            {
                "symbol": item.get("symbol"),
                "name": item.get("name"),
                "status": item.get("status"),
                "score": item.get("score"),
                "kline_provider": (item.get("technical") or {}).get("kline_provider"),
                "market_data_trade_grade_source": item.get("market_data_trade_grade_source"),
            }
            for item in (result.get("all_candidates") or [])[:20]
        ],
    }
    result["suppressed_by_trade_grade_gate"] = suppressed
    result["hit_count"] = 0
    result["watch_count"] = 0
    result["hits"] = []
    result["watch_only"] = []
    result["blocked"] = []
    result["all_candidates"] = []
    result["trade_grade_gate"]["suppressed_candidate_count"] = suppressed["candidate_count"]
    if result.get("candidate_exposure"):
        result["candidate_exposure"].update({
            "visible_candidate_scope": "hidden_by_trade_grade_gate",
            "visible_candidate_count": 0,
            "suppressed_candidate_count": suppressed["candidate_count"],
            "trade_signal_eligible": False,
            "manual_plan_candidate_eligible": False,
            "direct_order_eligible": False,
        })
    return result


def prefilter_quotes(
    quotes: list[dict[str, Any]],
    limit: int,
    require_realtime_validated: bool = False,
) -> list[dict[str, Any]]:
    def sort_key(item: dict[str, Any]) -> tuple[float, float, float]:
        amount = clean_number(item.get("amount")) or 0
        main_flow = clean_number(item.get("main_net_inflow")) or 0
        pct = clean_number(item.get("pct_change")) or 0
        return (amount, main_flow, -abs(pct - 3))

    filtered = []
    for item in quotes:
        if require_realtime_validated and (item.get("realtime_quote_consensus") or {}).get("status") != "validated":
            continue
        symbol = harness.normalize_symbol(item.get("symbol"))
        if not symbol:
            continue
        name = str(item.get("name") or "")
        if "ST" in name.upper():
            continue
        price = clean_number(item.get("price"))
        amount = clean_number(item.get("amount"))
        pct = clean_number(item.get("pct_change"))
        if price is None or amount is None or pct is None:
            continue
        if amount < 80_000_000:
            continue
        if pct >= 9.8:
            continue
        filtered.append(item)
    return sorted(filtered, key=sort_key, reverse=True)[:limit]


def mine_mimiwftt_strategy(
    universe: str = "mainboard",
    symbols: list[str] | None = None,
    market_limit: int = 30,
    result_limit: int = 20,
    page_size: int = 100,
    max_pages: int = 0,
    sort: str = "amount",
    mock_market: Path | None = None,
    mock_kline_dir: Path | None = None,
    require_trade_grade: bool = True,
) -> dict[str, Any]:
    started = time.time()
    input_params = strategy_input_params(
        strategy=MIMIWFTT_STRATEGY,
        universe=universe,
        symbols=symbols,
        market_limit=market_limit,
        result_limit=result_limit,
        page_size=page_size,
        max_pages=max_pages,
        sort=sort,
        require_trade_grade=require_trade_grade,
    )
    quotes, market_status = fetch_eastmoney_market_snapshot(
        universe=universe,
        page_size=page_size,
        max_pages=max_pages,
        sort=sort,
        mock_market=mock_market,
        symbols=symbols,
    )
    if mock_market:
        independent_quotes: dict[str, dict[str, dict[str, Any]]] = {}
        independent_quote_status = {
            "providers": [],
            "provider_count": 0,
            "errors": [],
            "note": "mock market data does not require independent quote routes",
        }
        universe_realtime_consensus = {
            "state": "mock",
            "raw_evaluated_count": len(quotes),
            "evaluated_count": len(quotes),
            "excluded_from_realtime_audit_count": 0,
            "refreshed_count": len(quotes),
            "coverage_ratio": 1.0 if quotes else 0,
            "max_mismatch_ratio": UNIVERSE_REALTIME_MAX_MISMATCH_RATIO,
            "live_validated_count": len(quotes),
            "live_coverage_ratio": 1.0 if quotes else 0,
            "close_validated_count": len(quotes),
            "close_coverage_ratio": 1.0 if quotes else 0,
            "stale_validated_count": 0,
            "mismatch_count": 0,
            "mismatch_ratio": 0,
            "quarantined_count": 0,
            "quarantine_allowed": False,
            "missing_count": 0,
            "latest_quote_time": latest_quote_time(quotes),
            "rule": "mock market data bypasses external independent quote refresh",
        }
    else:
        independent_quotes, independent_quote_status = fetch_independent_quotes([
            str(quote.get("symbol") or "") for quote in quotes
        ])
        quotes, universe_realtime_consensus = refresh_market_quotes_with_independent_consensus(quotes, independent_quotes)
    market_status["realtime_refresh_latest_quote_time"] = universe_realtime_consensus.get("latest_quote_time") or ""
    market_status["universe_realtime_state"] = universe_realtime_consensus.get("state")
    require_realtime_prefilter = not mock_market
    prefiltered = prefilter_quotes(quotes, market_limit, require_realtime_validated=require_realtime_prefilter)
    candidates: list[dict[str, Any]] = []
    kline_errors: list[str] = []
    kline_metas: list[dict[str, Any]] = []

    def evaluate_candidate_quote(index: int, quote: dict[str, Any]) -> tuple[int, dict[str, Any] | None, dict[str, Any] | None, str | None]:
        symbol = str(quote.get("symbol") or "")
        baostock_session: dict[str, Any] = {}
        try:
            klines, meta = fetch_strategy_klines(
                symbol,
                mock_kline_dir=mock_kline_dir,
                quote=quote,
                baostock_session=baostock_session,
            )
            profile = technical_profile(klines)
            profile.update({
                "kline_provider": meta.get("provider"),
                "quote_merged": meta.get("quote_merged", False),
                "quote_kline_validation": meta.get("quote_kline_validation") or {},
            })
            score = score_mimiwftt_candidate(quote, profile)
            return index, candidate_record(quote, profile, score), meta, None
        except Exception as exc:
            return index, None, None, f"{symbol}: {type(exc).__name__}: {exc}"
        finally:
            if baostock_session.get("bs") is not None:
                close_baostock_session(baostock_session["bs"])

    candidate_results: dict[int, tuple[dict[str, Any] | None, dict[str, Any] | None, str | None]] = {}
    if prefiltered:
        worker_count = max(1, min(STRATEGY_KLINE_MAX_WORKERS, len(prefiltered)))
        with ThreadPoolExecutor(max_workers=worker_count) as executor:
            futures = [executor.submit(evaluate_candidate_quote, index, quote) for index, quote in enumerate(prefiltered)]
            for future in as_completed(futures):
                index, candidate, meta, error = future.result()
                candidate_results[index] = (candidate, meta, error)
    for index in sorted(candidate_results):
        candidate, meta, error = candidate_results[index]
        if error:
            kline_errors.append(error)
            continue
        if candidate is not None:
            candidates.append(candidate)
        if meta is not None:
            kline_metas.append(meta)
    data_quality = "blocked"
    kline_fallback_count = sum(1 for meta in kline_metas if meta.get("fallback") or "fallback" in str(meta.get("provider") or ""))
    quote_kline_mismatch_count = sum(
        1 for meta in kline_metas
        if (meta.get("quote_kline_validation") or {}).get("status") in ("mismatch", "date_mismatch", "no_kline")
    )
    independent_validated_count = sum(
        1 for item in candidates
        if ((item.get("quote") or {}).get("independent_quote_consensus") or {}).get("status") == "validated"
    )
    independent_mismatch_count = sum(
        1 for item in candidates
        if ((item.get("quote") or {}).get("independent_quote_consensus") or {}).get("status") == "mismatch"
    )
    live_quote_validated_count = sum(
        1 for item in candidates
        if ((item.get("quote") or {}).get("realtime_quote_consensus") or {}).get("live_fresh")
    )
    live_quote_stale_count = sum(
        1 for item in candidates
        if (
            ((item.get("quote") or {}).get("realtime_quote_consensus") or {}).get("status") == "validated"
            and not ((item.get("quote") or {}).get("realtime_quote_consensus") or {}).get("live_fresh")
        )
    )
    universe_live_ready = bool(
        universe_live_state_trade_grade(
            str(universe_realtime_consensus.get("state") or ""),
            int(universe_realtime_consensus.get("mismatch_count") or 0),
            int(universe_realtime_consensus.get("evaluated_count") or 0),
        )
        and clean_number(universe_realtime_consensus.get("live_coverage_ratio")) is not None
        and (clean_number(universe_realtime_consensus.get("live_coverage_ratio")) or 0) >= UNIVERSE_REALTIME_MIN_COVERAGE
        and not (independent_quote_status.get("errors") or [])
    )
    if market_status.get("data_quality") in ("fresh", "delayed", "partial", "mock") and candidates:
        data_quality = "fresh" if (
            (market_status.get("data_quality") in ("fresh", "mock") or universe_live_ready)
            and not kline_errors
            and kline_fallback_count == 0
        ) else "partial"
    freshness = assess_market_freshness(market_status)
    market_status["freshness"] = freshness
    report_live_freshness = report_live_quote_freshness(str(universe_realtime_consensus.get("latest_quote_time") or ""))
    signal_permission = build_signal_permission(
        data_quality,
        market_status,
        freshness,
        kline_fallback_count,
        kline_errors,
        quote_kline_mismatch_count,
        independent_validated_count,
        independent_mismatch_count,
        live_quote_validated_count,
        live_quote_stale_count,
        len(candidates),
        int(universe_realtime_consensus.get("evaluated_count") or 0),
        int(universe_realtime_consensus.get("live_validated_count") or 0),
        int(universe_realtime_consensus.get("close_validated_count") or 0),
        int(universe_realtime_consensus.get("refreshed_count") or 0),
        int(universe_realtime_consensus.get("mismatch_count") or 0),
        str(universe_realtime_consensus.get("state") or ""),
        report_live_freshness,
        independent_quote_status.get("errors") or [],
    )
    data_readiness = build_data_readiness(
        data_quality,
        market_status,
        freshness,
        signal_permission,
        kline_fallback_count,
        kline_errors,
        quote_kline_mismatch_count,
        independent_validated_count,
        independent_mismatch_count,
        live_quote_validated_count,
        live_quote_stale_count,
        len(candidates),
        int(universe_realtime_consensus.get("evaluated_count") or 0),
        int(universe_realtime_consensus.get("live_validated_count") or 0),
        int(universe_realtime_consensus.get("close_validated_count") or 0),
        int(universe_realtime_consensus.get("refreshed_count") or 0),
        int(universe_realtime_consensus.get("mismatch_count") or 0),
        str(universe_realtime_consensus.get("state") or ""),
        report_live_freshness,
        independent_quote_status.get("errors") or [],
    )
    apply_signal_permission(candidates, signal_permission)
    ranked = sorted(candidates, key=lambda item: (item["status"] != "mining_hit", -item["score"]))
    hits = [item for item in ranked if item["status"] == "mining_hit"][:result_limit]
    watch = [item for item in ranked if item["status"] in ("watch_only", "watch_only_data_quality")][:result_limit]
    blocked = [item for item in ranked if item["status"].startswith("blocked")][:result_limit]
    gate = trade_grade_gate(require_trade_grade, signal_permission, data_readiness)
    result = {
        "strategy": MIMIWFTT_STRATEGY,
        "label": STRATEGIES[MIMIWFTT_STRATEGY]["label"],
        "input_params": input_params,
        "cache_key": strategy_cache_key(input_params),
        "generated_at": now_text(),
        "execution_mode": "trade_grade_required" if require_trade_grade else "research_mode",
        "require_trade_grade": bool(require_trade_grade),
        "data_quality": data_quality,
        "market_data_trade_grade": signal_permission["market_data_trade_grade"],
        "market_data_close_grade": signal_permission["market_data_close_grade"],
        "market_data_live_quote_grade": signal_permission["market_data_live_quote_grade"],
        "market_data_trade_grade_source": signal_permission["market_data_trade_grade_source"],
        "eastmoney_realtime_trade_grade": signal_permission["eastmoney_realtime_trade_grade"],
        "independent_universe_live_grade": signal_permission["independent_universe_live_grade"],
        "independent_shortlist_live_grade": signal_permission["independent_shortlist_live_grade"],
        "signal_scope": signal_permission["signal_scope"],
        "signal_permission_reasons": signal_permission["reasons"],
        "data_readiness": data_readiness,
        "trade_grade_gate": gate,
        "market_status": market_status,
        "independent_quote_status": independent_quote_status,
        "universe_realtime_consensus": universe_realtime_consensus,
        "report_live_freshness": report_live_freshness,
        "independent_quote_consensus": {
            "validated_count": independent_validated_count,
            "mismatch_count": independent_mismatch_count,
            "evaluated_count": len(candidates),
            "weak_count": sum(
                1 for item in candidates
                if ((item.get("quote") or {}).get("independent_quote_consensus") or {}).get("status") == "weak"
            ),
            "missing_count": sum(
                1 for item in candidates
                if ((item.get("quote") or {}).get("independent_quote_consensus") or {}).get("status") in ("missing", "missing_quote")
            ),
        },
        "realtime_quote_consensus": {
            "live_validated_count": live_quote_validated_count,
            "stale_validated_count": live_quote_stale_count,
            "evaluated_count": len(candidates),
            "refreshed_count": sum(1 for item in candidates if (item.get("quote") or {}).get("realtime_quote_refreshed")),
            "mismatch_count": sum(
                1 for item in candidates
                if ((item.get("quote") or {}).get("realtime_quote_consensus") or {}).get("status") == "mismatch"
            ),
            "missing_count": sum(
                1 for item in candidates
                if ((item.get("quote") or {}).get("realtime_quote_consensus") or {}).get("status") in ("missing", "weak")
            ),
        },
        "kline_errors": kline_errors[:20],
        "kline_status": {
            "providers": sorted({str(meta.get("provider")) for meta in kline_metas if meta.get("provider")}),
            "fallback_count": kline_fallback_count,
            "quote_merged_count": sum(1 for meta in kline_metas if meta.get("quote_merged")),
            "quote_kline_mismatch_count": quote_kline_mismatch_count,
            "quote_kline_validations": [meta.get("quote_kline_validation") for meta in kline_metas if meta.get("quote_kline_validation")][:20],
            "eastmoney_errors": list(dict.fromkeys(
                str(meta.get("eastmoney_error")) for meta in kline_metas if meta.get("eastmoney_error")
            ))[:20],
        },
        "universe": universe,
        "prefilter_rule": "requires Sina/Tencent validated realtime consensus before prefiltering" if require_realtime_prefilter else "mock market prefilter",
        "prefilter_count": len(prefiltered),
        "evaluated_count": len(candidates),
        "hit_count": len(hits),
        "watch_count": len(watch),
        "hits": hits,
        "watch_only": watch,
        "blocked": blocked,
        "all_candidates": ranked[:result_limit],
        "boundary": STRATEGIES[MIMIWFTT_STRATEGY]["boundary"],
        "elapsed_seconds": round(time.time() - started, 3),
    }
    result["candidate_exposure"] = candidate_exposure_policy(result)
    return apply_required_trade_grade_gate(result)


def mine_strategy(strategy: str = MIMIWFTT_STRATEGY, **kwargs: Any) -> dict[str, Any]:
    if strategy != MIMIWFTT_STRATEGY:
        raise StrategyMinerError(f"Unsupported strategy: {strategy}")
    return mine_mimiwftt_strategy(**kwargs)


def strategy_data_preflight(
    strategy: str = MIMIWFTT_STRATEGY,
    universe: str = "mainboard",
    symbols: list[str] | None = None,
    page_size: int = 20,
    sort: str = "amount",
) -> dict[str, Any]:
    if strategy != MIMIWFTT_STRATEGY:
        raise StrategyMinerError(f"Unsupported strategy: {strategy}")

    started = time.time()
    normalized_symbols = sorted({
        normalized
        for symbol in symbols or []
        if (normalized := harness.normalize_symbol(symbol))
    })
    snapshot_rows: list[dict[str, Any]] = []
    snapshot_status: dict[str, Any]
    try:
        snapshot_rows, snapshot_status = fetch_eastmoney_market_snapshot(
            universe=universe,
            page_size=page_size,
            max_pages=1,
            sort=sort,
            symbols=normalized_symbols or None,
        )
    except Exception as exc:
        snapshot_status = {
            "provider": "eastmoney_clist",
            "universe": universe,
            "sort": sort,
            "quote_count": 0,
            "total": 0,
            "data_quality": "blocked",
            "latest_quote_time": "",
            "host_tiers": [],
            "errors": [f"{type(exc).__name__}: {exc}"],
            "fetched_at": now_text(),
        }

    freshness = assess_market_freshness(snapshot_status)
    row_symbols = [str(row.get("symbol") or "") for row in snapshot_rows if row.get("symbol")]
    probe_symbols = (normalized_symbols or row_symbols or ["002463", "600522", "603986"])[:5]

    snapshot_quality = str(snapshot_status.get("data_quality") or "")
    if snapshot_rows and snapshot_quality == "fresh":
        snapshot_check_status = "pass"
    elif snapshot_rows:
        snapshot_check_status = "soft"
    else:
        snapshot_check_status = "block"
    checks: list[dict[str, Any]] = [{
        "name": "eastmoney_market_snapshot",
        "status": snapshot_check_status,
        "provider": snapshot_status.get("provider"),
        "data_quality": snapshot_status.get("data_quality"),
        "latest_quote_time": snapshot_status.get("latest_quote_time") or "",
        "observed": {
            "quote_count": snapshot_status.get("quote_count"),
            "total": snapshot_status.get("total"),
            "host_tiers": snapshot_status.get("host_tiers") or [],
        },
        "required": "non-delayed Eastmoney market snapshot",
        "errors": snapshot_status.get("errors") or [],
    }]

    freshness_status = "pass" if freshness.get("market_data_trade_grade") else "soft" if freshness.get("close_fresh") else "block"
    checks.append({
        "name": "market_freshness",
        "status": freshness_status,
        "observed": {
            "session": freshness.get("session"),
            "quote_age_seconds": freshness.get("quote_age_seconds"),
            "realtime_source": freshness.get("realtime_source"),
            "close_fresh": freshness.get("close_fresh"),
        },
        "required": "live session, non-delayed source, quote age <= 180s",
        "errors": [],
    })

    independent_quotes: dict[str, dict[str, dict[str, Any]]] = {}
    independent_status: dict[str, Any] = {}
    independent_results: list[dict[str, Any]] = []
    quote_by_symbol = {
        str(row.get("symbol") or ""): row
        for row in snapshot_rows
        if row.get("symbol")
    }
    try:
        independent_quotes, independent_status = fetch_independent_quotes(probe_symbols)
        for symbol in probe_symbols:
            quote = quote_by_symbol.get(symbol)
            if not quote:
                for provider_quotes in independent_quotes.values():
                    if provider_quotes.get(symbol):
                        quote = {"symbol": symbol, "price": provider_quotes[symbol].get("price")}
                        break
            independent_results.append(realtime_quote_consensus(quote or {"symbol": symbol}, independent_quotes))
    except Exception as exc:
        independent_status = {
            "providers": [],
            "provider_count": 0,
            "errors": [f"{type(exc).__name__}: {exc}"],
        }
    independent_validated = sum(1 for item in independent_results if item.get("status") == "validated")
    independent_mismatch = sum(1 for item in independent_results if item.get("status") == "mismatch")
    if probe_symbols and independent_validated == len(probe_symbols) and independent_mismatch == 0:
        independent_check_status = "pass"
    elif independent_status.get("provider_count"):
        independent_check_status = "soft"
    else:
        independent_check_status = "block"
    checks.append({
        "name": "independent_quotes",
        "status": independent_check_status,
        "provider_count": independent_status.get("provider_count", 0),
        "observed": {
            "probe_count": len(probe_symbols),
            "validated": independent_validated,
            "mismatch": independent_mismatch,
            "providers": independent_status.get("providers") or [],
        },
        "required": "Sina and Tencent quotes agree for all probe symbols",
        "errors": independent_status.get("errors") or [],
    })

    kline_symbol = probe_symbols[0] if probe_symbols else ""
    eastmoney_kline_status = "block"
    eastmoney_kline_meta: dict[str, Any] = {}
    eastmoney_kline_error = ""
    eastmoney_kline_days = 0
    if kline_symbol:
        try:
            eastmoney_kline_rows, eastmoney_kline_meta = fetch_eastmoney_klines(kline_symbol, days=260)
            eastmoney_kline_days = len(eastmoney_kline_rows)
            eastmoney_kline_status = "pass" if eastmoney_kline_days >= 250 else "soft"
        except Exception as exc:
            eastmoney_kline_error = f"{type(exc).__name__}: {exc}"
    checks.append({
        "name": "eastmoney_kline_direct",
        "status": eastmoney_kline_status,
        "provider": eastmoney_kline_meta.get("provider") or "eastmoney_kline",
        "symbol": kline_symbol,
        "days": eastmoney_kline_days,
        "required": "Eastmoney forward-adjusted daily K-line, >=250 rows",
        "errors": [eastmoney_kline_error] if eastmoney_kline_error else [],
    })

    tencent_kline_status = "skipped"
    tencent_kline_meta: dict[str, Any] = {}
    tencent_kline_error = ""
    tencent_kline_days = 0
    if kline_symbol and eastmoney_kline_status != "pass":
        try:
            tencent_rows, tencent_kline_meta = fetch_tencent_klines(kline_symbol, days=260)
            tencent_kline_days = len(tencent_rows)
            tencent_kline_status = "pass" if tencent_kline_days >= 250 else "soft"
        except Exception as exc:
            tencent_kline_status = "block"
            tencent_kline_error = f"{type(exc).__name__}: {exc}"
    checks.append({
        "name": "tencent_kline_alternative",
        "status": tencent_kline_status,
        "provider": tencent_kline_meta.get("provider") or "tencent_qfq_kline",
        "symbol": kline_symbol,
        "days": tencent_kline_days,
        "required": "Tencent qfq daily K-line, >=250 rows, used only when Eastmoney direct route is unavailable",
        "errors": [tencent_kline_error] if tencent_kline_error else [],
    })

    baostock_status = "skipped"
    baostock_meta: dict[str, Any] = {}
    baostock_error = ""
    baostock_days = 0
    if kline_symbol and eastmoney_kline_status != "pass" and tencent_kline_status != "pass":
        try:
            baostock_rows, baostock_meta = fetch_baostock_klines(kline_symbol, days=260)
            baostock_days = len(baostock_rows)
            baostock_status = "pass" if baostock_days >= 250 else "soft"
        except Exception as exc:
            baostock_status = "block"
            baostock_error = f"{type(exc).__name__}: {exc}"
    checks.append({
        "name": "baostock_kline_fallback",
        "status": baostock_status,
        "provider": baostock_meta.get("provider") or "baostock_qfq",
        "symbol": kline_symbol,
        "days": baostock_days,
        "required": "fallback only when Eastmoney K-line direct route is unavailable",
        "errors": [baostock_error] if baostock_error else [],
    })

    trade_grade_ready = bool(
        snapshot_check_status == "pass"
        and freshness.get("market_data_trade_grade")
        and independent_check_status == "pass"
        and (eastmoney_kline_status == "pass" or tencent_kline_status == "pass")
    )
    direct_kline_ready = eastmoney_kline_status == "pass"
    alternative_kline_ready = tencent_kline_status == "pass"
    fallback_kline_ready = baostock_status == "pass"
    close_grade_possible = bool(
        snapshot_rows
        and freshness.get("close_fresh")
        and independent_check_status == "pass"
        and (direct_kline_ready or alternative_kline_ready or fallback_kline_ready)
    )
    if trade_grade_ready:
        state = "trade_grade_ready"
    elif close_grade_possible and (eastmoney_kline_status == "pass" or tencent_kline_status == "pass"):
        state = "close_grade_ready"
    elif close_grade_possible or baostock_status in ("pass", "soft") or snapshot_check_status == "soft":
        state = "fallback_only"
    else:
        state = "blocked"

    next_fix: list[str] = []
    if snapshot_check_status != "pass":
        next_fix.append("修复或复核东方财富非延迟行情路由；延迟/部分行情不能升级为交易级截面。")
    if not freshness.get("market_data_trade_grade"):
        next_fix.append("盘中交易级要求非延迟东财源且报价年龄不超过180秒；盘后收盘级需要次日盘中重跑。")
    if independent_check_status != "pass":
        next_fix.append("修复独立报价源校验；Sina/Tencent 对探针标的必须价格一致。")
    if eastmoney_kline_status != "pass":
        next_fix.append("修复东方财富历史K线路由；腾讯K线可作为已校验二级路由，但仍需继续跟踪东财恢复。")
    if eastmoney_kline_status != "pass" and tencent_kline_status != "pass" and baostock_status not in ("pass", "soft"):
        next_fix.append("安装或修复 baostock 兜底，否则长期均线/区间位置无法计算。")
    if not next_fix:
        next_fix.append("数据源预检通过；候选仍需公告/财报证据、建仓卡和 pre-trade-check。")

    return {
        "strategy": strategy,
        "label": STRATEGIES[strategy]["label"],
        "generated_at": now_text(),
        "universe": universe,
        "sort": sort,
        "page_size": page_size,
        "probe_symbols": probe_symbols,
        "state": state,
        "trade_grade_ready": trade_grade_ready,
        "close_grade_possible": close_grade_possible,
        "checks": checks,
        "market_status": snapshot_status,
        "market_freshness": freshness,
        "next_fix": next_fix,
        "boundary": "预检只判断数据源可用性；不生成交易许可或买入建议。",
        "elapsed_seconds": round(time.time() - started, 3),
    }


def write_latest_report(result: dict[str, Any], root: Path = ROOT) -> dict[str, Any]:
    report_dir = root / "research_system" / "reports"
    report_dir.mkdir(parents=True, exist_ok=True)
    latest = report_dir / "strategy_mining_latest.json"
    stamp = china_now().strftime("%Y%m%d_%H%M%S")
    archived = report_dir / f"strategy_mining_{result.get('strategy', 'unknown')}_{stamp}.json"
    text = json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True)
    latest.write_text(text + "\n", encoding="utf-8")
    archived.write_text(text + "\n", encoding="utf-8")
    return {"latest": str(latest), "archived": str(archived)}


def read_latest_report(root: Path = ROOT) -> dict[str, Any] | None:
    latest = root / "research_system" / "reports" / "strategy_mining_latest.json"
    if not latest.exists():
        return None
    try:
        data = json.loads(latest.read_text(encoding="utf-8"))
    except Exception:
        return None
    return data if isinstance(data, dict) else None


def report_age_seconds(report: dict[str, Any], now: datetime | None = None) -> int | None:
    generated = parse_datetime_text(report.get("generated_at"))
    if not generated:
        return None
    return round((normalize_china_time(now) - generated).total_seconds())


def latest_report_for_params(
    params: dict[str, Any],
    root: Path = ROOT,
    max_age_seconds: int | None = None,
) -> dict[str, Any] | None:
    report = read_latest_report(root)
    if not report:
        return None
    if report.get("cache_key") != strategy_cache_key(params):
        return None
    age = report_age_seconds(report)
    if max_age_seconds is not None and (age is None or age < 0 or age > max_age_seconds):
        return None
    cached = json.loads(json.dumps(report, ensure_ascii=False))
    cached["cache_status"] = {
        "used": True,
        "age_seconds": age,
        "max_age_seconds": max_age_seconds,
        "source": str(root / "research_system" / "reports" / "strategy_mining_latest.json"),
        "rule": "explicit latest-report reuse only; realtime runs refresh external market data",
        "disables_trade_signal": True,
    }
    exposure = cached.get("candidate_exposure")
    if isinstance(exposure, dict):
        exposure["trade_signal_eligible"] = False
        exposure["manual_plan_candidate_eligible"] = False
        exposure["direct_order_eligible"] = False
        if exposure.get("visible_candidate_scope") == "trade_grade_visible":
            exposure["visible_candidate_scope"] = "cached_trade_grade_review"
        warnings = list(exposure.get("warnings") or [])
        cache_warning = "复用历史报告仅供复查，不形成实时交易信号；需要实时信号必须重新运行挖掘。"
        if cache_warning not in warnings:
            warnings.insert(0, cache_warning)
        exposure["warnings"] = warnings
    return cached
