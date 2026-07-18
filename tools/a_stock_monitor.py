"""Timed signal monitoring for A_Stock advice.

The monitor turns reviewed advice into conservative watch signals. It does not
place orders and does not convert natural-language advice into automatic trades.
"""

from __future__ import annotations

import json
import hashlib
import os
import plistlib
import re
import statistics
import subprocess
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from tools import a_stock_harness as harness

ROOT = Path(__file__).resolve().parents[1]
MONITOR_DIR_NAME = "monitor"
DEFAULT_INTERVAL_SECONDS = 60
SOURCE_PRIORITY = {"plan": 0, "t": 1, "short": 2}
LAUNCH_AGENT_PREFIX = "com.franciscoqi.astock.monitor"
OPERATIONAL_RESEARCH_ONLY = harness.OPERATIONAL_RESEARCH_ONLY
OFFENSIVE_SIGNAL_TYPES = {
    "buy_watch",
    "holding_t_buy_watch",
    "late_session_capital_inflow_watch",
    "positive_t_buy_watch",
    "pullback_stabilization_buy_watch",
    "reverse_t_buyback_watch",
    "right_side_buy_watch",
}
SECTOR_ALIAS_PATH = ROOT / "config" / "right_side_sector_aliases.json"
RIGHT_SIDE_FACTOR_THRESHOLDS = {
    "sector_strength_pass_offensive": 60,
    "sector_strength_strong": 70,
    "stock_rs_pass": 55,
    "stock_rs_strong": 65,
    "tbuy_sector_min_normal": 55,
    "tbuy_stockrs_min_normal": 55,
    "tbuy_sector_min_under_retreat": 70,
    "tbuy_stockrs_min_under_retreat": 65,
    "capital_retreat_flag_score": 65,
    "capital_retreat_min_components": 3,
    "sector_strength_min_components": 3,
    "stock_rs_min_components": 4,
    "staleness_window_trading_days": 2,
    "min_sector_cross_section_n": 20,
    "min_stop_loss_reasons_floor": 4,
    "min_stop_loss_reasons_high_position": 5,
    "sell_location_retest_buffer_pct": 0.3,
    "near_session_high_band_pct": 0.3,
    "not_expanding_5m_max_gain_pct": 0.15,
    "volume_fade_max_5m_ratio": 0.8,
}
RIGHT_SIDE_FACTOR_KEYS = (
    "capital_flow_main_net_inflow",
    "market_xsec_amount_sector_score",
    "market_xsec_flow_price_confirm_score",
    "market_xsec_main_net_inflow_sector_score",
    "market_xsec_pct_change_score",
    "market_xsec_pct_change_sector_score",
    "market_xsec_volume_ratio_sector_score",
)
MARKET_SCOPE_MIN_INTERVAL_SECONDS = 300
MARKET_SCOPE_PAGE_SIZE = 200
MARKET_SCOPE_MAX_PAGES = 0
MARKET_SCOPE_BUCKET_MINUTES = 15
MARKET_SCOPE_SOURCE_STATUS = "monitor_market_scope"
MARKET_SCOPE_RULE_SOURCE_KIND = "market_scope"
MARKET_SCOPE_OVERALL_RULE_ID = 1
MARKET_SCOPE_SECTOR_RULE_ID = 2
MARKET_SCOPE_RISK_ON_STRONG_BREADTH = 0.58
MARKET_SCOPE_RISK_ON_CONFIRM_SAMPLES = 2

ADVICE_SOURCES = (
    ("plan", "daily_action_plans", "明日计划"),
    ("t", "t_strategy_actions", "做T建议"),
    ("short", "short_term_candidates", "短线候选"),
)


class MonitorError(RuntimeError):
    """Raised for expected monitor failures."""


def account_slug(account_name: str = harness.DEFAULT_ACCOUNT_NAME) -> str:
    scoped_account = harness.normalize_account_name(account_name)
    if scoped_account == harness.DEFAULT_ACCOUNT_NAME:
        return ""
    aliases = {
        "方正": "fangzheng",
    }
    slug = aliases.get(scoped_account)
    if not slug:
        slug = re.sub(r"[^A-Za-z0-9]+", "-", scoped_account).strip("-").lower()
    if not slug:
        slug = f"acct-{hashlib.sha1(scoped_account.encode('utf-8')).hexdigest()[:8]}"
    return slug[:40]


def monitor_file_key(target_date: str, account_name: str = harness.DEFAULT_ACCOUNT_NAME) -> str:
    target_date = harness.ensure_date(target_date)
    slug = account_slug(account_name)
    return target_date if not slug else f"{target_date}_{slug}"


def launch_label(target_date: str, account_name: str = harness.DEFAULT_ACCOUNT_NAME) -> str:
    target_date = harness.ensure_date(target_date)
    slug = account_slug(account_name)
    return f"{LAUNCH_AGENT_PREFIX}.{target_date}" if not slug else f"{LAUNCH_AGENT_PREFIX}.{target_date}.{slug}"


def log_dir(root: Path = ROOT) -> Path:
    path = root / "logs"
    path.mkdir(parents=True, exist_ok=True)
    return path


def app_support_dir() -> Path:
    override = os.environ.get("A_STOCK_APP_SUPPORT_DIR")
    path = Path(override) if override else Path.home() / "Library" / "Application Support" / "A_Stock"
    path.mkdir(parents=True, exist_ok=True)
    return path


def app_support_log_dir() -> Path:
    path = app_support_dir() / "logs"
    path.mkdir(parents=True, exist_ok=True)
    return path


def atomic_write_bytes(path: Path, payload: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{time.time_ns()}.tmp")
    try:
        temporary.write_bytes(payload)
        os.replace(temporary, path)
    finally:
        if temporary.exists():
            temporary.unlink()


def atomic_write_text(path: Path, payload: str, encoding: str = "utf-8") -> None:
    atomic_write_bytes(path, payload.encode(encoding))


def read_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip()
    return values


def is_placeholder_webhook(value: str | None) -> bool:
    if not value:
        return True
    return "replace/me" in value or value.endswith("/...")


def discord_config_status(root: Path = ROOT) -> dict[str, Any]:
    candidates: list[tuple[str, str]] = []
    if os.environ.get("DISCORD_WEBHOOK_URL"):
        candidates.append(("environment", os.environ["DISCORD_WEBHOOK_URL"]))
    for path in (root / "config" / "monitor.env", app_support_dir() / "monitor.env"):
        value = read_env_file(path).get("DISCORD_WEBHOOK_URL")
        if value:
            candidates.append((str(path), value))
    if not candidates:
        return {"configured": False, "source": "", "reason": "missing"}
    for source, value in candidates:
        if not is_placeholder_webhook(value):
            return {"configured": True, "source": source, "reason": "ok"}
    return {"configured": False, "source": candidates[0][0], "reason": "placeholder"}


def count_rules_file(path: Path) -> int | None:
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return None
    rules = data.get("rules", [])
    return len(rules) if isinstance(rules, list) else None


def local_quote_files_status(target_date: str, root: Path = ROOT) -> list[dict[str, Any]]:
    status = []
    for path in quote_file_candidates(target_date, root):
        item: dict[str, Any] = {"path": str(path), "exists": path.exists(), "quotes": None, "error": ""}
        if path.exists():
            try:
                item["quotes"] = len(load_mock_quotes(path))
            except Exception as exc:
                item["error"] = str(exc)
        status.append(item)
    return status


def tail_text(path: Path, lines: int = 6) -> list[str]:
    if not path.exists():
        return []
    return path.read_text(encoding="utf-8", errors="replace").splitlines()[-lines:]


def load_env_file(root: Path = ROOT) -> None:
    env_path = root / "config" / "monitor.env"
    if not env_path.exists():
        return
    for raw in env_path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


def load_app_support_env_file() -> None:
    env_path = app_support_dir() / "monitor.env"
    if not env_path.exists():
        return
    for raw in env_path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


def trading_window_status(target_date: str, now: datetime | None = None) -> dict[str, Any]:
    target_date = harness.ensure_date(target_date)
    current = now or datetime.now()
    current_date = current.strftime("%Y-%m-%d")
    current_time = current.strftime("%H:%M")
    if current_date != target_date:
        return {"active": False, "reason": f"today is {current_date}, target day is {target_date}"}
    if current.weekday() >= 5:
        return {"active": False, "reason": "weekend"}
    windows = (("09:15", "11:30"), ("13:00", "15:05"))
    for start, end in windows:
        if start <= current_time <= end:
            return {"active": True, "reason": f"in trading window {start}-{end}"}
    return {"active": False, "reason": f"outside trading windows at {current_time}"}


def json_loads(value: Any, fallback: Any) -> Any:
    if value in ("", None):
        return fallback
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return fallback
    return value


def row_json(row: dict[str, Any]) -> dict[str, Any]:
    data = dict(row)
    fields = json_loads(data.get("fields_json"), {})
    data["fields_json"] = fields if isinstance(fields, dict) else {}
    return data


def parse_day(value: Any) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        return datetime.strptime(text[:10], "%Y-%m-%d")
    except ValueError:
        return None


def parse_timestamp(value: Any) -> datetime | None:
    text = str(value or "").strip()
    if not text:
        return None
    candidates = (text[:19].replace("T", " "), text[:10])
    for candidate, fmt in ((candidates[0], "%Y-%m-%d %H:%M:%S"), (candidates[1], "%Y-%m-%d")):
        try:
            return datetime.strptime(candidate, fmt)
        except ValueError:
            continue
    return None


def trading_days_between(start_day: str, end_day: str) -> int:
    start = parse_day(start_day)
    end = parse_day(end_day)
    if start is None or end is None or start > end:
        return 999
    days = 0
    current = start
    while current.date() < end.date():
        current += timedelta(days=1)
        if current.weekday() < 5:
            days += 1
    return days


def is_fresh_trading_day(source_day: str | None, evaluation_day: str) -> bool:
    if not source_day:
        return False
    return trading_days_between(source_day, evaluation_day) <= int(RIGHT_SIDE_FACTOR_THRESHOLDS["staleness_window_trading_days"])


def load_sector_aliases(root: Path = ROOT) -> dict[str, Any]:
    path = root / "config" / "right_side_sector_aliases.json"
    if not path.exists():
        return {"version": "", "bucket_aliases": [], "symbol_overrides": {}}
    data = json.loads(path.read_text(encoding="utf-8"))
    return data if isinstance(data, dict) else {"version": "", "bucket_aliases": [], "symbol_overrides": {}}


def average_rank_percentiles(values: dict[str, float]) -> dict[str, float]:
    if len(values) <= 1:
        return {}
    ordered = sorted(values.items(), key=lambda item: item[1], reverse=True)
    result: dict[str, float] = {}
    index = 0
    n = len(ordered)
    while index < n:
        end = index
        while end + 1 < n and ordered[end + 1][1] == ordered[index][1]:
            end += 1
        average_rank = ((index + 1) + (end + 1)) / 2
        percentile = (n - average_rank) / (n - 1) * 100
        for key, _ in ordered[index:end + 1]:
            result[key] = percentile
        index = end + 1
    return result


def component_item(
    value: Any,
    score: Any,
    source_key: str,
    data_date: str | None,
    captured_at: str | None = None,
    source_status: str | None = None,
    used: bool = True,
    omitted_reason: str = "",
) -> dict[str, Any]:
    return {
        "value": value,
        "score": score,
        "source_key": source_key,
        "data_date": data_date or "",
        "captured_at": captured_at or "",
        "source_status": source_status or "",
        "used": used,
        "omitted_reason": omitted_reason,
    }


def factor_block_context(status: str, evidence_gap: str, evaluation_day: str) -> dict[str, Any]:
    return {
        "sector_context_status": status,
        "sector_name": "",
        "sector_strength_score": None,
        "sector_retreat_flag": False,
        "stock_relative_strength_score": None,
        "stock_rs_valid": False,
        "capital_retreat_score": 0,
        "capital_retreat_flag": False,
        "capital_retreat_observed_components": [],
        "offensive_gate_status": "blocked",
        "t_buy_gate_status": "blocked",
        "data_dates": {"evaluation_day": evaluation_day},
        "components": {},
        "missing_components": [evidence_gap],
        "evidence_gap": evidence_gap,
        "candidate_signal_only": True,
        "thresholds": RIGHT_SIDE_FACTOR_THRESHOLDS,
    }


def latest_sector_cross_section(
    conn: Any,
    evaluation_day: str,
    evaluation_ts: datetime,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    source_status = "akshare_ths_industry_fund_flow"
    eval_text = evaluation_ts.strftime("%Y-%m-%d %H:%M:%S")
    day_row = harness.one(
        conn,
        """
        SELECT MAX(target_day) AS target_day
        FROM industry_fund_flow_snapshots
        WHERE source_status = ? AND target_day <= ? AND captured_at <= ?
        """,
        (source_status, evaluation_day, eval_text),
    )
    target_day = day_row.get("target_day") if day_row else None
    if not target_day:
        return [], {"status": "missing_sector_snapshot", "source_status": source_status}
    captured_row = harness.one(
        conn,
        """
        SELECT MAX(captured_at) AS captured_at
        FROM industry_fund_flow_snapshots
        WHERE source_status = ? AND target_day = ? AND captured_at <= ?
        """,
        (source_status, target_day, eval_text),
    )
    captured_at = captured_row.get("captured_at") if captured_row else None
    if not captured_at:
        return [], {"status": "missing_sector_snapshot", "source_status": source_status, "target_day": target_day}
    rows = harness.rows(
        conn,
        """
        SELECT *
        FROM industry_fund_flow_snapshots
        WHERE source_status = ? AND target_day = ? AND captured_at = ?
        ORDER BY industry_key, id DESC
        """,
        (source_status, target_day, captured_at),
    )
    deduped: dict[str, dict[str, Any]] = {}
    for row in rows:
        key = str(row.get("industry_key") or row.get("industry_name") or "").strip()
        if key and key not in deduped:
            deduped[key] = row
    meta = {
        "status": "ok",
        "source_status": source_status,
        "target_day": target_day,
        "captured_at": captured_at,
        "fresh": is_fresh_trading_day(str(target_day), evaluation_day),
    }
    return list(deduped.values()), meta


def sector_percentiles(rows: list[dict[str, Any]]) -> dict[str, dict[str, float]]:
    fields = {
        "sector_return_pctile": "avg_pct_change",
        "sector_flow_pctile": "main_net_inflow",
        "sector_amount_pctile": "total_amount",
        "sector_positive_pctile": "positive_ratio",
    }
    result: dict[str, dict[str, float]] = {str(row.get("industry_name") or ""): {} for row in rows}
    for out_key, field in fields.items():
        values: dict[str, float] = {}
        name_by_key: dict[str, str] = {}
        for row in rows:
            name = str(row.get("industry_name") or "").strip()
            key = str(row.get("industry_key") or name)
            value = harness.as_number(row.get(field))
            if name and value is not None:
                values[key] = value
                name_by_key[key] = name
        for key, percentile in average_rank_percentiles(values).items():
            result.setdefault(name_by_key[key], {})[out_key] = percentile
    return result


def weighted_score(components: dict[str, float], weights: dict[str, float]) -> float | None:
    used = [(key, components[key], weight) for key, weight in weights.items() if key in components]
    total_weight = sum(weight for _, _, weight in used)
    if not used or total_weight <= 0:
        return None
    return sum(value * weight for _, value, weight in used) / total_weight


def resolve_rule_sector(rule: dict[str, Any], aliases: dict[str, Any], valid_industries: set[str]) -> tuple[str, str, str]:
    symbol = str(rule.get("symbol") or "").strip()
    overrides = aliases.get("symbol_overrides") if isinstance(aliases.get("symbol_overrides"), dict) else {}
    if symbol in overrides:
        sector = str(overrides[symbol] or "").strip()
        if sector in valid_industries:
            return sector, "ok", "symbol_override"
        return sector, "invalid_industry_alias", f"symbol_override:{sector}"
    plan = rule.get("right_side_plan") if isinstance(rule.get("right_side_plan"), dict) else {}
    bucket = str(plan.get("bucket") or rule.get("bucket") or rule.get("logic_summary") or "").strip()
    for item in aliases.get("bucket_aliases") or []:
        if not isinstance(item, dict):
            continue
        industry = str(item.get("industry_name") or "").strip()
        tokens = item.get("contains") if isinstance(item.get("contains"), list) else []
        if industry and any(str(token) and str(token) in bucket for token in tokens):
            if industry in valid_industries:
                return industry, "ok", "bucket_alias"
            return industry, "invalid_industry_alias", f"bucket_alias:{industry}"
    if bucket in valid_industries:
        return bucket, "ok", "exact_bucket"
    return "", "unmatched", "no_alias"


def previous_sector_score(
    conn: Any,
    sector_name: str,
    current_target_day: str,
    current_captured_at: str,
    evaluation_day: str,
) -> float | None:
    current_ts = parse_timestamp(current_captured_at)
    if current_ts is None:
        return None
    candidates = harness.rows(
        conn,
        """
        SELECT DISTINCT target_day, captured_at
        FROM industry_fund_flow_snapshots
        WHERE source_status = 'akshare_ths_industry_fund_flow' AND target_day < ?
        ORDER BY target_day DESC, captured_at DESC
        LIMIT 20
        """,
        (current_target_day,),
    )
    for candidate in candidates:
        captured_ts = parse_timestamp(candidate.get("captured_at"))
        if captured_ts is None:
            continue
        minutes = abs((captured_ts.hour * 60 + captured_ts.minute) - (current_ts.hour * 60 + current_ts.minute))
        if minutes > 90:
            continue
        rows = harness.rows(
            conn,
            """
            SELECT *
            FROM industry_fund_flow_snapshots
            WHERE source_status = 'akshare_ths_industry_fund_flow'
              AND target_day = ? AND captured_at = ?
            """,
            (candidate.get("target_day"), candidate.get("captured_at")),
        )
        score = sector_strength_from_rows(rows, sector_name, evaluation_day)[0]
        if score is not None:
            return score
    return None


def sector_strength_from_rows(
    rows: list[dict[str, Any]],
    sector_name: str,
    evaluation_day: str,
) -> tuple[float | None, dict[str, float], dict[str, Any] | None]:
    target = None
    for row in rows:
        if str(row.get("industry_name") or "") == sector_name:
            target = row
            break
    if target is None:
        return None, {}, None
    pctiles = sector_percentiles(rows).get(sector_name, {})
    weights = {
        "sector_return_pctile": 0.35,
        "sector_flow_pctile": 0.30,
        "sector_amount_pctile": 0.20,
        "sector_positive_pctile": 0.15,
    }
    score = weighted_score(pctiles, weights) if len(pctiles) >= int(RIGHT_SIDE_FACTOR_THRESHOLDS["sector_strength_min_components"]) else None
    return score, pctiles, target


def latest_factor_rows(
    conn: Any,
    symbol: str,
    evaluation_day: str,
    evaluation_ts: datetime,
) -> tuple[str | None, dict[str, dict[str, Any]], list[str]]:
    trading_day = harness.latest_complete_factor_snapshot_date(
        conn,
        requested_date=evaluation_day,
        symbol=symbol,
    )
    if not trading_day:
        return None, {}, ["factor_snapshot_missing"]
    rows = harness.rows(
        conn,
        """
        SELECT *
        FROM factor_snapshots
        WHERE symbol = ? AND trading_day = ? AND factor_key IN ({})
        ORDER BY factor_key, id DESC
        """.format(",".join("?" for _ in RIGHT_SIDE_FACTOR_KEYS)),
        (symbol, trading_day, *RIGHT_SIDE_FACTOR_KEYS),
    )
    by_key: dict[str, dict[str, Any]] = {}
    missing: list[str] = []
    for item in rows:
        key = str(item.get("factor_key") or "")
        if not key or key in by_key:
            continue
        snapshot = json_loads(item.get("source_snapshot_json"), {})
        quote_time = snapshot.get("quote_time") if isinstance(snapshot, dict) else None
        parsed_quote_time = parse_timestamp(quote_time)
        if parsed_quote_time is not None and parsed_quote_time > evaluation_ts:
            missing.append(f"{key}:future_quote_time")
            continue
        by_key[key] = item
    for key in RIGHT_SIDE_FACTOR_KEYS:
        if key not in by_key:
            missing.append(key)
    return str(trading_day), by_key, missing


def latest_market_sentiment(conn: Any, evaluation_day: str, evaluation_ts: datetime) -> tuple[dict[str, Any] | None, str]:
    eval_text = evaluation_ts.strftime("%Y-%m-%d %H:%M:%S")
    return (
        harness.one(
            conn,
            """
            SELECT *
            FROM market_sentiment_snapshots
            WHERE target_day <= ? AND captured_at <= ?
            ORDER BY target_day DESC, captured_at DESC, id DESC
            LIMIT 1
            """,
            (evaluation_day, eval_text),
        ),
        "",
    )


def build_right_side_factor_context(
    conn: Any,
    rule: dict[str, Any],
    evaluation_day: str,
    evaluation_ts: datetime,
    aliases: dict[str, Any],
) -> dict[str, Any]:
    rows, sector_meta = latest_sector_cross_section(conn, evaluation_day, evaluation_ts)
    if sector_meta.get("status") != "ok":
        return factor_block_context("missing_sector_snapshot", "missing_sector_snapshot", evaluation_day)
    min_n = int(RIGHT_SIDE_FACTOR_THRESHOLDS["min_sector_cross_section_n"])
    if len(rows) < min_n:
        return factor_block_context("low_confidence_small_n", f"sector_cross_section_n={len(rows)}", evaluation_day)
    valid_industries = {str(row.get("industry_name") or "") for row in rows}
    sector_name, sector_status, sector_source = resolve_rule_sector(rule, aliases, valid_industries)
    if sector_status != "ok":
        return factor_block_context(sector_status, f"{sector_status}:{sector_source}", evaluation_day)
    if not sector_meta.get("fresh"):
        return factor_block_context("stale_sector_snapshot", f"stale_sector_snapshot:{sector_meta.get('target_day')}", evaluation_day)

    sector_score, sector_components, sector_row = sector_strength_from_rows(rows, sector_name, evaluation_day)
    components: dict[str, Any] = {}
    missing_components: list[str] = []
    if sector_score is None or sector_row is None:
        return factor_block_context("sector_score_invalid", f"sector_score_invalid:{sector_name}", evaluation_day)
    for key, score in sector_components.items():
        source_field = {
            "sector_return_pctile": "avg_pct_change",
            "sector_flow_pctile": "main_net_inflow",
            "sector_amount_pctile": "total_amount",
            "sector_positive_pctile": "positive_ratio",
        }[key]
        components[key] = component_item(
            sector_row.get(source_field),
            round(score, 4),
            source_field,
            sector_meta.get("target_day"),
            sector_meta.get("captured_at"),
            sector_meta.get("source_status"),
        )

    retreat_groups = []
    if sector_score < 45:
        retreat_groups.append("score")
    avg_pct_change = harness.as_number(sector_row.get("avg_pct_change"))
    main_net_inflow = harness.as_number(sector_row.get("main_net_inflow"))
    positive_ratio = harness.as_number(sector_row.get("positive_ratio"))
    if avg_pct_change is not None and avg_pct_change < 0:
        retreat_groups.append("price")
    if (main_net_inflow is not None and main_net_inflow < 0) or sector_components.get("sector_flow_pctile", 100) < 35:
        retreat_groups.append("flow")
    if positive_ratio is not None and positive_ratio < 0.45:
        retreat_groups.append("breadth")
    previous_score = previous_sector_score(
        conn,
        sector_name,
        str(sector_meta.get("target_day") or ""),
        str(sector_meta.get("captured_at") or ""),
        evaluation_day,
    )
    if previous_score is not None and previous_score - sector_score >= 20:
        retreat_groups.append("deterioration")
    sector_retreat_flag = len(set(retreat_groups)) >= 2

    symbol = str(rule.get("symbol") or "")
    factor_day, factor_rows, factor_missing = latest_factor_rows(conn, symbol, evaluation_day, evaluation_ts)
    factor_fresh = is_fresh_trading_day(factor_day, evaluation_day)
    required = ("market_xsec_pct_change_sector_score", "market_xsec_pct_change_score")
    optional = (
        "market_xsec_amount_sector_score",
        "market_xsec_main_net_inflow_sector_score",
        "market_xsec_volume_ratio_sector_score",
        "market_xsec_flow_price_confirm_score",
    )
    factor_weights = {
        "market_xsec_pct_change_sector_score": 0.30,
        "market_xsec_pct_change_score": 0.20,
        "market_xsec_amount_sector_score": 0.15,
        "market_xsec_main_net_inflow_sector_score": 0.15,
        "market_xsec_volume_ratio_sector_score": 0.10,
        "market_xsec_flow_price_confirm_score": 0.10,
    }
    stock_components: dict[str, float] = {}
    if factor_fresh:
        for key in (*required, *optional):
            item = factor_rows.get(key)
            score = harness.as_number(item.get("factor_score")) if item else None
            if score is not None:
                stock_components[key] = score
                components[key] = component_item(
                    item.get("factor_value"),
                    score,
                    key,
                    factor_day,
                    source_status=item.get("source_status"),
                )
    stock_rs_valid = all(key in stock_components for key in required) and len(stock_components) >= int(RIGHT_SIDE_FACTOR_THRESHOLDS["stock_rs_min_components"])
    stock_rs_score = weighted_score(stock_components, factor_weights) if stock_rs_valid else None
    if not factor_fresh:
        missing_components.append(f"stale_factor_snapshot:{factor_day}")
    missing_components.extend(f"missing_factor:{key}" for key in factor_missing if key in required and key not in stock_components)

    capital_score = 0
    observed_capital_components: list[str] = []
    stock_flow_score = None
    for key in ("capital_flow_main_net_inflow", "market_xsec_main_net_inflow_sector_score"):
        item = factor_rows.get(key)
        score = harness.as_number(item.get("factor_score")) if item else None
        if score is not None:
            stock_flow_score = score if stock_flow_score is None else min(stock_flow_score, score)
            components[key] = component_item(item.get("factor_value"), score, key, factor_day, source_status=item.get("source_status"))
    if stock_flow_score is not None:
        observed_capital_components.append("stock_flow_weak")
        if stock_flow_score < 40:
            capital_score += 25
    else:
        missing_components.append("stock_flow_weak")
    observed_capital_components.append("sector_flow_weak")
    if sector_components.get("sector_flow_pctile", 100) < 35 or (main_net_inflow is not None and main_net_inflow < 0):
        capital_score += 20

    sentiment = latest_market_sentiment(conn, evaluation_day, evaluation_ts)[0]
    sentiment_fresh = sentiment is not None and is_fresh_trading_day(str(sentiment.get("target_day") or ""), evaluation_day)
    if sentiment and sentiment_fresh:
        breadth = harness.as_number(sentiment.get("breadth_ratio"))
        uptrend = harness.as_number(sentiment.get("main_uptrend_confirmed"))
        components["market_context_weak"] = component_item(
            {"breadth_ratio": breadth, "main_uptrend_confirmed": uptrend},
            None,
            "market_sentiment_snapshots",
            sentiment.get("target_day"),
            sentiment.get("captured_at"),
            sentiment.get("source_status"),
        )
        observed_capital_components.append("market_context_weak")
        if (breadth is not None and breadth < 0.45) or uptrend == 0:
            capital_score += 15
    else:
        missing_components.append("market_context_weak")

    capital_flag = capital_score >= int(RIGHT_SIDE_FACTOR_THRESHOLDS["capital_retreat_flag_score"]) and len(set(observed_capital_components)) >= int(RIGHT_SIDE_FACTOR_THRESHOLDS["capital_retreat_min_components"])
    offensive_pass = (
        sector_score >= int(RIGHT_SIDE_FACTOR_THRESHOLDS["sector_strength_pass_offensive"])
        and stock_rs_score is not None
        and stock_rs_score >= int(RIGHT_SIDE_FACTOR_THRESHOLDS["stock_rs_pass"])
        and not sector_retreat_flag
        and not capital_flag
    )
    t_buy_pass = (
        stock_rs_score is not None
        and not capital_flag
        and (
            (
                not sector_retreat_flag
                and sector_score >= int(RIGHT_SIDE_FACTOR_THRESHOLDS["tbuy_sector_min_normal"])
                and stock_rs_score >= int(RIGHT_SIDE_FACTOR_THRESHOLDS["tbuy_stockrs_min_normal"])
            )
            or (
                sector_retreat_flag
                and sector_score >= int(RIGHT_SIDE_FACTOR_THRESHOLDS["tbuy_sector_min_under_retreat"])
                and stock_rs_score >= int(RIGHT_SIDE_FACTOR_THRESHOLDS["tbuy_stockrs_min_under_retreat"])
            )
        )
    )
    evidence_gap = "；".join(sorted(set(missing_components))) if missing_components else ""
    return {
        "sector_context_status": "ok",
        "sector_name": sector_name,
        "sector_source": sector_source,
        "sector_strength_score": round(sector_score, 4),
        "sector_retreat_flag": sector_retreat_flag,
        "sector_retreat_groups": sorted(set(retreat_groups)),
        "stock_relative_strength_score": None if stock_rs_score is None else round(stock_rs_score, 4),
        "stock_rs_valid": stock_rs_valid,
        "capital_retreat_score": capital_score,
        "capital_retreat_flag": capital_flag,
        "capital_retreat_observed_components": sorted(set(observed_capital_components)),
        "offensive_gate_status": "pass" if offensive_pass else "blocked",
        "t_buy_gate_status": "pass" if t_buy_pass else "blocked",
        "data_dates": {
            "evaluation_day": evaluation_day,
            "sector_target_day": sector_meta.get("target_day"),
            "sector_captured_at": sector_meta.get("captured_at"),
            "sector_source_status": sector_meta.get("source_status"),
            "factor_trading_day": factor_day or "",
            "sentiment_day": sentiment.get("target_day") if sentiment else "",
            "sentiment_captured_at": sentiment.get("captured_at") if sentiment else "",
        },
        "components": components,
        "missing_components": sorted(set(missing_components)),
        "evidence_gap": evidence_gap,
        "candidate_signal_only": True,
        "thresholds": RIGHT_SIDE_FACTOR_THRESHOLDS,
    }


def enrich_right_side_factor_contexts(
    conn: Any,
    rules: list[dict[str, Any]],
    target_date: str,
    evaluation_ts: datetime | None = None,
    root: Path = ROOT,
) -> None:
    aliases = load_sector_aliases(root)
    now = evaluation_ts or datetime.now()
    for rule in rules:
        if rule.get("technical_signal_strategy") != "right_side_v1":
            continue
        plan = rule.get("right_side_plan")
        if not isinstance(plan, dict):
            continue
        try:
            plan["factor_context"] = build_right_side_factor_context(conn, rule, target_date, now, aliases)
        except Exception as exc:
            plan["factor_context"] = factor_block_context("factor_context_error", f"factor_context_error:{exc}", target_date)


def market_prefix(symbol: str) -> str:
    symbol = symbol.strip()
    if symbol.startswith(("6", "9")):
        return "1"
    return "0"


def advice_url(kind: str, item_id: int) -> str:
    return f"/advice/{kind}/{item_id}?level=beginner"


def fetch_source_items(
    conn: Any,
    source_day: str,
    account_name: str = harness.DEFAULT_ACCOUNT_NAME,
) -> list[dict[str, Any]]:
    scoped_account = harness.normalize_account_name(account_name)
    items: list[dict[str, Any]] = []
    for kind, table, label in ADVICE_SOURCES:
        for row in harness.rows(
            conn,
            f"SELECT * FROM {table} WHERE trading_day = ? AND account_name = ? ORDER BY id",
            (source_day, scoped_account),
        ):
            item = row_json(row)
            symbol = str(item.get("symbol") or "").strip()
            if not symbol:
                continue
            fields = item["fields_json"]
            position = harness.one(
                conn,
                """
                SELECT * FROM positions
                WHERE trading_day = ? AND account_name = ? AND symbol = ?
                ORDER BY id DESC LIMIT 1
                """,
                (source_day, scoped_account, symbol),
            )
            rule_json = {
                "kind": kind,
                "account_name": scoped_account,
                "source_label": label,
                "source_day": source_day,
                "source_id": item.get("id"),
                "symbol": symbol,
                "name": item.get("name", ""),
                "action": item.get("action") or item.get("action_plan") or fields.get("trade_status") or "观察",
                "priority": item.get("priority") or fields.get("priority") or "",
                "risk_level": item.get("risk_level") or fields.get("risk_level") or fields.get("evidence_status") or "",
                "reason_category": fields.get("reason_category") or "",
                "logic_summary": fields.get("logic_summary") or item.get("trigger_condition") or item.get("selected_reason") or "",
                "tomorrow_watch": fields.get("tomorrow_watch") or "",
                "trigger_condition": item.get("trigger_condition") or fields.get("trigger_condition") or "",
                "price_or_indicator_range": item.get("price_or_indicator_range") or fields.get("price_or_indicator_range") or "",
                "position_limit": item.get("position_limit") or fields.get("position_limit") or "",
                "base_position_protection": item.get("base_position_protection") or fields.get("base_position_protection") or "",
                "invalidation": item.get("invalidation") or fields.get("invalidation") or "",
                "forbidden_conditions": item.get("forbidden_conditions") or fields.get("forbidden_conditions") or "",
                "evidence_gap": item.get("evidence_gap") or fields.get("evidence_gap") or "",
                "trade_sequence": fields.get("trade_sequence") or "",
                "trade_nodes": fields.get("trade_nodes") or [],
                "simulated_observations": fields.get("simulated_observations") or [],
                "decision_points": fields.get("decision_points") or [],
                "execution_steps": fields.get("execution_steps") or [],
                "reference_price": position.get("current_price") if position else None,
                "available_quantity": position.get("available_quantity") if position else None,
                "advice_url": advice_url(kind, int(item["id"])),
            }
            items.append({
                "target_day": "",
                "account_name": scoped_account,
                "source_day": source_day,
                "source_kind": kind,
                "source_table": table,
                "source_id": item.get("id"),
                "symbol": symbol,
                "name": item.get("name", ""),
                "action": rule_json["action"],
                "priority": rule_json["priority"],
                "reason_category": rule_json["reason_category"],
                "rule_json": rule_json,
            })
    return items


def ensure_monitor_tables(conn: Any) -> None:
    # Existing databases are upgraded idempotently by init-db, but this keeps
    # monitor commands usable if a user forgot to rerun init-db after pulling.
    conn.executescript((ROOT / "db" / "schema.sql").read_text(encoding="utf-8"))


def schedule_monitor(
    source_date: str,
    target_date: str,
    root: Path = ROOT,
    db_path: Path | None = None,
    account_name: str = harness.DEFAULT_ACCOUNT_NAME,
    materialize_day_dir: bool = True,
) -> dict[str, Any]:
    source_date = harness.ensure_date(source_date)
    target_date = harness.ensure_date(target_date)
    scoped_account = harness.normalize_account_name(account_name)
    db = harness.db_path_for(root, db_path)
    if not db.exists():
        raise MonitorError(f"Database does not exist: {db}; run init-db first")
    harness.init_db(root, db)

    monitor_dir: Path | None = None
    if materialize_day_dir:
        day_dir = harness.init_day(target_date, root)
        monitor_dir = day_dir / MONITOR_DIR_NAME
        monitor_dir.mkdir(parents=True, exist_ok=True)

    with harness.connect(db) as conn:
        ensure_monitor_tables(conn)
        if not harness.one(
            conn,
            "SELECT 1 FROM trading_days WHERE trading_day = ? AND account_name = ?",
            (source_date, scoped_account),
        ):
            raise MonitorError(f"Source trading day not found in database: {source_date} / {scoped_account}")
        rules = fetch_source_items(conn, source_date, scoped_account)
        conn.execute(
            "DELETE FROM monitor_rules WHERE target_day = ? AND account_name = ? AND source_day = ?",
            (target_date, scoped_account, source_date),
        )
        for item in rules:
            item["target_day"] = target_date
            item["rule_json"]["target_day"] = target_date
            conn.execute(
                """
                INSERT INTO monitor_rules
                  (target_day, account_name, source_day, source_kind, source_table, source_id,
                   symbol, name, action, priority, reason_category, status,
                   rule_json, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'active', ?, CURRENT_TIMESTAMP)
                ON CONFLICT(target_day, account_name, source_kind, source_id) DO UPDATE SET
                  symbol = excluded.symbol,
                  name = excluded.name,
                  action = excluded.action,
                  priority = excluded.priority,
                  reason_category = excluded.reason_category,
                  status = 'active',
                  rule_json = excluded.rule_json,
                  updated_at = CURRENT_TIMESTAMP
                """,
                (
                    target_date,
                    scoped_account,
                    source_date,
                    item["source_kind"],
                    item["source_table"],
                    item["source_id"],
                    item["symbol"],
                    item["name"],
                    item["action"],
                    item["priority"],
                    item["reason_category"],
                    harness.json_text(item["rule_json"]),
                ),
            )
        conn.commit()

    rules_path = ""
    if monitor_dir is not None:
        path = monitor_dir / "rules.json"
        path.write_text(json.dumps({
            "account_name": scoped_account,
            "source_date": source_date,
            "target_date": target_date,
            "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "rules": [item["rule_json"] for item in rules],
        }, ensure_ascii=False, indent=2), encoding="utf-8")
        rules_path = str(path)
    return {
        "target_day": target_date,
        "account_name": scoped_account,
        "source_day": source_date,
        "rules": len(rules),
        "rules_path": rules_path,
        "rules_file_written": bool(rules_path),
    }


def standalone_runtime_source() -> str:
    return '''#!/usr/bin/env python3
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import time
from datetime import datetime
from pathlib import Path
from urllib.request import Request, urlopen

APP_DIR = Path.home() / "Library" / "Application Support" / "A_Stock"
DEFAULT_ACCOUNT = __DEFAULT_ACCOUNT_REPR__


def account_slug(account: str) -> str:
    if account == DEFAULT_ACCOUNT:
        return ""
    aliases = {"方正": "fangzheng"}
    slug = aliases.get(account)
    if not slug:
        slug = re.sub(r"[^A-Za-z0-9]+", "-", account).strip("-").lower()
    return slug or hashlib.sha1(account.encode("utf-8")).hexdigest()[:8]


def file_key(date: str, account: str) -> str:
    slug = account_slug(account)
    return date if not slug else f"{date}_{slug}"


def trading_window_status(date: str) -> dict:
    now = datetime.now()
    today = now.strftime("%Y-%m-%d")
    current_time = now.strftime("%H:%M")
    if today != date:
        return {"active": False, "reason": f"today is {today}, target day is {date}"}
    if now.weekday() >= 5:
        return {"active": False, "reason": "weekend"}
    for start, end in (("09:15", "11:30"), ("13:00", "15:05")):
        if start <= current_time <= end:
            return {"active": True, "reason": f"in trading window {start}-{end}"}
    return {"active": False, "reason": f"outside trading windows at {current_time}"}


def read_env() -> dict:
    values = {}
    path = APP_DIR / "monitor.env"
    if not path.exists():
        return values
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip()
    return values


def load_rules(date: str, account: str) -> list[dict]:
    path = APP_DIR / f"rules_{file_key(date, account)}.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    return [r for r in data.get("rules", []) if isinstance(r, dict)]


def market_prefix(symbol: str) -> str:
    return "sh" if symbol.startswith("6") else "sz"


def fetch_quotes(symbols: list[str]) -> dict[str, dict]:
    symbols = [s for s in symbols if re.fullmatch(r"\\d{6}", s)]
    if not symbols:
        return {}
    codes = ",".join(f"{market_prefix(s)}{s}" for s in symbols)
    url = f"https://hq.sinajs.cn/list={codes}"
    req = Request(url, headers={"Referer": "https://finance.sina.com.cn", "User-Agent": "Mozilla/5.0"})
    raw = urlopen(req, timeout=12).read().decode("gbk", errors="ignore")
    quotes: dict[str, dict] = {}
    for line in raw.splitlines():
        if "=" not in line:
            continue
        left, right = line.split("=", 1)
        code = left[-6:]
        payload = right.strip().strip('";')
        parts = payload.split(",")
        if len(parts) < 4 or not parts[0]:
            continue
        try:
            open_price = float(parts[1] or 0)
            prev_close = float(parts[2] or 0)
            price = float(parts[3] or 0)
            high = float(parts[4] or 0)
            low = float(parts[5] or 0)
            volume = float(parts[8] or 0)
            amount = float(parts[9] or 0)
        except ValueError:
            continue
        pct = ((price - prev_close) / prev_close * 100) if prev_close else 0.0
        quotes[code] = {
            "symbol": code,
            "name": parts[0],
            "open": open_price,
            "prev_close": prev_close,
            "price": price,
            "high": high,
            "low": low,
            "volume": volume,
            "amount": amount,
            "pct_change": pct,
            "fetched_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
    return quotes


def numbers(text: str) -> list[float]:
    return [float(x) for x in re.findall(r"\\d+(?:\\.\\d+)?", text or "")]


def stop_line(rule: dict) -> float | None:
    text = str(rule.get("price_or_indicator_range") or "")
    nums = numbers(text)
    if not nums:
        return None
    if "止损" in text:
        before = text.split("止损", 1)[0]
        candidates = numbers(before)
        if candidates:
            return candidates[-1]
    if "-" in text and len(nums) >= 2:
        return min(nums[0], nums[1])
    return nums[0]


def repair_line(rule: dict) -> float | None:
    nums = numbers(str(rule.get("price_or_indicator_range") or ""))
    if len(nums) >= 2:
        return max(nums[0], nums[1])
    return nums[0] if nums else None


def event_id(date: str, rule: dict, quote: dict, kind: str) -> str:
    key = f"{date}|{rule.get('id')}|{rule.get('symbol')}|{kind}|{quote.get('price'):.3f}"
    return hashlib.sha1(key.encode("utf-8")).hexdigest()[:16]


def sent_event_ids(date: str) -> set[str]:
    path = APP_DIR / f"events_{date}.jsonl"
    if not path.exists():
        return set()
    seen = set()
    for raw in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        try:
            item = json.loads(raw)
        except json.JSONDecodeError:
            continue
        if item.get("event_id"):
            seen.add(str(item["event_id"]))
    return seen


def append_event(date: str, event: dict) -> None:
    path = APP_DIR / f"events_{date}.jsonl"
    with path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(event, ensure_ascii=False, sort_keys=True) + "\\n")


def evaluate_rule(rule: dict, quote: dict, date: str) -> dict | None:
    symbol = str(rule.get("symbol") or "")
    if symbol in {"PORTFOLIO", "MARKET", "SECTOR"}:
        return None
    price = float(quote.get("price") or 0)
    if price <= 0:
        return None
    stop = stop_line(rule)
    repair = repair_line(rule)
    action = str(rule.get("action") or "")
    kind = ""
    severity = "watch"
    reason = ""
    if stop is not None and price <= stop:
        kind = "breakdown"
        severity = "high" if action == "卖出/减仓" else "medium"
        reason = f"现价 {price:.2f} 触及/跌破防守线 {stop:.2f}"
    elif action == "卖出/减仓" and repair is not None and price < repair:
        kind = "repair_failed_watch"
        severity = "medium"
        reason = f"现价 {price:.2f} 仍低于修复线 {repair:.2f}"
    if not kind:
        return None
    eid = event_id(date, rule, quote, kind)
    return {
        "event_id": eid,
        "target_day": date,
        "symbol": symbol,
        "name": rule.get("name") or quote.get("name") or symbol,
        "action": action,
        "severity": severity,
        "kind": kind,
        "price": price,
        "pct_change": quote.get("pct_change"),
        "reason": reason,
        "trigger_condition": rule.get("trigger_condition", ""),
        "position_limit": rule.get("position_limit", ""),
        "forbidden_conditions": rule.get("forbidden_conditions", ""),
        "logic_summary": rule.get("logic_summary", ""),
        "quote": quote,
        "created_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "delivery_status": "pending",
        "boundary": "候选提醒，不自动下单；券商操作必须人工确认。",
    }


def discord_message(event: dict) -> str:
    pct = event.get("pct_change")
    pct_text = f"{pct:.2f}%%" if isinstance(pct, (int, float)) else "NA"
    return (
        f"[A_Stock 兴业 {event['target_day']}] {event['severity']} {event['name']}({event['symbol']})\\n"
        f"动作候选: {event['action']} / 类型: {event['kind']}\\n"
        f"价格: {event['price']:.2f} / 涨跌幅: {pct_text}\\n"
        f"原因: {event['reason']}\\n"
        f"仓位约束: {event.get('position_limit','')}\\n"
        f"禁止条件: {event.get('forbidden_conditions','')}\\n"
        "边界: 候选提醒，不自动下单。"
    )


def send_discord(event: dict, webhook: str) -> bool:
    if not webhook or "replace/me" in webhook or webhook.endswith("/..."):
        return False
    body = json.dumps({"content": discord_message(event)}, ensure_ascii=False).encode("utf-8")
    req = Request(webhook, data=body, headers={"Content-Type": "application/json"}, method="POST")
    with urlopen(req, timeout=12) as resp:
        return 200 <= resp.status < 300


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--account", default=DEFAULT_ACCOUNT)
    parser.add_argument("--send-discord", action="store_true")
    parser.add_argument("--market-hours-only", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    window = trading_window_status(args.date)
    if args.market_hours_only and not window["active"]:
        print(
            json.dumps(
                {"target_day": args.date, "account_name": args.account, "signals": 0, "market_window": window},
                ensure_ascii=False,
                indent=2,
                sort_keys=True,
            ),
            flush=True,
        )
        return
    rules = load_rules(args.date, args.account)
    symbols = sorted({str(r.get("symbol") or "") for r in rules if re.fullmatch(r"\\d{6}", str(r.get("symbol") or ""))})
    quotes = fetch_quotes(symbols)
    seen = sent_event_ids(args.date)
    env = read_env()
    webhook = env.get("DISCORD_WEBHOOK_URL", "")
    events = []
    for rule in rules:
        quote = quotes.get(str(rule.get("symbol") or ""))
        if not quote:
            continue
        event = evaluate_rule(rule, quote, args.date)
        if not event or event["event_id"] in seen:
            continue
        if args.send_discord and not args.dry_run:
            try:
                event["delivery_status"] = "sent" if send_discord(event, webhook) else "not_configured"
            except Exception as exc:
                event["delivery_status"] = "send_failed"
                event["delivery_error"] = str(exc)
        else:
            event["delivery_status"] = "dry_run"
        append_event(args.date, event)
        seen.add(event["event_id"])
        events.append(event)
    print(
        json.dumps({
            "target_day": args.date,
            "account_name": args.account,
            "signals": len(events),
            "events": events,
            "quotes": len(quotes),
            "market_window": window,
            "runtime": "standalone_app_support",
        }, ensure_ascii=False, indent=2, sort_keys=True),
        flush=True,
    )


if __name__ == "__main__":
    main()
'''.replace("__DEFAULT_ACCOUNT_REPR__", repr(harness.DEFAULT_ACCOUNT_NAME))


def project_runtime_source() -> str:
    root = str(ROOT)
    default_account = repr(harness.DEFAULT_ACCOUNT_NAME)
    return f'''#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

ROOT = Path({root!r})
APP_DIR = Path.home() / "Library" / "Application Support" / "A_Stock"
DEFAULT_ACCOUNT = {default_account}

if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tools import a_stock_monitor


def load_env_file() -> None:
    path = APP_DIR / "monitor.env"
    if not path.exists():
        return
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--account", default=DEFAULT_ACCOUNT)
    parser.add_argument("--send-discord", action="store_true")
    parser.add_argument("--market-hours-only", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    load_env_file()
    result = a_stock_monitor.monitor_once(
        args.date,
        root=ROOT,
        dry_run=args.dry_run,
        send=args.send_discord,
        market_hours_only=args.market_hours_only,
        account_name=args.account,
    )
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
'''


def export_launch_runtime(
    target_date: str,
    root: Path = ROOT,
    db_path: Path | None = None,
    account_name: str = harness.DEFAULT_ACCOUNT_NAME,
) -> dict[str, Any]:
    target_date = harness.ensure_date(target_date)
    scoped_account = harness.normalize_account_name(account_name)
    app_dir = app_support_dir()
    runtime_path = app_dir / "monitor_runtime.py"
    runtime_source = project_runtime_source()
    runtime_source_sha256 = hashlib.sha256(runtime_source.encode("utf-8")).hexdigest()
    atomic_write_text(runtime_path, runtime_source)
    runtime_path.chmod(0o755)
    env_path = app_dir / "monitor.env"
    if not env_path.exists():
        env_path.write_text(
            "# Fill this with your Discord webhook for launchd monitoring.\n"
            "DISCORD_WEBHOOK_URL=https://discord.com/api/webhooks/replace/me\n",
            encoding="utf-8",
        )
    db = harness.db_path_for(root, db_path)
    with harness.connect(db) as conn:
        rules = active_rules(conn, target_date, scoped_account)
    file_key = monitor_file_key(target_date, scoped_account)
    rules_path = app_dir / f"rules_{file_key}.json"
    rules_source = json.dumps({
        "target_date": target_date,
        "account_name": scoped_account,
        "exported_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "rules": rules,
    }, ensure_ascii=False, indent=2)
    rules_sha256 = hashlib.sha256(rules_source.encode("utf-8")).hexdigest()
    atomic_write_text(rules_path, rules_source)
    return {
        "app_support_dir": str(app_dir),
        "runtime_path": str(runtime_path),
        "rules_path": str(rules_path),
        "env_path": str(env_path),
        "rules": len(rules),
        "source_hash": runtime_source_sha256,
        "runtime_source_sha256": runtime_source_sha256,
        "rules_sha256": rules_sha256,
    }


def launch_agent_path(
    target_date: str,
    account_name: str = harness.DEFAULT_ACCOUNT_NAME,
    launch_agents_dir: Path | None = None,
) -> Path:
    directory = launch_agents_dir or (Path.home() / "Library" / "LaunchAgents")
    return directory / f"{launch_label(target_date, account_name)}.plist"


def stale_launch_agent_paths(
    target_date: str,
    account_name: str = harness.DEFAULT_ACCOUNT_NAME,
    launch_agents_dir: Path | None = None,
) -> list[Path]:
    target_date = harness.ensure_date(target_date)
    directory = launch_agents_dir or (Path.home() / "Library" / "LaunchAgents")
    if not directory.exists():
        return []
    expected_slug = account_slug(account_name)
    pattern = re.compile(
        rf"^{re.escape(LAUNCH_AGENT_PREFIX)}\.(\d{{4}}-\d{{2}}-\d{{2}})(?:\.([^.]+))?\.plist$"
    )
    stale: list[Path] = []
    for path in directory.glob(f"{LAUNCH_AGENT_PREFIX}.*.plist"):
        match = pattern.fullmatch(path.name)
        if not match:
            continue
        date_text, slug = match.groups()
        if (slug or "") != expected_slug or date_text == target_date:
            continue
        stale.append(path)
    return sorted(stale)


def launch_agent_plist(target_date: str, interval_seconds: int = DEFAULT_INTERVAL_SECONDS,
                       send: bool = True, dry_run: bool = False,
                       market_hours_only: bool = True, root: Path = ROOT,
                       python_path: str | None = None,
                       account_name: str = harness.DEFAULT_ACCOUNT_NAME) -> dict[str, Any]:
    target_date = harness.ensure_date(target_date)
    scoped_account = harness.normalize_account_name(account_name)
    executable = python_path or sys.executable
    runtime_path = app_support_dir() / "monitor_runtime.py"
    args = [
        executable,
        str(runtime_path),
        "--date",
        target_date,
        "--account",
        scoped_account,
    ]
    if send:
        args.append("--send-discord")
    if dry_run:
        args.append("--dry-run")
    if market_hours_only:
        args.append("--market-hours-only")
    logs = app_support_log_dir()
    file_key = monitor_file_key(target_date, scoped_account)
    return {
        "Label": launch_label(target_date, scoped_account),
        "ProgramArguments": args,
        "WorkingDirectory": str(root),
        "RunAtLoad": True,
        "StartInterval": max(30, int(interval_seconds)),
        "StandardOutPath": str(logs / f"a_stock_monitor_{file_key}.out.log"),
        "StandardErrorPath": str(logs / f"a_stock_monitor_{file_key}.err.log"),
        "EnvironmentVariables": {
            "PATH": os.environ.get("PATH", ""),
            "PYTHONUNBUFFERED": "1",
        },
    }


def install_launch_agent(target_date: str, interval_seconds: int = DEFAULT_INTERVAL_SECONDS,
                         send: bool = True, dry_run: bool = False,
                         market_hours_only: bool = True, load: bool = True,
                         root: Path = ROOT, python_path: str | None = None,
                         account_name: str = harness.DEFAULT_ACCOUNT_NAME,
                         launch_agents_dir: Path | None = None) -> dict[str, Any]:
    target_date = harness.ensure_date(target_date)
    scoped_account = harness.normalize_account_name(account_name)
    exported = export_launch_runtime(target_date, root, account_name=scoped_account)
    stale_paths = stale_launch_agent_paths(target_date, scoped_account, launch_agents_dir)
    path = launch_agent_path(target_date, scoped_account, launch_agents_dir)
    target_path_existed = path.exists()
    previous_plist_bytes = path.read_bytes() if target_path_existed else None
    path.parent.mkdir(parents=True, exist_ok=True)
    plist = launch_agent_plist(
        target_date,
        interval_seconds,
        send,
        dry_run,
        market_hours_only,
        root,
        python_path,
        scoped_account,
    )
    atomic_write_bytes(path, plistlib.dumps(plist, sort_keys=False))
    domain = f"gui/{os.getuid()}"
    result: dict[str, Any] = {
        "label": plist["Label"],
        "account_name": scoped_account,
        "plist_path": str(path),
        "runtime": exported,
        "loaded": False,
        "load_stdout": "",
        "load_stderr": "",
        "removed_launch_agents": [],
    }
    if not load:
        for stale_path in stale_paths:
            stale_path.unlink(missing_ok=True)
        result["removed_launch_agents"] = [str(item) for item in stale_paths]
        return result

    def completed_error(completed: subprocess.CompletedProcess[str]) -> str:
        return completed.stderr.strip() or completed.stdout.strip() or f"returncode={completed.returncode}"

    def fail_install(stage: str, detail: str) -> None:
        failure = f"launchctl {stage} failed: {detail}"
        cleanup_error = ""
        try:
            cleanup = subprocess.run(
                ["launchctl", "bootout", domain, str(path)],
                capture_output=True,
                text=True,
            )
            if cleanup.returncode != 0 and stage != "bootstrap":
                cleanup_error = completed_error(cleanup)
        except OSError as exc:
            cleanup_error = str(exc)

        if previous_plist_bytes is None:
            try:
                path.unlink(missing_ok=True)
            except OSError as exc:
                raise MonitorError(
                    f"{failure}; cleanup failed and the new plist may remain: {exc}; "
                    "previous dated agents preserved"
                ) from exc
            if cleanup_error:
                raise MonitorError(
                    f"{failure}; new plist removed but launchctl cleanup failed: {cleanup_error}; "
                    "previous dated agents preserved"
                )
            raise MonitorError(f"{failure}; failed new plist removed; previous dated agents preserved")

        try:
            atomic_write_bytes(path, previous_plist_bytes)
        except OSError as exc:
            raise MonitorError(
                f"{failure}; rollback failed while restoring the old same-date plist: {exc}; "
                "old same-date agent was not confirmed reloaded"
            ) from exc

        recovery_commands = (
            ("bootstrap", ["launchctl", "bootstrap", domain, str(path)]),
            ("enable", ["launchctl", "enable", f"{domain}/{plist['Label']}"]),
            ("kickstart", ["launchctl", "kickstart", "-k", f"{domain}/{plist['Label']}"]),
        )
        for recovery_stage, command in recovery_commands:
            try:
                recovered = subprocess.run(command, capture_output=True, text=True)
            except OSError as exc:
                raise MonitorError(
                    f"{failure}; old same-date plist restored but rollback failed at "
                    f"launchctl {recovery_stage}: {exc}; old agent was not confirmed reloaded"
                ) from exc
            if recovered.returncode != 0:
                raise MonitorError(
                    f"{failure}; old same-date plist restored but rollback failed at "
                    f"launchctl {recovery_stage}: {completed_error(recovered)}; "
                    "old agent was not confirmed reloaded"
                )
        raise MonitorError(
            f"{failure}; old same-date plist restored and agent reloaded; "
            "previous dated agents preserved"
        )

    def run_install_stage(stage: str, command: list[str]) -> subprocess.CompletedProcess[str]:
        try:
            completed = subprocess.run(command, capture_output=True, text=True)
        except OSError as exc:
            fail_install(stage, str(exc))
            raise AssertionError("unreachable")
        if completed.returncode != 0:
            fail_install(stage, completed_error(completed))
        return completed

    if target_path_existed:
        subprocess.run(["launchctl", "bootout", domain, str(path)], capture_output=True, text=True)
    bootstrap = run_install_stage(
        "bootstrap",
        ["launchctl", "bootstrap", domain, str(path)],
    )
    enable = run_install_stage(
        "enable",
        ["launchctl", "enable", f"{domain}/{plist['Label']}"],
    )
    kickstart = run_install_stage(
        "kickstart",
        ["launchctl", "kickstart", "-k", f"{domain}/{plist['Label']}"],
    )

    for stale_path in stale_paths:
        subprocess.run(["launchctl", "bootout", domain, str(stale_path)], capture_output=True, text=True)
        stale_path.unlink(missing_ok=True)
    result.update({
        "loaded": True,
        "load_stdout": (bootstrap.stdout + enable.stdout + kickstart.stdout).strip(),
        "load_stderr": (bootstrap.stderr + enable.stderr + kickstart.stderr).strip(),
        "removed_launch_agents": [str(item) for item in stale_paths],
    })
    return result


def uninstall_launch_agent(target_date: str, account_name: str = harness.DEFAULT_ACCOUNT_NAME) -> dict[str, Any]:
    target_date = harness.ensure_date(target_date)
    scoped_account = harness.normalize_account_name(account_name)
    path = launch_agent_path(target_date, scoped_account)
    domain = f"gui/{os.getuid()}"
    label = launch_label(target_date, scoped_account)
    completed = subprocess.run(["launchctl", "bootout", domain, str(path)], capture_output=True, text=True)
    if path.exists():
        path.unlink()
    return {
        "label": label,
        "account_name": scoped_account,
        "plist_path": str(path),
        "removed": True,
        "stdout": completed.stdout.strip(),
        "stderr": completed.stderr.strip(),
        "returncode": completed.returncode,
    }


def launch_agent_status(target_date: str, account_name: str = harness.DEFAULT_ACCOUNT_NAME) -> dict[str, Any]:
    target_date = harness.ensure_date(target_date)
    scoped_account = harness.normalize_account_name(account_name)
    label = launch_label(target_date, scoped_account)
    path = launch_agent_path(target_date, scoped_account)
    domain_label = f"gui/{os.getuid()}/{label}"
    completed = subprocess.run(["launchctl", "print", domain_label], capture_output=True, text=True)
    return {
        "label": label,
        "account_name": scoped_account,
        "plist_path": str(path),
        "plist_exists": path.exists(),
        "loaded": completed.returncode == 0,
        "stdout": completed.stdout[:4000],
        "stderr": completed.stderr.strip(),
    }


def load_mock_quotes(path: Path) -> dict[str, dict[str, Any]]:
    data = json.loads(path.read_text(encoding="utf-8"))
    raw_quotes = data.get("quotes", data)
    if isinstance(raw_quotes, dict):
        iterable = raw_quotes.values()
    else:
        iterable = raw_quotes
    quotes: dict[str, dict[str, Any]] = {}
    for quote in iterable:
        symbol = str(quote.get("symbol") or "").strip()
        if symbol:
            quotes[symbol] = quote
    return quotes


def quote_file_candidates(target_date: str, root: Path = ROOT) -> list[Path]:
    target_date = harness.ensure_date(target_date)
    return [
        root / "股票" / "实盘" / target_date / MONITOR_DIR_NAME / "live_quotes.json",
        app_support_dir() / f"live_quotes_{target_date}.json",
        app_support_dir() / "live_quotes.json",
    ]


def load_local_quotes_if_available(target_date: str, root: Path = ROOT) -> tuple[dict[str, dict[str, Any]], str] | None:
    for path in quote_file_candidates(target_date, root):
        if path.exists():
            return load_mock_quotes(path), str(path)
    return None


def normalize_quotes(quotes: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    normalized = []
    for symbol, quote in sorted(quotes.items()):
        item = dict(quote)
        item["symbol"] = symbol
        normalized.append(item)
    return normalized


def quote_provider_name(quotes: dict[str, dict[str, Any]], fallback: str) -> str:
    for quote in quotes.values():
        provider = str(quote.get("provider") or "").strip()
        if provider:
            return provider
    return fallback


def update_live_quotes(target_date: str, quotes_file: Path | None = None,
                       root: Path = ROOT, db_path: Path | None = None) -> dict[str, Any]:
    target_date = harness.ensure_date(target_date)
    if quotes_file:
        quotes = load_mock_quotes(quotes_file)
        source = str(quotes_file)
    else:
        db = harness.db_path_for(root, db_path)
        with harness.connect(db) as conn:
            rules = active_rules(conn, target_date)
        quotes = fetch_quotes([str(rule.get("symbol") or "") for rule in rules])
        source = quote_provider_name(quotes, "network")
    if not quotes:
        raise MonitorError("No quotes loaded")
    target = app_support_dir() / f"live_quotes_{target_date}.json"
    target.write_text(json.dumps({
        "target_date": target_date,
        "source": source,
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "quotes": normalize_quotes(quotes),
    }, ensure_ascii=False, indent=2), encoding="utf-8")
    return {"target_day": target_date, "quotes": len(quotes), "source": source, "path": str(target)}


def live_quote_template(target_date: str, root: Path = ROOT, db_path: Path | None = None) -> dict[str, Any]:
    target_date = harness.ensure_date(target_date)
    db = harness.db_path_for(root, db_path)
    with harness.connect(db) as conn:
        rules = active_rules(conn, target_date)
    seen: dict[str, dict[str, str]] = {}
    for rule in rules:
        symbol = str(rule.get("symbol") or "")
        if symbol and symbol not in seen:
            seen[symbol] = {"symbol": symbol, "name": str(rule.get("name") or ""), "price": "", "pct_change": "", "amount": ""}
    return {
        "target_date": target_date,
        "updated_at": "",
        "quotes": list(seen.values()),
    }


def fetch_eastmoney_quotes(symbols: list[str]) -> dict[str, dict[str, Any]]:
    valid = [symbol for symbol in sorted(set(symbols)) if symbol]
    if not valid:
        return {}
    secids = ",".join(f"{market_prefix(symbol)}.{symbol}" for symbol in valid)
    params = urlencode({
        "fltt": "2",
        "invt": "2",
        "fields": "f12,f14,f2,f3,f4,f5,f6,f7,f8,f10,f15,f16,f17,f18,f22,f62,f71",
        "secids": secids,
    })
    url = f"https://push2.eastmoney.com/api/qt/ulist.np/get?{params}"
    req = Request(url, headers={"User-Agent": "Mozilla/5.0", "Referer": "https://quote.eastmoney.com/"})
    with urlopen(req, timeout=10) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    quotes: dict[str, dict[str, Any]] = {}
    for item in (data.get("data") or {}).get("diff", []) or []:
        symbol = str(item.get("f12") or "")
        price = harness.as_number(item.get("f2"))
        pct_change = harness.as_number(item.get("f3"))
        volume = harness.as_number(item.get("f5"))
        amount = harness.as_number(item.get("f6"))
        avg_price = harness.as_number(item.get("f71"))
        if amount is not None and volume not in (None, 0):
            computed_avg = amount / (volume * 100)
            if avg_price is None or price in (None, 0) or not (price * 0.5 <= avg_price <= price * 1.5):
                avg_price = computed_avg
        quotes[symbol] = {
            "symbol": symbol,
            "name": item.get("f14") or "",
            "price": price,
            "pct_change": pct_change,
            "change": harness.as_number(item.get("f4")),
            "volume": volume,
            "amount": amount,
            "amplitude": harness.as_number(item.get("f7")),
            "turnover_rate": harness.as_number(item.get("f8")),
            "volume_ratio": harness.as_number(item.get("f10")),
            "high": harness.as_number(item.get("f15")),
            "low": harness.as_number(item.get("f16")),
            "open": harness.as_number(item.get("f17")),
            "prev_close": harness.as_number(item.get("f18")),
            "speed": harness.as_number(item.get("f22")),
            "main_net_inflow": harness.as_number(item.get("f62")),
            "avg_price": avg_price,
            "avg_price_source": "eastmoney_f71_or_amount_volume",
            "provider": "eastmoney",
            "fetched_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
    return quotes


def yahoo_symbol(symbol: str) -> str:
    symbol = symbol.strip()
    return f"{symbol}.SS" if symbol.startswith(("6", "9")) else f"{symbol}.SZ"


def fetch_yahoo_chart_quotes(symbols: list[str]) -> dict[str, dict[str, Any]]:
    quotes: dict[str, dict[str, Any]] = {}
    for symbol in sorted(set(symbol for symbol in symbols if symbol)):
        params = urlencode({"interval": "1m", "range": "1d"})
        req = Request(
            f"https://query1.finance.yahoo.com/v8/finance/chart/{yahoo_symbol(symbol)}?{params}",
            headers={"User-Agent": "Mozilla/5.0"},
        )
        with urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read().decode("utf-8"))
        result = ((data.get("chart") or {}).get("result") or [{}])[0]
        meta = result.get("meta") or {}
        quote = ((result.get("indicators") or {}).get("quote") or [{}])[0]
        closes = [harness.as_number(value) for value in quote.get("close", [])]
        opens = [harness.as_number(value) for value in quote.get("open", [])]
        highs = [harness.as_number(value) for value in quote.get("high", [])]
        lows = [harness.as_number(value) for value in quote.get("low", [])]
        volumes = [harness.as_number(value) for value in quote.get("volume", [])]
        valid_indexes = [idx for idx, close in enumerate(closes) if close is not None]
        if not valid_indexes:
            price = harness.as_number(meta.get("regularMarketPrice"))
            idx = None
        else:
            idx = valid_indexes[-1]
            price = closes[idx]
        prev_close = harness.as_number(meta.get("chartPreviousClose") or meta.get("previousClose"))
        pct_change = None
        if price is not None and prev_close not in (None, 0):
            pct_change = (price - prev_close) / prev_close * 100
        volume = volumes[idx] if idx is not None and idx < len(volumes) else None
        if volume in (None, 0):
            volume = harness.as_number(meta.get("regularMarketVolume"))
        quotes[symbol] = {
            "symbol": symbol,
            "name": meta.get("shortName") or meta.get("longName") or symbol,
            "price": price,
            "pct_change": pct_change,
            "change": None if price is None or prev_close is None else price - prev_close,
            "volume": volume,
            "amount": None if price is None or volume is None else price * volume,
            "open": opens[idx] if idx is not None and idx < len(opens) else None,
            "high": highs[idx] if idx is not None and idx < len(highs) else None,
            "low": lows[idx] if idx is not None and idx < len(lows) else None,
            "prev_close": prev_close,
            "provider": "yahoo_chart",
            "fetched_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
    return quotes


def sina_symbol(symbol: str) -> str:
    symbol = symbol.strip()
    return ("sh" if symbol.startswith(("6", "9")) else "sz") + symbol


def fetch_sina_quotes(symbols: list[str]) -> dict[str, dict[str, Any]]:
    valid = [symbol for symbol in sorted(set(symbols)) if symbol]
    if not valid:
        return {}
    url = "https://hq.sinajs.cn/list=" + ",".join(sina_symbol(symbol) for symbol in valid)
    req = Request(url, headers={"User-Agent": "Mozilla/5.0", "Referer": "https://finance.sina.com.cn"})
    with urlopen(req, timeout=10) as resp:
        raw = resp.read().decode("gbk", errors="ignore")
    quotes: dict[str, dict[str, Any]] = {}
    for match in re.finditer(r"var hq_str_(?:sh|sz)(\d{6})=\"([^\"]*)\";", raw):
        symbol = match.group(1)
        parts = match.group(2).split(",")
        if len(parts) < 32 or not parts[0]:
            continue
        volume = harness.as_number(parts[8])
        amount = harness.as_number(parts[9])
        avg_price = None
        if amount is not None and volume not in (None, 0):
            avg_price = amount / volume
        price = harness.as_number(parts[3])
        prev_close = harness.as_number(parts[2])
        pct_change = None
        if price is not None and prev_close not in (None, 0):
            pct_change = (price - prev_close) / prev_close * 100
        quotes[symbol] = {
            "symbol": symbol,
            "name": parts[0],
            "price": price,
            "pct_change": pct_change,
            "change": None if price is None or prev_close is None else price - prev_close,
            "volume": volume,
            "amount": amount,
            "avg_price": avg_price,
            "open": harness.as_number(parts[1]),
            "high": harness.as_number(parts[4]),
            "low": harness.as_number(parts[5]),
            "prev_close": prev_close,
            "provider": "sina_realtime",
            "quote_date": parts[30] if len(parts) > 30 else "",
            "quote_time": parts[31] if len(parts) > 31 else "",
            "fetched_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
    return quotes


def fetch_sina_intraday_bars(symbol: str, scale: int = 5, limit: int = 24) -> list[dict[str, Any]]:
    url = (
        "https://quotes.sina.cn/cn/api/jsonp_v2.php/var%20_=null/"
        f"CN_MarketDataService.getKLineData?symbol={sina_symbol(symbol)}&scale={scale}&ma=no&datalen={limit}"
    )
    req = Request(url, headers={"User-Agent": "Mozilla/5.0", "Referer": "https://finance.sina.com.cn"})
    with urlopen(req, timeout=10) as resp:
        raw = resp.read().decode("utf-8", errors="ignore")
    match = re.search(r"\((\[.*\])\)", raw, re.S)
    if not match:
        return []
    bars: list[dict[str, Any]] = []
    for item in json.loads(match.group(1)):
        day = str(item.get("day") or "")
        trade_date, _, trade_time = day.partition(" ")
        bars.append({
            "datetime": day,
            "date": trade_date,
            "time": trade_time,
            "open": harness.as_number(item.get("open")),
            "high": harness.as_number(item.get("high")),
            "low": harness.as_number(item.get("low")),
            "close": harness.as_number(item.get("close")),
            "volume": harness.as_number(item.get("volume")),
            "amount": harness.as_number(item.get("amount")),
            "scale": scale,
            "provider": "sina_intraday_kline",
        })
    return bars


def fetch_quotes(symbols: list[str], mock_quotes: Path | None = None) -> dict[str, dict[str, Any]]:
    if mock_quotes:
        return load_mock_quotes(mock_quotes)
    try:
        quotes = fetch_eastmoney_quotes(symbols)
        if quotes:
            return quotes
    except Exception:
        pass
    try:
        quotes = fetch_sina_quotes(symbols)
        if quotes:
            return quotes
    except Exception:
        pass
    return fetch_yahoo_chart_quotes(symbols)


def pct_from_quote(rule: dict[str, Any], quote: dict[str, Any]) -> float | None:
    pct = harness.as_number(quote.get("pct_change"))
    if pct is not None:
        return pct
    price = harness.as_number(quote.get("price"))
    reference = harness.as_number(rule.get("reference_price"))
    if price is None or reference in (None, 0):
        return None
    return (price - reference) / reference * 100


def crossed_up(price: float | None, reference: float | None, threshold: float) -> bool:
    return price is not None and reference not in (None, 0) and price >= reference * (1 + threshold)


def crossed_down(price: float | None, reference: float | None, threshold: float) -> bool:
    return price is not None and reference not in (None, 0) and price <= reference * (1 - threshold)


def format_metric(value: Any, suffix: str = "", digits: int = 2) -> str:
    number = harness.as_number(value)
    if number is None:
        return "-"
    return f"{number:.{digits}f}{suffix}"


def format_amount(value: Any) -> str:
    amount = harness.as_number(value)
    if amount is None:
        return "-"
    if abs(amount) >= 100_000_000:
        return f"{amount / 100_000_000:.2f}亿"
    if abs(amount) >= 10_000:
        return f"{amount / 10_000:.2f}万"
    return f"{amount:.0f}"


def attach_intraday_bars_for_rules(rules: list[dict[str, Any]], quotes: dict[str, dict[str, Any]]) -> None:
    right_side_symbols = sorted({
        str(rule.get("symbol") or "")
        for rule in rules
        if rule.get("technical_signal_strategy") == "right_side_v1"
    })
    for symbol in right_side_symbols:
        quote = quotes.get(symbol)
        if not quote:
            continue
        if quote.get("minute_bars_5m"):
            continue
        try:
            quote["minute_bars_5m"] = fetch_sina_intraday_bars(symbol, scale=5, limit=24)
        except Exception as exc:
            quote["minute_kline_error"] = str(exc)


def quote_metrics(rule: dict[str, Any], quote: dict[str, Any]) -> dict[str, Any]:
    price = harness.as_number(quote.get("price"))
    avg_price = harness.as_number(quote.get("avg_price") or quote.get("average_price") or quote.get("vwap"))
    amount = harness.as_number(quote.get("amount"))
    volume = harness.as_number(quote.get("volume"))
    if amount is not None and volume not in (None, 0):
        multiplier = 100 if quote.get("provider") == "eastmoney" else 1
        computed_avg = amount / (volume * multiplier)
        if avg_price is None or (price not in (None, 0) and not (price * 0.5 <= avg_price <= price * 1.5)):
            avg_price = computed_avg
    high = harness.as_number(quote.get("high"))
    low = harness.as_number(quote.get("low"))
    open_price = harness.as_number(quote.get("open"))
    reference = harness.as_number(rule.get("reference_price"))
    pct = pct_from_quote(rule, quote)
    price_vs_avg_pct = None
    if price is not None and avg_price not in (None, 0):
        price_vs_avg_pct = (price - avg_price) / avg_price * 100
    intraday_position = None
    if price is not None and high is not None and low is not None and high > low:
        intraday_position = (price - low) / (high - low)
    return {
        "price": price,
        "pct_change": pct,
        "reference_price": reference,
        "avg_price": avg_price,
        "price_vs_avg_pct": price_vs_avg_pct,
        "volume_ratio": harness.as_number(quote.get("volume_ratio")),
        "turnover_rate": harness.as_number(quote.get("turnover_rate")),
        "amount": amount,
        "volume": volume,
        "open": open_price,
        "high": high,
        "low": low,
        "intraday_position": intraday_position,
        "speed": harness.as_number(quote.get("speed")),
        "main_net_inflow": harness.as_number(quote.get("main_net_inflow")),
    }


def extract_price_numbers(text: Any) -> list[float]:
    if text in ("", None):
        return []
    return [float(value) for value in re.findall(r"\d+(?:\.\d+)?", str(text))]


def plausible_price_level(value: float, reference: float | None) -> bool:
    if value <= 0:
        return False
    if reference not in (None, 0):
        return reference * 0.55 <= value <= reference * 1.60
    return 1 <= value <= 1000


def planned_price_levels(rule: dict[str, Any]) -> list[float]:
    reference = harness.as_number(rule.get("reference_price"))
    texts: list[Any] = [rule.get("price_or_indicator_range")]
    for node in rule.get("trade_nodes") or []:
        if isinstance(node, dict):
            texts.extend([
                node.get("price_or_indicator"),
                node.get("price_range"),
                node.get("price"),
            ])
    levels: list[float] = []
    for text in texts:
        for value in extract_price_numbers(text):
            if plausible_price_level(value, reference):
                levels.append(value)
    return sorted(set(round(value, 4) for value in levels))


def signal_reason(code: str, label: str, detail: str, direction: str, weight: int = 1) -> dict[str, Any]:
    return {"code": code, "label": label, "detail": detail, "direction": direction, "weight": weight}


def offensive_signal_requires_permission(rule: dict[str, Any], signal: dict[str, Any]) -> bool:
    signal_type = str(signal.get("signal_type") or "")
    if signal_type in OFFENSIVE_SIGNAL_TYPES:
        return True
    if any(marker in signal_type for marker in ("sell", "breakdown", "stop_loss", "take_profit")):
        return False
    action = str(rule.get("action") or "")
    return "买入" in action or "加仓" in action


def defensive_risk_signal(signal: dict[str, Any]) -> bool:
    signal_type = str(signal.get("signal_type") or "").lower()
    return any(marker in signal_type for marker in ("sell", "stop_loss", "take_profit", "breakdown"))


def apply_operational_signal_safety(
    rule: dict[str, Any],
    signal: dict[str, Any] | None,
) -> dict[str, Any] | None:
    if signal is None:
        return signal
    if OPERATIONAL_RESEARCH_ONLY and defensive_risk_signal(signal):
        defensive = dict(signal)
        defensive.update({
            "operational_research_only": True,
            "defensive_risk_review": True,
            "trade_permission": False,
            "position_limit": 0,
            "permission_state": "defensive_risk_review_only",
        })
        return defensive
    requires_permission = offensive_signal_requires_permission(rule, signal)
    if not OPERATIONAL_RESEARCH_ONLY and not requires_permission:
        return signal
    permission_granted = rule.get("trade_permission") is True
    if not OPERATIONAL_RESEARCH_ONLY and requires_permission and permission_granted:
        return signal
    original_type = str(signal.get("signal_type") or "")
    original_key = str(signal.get("signal_key") or "")
    key_prefix = original_key.rsplit(":", 1)[0] if ":" in original_key else (
        f"{rule.get('target_day')}:{rule.get('kind')}:{rule.get('source_id')}"
    )
    downgraded = dict(signal)
    downgraded.update({
        "signal_type": "research_observation_watch",
        "signal_key": f"{key_prefix}:research_observation_watch",
        "original_signal_type": original_type,
        "original_signal_key": original_key,
        "operational_research_only": bool(OPERATIONAL_RESEARCH_ONLY),
        "trade_permission": False,
        "position_limit": 0,
        "permission_state": "research_observation_only",
        "explanation": (
            "研究观察降级：当前系统处于研究观察安全模式，或该规则未获得明确交易许可；"
            "仓位许可为0，不得据此买入、加仓、T买或买回。原始观察："
            f"{signal.get('explanation') or '-'}"
        ),
    })
    return downgraded


def session_elapsed_ratio(now: datetime | None = None) -> float:
    current = now or datetime.now()
    minutes = current.hour * 60 + current.minute
    morning_start = 9 * 60 + 30
    morning_end = 11 * 60 + 30
    afternoon_start = 13 * 60
    afternoon_end = 15 * 60
    if minutes <= morning_start:
        elapsed = 0
    elif minutes <= morning_end:
        elapsed = minutes - morning_start
    elif minutes <= afternoon_start:
        elapsed = morning_end - morning_start
    elif minutes <= afternoon_end:
        elapsed = (morning_end - morning_start) + (minutes - afternoon_start)
    else:
        elapsed = 240
    return max(5 / 240, min(1.0, elapsed / 240))


def quote_event_datetime(rule: dict[str, Any], quote: dict[str, Any], now: datetime | None = None) -> datetime:
    target_day = str(rule.get("target_day") or quote.get("quote_date") or "").strip()
    quote_day = str(quote.get("quote_date") or target_day).strip()
    for key in ("quote_time", "trade_time", "datetime", "updated_at", "time"):
        raw = quote.get(key)
        if raw in ("", None):
            continue
        text = str(raw).strip().replace("T", " ").split(".")[0]
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y/%m/%d %H:%M:%S", "%Y/%m/%d %H:%M"):
            try:
                return datetime.strptime(text, fmt)
            except ValueError:
                pass
        for fmt in ("%H:%M:%S", "%H:%M"):
            try:
                parsed_time = datetime.strptime(text, fmt).time()
                base_day = quote_day or target_day or (now or datetime.now()).strftime("%Y-%m-%d")
                return datetime.strptime(base_day, "%Y-%m-%d").replace(
                    hour=parsed_time.hour,
                    minute=parsed_time.minute,
                    second=parsed_time.second,
                )
            except ValueError:
                pass
    return now or datetime.now()


def late_session_capital_flow_signal_candidate(
    rule: dict[str, Any],
    quote: dict[str, Any],
    metrics: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    target_day = str(rule.get("target_day") or "").strip()
    quote_date = str(quote.get("quote_date") or "").strip()
    if quote_date and target_day and quote_date != target_day:
        return None
    event_time = quote_event_datetime(rule, quote)
    minutes = event_time.hour * 60 + event_time.minute
    if minutes < 14 * 60 + 30 or minutes > 15 * 60 + 5:
        return None

    metrics = metrics or quote_metrics(rule, quote)
    plan = rule.get("right_side_plan") if isinstance(rule.get("right_side_plan"), dict) else {}
    main_net = metrics.get("main_net_inflow")
    amount = metrics.get("amount")
    pct = metrics.get("pct_change")
    if main_net is None or amount in (None, 0) or main_net <= 0:
        return None

    min_main_net = float(plan.get("late_session_min_main_net_inflow", 50_000_000))
    min_amount = float(plan.get("late_session_min_amount", 100_000_000))
    min_ratio = float(plan.get("late_session_min_main_net_ratio", 0.05))
    min_pct = float(plan.get("late_session_min_pct_change", 0.5))
    max_negative_pct = float(plan.get("late_session_max_negative_pct", -1.5))
    net_ratio = main_net / amount if amount else None
    price_vs_avg = metrics.get("price_vs_avg_pct")
    intraday_position = metrics.get("intraday_position")

    reasons: list[dict[str, Any]] = []
    if main_net >= min_main_net:
        reasons.append(signal_reason("late_main_net_inflow", "尾盘主力净流入达标", f"净流入 {format_amount(main_net)}", "volume", 4))
    if amount >= min_amount:
        reasons.append(signal_reason("late_amount", "尾盘成交额达标", f"成交额 {format_amount(amount)}", "volume", 2))
    if net_ratio is not None and net_ratio >= min_ratio:
        reasons.append(signal_reason("late_inflow_ratio", "净流入占成交额比例达标", f"占比 {net_ratio * 100:.2f}%", "volume", 3))
    if pct is not None and pct >= min_pct:
        reasons.append(signal_reason("late_price_strength", "尾盘价格同步走强", f"涨跌幅 {pct:.2f}%", "up", 2))
    if price_vs_avg is not None and price_vs_avg >= 0:
        reasons.append(signal_reason("late_avg_line_confirm", "尾盘站上分时均价线", f"价/均 {price_vs_avg:.2f}%", "up", 2))
    if intraday_position is not None and intraday_position >= 0.55:
        reasons.append(signal_reason("late_intraday_position", "尾盘位置不弱", f"日内位置 {intraday_position * 100:.1f}%", "up", 1))

    has_flow = main_net >= min_main_net and amount >= min_amount and net_ratio is not None and net_ratio >= min_ratio
    price_confirmed = (
        (pct is not None and pct >= min_pct)
        or (price_vs_avg is not None and price_vs_avg >= 0)
        or (intraday_position is not None and intraday_position >= 0.55)
    )
    if pct is not None and pct <= max_negative_pct:
        return None
    if not has_flow or not price_confirmed:
        return None

    signal_type = "late_session_capital_inflow_watch"
    return {
        "signal_type": signal_type,
        "signal_key": f"{rule.get('target_day')}:{rule.get('kind')}:{rule.get('source_id')}:{signal_type}",
        "explanation": "尾盘资金异动候选：主力净流入、成交额和净流入占比同时达到阈值，并有价格/均价线/日内位置确认；这只要求人工复核，不代表自动买入或卖出。",
        "pct_change": pct,
        "metrics": {**metrics, "main_net_inflow_ratio": net_ratio, "quote_event_time": event_time.strftime("%Y-%m-%d %H:%M:%S")},
        "trigger_reasons": sorted(reasons, key=lambda item: int(item.get("weight") or 0), reverse=True),
    }


def bar_close_position(bar: dict[str, Any]) -> float | None:
    high = harness.as_number(bar.get("high"))
    low = harness.as_number(bar.get("low"))
    close = harness.as_number(bar.get("close"))
    if high is None or low is None or close is None or high <= low:
        return None
    return (close - low) / (high - low)


def target_minute_bars(quote: dict[str, Any], target_day: str) -> list[dict[str, Any]]:
    bars = quote.get("minute_bars_5m")
    if not isinstance(bars, list):
        return []
    return [
        bar for bar in bars
        if isinstance(bar, dict) and (not target_day or str(bar.get("date") or "") == target_day)
    ]


def latest_5m_volume_ratio(quote: dict[str, Any], target_day: str, lookback: int = 6) -> float | None:
    bars = target_minute_bars(quote, target_day)
    if len(bars) < lookback + 1:
        return None
    recent = bars[-(lookback + 1):]
    last_volume = harness.as_number(recent[-1].get("volume"))
    baseline = [
        harness.as_number(bar.get("volume"))
        for bar in recent[:-1]
        if harness.as_number(bar.get("volume")) is not None
    ]
    if last_volume is None or not baseline:
        return None
    avg_baseline = sum(baseline) / len(baseline)
    if avg_baseline in (None, 0):
        return None
    return last_volume / avg_baseline


def sell_location_reached(price: float | None, session_high: float | None, level: float | None, zone_pct: float, plan: dict[str, Any]) -> bool:
    if price is None or level in (None, 0):
        return False
    floor = float(level) * (1 - zone_pct / 100)
    if price >= floor:
        return True
    buffer_pct = float(plan.get("sell_location_retest_buffer_pct", RIGHT_SIDE_FACTOR_THRESHOLDS["sell_location_retest_buffer_pct"]))
    return session_high is not None and session_high >= floor and price >= floor * (1 - buffer_pct / 100)


def eastmoney_live_volume_ratio(quote: dict[str, Any]) -> float | None:
    if str(quote.get("provider") or "") != "eastmoney":
        return None
    return harness.as_number(quote.get("volume_ratio"))


def latest_bar_context(quote: dict[str, Any], target_day: str) -> dict[str, Any]:
    bars = target_minute_bars(quote, target_day)
    if len(bars) < 2:
        return {"bars": bars}
    last = bars[-1]
    prev = bars[-2]
    return {
        "bars": bars,
        "last": last,
        "prev": prev,
        "last_close": harness.as_number(last.get("close")),
        "prev_close": harness.as_number(prev.get("close")),
        "last_open": harness.as_number(last.get("open")),
        "close_position": bar_close_position(last),
    }


def five_min_volume_fade(quote: dict[str, Any], target_day: str, plan: dict[str, Any], location: bool) -> bool:
    if not location:
        return False
    ctx = latest_bar_context(quote, target_day)
    last_close = ctx.get("last_close")
    prev_close = ctx.get("prev_close")
    close_position = ctx.get("close_position")
    volume_ratio = latest_5m_volume_ratio(quote, target_day)
    if last_close is None or prev_close is None or close_position is None or volume_ratio is None:
        return False
    max_gain_pct = float(plan.get("not_expanding_5m_max_gain_pct", RIGHT_SIDE_FACTOR_THRESHOLDS["not_expanding_5m_max_gain_pct"]))
    max_volume = float(plan.get("volume_fade_max_5m_ratio", RIGHT_SIDE_FACTOR_THRESHOLDS["volume_fade_max_5m_ratio"]))
    return (
        last_close <= prev_close * (1 + max_gain_pct / 100)
        and volume_ratio <= max_volume
        and close_position <= 0.55
    )


def shrink_rally(quote: dict[str, Any], metrics: dict[str, Any], target_day: str, plan: dict[str, Any], location: bool) -> bool:
    if not location:
        return False
    price = metrics.get("price")
    session_high = metrics.get("high")
    volume_ratio = latest_5m_volume_ratio(quote, target_day)
    if price is None or session_high in (None, 0) or volume_ratio is None:
        return False
    band_pct = float(plan.get("near_session_high_band_pct", RIGHT_SIDE_FACTOR_THRESHOLDS["near_session_high_band_pct"]))
    max_volume = float(plan.get("volume_fade_max_5m_ratio", RIGHT_SIDE_FACTOR_THRESHOLDS["volume_fade_max_5m_ratio"]))
    return price >= session_high * (1 - band_pct / 100) and volume_ratio <= max_volume


def avg_line_fade_plus_weak_5m_close(metrics: dict[str, Any], quote: dict[str, Any], target_day: str, location: bool) -> bool:
    if not location:
        return False
    price_vs_avg = metrics.get("price_vs_avg_pct")
    close_position = latest_bar_context(quote, target_day).get("close_position")
    return price_vs_avg is not None and price_vs_avg < 0 and close_position is not None and close_position <= 0.45


def factor_context_with_intraday(plan: dict[str, Any], quote: dict[str, Any], metrics: dict[str, Any], target_day: str) -> dict[str, Any]:
    base = plan.get("factor_context")
    if not isinstance(base, dict):
        return {}
    context = dict(base)
    score = int(harness.as_number(context.get("capital_retreat_score")) or 0)
    observed = set(context.get("capital_retreat_observed_components") or [])
    missing = set(context.get("missing_components") or [])
    live_ratio = eastmoney_live_volume_ratio(quote)
    price_vs_avg = metrics.get("price_vs_avg_pct")
    five_ratio = latest_5m_volume_ratio(quote, target_day)
    close_position = latest_bar_context(quote, target_day).get("close_position")
    distribution = False
    if live_ratio is not None and price_vs_avg is not None:
        observed.add("price_volume_distribution")
        if live_ratio >= 2.0 and price_vs_avg <= 0.1:
            distribution = True
    elif five_ratio is not None and close_position is not None:
        observed.add("price_volume_distribution")
        if close_position <= 0.45 and five_ratio >= 1.10:
            distribution = True
    else:
        missing.add("price_volume_distribution")
    if distribution:
        score += 25
    if close_position is not None:
        observed.add("weak_close")
        ctx = latest_bar_context(quote, target_day)
        last_close = ctx.get("last_close")
        prev_close = ctx.get("prev_close")
        if close_position <= 0.45 or (last_close is not None and prev_close is not None and last_close < prev_close):
            score += 15
    else:
        missing.add("weak_close")
    context["capital_retreat_score"] = score
    context["capital_retreat_observed_components"] = sorted(observed)
    context["missing_components"] = sorted(missing)
    context["capital_retreat_flag"] = score >= int(RIGHT_SIDE_FACTOR_THRESHOLDS["capital_retreat_flag_score"]) and len(observed) >= int(RIGHT_SIDE_FACTOR_THRESHOLDS["capital_retreat_min_components"])
    return context


def intraday_kline_confirmation(rule: dict[str, Any], quote: dict[str, Any], plan: dict[str, Any]) -> tuple[list[dict[str, Any]], list[str]]:
    if not plan.get("require_intraday_kline", True):
        return [], []
    bars = quote.get("minute_bars_5m")
    if not isinstance(bars, list) or len(bars) < 6:
        error = str(quote.get("minute_kline_error") or "")
        return [], [f"5分钟K线不足{len(bars) if isinstance(bars, list) else 0}根" + (f": {error}" if error else "")]

    target_day = str(rule.get("target_day") or "").strip()
    valid_bars = target_minute_bars(quote, target_day)
    if len(valid_bars) < 6:
        return [], [f"5分钟K线日期未更新到{target_day}"]

    recent = valid_bars[-6:]
    last = recent[-1]
    prev = recent[-2]
    last_close = harness.as_number(last.get("close"))
    last_open = harness.as_number(last.get("open"))
    last_volume = harness.as_number(last.get("volume"))
    prev_close = harness.as_number(prev.get("close"))
    support = harness.as_number(plan.get("support_level"))
    breakout = harness.as_number(plan.get("breakout_level"))
    support_buffer = float(plan.get("support_buffer_pct", 0.8))
    min_close_position = float(plan.get("min_5m_close_position", 0.55))
    min_volume_ratio = float(plan.get("min_5m_volume_ratio", 1.05))
    min_recent_green = int(plan.get("min_recent_green_5m", 2))
    reasons: list[dict[str, Any]] = []
    blockers: list[str] = []

    if last_close is None or last_open is None or last_volume is None:
        return [], ["最新5分钟K线字段不完整"]

    baseline_volumes = [
        harness.as_number(bar.get("volume"))
        for bar in recent[:-1]
        if harness.as_number(bar.get("volume")) is not None
    ]
    avg_baseline_volume = sum(baseline_volumes) / len(baseline_volumes) if baseline_volumes else None
    volume_ratio = None
    if avg_baseline_volume not in (None, 0):
        volume_ratio = last_volume / avg_baseline_volume
    if volume_ratio is not None and volume_ratio >= min_volume_ratio:
        reasons.append(signal_reason("right_side_5m_volume", "5分钟量能放大", f"最新5分钟量能 {volume_ratio:.2f}x", "volume", 4))
    else:
        blockers.append("最新5分钟量能未放大")

    close_position = bar_close_position(last)
    if close_position is not None and close_position >= min_close_position:
        reasons.append(signal_reason("right_side_5m_close_strong", "5分钟K线收在上半区", f"收盘位置 {close_position * 100:.1f}%", "up", 3))
    else:
        blockers.append("最新5分钟K线收盘位置偏弱")

    green_count = 0
    for bar in recent[-3:]:
        close = harness.as_number(bar.get("close"))
        open_price = harness.as_number(bar.get("open"))
        if close is not None and open_price is not None and close >= open_price:
            green_count += 1
    if green_count >= min_recent_green:
        reasons.append(signal_reason("right_side_5m_continuation", "最近5分钟K线承接延续", f"近3根阳/平K {green_count}根", "up", 2))
    else:
        blockers.append("最近5分钟K线延续不足")

    if prev_close is not None and last_close >= prev_close:
        reasons.append(signal_reason("right_side_5m_reclaim", "最新5分钟收盘不低于上一根", f"{last_close:.2f} >= {prev_close:.2f}", "up", 2))
    else:
        blockers.append("最新5分钟收盘走弱")

    recent_low = min(
        harness.as_number(bar.get("low"))
        for bar in recent[-3:]
        if harness.as_number(bar.get("low")) is not None
    )
    if support not in (None, 0):
        if recent_low >= support * (1 - support_buffer / 100):
            reasons.append(signal_reason("right_side_5m_support", "5分钟回踩不破支撑", f"近3根低点 {recent_low:.2f}", "up", 3))
        else:
            blockers.append("5分钟回踩跌破支撑")

    if breakout not in (None, 0):
        if last_close >= breakout or max(harness.as_number(bar.get("close")) or 0 for bar in recent[-3:]) >= breakout:
            reasons.append(signal_reason("right_side_5m_trigger", "5分钟收复/触及触发位", f"触发位 {breakout:.2f}", "up", 3))
        else:
            blockers.append("5分钟未收复触发位")

    return reasons, blockers


def pullback_stabilization_signal_candidate(
    rule: dict[str, Any],
    quote: dict[str, Any],
    plan: dict[str, Any],
    metrics: dict[str, Any],
) -> dict[str, Any] | None:
    if not plan.get("pullback_stabilization_enabled"):
        return None
    target_day = str(rule.get("target_day") or "").strip()
    quote_date = str(quote.get("quote_date") or "").strip()
    if quote_date and target_day and quote_date != target_day:
        return None

    price = metrics.get("price")
    if price is None:
        return None

    support = harness.as_number(plan.get("pullback_support_level") or plan.get("support_level"))
    if support in (None, 0):
        return None
    zone_pct = float(plan.get("pullback_zone_pct", 1.8))
    lower = harness.as_number(plan.get("pullback_zone_lower"))
    upper = harness.as_number(plan.get("pullback_zone_upper"))
    zone_lower = float(lower) if lower is not None else float(support) * (1 - zone_pct / 100)
    zone_upper = float(upper) if upper is not None else float(support) * (1 + zone_pct / 100)
    if zone_lower > zone_upper:
        zone_lower, zone_upper = zone_upper, zone_lower

    bars = target_minute_bars(quote, target_day)
    lows = [
        harness.as_number(bar.get("low"))
        for bar in bars[-6:]
        if isinstance(bar, dict) and harness.as_number(bar.get("low")) is not None
    ]
    intraday_low = metrics.get("low")
    observed_low = min([value for value in [intraday_low, *lows] if value is not None], default=None)
    if observed_low is None:
        observed_low = price

    reasons: list[dict[str, Any]] = []
    blockers: list[str] = []
    if observed_low <= zone_upper and price >= zone_lower:
        reasons.append(signal_reason("pullback_touch_zone", "回踩进入观察区", f"观察区 {zone_lower:.2f}-{zone_upper:.2f}", "down", 4))
    else:
        blockers.append("未回踩到观察区或回踩后未修复")

    undercut_pct = float(plan.get("pullback_max_undercut_pct", 0.8))
    if observed_low < zone_lower * (1 - undercut_pct / 100):
        blockers.append(f"回踩低点明显跌破观察区下沿{zone_lower:.2f}")

    support_buffer = float(plan.get("pullback_support_buffer_pct", plan.get("support_buffer_pct", 0.8)))
    if price >= float(support) * (1 - support_buffer / 100):
        reasons.append(signal_reason("pullback_above_support", "现价重新守住支撑", f"支撑 {float(support):.2f}", "up", 3))
    else:
        blockers.append(f"未重新守住支撑{float(support):.2f}")

    max_rebound_pct = float(plan.get("pullback_max_rebound_from_support_pct", 5.0))
    if price > float(support) * (1 + max_rebound_pct / 100):
        blockers.append(f"企稳后反弹距支撑超过{max_rebound_pct:.1f}%")

    max_pct = float(plan.get("pullback_max_pct_change_pct", plan.get("max_intraday_chase_pct", 7.5)))
    pct = metrics.get("pct_change")
    if pct is not None and pct > max_pct:
        blockers.append(f"涨幅{pct:.2f}%超过回调企稳追价上限{max_pct:.1f}%")

    price_vs_avg = metrics.get("price_vs_avg_pct")
    if plan.get("require_pullback_avg_line", True):
        if price_vs_avg is not None and price_vs_avg >= 0:
            reasons.append(signal_reason("pullback_avg_reclaim", "重新站上分时均价线", f"价/均 {price_vs_avg:.2f}%", "up", 3))
        else:
            blockers.append("回调后未重新站上分时均价线")

    five_min_volume_ratio = latest_5m_volume_ratio(quote, target_day)
    if len(bars) >= 3:
        last = bars[-1]
        prev = bars[-2]
        last_close = harness.as_number(last.get("close"))
        prev_close = harness.as_number(prev.get("close"))
        last_open = harness.as_number(last.get("open"))
        close_position = bar_close_position(last)
        if close_position is not None and close_position >= float(plan.get("pullback_min_5m_close_position", 0.55)):
            reasons.append(signal_reason("pullback_5m_close_strong", "5分钟K线收在上半区", f"收盘位置 {close_position * 100:.1f}%", "up", 3))
        else:
            blockers.append("5分钟K线收盘位置偏弱")
        if last_close is not None and prev_close is not None and last_close >= prev_close:
            reasons.append(signal_reason("pullback_5m_reclaim", "最新5分钟止跌回升", f"{last_close:.2f} >= {prev_close:.2f}", "up", 2))
        else:
            blockers.append("最新5分钟未止跌回升")
        if last_close is not None and last_open is not None and last_close >= last_open:
            reasons.append(signal_reason("pullback_green_bar", "最新5分钟阳/平K", f"{last_close:.2f} >= {last_open:.2f}", "up", 1))
    else:
        blockers.append("5分钟K线未更新到今日")

    volume_confirmed = False
    live_volume_ratio = eastmoney_live_volume_ratio(quote)
    if (
        live_volume_ratio is not None
        and live_volume_ratio <= float(plan.get("pullback_shrink_volume_ratio_max", 0.95))
    ):
        reasons.append(signal_reason("pullback_shrink_volume", "缩量回踩承接", f"量比 {live_volume_ratio:.2f}", "volume", 3))
        volume_confirmed = True
    if (
        five_min_volume_ratio is not None
        and five_min_volume_ratio >= float(plan.get("pullback_min_5m_volume_ratio", 1.05))
        and (price_vs_avg is None or price_vs_avg >= 0)
    ):
        reasons.append(signal_reason("pullback_5m_volume_repair", "5分钟放量修复并站均价线", f"5分钟量能 {five_min_volume_ratio:.2f}x", "volume", 3))
        volume_confirmed = True
    if plan.get("require_pullback_volume_price", True) and not volume_confirmed:
        blockers.append("回调企稳缺少缩量承接或5分钟放量修复")

    amount = metrics.get("amount")
    min_amount = harness.as_number(plan.get("pullback_min_amount", plan.get("min_amount")))
    if min_amount not in (None, 0):
        if amount is not None and amount >= min_amount:
            reasons.append(signal_reason("pullback_amount", "成交额达到回调确认门槛", f"成交额 {format_amount(amount)}", "volume", 2))
        elif amount is not None:
            blockers.append(f"成交额不足{format_amount(min_amount)}")

    if blockers:
        return None
    if len(reasons) < int(plan.get("min_pullback_reasons", 5)):
        return None
    factor_context = plan.get("factor_context") if isinstance(plan.get("factor_context"), dict) else {}
    if (
        factor_context
        and factor_context.get("t_buy_gate_status") not in (None, "", "pass")
        and not plan.get("allow_blocked_factor_context_signal")
    ):
        return None

    signal_type = "pullback_stabilization_buy_watch"
    return {
        "signal_type": signal_type,
        "signal_key": f"{rule.get('target_day')}:{rule.get('kind')}:{rule.get('source_id')}:{signal_type}",
        "explanation": "回调企稳候选触发：价格回踩观察区后重新守住支撑和分时均价线，5分钟K线转强，并出现缩量承接或5分钟量能修复；这是建仓观察提醒，不是自动买入指令。",
        "pct_change": pct,
        "metrics": {
            **metrics,
            "pullback_support_level": support,
            "pullback_zone_lower": zone_lower,
            "pullback_zone_upper": zone_upper,
            "observed_pullback_low": observed_low,
            "latest_5m_volume_ratio": five_min_volume_ratio,
        },
        "trigger_reasons": sorted(reasons, key=lambda item: int(item.get("weight") or 0), reverse=True),
    }


def technical_right_side_signal_candidate(rule: dict[str, Any], quote: dict[str, Any]) -> dict[str, Any] | None:
    if rule.get("technical_signal_strategy") != "right_side_v1":
        return None
    plan = rule.get("right_side_plan")
    if not isinstance(plan, dict):
        return None

    metrics = quote_metrics(rule, quote)
    holding_signal = holding_breakdown_signal_candidate(rule, quote, plan, metrics)
    if holding_signal:
        return holding_signal
    take_profit_signal = holding_take_profit_signal_candidate(rule, quote, plan, metrics)
    if take_profit_signal:
        return take_profit_signal
    holding_t_signal = holding_t_signal_candidate(rule, quote, plan, metrics)
    if holding_t_signal:
        return holding_t_signal
    pullback_signal = pullback_stabilization_signal_candidate(rule, quote, plan, metrics)
    if pullback_signal:
        return pullback_signal
    if plan.get("disable_standard_right_side_buy"):
        return None
    price = metrics.get("price")
    if price is None:
        return None
    prev_close = harness.as_number(quote.get("prev_close")) or metrics.get("reference_price")
    ma20 = harness.as_number(plan.get("ma20"))
    support_level = harness.as_number(plan.get("support_level"))
    breakout_level = harness.as_number(plan.get("breakout_level"))
    avg20_volume = harness.as_number(plan.get("avg20_volume"))
    pct = metrics.get("pct_change")
    open_price = metrics.get("open")
    avg_line = metrics.get("avg_price")
    volume = metrics.get("volume")
    low = metrics.get("low")

    dist_ma20 = None
    if ma20 not in (None, 0):
        dist_ma20 = (price - ma20) / ma20 * 100
    open_pct = None
    if open_price is not None and prev_close not in (None, 0):
        open_pct = (open_price - prev_close) / prev_close * 100

    max_gap_up = float(plan.get("max_gap_up_pct", 5.5))
    max_intraday_chase = float(plan.get("max_intraday_chase_pct", 7.5))
    max_dist_ma20 = float(plan.get("max_dist_ma20_pct", 18.0))
    min_pct = float(plan.get("min_pct_change_pct", 0.5))
    support_buffer = float(plan.get("support_buffer_pct", 0.8))
    min_volume_progress = float(plan.get("min_volume_progress_ratio", 1.15))
    min_amount = float(plan.get("min_amount", 50_000_000))

    reasons: list[dict[str, Any]] = []
    blockers: list[str] = []

    if pct is not None and pct >= min_pct:
        reasons.append(signal_reason("right_side_price", "价格进入右侧区", f"涨跌幅 {pct:.2f}%", "up", 3))
    else:
        blockers.append(f"涨幅不足{min_pct:.1f}%")

    if open_pct is not None and open_pct > max_gap_up:
        blockers.append(f"高开{open_pct:.2f}%超过{max_gap_up:.1f}%")
    if pct is not None and pct > max_intraday_chase:
        blockers.append(f"盘中涨幅{pct:.2f}%超过追价上限{max_intraday_chase:.1f}%")

    if support_level not in (None, 0):
        if price >= support_level * (1 - support_buffer / 100):
            reasons.append(signal_reason("right_side_support", "未破右侧支撑", f"支撑 {support_level:.2f}", "up", 3))
        else:
            blockers.append(f"跌破支撑{support_level:.2f}")
        if low is not None and low < support_level * (1 - support_buffer * 1.5 / 100):
            blockers.append(f"日内低点明显击穿支撑{support_level:.2f}")

    if breakout_level not in (None, 0):
        if price >= breakout_level:
            reasons.append(signal_reason("right_side_breakout", "突破/收复触发位", f"触发位 {breakout_level:.2f}", "up", 4))
        elif price >= breakout_level * 0.99 and metrics.get("price_vs_avg_pct") is not None and metrics["price_vs_avg_pct"] >= 0:
            reasons.append(signal_reason("right_side_reclaim", "临近触发位且站上均价线", f"触发位 {breakout_level:.2f}", "up", 3))
        else:
            blockers.append(f"未收复触发位{breakout_level:.2f}")

    if dist_ma20 is not None:
        if dist_ma20 <= max_dist_ma20:
            reasons.append(signal_reason("right_side_not_overheated", "20日线乖离可控", f"距MA20 {dist_ma20:.2f}%", "neutral", 2))
        else:
            blockers.append(f"距MA20 {dist_ma20:.2f}%过高")

    price_vs_avg = metrics.get("price_vs_avg_pct")
    if plan.get("require_avg_line", True):
        if avg_line not in (None, 0) and price_vs_avg is not None and price_vs_avg >= 0:
            reasons.append(signal_reason("right_side_avg_line", "站上分时均价线", f"价/均 {price_vs_avg:.2f}%", "up", 3))
        else:
            blockers.append("未站上分时均价线")

    quote_date = str(quote.get("quote_date") or "").strip()
    target_day = str(rule.get("target_day") or "").strip()
    if quote_date and target_day and quote_date != target_day:
        blockers.append(f"行情日期{quote_date}不是监控日{target_day}")

    kline_reasons, kline_blockers = intraday_kline_confirmation(rule, quote, plan)
    reasons.extend(kline_reasons)
    blockers.extend(kline_blockers)

    amount = metrics.get("amount")
    if amount is not None and amount >= min_amount:
        reasons.append(signal_reason("right_side_amount", "成交额达到监控门槛", f"成交额 {format_amount(amount)}", "volume", 2))
    elif amount is not None:
        blockers.append(f"成交额不足{format_amount(min_amount)}")

    volume_progress_ratio = None
    volume_for_progress = volume
    if quote.get("provider") == "eastmoney" and volume_for_progress is not None:
        # Eastmoney f5 is in hands, while Sina daily avg20 volume is in shares.
        volume_for_progress *= 100
    if avg20_volume not in (None, 0) and volume_for_progress is not None:
        expected_volume = avg20_volume * session_elapsed_ratio()
        if expected_volume:
            volume_progress_ratio = volume_for_progress / expected_volume
    if min_volume_progress > 0:
        if volume_progress_ratio is not None and volume_progress_ratio >= min_volume_progress:
            reasons.append(signal_reason("right_side_volume_progress", "量能进度达标", f"进度量比 {volume_progress_ratio:.2f}", "volume", 3))
        elif volume_progress_ratio is not None:
            blockers.append(f"量能进度{volume_progress_ratio:.2f}不足{min_volume_progress:.2f}")

    if blockers:
        return None
    if len(reasons) < int(plan.get("min_confirming_reasons", 5)):
        return None
    factor_context = plan.get("factor_context") if isinstance(plan.get("factor_context"), dict) else {}
    if (
        factor_context
        and factor_context.get("offensive_gate_status") != "pass"
        and not plan.get("allow_blocked_factor_context_signal")
    ):
        return None
    signal_type = "right_side_buy_watch"
    return {
        "signal_type": signal_type,
        "signal_key": f"{rule.get('target_day')}:{rule.get('kind')}:{rule.get('source_id')}:{signal_type}",
        "explanation": "右侧买点候选触发：趋势支撑、触发位、分时均价线、成交额/量能进度同时通过；执行前仍需人工确认板块强度和仓位上限。",
        "pct_change": pct,
        "metrics": {**metrics, "dist_ma20_pct": dist_ma20, "open_pct": open_pct, "volume_progress_ratio": volume_progress_ratio},
        "trigger_reasons": sorted(reasons, key=lambda item: int(item.get("weight") or 0), reverse=True),
    }


def holding_breakdown_signal_candidate(
    rule: dict[str, Any],
    quote: dict[str, Any],
    plan: dict[str, Any],
    metrics: dict[str, Any],
) -> dict[str, Any] | None:
    if not plan.get("holding_observation"):
        return None
    price = metrics.get("price")
    breakdown_level = harness.as_number(plan.get("stop_loss_level") or plan.get("breakdown_level") or plan.get("support_level"))
    pct = metrics.get("pct_change")
    if price is None or breakdown_level in (None, 0):
        return None

    quote_date = str(quote.get("quote_date") or "").strip()
    target_day = str(rule.get("target_day") or "").strip()
    if quote_date and target_day and quote_date != target_day:
        return None

    reasons: list[dict[str, Any]] = []
    blockers: list[str] = []
    if price <= breakdown_level:
        reasons.append(signal_reason("stop_loss_price", "跌破止损保护位", f"现价 {price:.2f} <= {breakdown_level:.2f}", "down", 4))
    else:
        blockers.append("未跌破止损位")
    if pct is not None and pct <= -1.0:
        reasons.append(signal_reason("stop_loss_pct", "跌幅进入止损复核区", f"涨跌幅 {pct:.2f}%", "down", 3))
    else:
        blockers.append("跌幅不足")
    price_vs_avg = metrics.get("price_vs_avg_pct")
    if price_vs_avg is not None and price_vs_avg <= -0.2:
        reasons.append(signal_reason("stop_loss_avg_line", "跌破分时均价线", f"价/均 {price_vs_avg:.2f}%", "down", 3))
    else:
        blockers.append("未明显跌破分时均价线")
    ma10 = harness.as_number(plan.get("ma10"))
    ma20 = harness.as_number(plan.get("ma20"))
    if ma10 not in (None, 0) and price < ma10:
        reasons.append(signal_reason("stop_loss_ma10_break", "跌破短趋势线", f"现价 {price:.2f} < MA10 {ma10:.2f}", "down", 2))
    if ma20 not in (None, 0) and price < ma20:
        reasons.append(signal_reason("stop_loss_ma20_break", "跌破中期趋势线", f"现价 {price:.2f} < MA20 {ma20:.2f}", "down", 3))

    volume_confirmed = False
    volume_ratio = metrics.get("volume_ratio")
    if volume_ratio is not None and volume_ratio >= float(plan.get("stop_loss_volume_ratio_min", 1.2)):
        reasons.append(signal_reason("stop_loss_volume_expand", "放量破位", f"量比 {volume_ratio:.2f}", "volume", 3))
        volume_confirmed = True
    five_min_volume_ratio = latest_5m_volume_ratio(quote, target_day)
    if five_min_volume_ratio is not None and five_min_volume_ratio >= float(plan.get("stop_loss_5m_volume_ratio_min", 1.2)):
        reasons.append(signal_reason("stop_loss_5m_volume_expand", "5分钟放量下杀", f"5分钟量能 {five_min_volume_ratio:.2f}x", "volume", 3))
        volume_confirmed = True

    target_bars = target_minute_bars(quote, target_day)
    if len(target_bars) >= 3:
        last = target_bars[-1]
        prev = target_bars[-2]
        last_close = harness.as_number(last.get("close"))
        prev_close = harness.as_number(prev.get("close"))
        last_open = harness.as_number(last.get("open"))
        if last_close is not None and prev_close is not None and last_close < prev_close:
            reasons.append(signal_reason("stop_loss_5m_down", "最新5分钟收盘走弱", f"{last_close:.2f} < {prev_close:.2f}", "down", 2))
        if last_close is not None and last_open is not None and last_close < last_open:
            reasons.append(signal_reason("stop_loss_5m_green_fail", "最新5分钟阴线", f"{last_close:.2f} < {last_open:.2f}", "down", 2))
    else:
        blockers.append("5分钟K线未更新到今日")

    if plan.get("require_stop_loss_volume_price") and not volume_confirmed:
        return None
    min_reasons = int(plan.get("min_stop_loss_reasons", 4))
    factor_context = plan.get("factor_context") if isinstance(plan.get("factor_context"), dict) else {}
    stock_rs_score = harness.as_number(factor_context.get("stock_relative_strength_score")) if factor_context else None
    if (
        factor_context.get("sector_retreat_flag")
        and factor_context.get("stock_rs_valid")
        and stock_rs_score is not None
        and stock_rs_score < 45
    ):
        min_reasons = max(int(RIGHT_SIDE_FACTOR_THRESHOLDS["min_stop_loss_reasons_floor"]), min_reasons - 1)
    if blockers and len(reasons) < min_reasons:
        return None
    if len(reasons) < min_reasons:
        return None
    signal_type = "stop_loss_sell_watch"
    return {
        "signal_type": signal_type,
        "signal_key": f"{rule.get('target_day')}:{rule.get('kind')}:{rule.get('source_id')}:{signal_type}",
        "explanation": "止损卖出候选触发：价格跌破止损保护位，趋势/分时均价线/5分钟K线同步走弱，并完成量价确认；执行前必须人工确认可用股份、仓位和板块状态。",
        "pct_change": pct,
        "metrics": {**metrics, "stop_loss_level": breakdown_level, "breakdown_level": breakdown_level, "latest_5m_volume_ratio": five_min_volume_ratio},
        "trigger_reasons": sorted(reasons, key=lambda item: int(item.get("weight") or 0), reverse=True),
    }


def holding_take_profit_signal_candidate(
    rule: dict[str, Any],
    quote: dict[str, Any],
    plan: dict[str, Any],
    metrics: dict[str, Any],
) -> dict[str, Any] | None:
    if not plan.get("holding_observation") or not plan.get("take_profit_enabled"):
        return None
    price = metrics.get("price")
    take_profit_level = harness.as_number(plan.get("take_profit_level") or plan.get("t_sell_level"))
    pct = metrics.get("pct_change")
    if price is None or take_profit_level in (None, 0):
        return None

    quote_date = str(quote.get("quote_date") or "").strip()
    target_day = str(rule.get("target_day") or "").strip()
    if quote_date and target_day and quote_date != target_day:
        return None

    zone_pct = float(plan.get("take_profit_zone_pct", 0.5))
    min_pct = float(plan.get("take_profit_min_pct", 2.0))
    min_reasons = int(plan.get("min_take_profit_reasons", 3))
    intraday_high = metrics.get("high")
    location = sell_location_reached(price, intraday_high, take_profit_level, zone_pct, plan)
    if not location:
        return None
    factor_context = factor_context_with_intraday(plan, quote, metrics, target_day)

    reasons: list[dict[str, Any]] = [
        signal_reason("take_profit_zone", "触及止盈观察位", f"止盈 {take_profit_level:.2f}", "up", 4)
    ]
    if pct is not None and pct >= min_pct:
        reasons.append(signal_reason("take_profit_pct", "涨幅达到止盈复核区", f"涨跌幅 {pct:.2f}%", "up", 2))

    avg_line_fade = avg_line_fade_plus_weak_5m_close(metrics, quote, target_day, location)
    price_vs_avg = metrics.get("price_vs_avg_pct")
    if avg_line_fade:
        reasons.append(signal_reason("take_profit_avg_fade", "止盈位附近未能强站均价线", f"价/均 {price_vs_avg:.2f}%", "down", 3))

    capital_retreat_confirmed = bool(factor_context.get("capital_retreat_flag"))
    distribution_confirmed = capital_retreat_confirmed or (avg_line_fade and not plan.get("require_take_profit_volume_price"))
    if capital_retreat_confirmed:
        reasons.append(signal_reason("take_profit_capital_retreat", "高层因子显示资金退潮", f"退潮分 {factor_context.get('capital_retreat_score')}", "down", 4))
    live_volume_ratio = eastmoney_live_volume_ratio(quote)
    if live_volume_ratio is not None and live_volume_ratio >= float(plan.get("take_profit_volume_ratio_strong", 2.0)):
        reasons.append(signal_reason("take_profit_volume_expand", "放量冲高滞涨", f"量比 {live_volume_ratio:.2f}", "volume", 3))
        distribution_confirmed = True
    elif shrink_rally(quote, metrics, target_day, plan, location):
        volume_ratio = latest_5m_volume_ratio(quote, target_day)
        reasons.append(signal_reason("take_profit_shrink_rally", "缩量冲高", f"量比 {volume_ratio:.2f}", "volume", 3))
        distribution_confirmed = True

    five_min_volume_ratio = latest_5m_volume_ratio(quote, target_day)
    bars = target_minute_bars(quote, target_day)
    if len(bars) >= 3:
        last = bars[-1]
        prev = bars[-2]
        last_close = harness.as_number(last.get("close"))
        prev_close = harness.as_number(prev.get("close"))
        last_open = harness.as_number(last.get("open"))
        close_position = bar_close_position(last)
        if close_position is not None and close_position <= float(plan.get("take_profit_max_close_position", 0.50)):
            reasons.append(signal_reason("take_profit_5m_fade", "5分钟冲高回落", f"收盘位置 {close_position * 100:.1f}%", "down", 3))
        if last_close is not None and prev_close is not None and last_close < prev_close:
            reasons.append(signal_reason("take_profit_5m_down", "最新5分钟收盘走弱", f"{last_close:.2f} < {prev_close:.2f}", "down", 3))
        if last_close is not None and last_open is not None and last_close < last_open:
            reasons.append(signal_reason("take_profit_5m_red", "最新5分钟阴线", f"{last_close:.2f} < {last_open:.2f}", "down", 2))
        if five_min_volume_fade(quote, target_day, plan, location):
            reasons.append(signal_reason("take_profit_5m_volume_fade", "5分钟放量冲高回落", f"5分钟量能 {five_min_volume_ratio:.2f}x", "volume", 3))
            distribution_confirmed = True

    sector_score = harness.as_number(factor_context.get("sector_strength_score")) if factor_context else None
    stock_rs_score = harness.as_number(factor_context.get("stock_relative_strength_score")) if factor_context else None
    if sector_score is not None and stock_rs_score is not None and sector_score >= 70 and stock_rs_score >= 70:
        distribution_confirmed = bool(factor_context.get("capital_retreat_flag")) or five_min_volume_fade(quote, target_day, plan, location)
    if plan.get("require_take_profit_volume_price") and not distribution_confirmed:
        return None
    if len(reasons) < min_reasons or not distribution_confirmed:
        return None
    signal_type = "take_profit_sell_watch"
    return {
        "signal_type": signal_type,
        "signal_key": f"{rule.get('target_day')}:{rule.get('kind')}:{rule.get('source_id')}:{signal_type}",
        "explanation": "止盈卖出候选触发：价格触及止盈观察位后出现放量滞涨、缩量冲高或5分钟冲高回落等量价背离；适合人工复核分批落袋或反T卖腿。",
        "pct_change": pct,
        "metrics": {**metrics, "take_profit_level": take_profit_level, "latest_5m_volume_ratio": five_min_volume_ratio},
        "trigger_reasons": sorted(reasons, key=lambda item: int(item.get("weight") or 0), reverse=True),
    }


def holding_t_signal_candidate(
    rule: dict[str, Any],
    quote: dict[str, Any],
    plan: dict[str, Any],
    metrics: dict[str, Any],
) -> dict[str, Any] | None:
    if not plan.get("holding_t_enabled"):
        return None
    price = metrics.get("price")
    if price is None:
        return None
    quote_date = str(quote.get("quote_date") or "").strip()
    target_day = str(rule.get("target_day") or "").strip()
    if quote_date and target_day and quote_date != target_day:
        return None

    bars = target_minute_bars(quote, target_day)
    if len(bars) < 3:
        return None
    last = bars[-1]
    prev = bars[-2]
    last_close = harness.as_number(last.get("close"))
    prev_close = harness.as_number(prev.get("close"))
    last_open = harness.as_number(last.get("open"))
    last_high = harness.as_number(last.get("high"))
    last_low = harness.as_number(last.get("low"))
    if last_close is None:
        return None

    price_vs_avg = metrics.get("price_vs_avg_pct")
    pct = metrics.get("pct_change")
    intraday_high = metrics.get("high")
    intraday_low = metrics.get("low")
    close_position = bar_close_position(last)
    t_buy_level = harness.as_number(plan.get("t_buy_level") or plan.get("support_level"))
    t_sell_level = harness.as_number(plan.get("t_sell_level") or plan.get("breakout_level"))
    buy_zone_pct = float(plan.get("t_buy_zone_pct", 0.8))
    sell_zone_pct = float(plan.get("t_sell_zone_pct", 0.5))
    volume_ratio = metrics.get("volume_ratio")
    five_min_volume_ratio = latest_5m_volume_ratio(quote, target_day)

    sell_reasons: list[dict[str, Any]] = []
    sell_distribution_confirmed = False
    if t_sell_level not in (None, 0):
        reached_sell = sell_location_reached(price, intraday_high, t_sell_level, sell_zone_pct, plan)
        factor_context = factor_context_with_intraday(plan, quote, metrics, target_day)
        if factor_context.get("capital_retreat_flag"):
            sell_reasons.append(signal_reason("holding_t_sell_capital_retreat", "高层因子显示资金退潮", f"退潮分 {factor_context.get('capital_retreat_score')}", "down", 4))
            sell_distribution_confirmed = True
        if reached_sell:
            sell_reasons.append(signal_reason("holding_t_sell_zone", "进入T卖出观察位", f"卖出观察 {t_sell_level:.2f}", "up", 4))
        if pct is not None and pct >= float(plan.get("t_sell_min_pct", 1.5)):
            sell_reasons.append(signal_reason("holding_t_sell_strength", "涨幅达到T卖出观察区", f"涨跌幅 {pct:.2f}%", "up", 2))
        if close_position is not None and close_position <= float(plan.get("t_sell_max_close_position", 0.45)):
            sell_reasons.append(signal_reason("holding_t_sell_fade", "5分钟冲高回落", f"收盘位置 {close_position * 100:.1f}%", "down", 3))
        if prev_close is not None and last_close < prev_close:
            sell_reasons.append(signal_reason("holding_t_sell_5m_down", "最新5分钟收盘走弱", f"{last_close:.2f} < {prev_close:.2f}", "down", 3))
        live_volume_ratio = eastmoney_live_volume_ratio(quote)
        if live_volume_ratio is not None and live_volume_ratio >= float(plan.get("t_sell_volume_ratio_strong", 2.0)):
            sell_reasons.append(signal_reason("holding_t_sell_volume_expand", "T卖区放量滞涨", f"量比 {live_volume_ratio:.2f}", "volume", 3))
            sell_distribution_confirmed = True
        elif shrink_rally(quote, metrics, target_day, plan, reached_sell):
            sell_reasons.append(signal_reason("holding_t_sell_shrink_rally", "T卖区缩量冲高", f"5分钟量能 {five_min_volume_ratio:.2f}x", "volume", 3))
            sell_distribution_confirmed = True
        if five_min_volume_fade(quote, target_day, plan, reached_sell):
            sell_reasons.append(signal_reason("holding_t_sell_5m_volume_fade", "5分钟放量冲高回落", f"5分钟量能 {five_min_volume_ratio:.2f}x", "volume", 3))
            sell_distribution_confirmed = True
        if avg_line_fade_plus_weak_5m_close(metrics, quote, target_day, reached_sell) and not plan.get("require_t_sell_volume_price"):
            sell_distribution_confirmed = True
        sector_score = harness.as_number(factor_context.get("sector_strength_score")) if factor_context else None
        stock_rs_score = harness.as_number(factor_context.get("stock_relative_strength_score")) if factor_context else None
        if sector_score is not None and stock_rs_score is not None and sector_score >= 70 and stock_rs_score >= 70:
            sell_distribution_confirmed = bool(factor_context.get("capital_retreat_flag")) or five_min_volume_fade(quote, target_day, plan, reached_sell)
        if (
            len(sell_reasons) >= int(plan.get("min_t_sell_reasons", 3))
            and any(reason["code"] == "holding_t_sell_zone" for reason in sell_reasons)
            and sell_distribution_confirmed
        ):
            return {
                "signal_type": "holding_t_sell_watch",
                "signal_key": f"{rule.get('target_day')}:{rule.get('kind')}:{rule.get('source_id')}:holding_t_sell_watch",
                "explanation": "T+1持仓卖出观察候选：价格进入卖出观察位，并出现放量滞涨、缩量冲高或5分钟冲高回落；只能用已有可用股份，执行前人工确认。",
                "pct_change": pct,
                "metrics": {**metrics, "t_sell_level": t_sell_level, "latest_5m_volume_ratio": five_min_volume_ratio},
                "trigger_reasons": sorted(sell_reasons, key=lambda item: int(item.get("weight") or 0), reverse=True),
            }

    buy_reasons: list[dict[str, Any]] = []
    buy_volume_confirmed = False
    if t_buy_level not in (None, 0):
        touched_buy = price <= t_buy_level * (1 + buy_zone_pct / 100)
        if intraday_low is not None:
            touched_buy = touched_buy or intraday_low <= t_buy_level * (1 + buy_zone_pct / 100)
        if touched_buy:
            buy_reasons.append(signal_reason("holding_t_buy_zone", "回踩到T买入观察位", f"买入观察 {t_buy_level:.2f}", "down", 4))
        if price_vs_avg is not None and price_vs_avg >= 0:
            buy_reasons.append(signal_reason("holding_t_buy_avg_reclaim", "重新站上分时均价线", f"价/均 {price_vs_avg:.2f}%", "up", 3))
        if close_position is not None and close_position >= float(plan.get("t_buy_min_close_position", 0.55)):
            buy_reasons.append(signal_reason("holding_t_buy_5m_strong", "5分钟收盘转强", f"收盘位置 {close_position * 100:.1f}%", "up", 3))
        if prev_close is not None and last_close >= prev_close:
            buy_reasons.append(signal_reason("holding_t_buy_5m_reclaim", "最新5分钟止跌回升", f"{last_close:.2f} >= {prev_close:.2f}", "up", 2))
        if last_open is not None and last_close >= last_open:
            buy_reasons.append(signal_reason("holding_t_buy_green_bar", "最新5分钟阳/平K", f"{last_close:.2f} >= {last_open:.2f}", "up", 1))
        if volume_ratio is not None and volume_ratio <= float(plan.get("t_buy_volume_ratio_max", 0.9)):
            buy_reasons.append(signal_reason("holding_t_buy_shrink_pullback", "缩量回踩承接", f"量比 {volume_ratio:.2f}", "volume", 3))
            buy_volume_confirmed = True
        if (
            five_min_volume_ratio is not None
            and five_min_volume_ratio >= float(plan.get("t_buy_5m_volume_ratio_min", 1.05))
            and price_vs_avg is not None
            and price_vs_avg >= 0
        ):
            buy_reasons.append(signal_reason("holding_t_buy_5m_volume_repair", "5分钟放量修复并站均价线", f"5分钟量能 {five_min_volume_ratio:.2f}x", "volume", 3))
            buy_volume_confirmed = True
        if (
            len(buy_reasons) >= int(plan.get("min_t_buy_reasons", 4))
            and any(reason["code"] == "holding_t_buy_zone" for reason in buy_reasons)
            and (not plan.get("require_t_buy_volume_price") or buy_volume_confirmed)
        ):
            factor_context = plan.get("factor_context") if isinstance(plan.get("factor_context"), dict) else {}
            if factor_context and factor_context.get("t_buy_gate_status") != "pass":
                return None
            return {
                "signal_type": "holding_t_buy_watch",
                "signal_key": f"{rule.get('target_day')}:{rule.get('kind')}:{rule.get('source_id')}:holding_t_buy_watch",
                "explanation": "T+1持仓买入观察候选：价格回踩到买入观察位后重新站稳，并出现缩量承接或5分钟放量修复；后续卖出腿只能使用已有可用股份，执行前人工确认。",
                "pct_change": pct,
                "metrics": {**metrics, "t_buy_level": t_buy_level, "latest_5m_volume_ratio": five_min_volume_ratio},
                "trigger_reasons": sorted(buy_reasons, key=lambda item: int(item.get("weight") or 0), reverse=True),
            }
    return None


def collect_signal_reasons(rule: dict[str, Any], quote: dict[str, Any], metrics: dict[str, Any]) -> list[dict[str, Any]]:
    action = str(rule.get("action") or "")
    reasons: list[dict[str, Any]] = []
    price = metrics["price"]
    reference = metrics["reference_price"]
    pct = metrics["pct_change"]
    amount = metrics["amount"]
    volume_ratio = metrics["volume_ratio"]
    price_vs_avg_pct = metrics["price_vs_avg_pct"]
    intraday_position = metrics["intraday_position"]

    if pct is not None and pct >= 2.0:
        reasons.append(signal_reason("price_strength", "涨幅达到强势阈值", f"涨跌幅 {pct:.2f}%", "up", 3))
    elif pct is not None and pct <= -2.0:
        reasons.append(signal_reason("price_weakness", "跌幅达到弱势阈值", f"涨跌幅 {pct:.2f}%", "down", 3))
    if crossed_up(price, reference, 0.015):
        reasons.append(signal_reason("reference_break_up", "站上参考价上沿", f"较参考价高出约1.5%以上，参考价 {reference}", "up", 2))
    if crossed_down(price, reference, 0.015):
        reasons.append(signal_reason("reference_break_down", "跌破参考价下沿", f"较参考价低出约1.5%以上，参考价 {reference}", "down", 2))

    for level in planned_price_levels(rule):
        if price is None:
            continue
        distance_pct = abs(price - level) / level * 100
        if distance_pct <= 0.35:
            reasons.append(signal_reason("planned_price_touch", "触及计划价格节点", f"现价 {price:.2f} 距计划价 {level:.2f} 约 {distance_pct:.2f}%", "neutral", 4))
        elif reference is not None and level >= reference and price > level:
            reasons.append(signal_reason("planned_upper_break", "突破计划上沿", f"现价 {price:.2f} 高于计划价 {level:.2f}", "up", 4))
        elif reference is not None and level <= reference and price < level:
            reasons.append(signal_reason("planned_lower_break", "跌破计划下沿", f"现价 {price:.2f} 低于计划价 {level:.2f}", "down", 4))

    if volume_ratio is not None:
        if volume_ratio >= 3.0:
            reasons.append(signal_reason("volume_ratio_extreme", "量比极强", f"量比 {volume_ratio:.2f}", "volume", 3))
        elif volume_ratio >= 2.0:
            reasons.append(signal_reason("volume_ratio_high", "量比放大", f"量比 {volume_ratio:.2f}", "volume", 2))
        elif volume_ratio <= 0.60 and ("买入" in action or "观察" in action):
            reasons.append(signal_reason("volume_ratio_weak", "量比不足", f"量比 {volume_ratio:.2f}，买入信号降级", "down", 2))

    if price_vs_avg_pct is not None:
        if price_vs_avg_pct >= 0.50:
            reasons.append(signal_reason("avg_line_reclaim", "站上分时均价线", f"现价较均价线 +{price_vs_avg_pct:.2f}%", "up", 3))
        elif price_vs_avg_pct <= -0.50:
            reasons.append(signal_reason("avg_line_break", "跌破分时均价线", f"现价较均价线 {price_vs_avg_pct:.2f}%", "down", 3))

    if amount is not None and amount >= 10_000_000 and ("买入" in action or "观察" in action):
        reasons.append(signal_reason("amount_gate", "成交额满足短线观察门槛", f"成交额 {format_amount(amount)}", "volume", 1))

    if intraday_position is not None:
        if intraday_position >= 0.85:
            reasons.append(signal_reason("near_intraday_high", "靠近日内高位", f"日内位置 {intraday_position * 100:.1f}%", "up", 1))
        elif intraday_position <= 0.15:
            reasons.append(signal_reason("near_intraday_low", "靠近日内低位", f"日内位置 {intraday_position * 100:.1f}%", "down", 1))

    return reasons


def reason_direction_count(reasons: list[dict[str, Any]], direction: str) -> int:
    return sum(1 for reason in reasons if reason.get("direction") == direction)


def choose_signal_type(rule: dict[str, Any], reasons: list[dict[str, Any]], metrics: dict[str, Any]) -> tuple[str, str] | None:
    if not reasons:
        return None
    action = str(rule.get("action") or "")
    up_count = reason_direction_count(reasons, "up")
    down_count = reason_direction_count(reasons, "down")
    has_volume = any(reason.get("direction") == "volume" for reason in reasons)
    has_planned = any(str(reason.get("code") or "").startswith("planned_") for reason in reasons)
    has_planned_up = any(reason.get("code") == "planned_upper_break" for reason in reasons)
    has_planned_down = any(reason.get("code") == "planned_lower_break" for reason in reasons)

    if "正T" in action:
        if up_count:
            return "positive_t_sell_watch", "多因子显示走强，接近正T卖出腿观察窗口；卖出腿只能使用原有可用股份。"
        if down_count or has_planned_down:
            return "positive_t_buy_watch", "多因子显示回落或触及计划价，接近正T先买观察窗口；必须确认支撑和板块没有破坏。"
    if "反T" in action:
        if up_count or has_planned_up:
            return "reverse_t_sell_watch", "多因子显示走强或触及计划价，接近反T先卖观察窗口；先确认冲高不能站稳或弱于板块。"
        if down_count or has_planned_down:
            return "reverse_t_buyback_watch", "多因子显示走弱，可能接近反T买回区；只有此前已卖出且支撑企稳才买回。"
    if "买入" in action or "观察" in action:
        pct = metrics.get("pct_change")
        amount = metrics.get("amount")
        amount_ok = amount is None or amount >= 10_000_000
        if pct is not None and 1.0 <= pct <= 5.0 and amount_ok and not any(reason.get("code") == "volume_ratio_weak" for reason in reasons):
            return "buy_watch", "涨幅、成交额和盘中指标进入短线观察区；需要补板块、均价线和分时确认。"
        if up_count and has_volume:
            return "buy_watch", "价格站上均价线且量能放大，进入买入观察候选；仍需板块和证据确认。"
    if "等待补证据" in action or "不操作" in action:
        if up_count or down_count or has_planned or has_volume:
            return "watch_only_large_move", "观察标的出现量价/均价线/计划价异动，只提醒复核证据，不代表可以直接操作。"
    if has_planned:
        return "planned_price_zone_watch", "现价触及或突破原计划价格节点，需要回到详情页按分支执行。"
    if has_volume:
        return "volume_ratio_watch", "实时量比或成交额出现异常，需要结合价格位置和板块确认。"
    if up_count or down_count:
        return "general_watch", "价格、均价线或日内位置达到通用提醒阈值，需要回到原建议确认分支。"
    return None


def signal_candidate(rule: dict[str, Any], quote: dict[str, Any]) -> dict[str, Any] | None:
    technical_signal = technical_right_side_signal_candidate(rule, quote)
    if rule.get("technical_signal_strategy") == "right_side_v1":
        if technical_signal:
            return apply_operational_signal_safety(rule, technical_signal)
        return apply_operational_signal_safety(rule, late_session_capital_flow_signal_candidate(rule, quote))
    if technical_signal:
        return apply_operational_signal_safety(rule, technical_signal)
    reason = str(rule.get("reason_category") or "")
    metrics = quote_metrics(rule, quote)
    late_flow_signal = late_session_capital_flow_signal_candidate(rule, quote, metrics)
    if late_flow_signal:
        return apply_operational_signal_safety(rule, late_flow_signal)
    reasons = collect_signal_reasons(rule, quote, metrics)
    selected = choose_signal_type(rule, reasons, metrics)
    if not selected:
        return None
    signal_type, explanation = selected
    if reason == "交易制度" and (rule.get("available_quantity") in (0, 0.0, "0")):
        explanation += " 当前可用股份为0，受T+1约束，禁止按卖出信号执行。"
    return apply_operational_signal_safety(rule, {
        "signal_type": signal_type,
        "signal_key": f"{rule.get('target_day')}:{rule.get('kind')}:{rule.get('source_id')}:{signal_type}",
        "explanation": explanation,
        "pct_change": metrics["pct_change"],
        "metrics": metrics,
        "trigger_reasons": sorted(reasons, key=lambda item: int(item.get("weight") or 0), reverse=True),
    })


def message_for_signal(rule: dict[str, Any], quote: dict[str, Any], signal: dict[str, Any]) -> str:
    signal = apply_operational_signal_safety(rule, signal) or signal
    research_only = signal.get("signal_type") == "research_observation_watch"
    defensive_review = signal.get("defensive_risk_review") is True
    safe_display = research_only or defensive_review or OPERATIONAL_RESEARCH_ONLY
    decision_points = rule.get("decision_points") or []
    first_point = decision_points[0] if decision_points and isinstance(decision_points[0], dict) else {}
    plan = rule.get("right_side_plan") if isinstance(rule.get("right_side_plan"), dict) else {}
    price = quote.get("price")
    pct = signal.get("pct_change")
    metrics = signal.get("metrics") if isinstance(signal.get("metrics"), dict) else {}
    trigger_reasons = signal.get("trigger_reasons") if isinstance(signal.get("trigger_reasons"), list) else []
    pct_text = "-" if pct is None else f"{pct:.2f}%"
    price_text = "-" if price in ("", None) else str(price)
    position = metrics.get("intraday_position")
    position_text = "-" if position is None else f"{position * 100:.1f}%"
    trigger_text = "；".join(
        f"{item.get('label')}({item.get('detail')})"
        for item in trigger_reasons[:5]
        if isinstance(item, dict)
    ) or "-"
    strategy_levels = []
    for key, label in (
        ("stop_loss_level", "止损"),
        ("take_profit_level", "止盈"),
        ("t_buy_level", "T买"),
        ("t_sell_level", "T卖"),
        ("support_level", "支撑"),
        ("breakout_level", "触发"),
    ):
        value = harness.as_number(plan.get(key))
        if value is not None:
            strategy_levels.append(f"{label} {value:.2f}")
    quantity_text = "-"
    if safe_display:
        quantity_text = "研究模式不展示账户数量"
    elif plan.get("position_quantity") not in (None, "") or plan.get("available_quantity") not in (None, ""):
        quantity_text = f"持仓 {format_metric(plan.get('position_quantity'), digits=0)} / 可用 {format_metric(plan.get('available_quantity'), digits=0)}"
    policy_text = str(plan.get("price_volume_policy") or "-")
    stage_text = str(plan.get("stage_reason") or "-")
    factor_context = plan.get("factor_context") if isinstance(plan.get("factor_context"), dict) else {}
    factor_dates = factor_context.get("data_dates") if isinstance(factor_context.get("data_dates"), dict) else {}
    evidence_gate = rule.get("evidence_gate") if isinstance(rule.get("evidence_gate"), dict) else {}
    factor_text = "-"
    freshness_text = "-"
    if factor_context:
        factor_text = (
            f"板块强度 {format_metric(factor_context.get('sector_strength_score'))} / "
            f"相对强弱 {format_metric(factor_context.get('stock_relative_strength_score'))} / "
            f"资金退潮 {format_metric(factor_context.get('capital_retreat_score'), digits=0)} "
            f"({'是' if factor_context.get('capital_retreat_flag') else '否'}) / "
            f"板块 {factor_context.get('sector_name') or '-'}"
        )
        freshness_text = (
            f"sector={factor_dates.get('sector_target_day') or '-'} "
            f"factor={factor_dates.get('factor_trading_day') or '-'} "
            f"sentiment={factor_dates.get('sentiment_day') or '-'} "
            f"gap={factor_context.get('evidence_gap') or '-'}"
        )
    gate_status = (
        rule.get("evidence_gate_status")
        or evidence_gate.get("status")
        or ("waiting_evidence" if rule.get("evidence_gap") else "-")
    )
    trade_permission = rule.get("trade_permission")
    trade_permission_text = "True" if trade_permission is True else "False"
    confirmed_count = rule.get("evidence_confirmed_count", evidence_gate.get("confirmed_count", "-"))
    limited_count = rule.get("evidence_route_limited_count", evidence_gate.get("route_limited_count", "-"))
    open_gaps = rule.get("open_evidence_gaps") or evidence_gate.get("open_gaps") or []
    if isinstance(open_gaps, list):
        open_gap_text = "；".join(str(item) for item in open_gaps[:3] if item) or "-"
    else:
        open_gap_text = str(open_gaps or "-")
    if research_only or defensive_review:
        trade_permission_text = "False"
    execution_boundary_text = (
        "研究观察安全模式：仅作防御风险复核；仓位许可=0，不构成执行许可。"
        if defensive_review else
        "研究观察安全模式：仓位许可=0；不得买入、加仓、T买、买回或据此换仓。"
        if research_only else
        rule.get("execution_boundary")
        or evidence_gate.get("execution_boundary")
        or "信号候选，不自动下单；执行前必须过建仓卡、daily-readiness、pre-trade-check。"
    )
    title = (
        f"【A_Stock防御风险复核】{rule.get('symbol')} {rule.get('name')} / 仅复核"
        if defensive_review else
        f"【A_Stock研究观察提醒】{rule.get('symbol')} {rule.get('name')} / 仅观察"
        if research_only else
        f"【A_Stock操作信号候选】{rule.get('symbol')} {rule.get('name')} / {rule.get('action')}"
    )
    permission_line = (
        "仓位许可: 0（研究模式仅保留防御风险复核，不构成执行许可）"
        if defensive_review else
        "仓位许可: 0（研究观察模式；禁止买入、加仓、T买、买回或据此换仓）"
        if research_only else
        f"仓位许可: {trade_permission_text}"
    )
    decision_point_text = (
        "研究模式隐藏账户数量与执行步骤。"
        if safe_display else
        f"{first_point.get('factor', '-')}; 看 {first_point.get('watch', '-')}; 成立 {first_point.get('if_yes', '-')}; 不成立 {first_point.get('if_no', '-')}"
    )
    notice_text = (
        "注意: 这是防御风险复核，不构成仓位执行许可。"
        if defensive_review else
        "注意: 这是纯研究观察，不构成仓位执行许可。"
        if research_only else
        "注意: 这是信号候选，不是自动下单指令。执行前必须按详情页分支复核。"
    )
    lines = [
        title,
        permission_line,
        f"当前: 价格 {price_text}, 涨跌幅 {pct_text}",
        f"策略位: {'；'.join(strategy_levels) or '-'}",
        f"策略原则: {policy_text}",
        f"趋势位置: {stage_text}",
        f"高层因子: {factor_text}",
        f"数据新鲜度: {freshness_text}",
        f"持仓约束: {quantity_text}",
        (
            "盘口指标: "
            f"均价线 {format_metric(metrics.get('avg_price'))}, "
            f"价/均 {format_metric(metrics.get('price_vs_avg_pct'), '%')}, "
            f"量比 {format_metric(metrics.get('volume_ratio'))}, "
            f"成交额 {format_amount(metrics.get('amount'))}, "
            f"主力净流入 {format_amount(metrics.get('main_net_inflow'))}, "
            f"净流入占比 {format_metric((metrics.get('main_net_inflow_ratio') or 0) * 100 if metrics.get('main_net_inflow_ratio') is not None else None, '%')}, "
            f"换手 {format_metric(metrics.get('turnover_rate'), '%')}, "
            f"日内位置 {position_text}"
        ),
        f"触发项: {trigger_text}",
        f"原因分类: {rule.get('reason_category') or '-'}",
        f"证据门禁: {gate_status}; confirmed={confirmed_count}; route_limited={limited_count}; trade_permission={trade_permission_text}",
        f"待补证据: {open_gap_text}",
        f"执行边界: {execution_boundary_text}",
        f"信号解释: {signal.get('explanation')}",
        f"原始逻辑: {rule.get('logic_summary') or '-'}",
        f"明日关注: {rule.get('tomorrow_watch') or '-'}",
        f"第一决策点: {decision_point_text}",
        f"禁止条件: {rule.get('forbidden_conditions') or '-'}",
        f"详情页: http://127.0.0.1:8765{rule.get('advice_url')}",
        notice_text,
    ]
    return "\n".join(lines)


def send_discord(message: str, webhook_url: str) -> bool:
    body = json.dumps({"content": message}, ensure_ascii=False).encode("utf-8")
    req = Request(webhook_url, data=body, headers={"Content-Type": "application/json", "User-Agent": "A_Stock Monitor"})
    with urlopen(req, timeout=10) as response:
        if response.status >= 300:
            raise MonitorError(f"Discord webhook failed: HTTP {response.status}")
    return True


def test_discord(message: str = "A_Stock Discord webhook test", root: Path = ROOT) -> dict[str, Any]:
    load_env_file(root)
    load_app_support_env_file()
    webhook_url = os.environ.get("DISCORD_WEBHOOK_URL", "")
    if not webhook_url or "replace/me" in webhook_url:
        raise MonitorError("DISCORD_WEBHOOK_URL is missing; fill config/monitor.env or ~/Library/Application Support/A_Stock/monitor.env")
    send_discord(message, webhook_url)
    return {"sent": True, "message": message}


def same_quantity(left: Any, right: Any) -> bool:
    left_number = harness.as_number(left)
    right_number = harness.as_number(right)
    if left_number is None and right_number is None:
        return True
    if left_number is None or right_number is None:
        return False
    return abs(left_number - right_number) < 0.0001


def latest_position_rule_coverage(
    conn: Any,
    target_date: str,
    account_name: str = harness.DEFAULT_ACCOUNT_NAME,
) -> dict[str, Any]:
    scoped_account = harness.normalize_account_name(account_name)
    row = harness.one(
        conn,
        """
        SELECT MAX(trading_day) AS trading_day
        FROM positions
        WHERE account_name = ?
          AND trading_day <= ?
          AND COALESCE(quantity, 0) > 0
        """,
        (scoped_account, target_date),
    )
    latest_day = str(row.get("trading_day") or "") if row else ""
    if not latest_day:
        return {
            "ready": True,
            "latest_positions_day": "",
            "position_count": 0,
            "active_rule_symbols": [],
            "holding_rule_symbols": [],
            "missing_holding_rules": [],
            "stale_holding_rules": [],
        }

    positions = harness.rows(
        conn,
        """
        SELECT symbol, name, quantity, available_quantity
        FROM positions
        WHERE trading_day = ?
          AND account_name = ?
          AND COALESCE(quantity, 0) > 0
        ORDER BY symbol
        """,
        (latest_day, scoped_account),
    )
    rules = active_rules(conn, target_date, scoped_account)
    active_rule_symbols = sorted({str(rule.get("symbol") or "") for rule in rules if rule.get("symbol")})
    holding_rules: dict[str, dict[str, Any]] = {}
    for rule in rules:
        plan = rule.get("right_side_plan") if isinstance(rule.get("right_side_plan"), dict) else {}
        symbol = str(rule.get("symbol") or "")
        if symbol and (plan.get("watch_mode") == "holding_t1_watch" or rule.get("action") == "持仓观察"):
            holding_rules[symbol] = rule

    missing: list[dict[str, Any]] = []
    stale: list[dict[str, Any]] = []
    for position in positions:
        symbol = str(position.get("symbol") or "")
        rule = holding_rules.get(symbol)
        if not rule:
            missing.append({
                "symbol": symbol,
                "name": position.get("name") or symbol,
                "quantity": harness.as_number(position.get("quantity")),
                "available_quantity": harness.as_number(position.get("available_quantity")),
            })
            continue
        plan = rule.get("right_side_plan") if isinstance(rule.get("right_side_plan"), dict) else {}
        mismatches = []
        if str(plan.get("position_day") or "") != latest_day:
            mismatches.append(f"position_day:{plan.get('position_day') or ''}->{latest_day}")
        if not same_quantity(plan.get("position_quantity"), position.get("quantity")):
            mismatches.append(f"quantity:{plan.get('position_quantity')}->{position.get('quantity')}")
        if not same_quantity(plan.get("available_quantity"), position.get("available_quantity")):
            mismatches.append(f"available:{plan.get('available_quantity')}->{position.get('available_quantity')}")
        if mismatches:
            stale.append({
                "symbol": symbol,
                "name": position.get("name") or symbol,
                "mismatches": mismatches,
            })

    return {
        "ready": not missing and not stale,
        "latest_positions_day": latest_day,
        "position_count": len(positions),
        "active_rule_symbols": active_rule_symbols,
        "holding_rule_symbols": sorted(holding_rules),
        "missing_holding_rules": missing,
        "stale_holding_rules": stale,
    }


def market_scope_event_bucket(captured_at: str, bucket_minutes: int = MARKET_SCOPE_BUCKET_MINUTES) -> str:
    parsed = parse_timestamp(captured_at) or datetime.now()
    bounded = max(1, int(bucket_minutes or MARKET_SCOPE_BUCKET_MINUTES))
    minute = (parsed.minute // bounded) * bounded
    return parsed.replace(minute=minute, second=0, microsecond=0).strftime("%Y-%m-%d %H:%M")


def latest_market_scope_age_seconds(conn: Any, target_date: str, now: datetime | None = None) -> float | None:
    row = harness.one(
        conn,
        """
        SELECT MAX(captured_at) AS captured_at
        FROM market_sentiment_snapshots
        WHERE target_day = ? AND source_status = ?
        """,
        (target_date, MARKET_SCOPE_SOURCE_STATUS),
    )
    captured_at = parse_timestamp(row.get("captured_at")) if row else None
    if captured_at is None:
        return None
    return max(0.0, ((now or datetime.now()) - captured_at).total_seconds())


def market_scope_due(conn: Any, target_date: str, min_interval_seconds: int = MARKET_SCOPE_MIN_INTERVAL_SECONDS) -> bool:
    age = latest_market_scope_age_seconds(conn, target_date)
    return age is None or age >= max(60, int(min_interval_seconds or MARKET_SCOPE_MIN_INTERVAL_SECONDS))


def median_number(values: list[float]) -> float | None:
    clean = [float(value) for value in values if value is not None]
    if not clean:
        return None
    return round(float(statistics.median(clean)), 4)


def mean_number(values: list[float]) -> float | None:
    clean = [float(value) for value in values if value is not None]
    if not clean:
        return None
    return round(sum(clean) / len(clean), 4)


def market_scope_sector_item(industry: str, rows: list[dict[str, Any]], rank: int = 0) -> dict[str, Any]:
    pct_values = [value for value in (harness.as_number(row.get("pct_change")) for row in rows) if value is not None]
    amount_values = [value for value in (harness.as_number(row.get("amount")) for row in rows) if value is not None]
    main_values = [value for value in (harness.as_number(row.get("main_net_inflow")) for row in rows) if value is not None]
    up_count = sum(1 for value in pct_values if value > 0)
    down_count = sum(1 for value in pct_values if value < 0)
    limit_up_count = sum(1 for value in pct_values if value >= 9.8)
    limit_down_count = sum(1 for value in pct_values if value <= -9.8)
    positive_ratio = up_count / len(pct_values) if pct_values else None
    total_amount = sum(amount_values) if amount_values else None
    main_net = sum(main_values) if main_values else None
    avg_pct = mean_number(pct_values)
    sample_symbols = sorted(
        rows,
        key=lambda row: (
            -(harness.as_number(row.get("main_net_inflow")) or 0),
            -(harness.as_number(row.get("amount")) or 0),
        ),
    )[:5]
    leader = max(rows, key=lambda row: harness.as_number(row.get("pct_change")) or -999) if rows else {}
    return {
        "rank": rank,
        "industry": industry,
        "industry_name": industry,
        "component_count": len(rows),
        "avg_pct_change": avg_pct,
        "median_pct_change": median_number(pct_values),
        "positive_ratio": round(positive_ratio, 4) if positive_ratio is not None else None,
        "up_count": up_count,
        "down_count": down_count,
        "limit_up_count": limit_up_count,
        "limit_down_count": limit_down_count,
        "total_amount": total_amount,
        "main_net_inflow": main_net,
        "main_net_inflow_ratio": round(main_net / total_amount, 6) if main_net is not None and total_amount else None,
        "leader": {
            "symbol": leader.get("symbol"),
            "name": leader.get("name"),
            "pct_change": harness.as_number(leader.get("pct_change")),
            "main_net_inflow": harness.as_number(leader.get("main_net_inflow")),
        } if leader else {},
        "sample_symbols": [
            {
                "symbol": row.get("symbol"),
                "name": row.get("name"),
                "pct_change": harness.as_number(row.get("pct_change")),
                "amount": harness.as_number(row.get("amount")),
                "main_net_inflow": harness.as_number(row.get("main_net_inflow")),
            }
            for row in sample_symbols
        ],
    }


def build_market_scope_snapshot(
    target_date: str,
    rows: list[dict[str, Any]],
    status: dict[str, Any],
    captured_at: str | None = None,
) -> dict[str, Any]:
    captured = captured_at or datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    clean_rows = [row for row in rows if isinstance(row, dict) and row.get("symbol")]
    pct_values = [value for value in (harness.as_number(row.get("pct_change")) for row in clean_rows) if value is not None]
    amount_values = [value for value in (harness.as_number(row.get("amount")) for row in clean_rows) if value is not None]
    main_values = [value for value in (harness.as_number(row.get("main_net_inflow")) for row in clean_rows) if value is not None]
    total_amount = sum(amount_values) if amount_values else None
    total_main_net = sum(main_values) if main_values else None
    up_count = sum(1 for value in pct_values if value > 0)
    down_count = sum(1 for value in pct_values if value < 0)
    limit_up_count = sum(1 for value in pct_values if value >= 9.8)
    limit_down_count = sum(1 for value in pct_values if value <= -9.8)
    positive_ratio = up_count / len(pct_values) if pct_values else None
    weighted_pct = None
    if amount_values and pct_values:
        weighted_terms = []
        for row in clean_rows:
            pct = harness.as_number(row.get("pct_change"))
            amount = harness.as_number(row.get("amount"))
            if pct is not None and amount is not None:
                weighted_terms.append((pct, amount))
        amount_sum = sum(amount for _, amount in weighted_terms)
        if amount_sum:
            weighted_pct = round(sum(pct * amount for pct, amount in weighted_terms) / amount_sum, 4)

    industry_rows: dict[str, list[dict[str, Any]]] = {}
    for row in clean_rows:
        industry = str(row.get("industry") or "未分类").strip() or "未分类"
        industry_rows.setdefault(industry, []).append(row)
    sectors = [market_scope_sector_item(industry, group) for industry, group in industry_rows.items()]
    sectors.sort(key=lambda item: (
        -(harness.as_number(item.get("main_net_inflow")) or -10**18),
        -(harness.as_number(item.get("avg_pct_change")) or -999),
        -(harness.as_number(item.get("positive_ratio")) or 0),
        -(harness.as_number(item.get("total_amount")) or 0),
    ))
    for index, item in enumerate(sectors, start=1):
        item["rank"] = index

    main_flow_ratio = total_main_net / total_amount if total_main_net is not None and total_amount else None
    avg_pct = mean_number(pct_values)
    state = "market_balanced"
    state_label = "市场均衡/分化"
    if total_main_net is not None and total_main_net >= 1_000_000_000 and (positive_ratio or 0) >= 0.55 and (weighted_pct or avg_pct or 0) >= 0.2:
        state = "market_risk_on_inflow"
        state_label = "全市场资金偏进攻"
    elif total_main_net is not None and total_main_net <= -1_000_000_000 and (positive_ratio or 1) <= 0.45 and (weighted_pct or avg_pct or 0) <= -0.2:
        state = "market_risk_off_outflow"
        state_label = "全市场资金偏防守/流出"
    elif sectors and (harness.as_number(sectors[0].get("main_net_inflow")) or 0) >= 300_000_000 and (positive_ratio or 0) < 0.55:
        state = "market_structural_rotation"
        state_label = "结构性板块轮动"

    active_sectors = [
        item for item in sectors
        if (harness.as_number(item.get("component_count")) or 0) >= 2
        and (harness.as_number(item.get("main_net_inflow")) or 0) >= 200_000_000
        and (
            (harness.as_number(item.get("positive_ratio")) or 0) >= 0.55
            or (harness.as_number(item.get("avg_pct_change")) or 0) >= 1.0
        )
    ][:8]
    retreat_sectors = [
        item for item in sorted(sectors, key=lambda item: (
            harness.as_number(item.get("main_net_inflow")) or 10**18,
            harness.as_number(item.get("avg_pct_change")) or 999,
        ))
        if (harness.as_number(item.get("component_count")) or 0) >= 2
        and (harness.as_number(item.get("main_net_inflow")) or 0) <= -200_000_000
    ][:5]
    return {
        "target_day": target_date,
        "captured_at": captured,
        "state": state,
        "state_label": state_label,
        "summary": {
            "quote_count": len(clean_rows),
            "reported_total": status.get("total"),
            "coverage_ratio": harness.as_number(status.get("coverage_ratio")),
            "provider": status.get("provider") or "",
            "data_quality": status.get("data_quality") or "",
            "latest_quote_time": status.get("latest_quote_time") or "",
            "total_amount": total_amount,
            "total_main_net_inflow": total_main_net,
            "main_net_inflow_ratio": round(main_flow_ratio, 6) if main_flow_ratio is not None else None,
            "avg_pct_change": avg_pct,
            "median_pct_change": median_number(pct_values),
            "weighted_pct_change": weighted_pct,
            "positive_ratio": round(positive_ratio, 4) if positive_ratio is not None else None,
            "up_count": up_count,
            "down_count": down_count,
            "limit_up_count": limit_up_count,
            "limit_down_count": limit_down_count,
            "industry_count": len(sectors),
        },
        "active_sectors": active_sectors,
        "retreat_sectors": retreat_sectors,
        "sectors": sectors,
        "status": status,
        "boundary": "市场资金雷达只用于大盘和板块观察；不是逐笔盘口、不是券商数据、不生成交易许可。",
    }


def record_market_scope_snapshot(conn: Any, snapshot: dict[str, Any]) -> None:
    target_day = str(snapshot.get("target_day") or "")
    captured_at = str(snapshot.get("captured_at") or "")
    summary = snapshot.get("summary") if isinstance(snapshot.get("summary"), dict) else {}
    conn.execute(
        """
        INSERT OR IGNORE INTO market_sentiment_snapshots
          (target_day, captured_at, sentiment_score, regime_key, regime_label,
           main_uptrend_confirmed, breadth_ratio, limit_up_count, limit_down_count,
           source_status, source_note, cards_json, components_json, risk_flags_json, fields_json)
        VALUES (?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            target_day,
            captured_at,
            None,
            snapshot.get("state"),
            snapshot.get("state_label"),
            summary.get("positive_ratio"),
            summary.get("limit_up_count"),
            summary.get("limit_down_count"),
            MARKET_SCOPE_SOURCE_STATUS,
            "由后台市场资金雷达写入；用于观察大盘资金方向和板块活跃度，不生成交易许可。",
            harness.json_text(snapshot.get("active_sectors") or []),
            harness.json_text(summary),
            harness.json_text(snapshot.get("retreat_sectors") or []),
            harness.json_text({
                "status": snapshot.get("status") if isinstance(snapshot.get("status"), dict) else {},
                "boundary": snapshot.get("boundary"),
            }),
        ),
    )
    for item in snapshot.get("sectors") or []:
        industry = str(item.get("industry_name") or item.get("industry") or "").strip()
        if not industry:
            continue
        conn.execute(
            """
            INSERT OR IGNORE INTO industry_fund_flow_snapshots
              (target_day, captured_at, industry_key, industry_name, net_inflow, main_net_inflow,
               total_amount, avg_pct_change, positive_ratio, source_status, source_note, fields_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                target_day,
                captured_at,
                industry,
                industry,
                item.get("main_net_inflow"),
                item.get("main_net_inflow"),
                item.get("total_amount"),
                item.get("avg_pct_change"),
                item.get("positive_ratio"),
                MARKET_SCOPE_SOURCE_STATUS,
                "后台市场资金雷达按 Eastmoney 个股截面聚合；只用于行业资金观察。",
                harness.json_text({
                    "rank": item.get("rank"),
                    "component_count": item.get("component_count"),
                    "sample_symbols": item.get("sample_symbols") or [],
                    "leader": item.get("leader") or {},
                    "boundary": "板块资金流不生成买卖许可。",
                }),
            ),
        )


def apply_market_scope_state_stability(conn: Any, target_date: str, snapshot: dict[str, Any]) -> dict[str, Any]:
    if snapshot.get("state") != "market_risk_on_inflow":
        return snapshot
    summary = snapshot.get("summary") if isinstance(snapshot.get("summary"), dict) else {}
    positive_ratio = harness.as_number(summary.get("positive_ratio"))
    if positive_ratio is not None and positive_ratio >= MARKET_SCOPE_RISK_ON_STRONG_BREADTH:
        summary["state_stability"] = "confirmed_by_strong_breadth"
        return snapshot
    previous = harness.rows(
        conn,
        """
        SELECT regime_key
        FROM market_sentiment_snapshots
        WHERE target_day = ? AND source_status = ?
        ORDER BY captured_at DESC, id DESC
        LIMIT ?
        """,
        (target_date, MARKET_SCOPE_SOURCE_STATUS, MARKET_SCOPE_RISK_ON_CONFIRM_SAMPLES),
    )
    if len(previous) >= MARKET_SCOPE_RISK_ON_CONFIRM_SAMPLES and all(row.get("regime_key") == "market_risk_on_inflow" for row in previous):
        summary["state_stability"] = "confirmed_by_consecutive_samples"
        return snapshot
    snapshot["state"] = "market_structural_rotation" if snapshot.get("active_sectors") else "market_balanced"
    snapshot["state_label"] = "结构性板块轮动" if snapshot.get("active_sectors") else "市场均衡/分化"
    summary["state_stability"] = "downgraded_boundary_breadth"
    return snapshot


def market_scope_signal_candidates(snapshot: dict[str, Any]) -> list[dict[str, Any]]:
    target_day = str(snapshot.get("target_day") or "")
    summary = snapshot.get("summary") if isinstance(snapshot.get("summary"), dict) else {}
    signals: list[dict[str, Any]] = []
    total_main_net = harness.as_number(summary.get("total_main_net_inflow"))
    positive_ratio = harness.as_number(summary.get("positive_ratio"))
    weighted_pct = harness.as_number(summary.get("weighted_pct_change"))
    if snapshot.get("state") != "market_balanced" or (total_main_net is not None and abs(total_main_net) >= 1_000_000_000):
        direction = "up" if total_main_net is not None and total_main_net > 0 else "down" if total_main_net is not None and total_main_net < 0 else "neutral"
        signals.append({
            "signal_type": "market_scope_overall_fund_flow_watch",
            "signal_key": f"{target_day}:market_scope:overall:{snapshot.get('state')}",
            "explanation": f"{snapshot.get('state_label')}：全市场主力净流入、上涨占比和加权涨跌幅进入复核区；只用于仓位节奏和板块观察。",
            "pct_change": weighted_pct,
            "metrics": summary,
            "trigger_reasons": [
                signal_reason("market_main_net", "全市场主力净流向", f"净流入 {format_amount(total_main_net)}", direction, 4),
                signal_reason("market_breadth", "全市场上涨占比", f"上涨占比 {format_metric((positive_ratio or 0) * 100, '%')}", direction, 3),
                signal_reason("market_weighted_pct", "成交额加权涨跌幅", f"加权涨跌 {format_metric(weighted_pct, '%')}", direction, 2),
            ],
            "market_scope": snapshot,
        })
    active = snapshot.get("active_sectors") if isinstance(snapshot.get("active_sectors"), list) else []
    if active:
        top = active[0]
        signals.append({
            "signal_type": "market_scope_active_sector_watch",
            "signal_key": f"{target_day}:market_scope:sector:{top.get('industry_name')}",
            "explanation": "活跃资金板块候选：行业主力净流入、上涨占比或涨跌幅达到观察阈值；只改变观察和研究优先级，不代表直接买入。",
            "pct_change": harness.as_number(top.get("avg_pct_change")),
            "metrics": {
                **summary,
                "top_sector": top,
                "active_sector_count": len(active),
            },
            "trigger_reasons": [
                signal_reason("sector_main_net", "板块主力净流入靠前", f"{top.get('industry_name')} {format_amount(top.get('main_net_inflow'))}", "volume", 4),
                signal_reason("sector_breadth", "板块上涨宽度达标", f"上涨占比 {format_metric((harness.as_number(top.get('positive_ratio')) or 0) * 100, '%')}", "up", 3),
                signal_reason("sector_avg_pct", "板块平均涨幅达标", f"平均涨跌 {format_metric(top.get('avg_pct_change'), '%')}", "up", 2),
            ],
            "market_scope": snapshot,
        })
    return signals


def latest_market_scope_health(conn: Any, target_date: str) -> dict[str, Any]:
    latest = harness.one(
        conn,
        """
        SELECT *
        FROM market_sentiment_snapshots
        WHERE target_day = ? AND source_status = ?
        ORDER BY captured_at DESC, id DESC
        LIMIT 1
        """,
        (target_date, MARKET_SCOPE_SOURCE_STATUS),
    )
    if not latest:
        return {"ready": False, "latest_captured_at": "", "state": "", "industry_count": 0}
    fields = json_loads(latest.get("fields_json"), {})
    components = json_loads(latest.get("components_json"), {})
    industry_count = harness.one(
        conn,
        """
        SELECT COUNT(*) AS count
        FROM industry_fund_flow_snapshots
        WHERE target_day = ? AND captured_at = ? AND source_status = ?
        """,
        (target_date, latest.get("captured_at"), MARKET_SCOPE_SOURCE_STATUS),
    )
    age = latest_market_scope_age_seconds(conn, target_date)
    return {
        "ready": True,
        "latest_captured_at": latest.get("captured_at") or "",
        "age_seconds": age,
        "state": latest.get("regime_key") or "",
        "state_label": latest.get("regime_label") or "",
        "industry_count": int((industry_count or {}).get("count") or 0),
        "summary": components if isinstance(components, dict) else {},
        "status": fields.get("status") if isinstance(fields, dict) else {},
    }


def monitor_health(
    target_date: str,
    root: Path = ROOT,
    db_path: Path | None = None,
    test_quotes: bool = False,
    account_name: str = harness.DEFAULT_ACCOUNT_NAME,
) -> dict[str, Any]:
    target_date = harness.ensure_date(target_date)
    scoped_account = harness.normalize_account_name(account_name)
    db = harness.db_path_for(root, db_path)
    db_exists = db.exists()
    db_rules = 0
    event_counts: dict[str, int] = {}
    coverage: dict[str, Any] = {
        "ready": False,
        "latest_positions_day": "",
        "position_count": 0,
        "active_rule_symbols": [],
        "holding_rule_symbols": [],
        "missing_holding_rules": [],
        "stale_holding_rules": [],
    }
    market_scope: dict[str, Any] = {"ready": False, "latest_captured_at": "", "state": "", "industry_count": 0}
    if db_exists:
        harness.init_db(root, db)
        with harness.connect(db) as conn:
            ensure_monitor_tables(conn)
            db_rules = len(active_rules(conn, target_date, scoped_account))
            coverage = latest_position_rule_coverage(conn, target_date, scoped_account)
            market_scope = latest_market_scope_health(conn, target_date)
            for row in harness.rows(
                conn,
                "SELECT delivery_status, COUNT(*) AS count FROM signal_events WHERE target_day = ? GROUP BY delivery_status",
                (target_date,),
            ):
                event_counts[str(row.get("delivery_status") or "")] = int(row.get("count") or 0)

    app_dir = app_support_dir()
    runtime_path = app_dir / "monitor_runtime.py"
    file_key = monitor_file_key(target_date, scoped_account)
    runtime_rules_path = app_dir / f"rules_{file_key}.json"
    out_log = app_support_log_dir() / f"a_stock_monitor_{file_key}.out.log"
    err_log = app_support_log_dir() / f"a_stock_monitor_{file_key}.err.log"
    launch_status = launch_agent_status(target_date, scoped_account)
    quote_probe: dict[str, Any] = {"tested": False}
    if test_quotes:
        try:
            result = monitor_once(
                target_date,
                root=root,
                db_path=db_path,
                dry_run=True,
                market_hours_only=False,
                account_name=scoped_account,
            )
            quote_probe = {
                "tested": True,
                "quotes": result.get("quotes", 0),
                "provider": result.get("quote_provider", ""),
                "quote_error": result.get("quote_error", ""),
                "signals": result.get("signals", 0),
            }
            # Remove dry-run events created by the health probe so real sends are not deduped.
            if db_exists:
                with harness.connect(db) as conn:
                    conn.execute(
                        "DELETE FROM signal_events WHERE target_day = ? AND delivery_status = 'dry_run'",
                        (target_date,),
                    )
                    conn.commit()
        except Exception as exc:
            quote_probe = {"tested": True, "quotes": 0, "provider": "", "quote_error": str(exc), "signals": 0}

    return {
        "target_day": target_date,
        "account_name": scoped_account,
        "db": {"path": str(db), "exists": db_exists, "active_rules": db_rules, "signal_events": event_counts},
        "launch_agent": {
            "label": launch_status["label"],
            "plist_path": launch_status["plist_path"],
            "plist_exists": launch_status["plist_exists"],
            "loaded": launch_status["loaded"],
            "stderr": launch_status["stderr"],
        },
        "runtime": {
            "app_support_dir": str(app_dir),
            "runtime_path": str(runtime_path),
            "runtime_exists": runtime_path.exists(),
            "rules_path": str(runtime_rules_path),
            "rules": count_rules_file(runtime_rules_path),
        },
        "discord": discord_config_status(root),
        "coverage": coverage,
        "market_scope": market_scope,
        "quotes": {
            "local_files": local_quote_files_status(target_date, root),
            "probe": quote_probe,
        },
        "logs": {
            "stdout_path": str(out_log),
            "stdout_tail": tail_text(out_log),
            "stderr_path": str(err_log),
            "stderr_tail": tail_text(err_log),
        },
        "market_window": trading_window_status(target_date),
    }


def active_rules(
    conn: Any,
    target_date: str,
    account_name: str = harness.DEFAULT_ACCOUNT_NAME,
) -> list[dict[str, Any]]:
    scoped_account = harness.normalize_account_name(account_name)
    rows = harness.rows(
        conn,
        """
        SELECT * FROM monitor_rules
        WHERE target_day = ? AND account_name = ? AND status = 'active'
        ORDER BY priority, id
        """,
        (target_date, scoped_account),
    )
    rules: list[dict[str, Any]] = []
    for row in rows:
        rule = json_loads(row.get("rule_json"), {})
        if not isinstance(rule, dict):
            rule = {}
        rule.update({
            "id": row.get("id"),
            "target_day": row.get("target_day"),
            "account_name": row.get("account_name"),
            "source_day": row.get("source_day"),
            "source_kind": row.get("source_kind"),
            "source_id": row.get("source_id"),
            "symbol": row.get("symbol"),
            "name": row.get("name"),
            "action": row.get("action"),
            "priority": row.get("priority"),
            "reason_category": row.get("reason_category"),
        })
        rules.append(rule)
    return rules


def ensure_market_scope_rule(
    conn: Any,
    target_date: str,
    account_name: str,
    source_id: int,
    name: str,
    action: str,
) -> dict[str, Any]:
    scoped_account = harness.normalize_account_name(account_name)
    payload = {
        "kind": MARKET_SCOPE_RULE_SOURCE_KIND,
        "target_day": target_date,
        "account_name": scoped_account,
        "source_id": source_id,
        "symbol": "MARKET" if source_id == MARKET_SCOPE_OVERALL_RULE_ID else "SECTOR",
        "name": name,
        "action": action,
        "reason_category": "市场资金",
        "logic_summary": "后台市场资金雷达：监督当前活跃资金板块和整体大盘资金方向。",
        "tomorrow_watch": "只作为盘中风险偏好和板块观察信号；个股动作仍需建仓卡、持仓规则或 pre-trade-check。",
        "forbidden_conditions": "禁止把市场级资金流候选直接当作个股买卖指令。",
        "boundary": "市场资金雷达不是逐笔盘口、不是券商交易数据、不生成交易许可。",
    }
    conn.execute(
        """
        INSERT INTO monitor_rules
          (target_day, account_name, source_day, source_kind, source_table, source_id, symbol, name,
           action, priority, reason_category, status, rule_json, updated_at)
        VALUES (?, ?, ?, ?, 'market_scope', ?, ?, ?, ?, 'M', '市场资金', 'system', ?, CURRENT_TIMESTAMP)
        ON CONFLICT(target_day, account_name, source_kind, source_id) DO UPDATE SET
          source_day = excluded.source_day,
          symbol = excluded.symbol,
          name = excluded.name,
          action = excluded.action,
          priority = excluded.priority,
          reason_category = excluded.reason_category,
          status = 'system',
          rule_json = excluded.rule_json,
          updated_at = CURRENT_TIMESTAMP
        """,
        (
            target_date,
            scoped_account,
            target_date,
            MARKET_SCOPE_RULE_SOURCE_KIND,
            source_id,
            payload["symbol"],
            name,
            action,
            harness.json_text(payload),
        ),
    )
    row = harness.one(
        conn,
        """
        SELECT *
        FROM monitor_rules
        WHERE target_day = ? AND account_name = ? AND source_kind = ? AND source_id = ?
        LIMIT 1
        """,
        (target_date, scoped_account, MARKET_SCOPE_RULE_SOURCE_KIND, source_id),
    )
    rule = json_loads(row.get("rule_json"), {}) if row else {}
    if not isinstance(rule, dict):
        rule = {}
    rule.update({
        "id": row.get("id") if row else None,
        "target_day": target_date,
        "account_name": scoped_account,
        "source_kind": MARKET_SCOPE_RULE_SOURCE_KIND,
        "source_id": source_id,
        "symbol": payload["symbol"],
        "name": name,
        "action": action,
        "priority": "M",
        "reason_category": "市场资金",
    })
    return rule


def message_for_market_scope_signal(rule: dict[str, Any], signal: dict[str, Any]) -> str:
    snapshot = signal.get("market_scope") if isinstance(signal.get("market_scope"), dict) else {}
    summary = snapshot.get("summary") if isinstance(snapshot.get("summary"), dict) else signal.get("metrics", {})
    active = snapshot.get("active_sectors") if isinstance(snapshot.get("active_sectors"), list) else []
    retreat = snapshot.get("retreat_sectors") if isinstance(snapshot.get("retreat_sectors"), list) else []

    def sector_line(item: dict[str, Any]) -> str:
        return (
            f"{item.get('industry_name') or item.get('industry')}: "
            f"净流入 {format_amount(item.get('main_net_inflow'))}, "
            f"均涨 {format_metric(item.get('avg_pct_change'), '%')}, "
            f"上涨占比 {format_metric((harness.as_number(item.get('positive_ratio')) or 0) * 100, '%')}, "
            f"样本 {item.get('component_count') or '-'}"
        )

    active_text = "；".join(sector_line(item) for item in active[:5]) or "-"
    retreat_text = "；".join(sector_line(item) for item in retreat[:3]) or "-"
    trigger_reasons = signal.get("trigger_reasons") if isinstance(signal.get("trigger_reasons"), list) else []
    trigger_text = "；".join(
        f"{item.get('label')}({item.get('detail')})"
        for item in trigger_reasons[:5]
        if isinstance(item, dict)
    ) or "-"
    lines = [
        f"【A_Stock市场资金雷达】{rule.get('name')} / {signal.get('signal_type')}",
        f"状态: {snapshot.get('state_label') or '-'}",
        (
            "全市场: "
            f"样本 {summary.get('quote_count') or 0}/{summary.get('reported_total') or '-'}, "
            f"主力净流入 {format_amount(summary.get('total_main_net_inflow'))}, "
            f"成交额 {format_amount(summary.get('total_amount'))}, "
            f"上涨占比 {format_metric((harness.as_number(summary.get('positive_ratio')) or 0) * 100, '%')}, "
            f"加权涨跌 {format_metric(summary.get('weighted_pct_change'), '%')}, "
            f"涨停/跌停 {summary.get('limit_up_count') or 0}/{summary.get('limit_down_count') or 0}"
        ),
        f"活跃资金板块: {active_text}",
        f"流出/退潮板块: {retreat_text}",
        f"触发项: {trigger_text}",
        f"信号解释: {signal.get('explanation')}",
        f"数据源: {summary.get('provider') or '-'} / {summary.get('data_quality') or '-'} / {summary.get('latest_quote_time') or '-'}",
        "边界: 市场级资金信号只用于仓位节奏、板块排序和研究优先级，不是逐笔盘口、不是个股买卖指令；不得据此清空原持仓或全仓换股。",
    ]
    return "\n".join(lines)


def insert_event(conn: Any, target_day: str, rule: dict[str, Any], signal: dict[str, Any],
                 quote: dict[str, Any], message: str, delivery_status: str, sent: bool) -> bool:
    try:
        conn.execute(
            """
            INSERT INTO signal_events
              (target_day, rule_id, symbol, name, signal_key, signal_type, message,
               quote_json, sent_to_discord, delivery_status)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                target_day,
                rule.get("id"),
                rule.get("symbol"),
                rule.get("name"),
                signal["signal_key"],
                signal["signal_type"],
                message,
                harness.json_text(quote),
                int(sent),
                delivery_status,
            ),
        )
        return True
    except Exception as exc:
        if "UNIQUE constraint failed" in str(exc):
            return False
        raise


def event_exists(conn: Any, target_day: str, rule: dict[str, Any], signal_key: str) -> bool:
    row = harness.one(
        conn,
        """
        SELECT 1 FROM signal_events
        WHERE target_day = ? AND rule_id = ? AND signal_key = ?
        LIMIT 1
        """,
        (target_day, rule.get("id"), signal_key),
    )
    return bool(row)


def market_scope_monitor_pass(
    conn: Any,
    target_date: str,
    root: Path = ROOT,
    account_name: str = harness.DEFAULT_ACCOUNT_NAME,
    dry_run: bool = False,
    send: bool = False,
    webhook_url: str = "",
    config_error: str = "",
    min_interval_seconds: int = MARKET_SCOPE_MIN_INTERVAL_SECONDS,
) -> dict[str, Any]:
    market_status = trading_window_status(target_date)
    if not market_status["active"]:
        return {"enabled": True, "skipped": True, "skip_reason": market_status["reason"], "events": [], "signals": 0, "sent": 0}
    if not dry_run and not market_scope_due(conn, target_date, min_interval_seconds):
        age = latest_market_scope_age_seconds(conn, target_date)
        return {"enabled": True, "skipped": True, "skip_reason": "market_scope_recent_sample", "age_seconds": age, "events": [], "signals": 0, "sent": 0}

    try:
        from tools import a_stock_strategy_miner as strategy_miner

        rows, status = strategy_miner.fetch_eastmoney_market_snapshot(
            universe="all_a",
            page_size=MARKET_SCOPE_PAGE_SIZE,
            max_pages=MARKET_SCOPE_MAX_PAGES,
            sort="amount",
        )
    except Exception as exc:
        return {
            "enabled": True,
            "skipped": False,
            "quote_error": f"{type(exc).__name__}: {exc}",
            "events": [],
            "signals": 0,
            "sent": 0,
        }

    snapshot = build_market_scope_snapshot(
        target_date,
        rows,
        status if isinstance(status, dict) else {},
        captured_at=datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    )
    snapshot = apply_market_scope_state_stability(conn, target_date, snapshot)
    if not dry_run:
        record_market_scope_snapshot(conn, snapshot)

    candidates = market_scope_signal_candidates(snapshot)
    if not candidates:
        return {
            "enabled": True,
            "skipped": False,
            "snapshot": {
                "state": snapshot.get("state"),
                "state_label": snapshot.get("state_label"),
                "active_sector_count": len(snapshot.get("active_sectors") or []),
                "quote_count": (snapshot.get("summary") or {}).get("quote_count"),
            },
            "events": [],
            "signals": 0,
            "sent": 0,
        }

    rules = {
        "market_scope_overall_fund_flow_watch": ensure_market_scope_rule(
            conn,
            target_date,
            account_name,
            MARKET_SCOPE_OVERALL_RULE_ID,
            "整体大盘资金走向",
            "市场观察",
        ),
        "market_scope_active_sector_watch": ensure_market_scope_rule(
            conn,
            target_date,
            account_name,
            MARKET_SCOPE_SECTOR_RULE_ID,
            "当前活跃资金板块",
            "板块观察",
        ),
    }
    events: list[dict[str, Any]] = []
    sent_count = 0
    for signal in candidates:
        signal_type = str(signal.get("signal_type") or "")
        rule = rules.get(signal_type)
        if not rule:
            continue
        if event_exists(conn, target_date, rule, str(signal.get("signal_key") or "")):
            continue
        message = message_for_market_scope_signal(rule, signal)
        should_send = send and bool(webhook_url) and not dry_run
        sent = False
        delivery_status = "dry_run" if dry_run else "preview"
        if should_send:
            send_discord(message, webhook_url)
            sent = True
            sent_count += 1
            delivery_status = "sent"
        if config_error:
            delivery_status = "webhook_missing"
        inserted = False
        if dry_run or sent:
            inserted = insert_event(conn, target_date, rule, signal, snapshot, message, delivery_status, sent)
        if inserted or config_error or delivery_status == "preview":
            events.append({
                "symbol": rule.get("symbol"),
                "name": rule.get("name"),
                "signal_type": signal_type,
                "delivery_status": delivery_status,
                "message": message,
            })
    return {
        "enabled": True,
        "skipped": False,
        "snapshot": {
            "state": snapshot.get("state"),
            "state_label": snapshot.get("state_label"),
            "active_sector_count": len(snapshot.get("active_sectors") or []),
            "quote_count": (snapshot.get("summary") or {}).get("quote_count"),
            "latest_quote_time": (snapshot.get("summary") or {}).get("latest_quote_time"),
        },
        "events": events,
        "signals": len(events),
        "sent": sent_count,
    }


def monitor_once(target_date: str, root: Path = ROOT, db_path: Path | None = None,
                 mock_quotes: Path | None = None, dry_run: bool = False,
                 send: bool = False, market_hours_only: bool = False,
                 account_name: str = harness.DEFAULT_ACCOUNT_NAME) -> dict[str, Any]:
    load_env_file(root)
    load_app_support_env_file()
    target_date = harness.ensure_date(target_date)
    scoped_account = harness.normalize_account_name(account_name)
    market_status = trading_window_status(target_date)
    if market_hours_only and not market_status["active"]:
        return {
            "target_day": target_date,
            "account_name": scoped_account,
            "skipped": True,
            "skip_reason": market_status["reason"],
            "rules": 0,
            "quotes": 0,
            "quote_error": "",
            "config_error": "",
            "signals": 0,
            "sent": 0,
            "events": [],
        }
    db = harness.db_path_for(root, db_path)
    if not db.exists():
        raise MonitorError(f"Database does not exist: {db}; run init-db first")
    harness.init_db(root, db)

    with harness.connect(db) as conn:
        ensure_monitor_tables(conn)
        rules = active_rules(conn, target_date, scoped_account)
        enrich_right_side_factor_contexts(conn, rules, target_date, datetime.now(), root)
        webhook_url = os.environ.get("DISCORD_WEBHOOK_URL", "")
        config_error = ""
        if send and (not webhook_url or "replace/me" in webhook_url) and not dry_run:
            config_error = "DISCORD_WEBHOOK_URL is missing; signal previews are not recorded or sent."
        market_scope = market_scope_monitor_pass(
            conn,
            target_date,
            root=root,
            account_name=scoped_account,
            dry_run=dry_run,
            send=send,
            webhook_url=webhook_url,
            config_error=config_error,
        )
        conn.commit()
        events: list[dict[str, Any]] = list(market_scope.get("events") or [])
        sent_count = int(market_scope.get("sent") or 0)
        if not rules:
            return {
                "target_day": target_date,
                "account_name": scoped_account,
                "rules": 0,
                "quotes": 0,
                "signals": len(events),
                "sent": sent_count,
                "events": events,
                "market_scope": market_scope,
            }
        symbols = [str(rule.get("symbol") or "") for rule in rules]
        quote_error = ""
        quote_provider = ""
        try:
            if mock_quotes:
                quotes = fetch_quotes(symbols, mock_quotes)
                quote_provider = str(mock_quotes)
            else:
                local_quotes = load_local_quotes_if_available(target_date, root)
                if local_quotes:
                    quotes, quote_provider = local_quotes
                else:
                    quotes = fetch_quotes(symbols, mock_quotes)
                    quote_provider = quote_provider_name(quotes, "network")
                attach_intraday_bars_for_rules(rules, quotes)
        except Exception as exc:
            quotes = {}
            quote_error = str(exc)
        candidates: list[dict[str, Any]] = []
        for rule in rules:
            quote = quotes.get(str(rule.get("symbol") or ""))
            if not quote:
                continue
            signal = signal_candidate(rule, quote)
            if not signal:
                continue
            candidates.append({"rule": rule, "quote": quote, "signal": signal})

        selected: dict[tuple[str, str], dict[str, Any]] = {}
        for candidate in sorted(candidates, key=lambda item: (
            SOURCE_PRIORITY.get(str(item["rule"].get("kind") or item["rule"].get("source_kind") or ""), 9),
            str(item["rule"].get("priority") or "Z"),
            int(item["rule"].get("id") or 0),
        )):
            key = (str(candidate["rule"].get("symbol") or ""), str(candidate["signal"].get("signal_type") or ""))
            selected.setdefault(key, candidate)

        for candidate in selected.values():
            rule = candidate["rule"]
            quote = candidate["quote"]
            signal = candidate["signal"]
            if event_exists(conn, target_date, rule, signal["signal_key"]):
                continue
            message = message_for_signal(rule, quote, signal)
            should_send = send and bool(webhook_url) and not dry_run
            sent = False
            delivery_status = "dry_run" if dry_run else "preview"
            if should_send:
                send_discord(message, webhook_url)
                sent = True
                sent_count += 1
                delivery_status = "sent"
            if config_error:
                delivery_status = "webhook_missing"
            inserted = False
            if dry_run or sent:
                inserted = insert_event(conn, target_date, rule, signal, quote, message, delivery_status, sent)
            if inserted or config_error or delivery_status == "preview":
                events.append({
                    "symbol": rule.get("symbol"),
                    "name": rule.get("name"),
                    "signal_type": signal["signal_type"],
                    "delivery_status": delivery_status,
                    "message": message,
                })
        conn.commit()

    return {
        "target_day": target_date,
        "account_name": scoped_account,
        "skipped": False,
        "market_status": market_status,
        "rules": len(rules),
        "quotes": len(quotes),
        "quote_provider": quote_provider,
        "quote_error": quote_error,
        "config_error": config_error,
        "signals": len(events),
        "sent": sent_count,
        "events": events,
        "market_scope": market_scope,
    }


def monitor_run(target_date: str, interval_seconds: int = DEFAULT_INTERVAL_SECONDS,
                until: str | None = None, root: Path = ROOT, db_path: Path | None = None,
                mock_quotes: Path | None = None, dry_run: bool = False, send: bool = False,
                market_hours_only: bool = False,
                account_name: str = harness.DEFAULT_ACCOUNT_NAME) -> None:
    stop_at = None
    if until:
        today = datetime.now().strftime("%Y-%m-%d")
        stop_at = datetime.strptime(f"{today} {until}", "%Y-%m-%d %H:%M")
    while True:
        result = monitor_once(
            target_date,
            root,
            db_path,
            mock_quotes,
            dry_run,
            send,
            market_hours_only,
            account_name,
        )
        print(json.dumps(result, ensure_ascii=False, indent=2))
        if stop_at and datetime.now() >= stop_at:
            return
        time.sleep(max(5, interval_seconds))
