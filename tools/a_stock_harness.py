#!/usr/bin/env python3
"""Local harness for the A_Stock daily review system."""

from __future__ import annotations

import argparse
import base64
import fcntl
import hashlib
import json
import os
import plistlib
import re
import shlex
import sqlite3
import sys
import threading
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if __name__ == "__main__":
    sys.modules["tools.a_stock_harness"] = sys.modules[__name__]
DEFAULT_DB_PATH = ROOT / "data" / "a_stock.db"
SQLITE_BUSY_TIMEOUT_SECONDS = 30
SQLITE_BUSY_TIMEOUT_MS = SQLITE_BUSY_TIMEOUT_SECONDS * 1000
SQLITE_WAL_AUTOCHECKPOINT_PAGES = 256
FACTOR_REFRESH_MANIFEST_TABLE = "factor_refresh_versions"
FACTOR_REFRESH_MANIFEST_SOURCE_STATUS = "eastmoney_market_snapshot"
WEB_DASHBOARD_LOCK_FILE = "a_stock_web.lock"
WEB_DASHBOARD_HOST_ENV = "A_STOCK_WEB_HOST"
WEB_DASHBOARD_PORT_ENV = "A_STOCK_WEB_PORT"
WEB_DASHBOARD_PROCESS_ENV = "A_STOCK_WEB_PROCESS"
SCHEMA_PATH = ROOT / "db" / "schema.sql"
TEMPLATES_DIR = ROOT / "templates"
DAY_ROOT = ROOT / "股票" / "实盘"
DEFAULT_ACCOUNT_NAME = "兴业"
IMAGE_EXTENSIONS = {".png", ".jpg", ".jpeg", ".webp"}
OPERATIONAL_RESEARCH_ONLY = True
PRE_TRADE_PLAN_READY_DECISION = "PLAN_READY_WAIT_TRIGGER"
PRE_TRADE_CLI_EXIT_CODES = {
    "review": 0,
    "blocked": 2,
    PRE_TRADE_PLAN_READY_DECISION: 3,
}
PRE_TRADE_NOT_CHECKED = (
    "live_trigger",
    "account_freshness",
    "portfolio_risk",
    "t_plus_one_and_available_quantity",
)

INPUT_TEMPLATE = "00_当日记录.md"
OUTPUT_TEMPLATES = [
    "01_截图识别台账.md",
    "02_信息线索收件箱.md",
    "03_主动研究任务.md",
    "04_证据核验记录.md",
    "10_操作复盘.md",
    "20_做T策略.md",
    "30_短线机会.md",
    "35_建仓卡.md",
    "40_明日操作计划.md",
    "50_持仓板块校准.md",
    "60_市场横向对比.md",
    "99_漏洞审计.md",
]

REVIEW_MODES = {
    "technical_right_side_mode",
    "fundamental_evidence_mode",
    "hybrid_mode",
}
TECHNICAL_VERDICTS = {
    "right_side_pass",
    "right_side_watch",
    "right_side_fail",
    "insufficient_market_evidence",
}
INVESTMENT_ACCOUNT_STATUSES = {"active", "paused", "archived"}
ACCOUNT_SCOPED_TABLES = (
    "trading_days",
    "screenshot_facts",
    "information_leads",
    "research_tasks",
    "entry_cards",
    "evidence_reviews",
    "account_snapshots",
    "positions",
    "position_calibrations",
    "trades",
    "t_strategy_actions",
    "short_term_candidates",
    "daily_action_plans",
    "loophole_audits",
    "monitor_rules",
)
JSON_BLOCK_RE = re.compile(r"```json\s*(.*?)```", re.DOTALL | re.IGNORECASE)
ADVICE_REQUIRED_FIELDS = (
    "logic_summary",
    "reason_category",
    "tomorrow_watch",
    "research_check",
    "decision_points",
    "execution_steps",
)
RESEARCH_SOURCE_TYPES = {
    "go_report",
    "independent_web",
    "official_filing",
    "user_confirmed_pending_source",
}
RESEARCH_STATUSES = {
    "verified",
    "route_limited",
    "user_confirmed_needs_followup",
}
SECTOR_CONFIDENCE_LEVELS = {"high", "medium", "low"}
ADVICE_FILES = (
    ("20_做T策略.md", "t_strategy_actions"),
    ("30_短线机会.md", "short_term_candidates"),
    ("40_明日操作计划.md", "daily_action_plans"),
)
TRADE_REVIEW_REQUIRED_FIELDS = (
    "trade_point_review",
    "reasonableness",
    "review_detail",
    "improvement",
)
DISCOVERY_FILE = "02_信息线索收件箱.md"
RESEARCH_TASK_FILE = "03_主动研究任务.md"
ENTRY_CARD_FILE = "35_建仓卡.md"
DISCOVERY_REQUIRED_FIELDS = (
    "lead_id",
    "source_type",
    "source_title",
    "source_url_or_path",
    "captured_at",
    "raw_claim",
    "claimed_symbols",
    "claimed_theme",
    "verification_question",
    "verification_status",
    "source_quality",
    "next_step",
)
DISCOVERY_STATUSES = {
    "unverified",
    "rejected",
    "watch_only",
    "research_task",
    "build_card_ready",
    "verified",
}
DISCOVERY_SOURCE_QUALITIES = {"primary", "independent", "secondary", "rumor"}
RESEARCH_TASK_REQUIRED_FIELDS = (
    "task_id",
    "priority",
    "task_source",
    "linked_ids",
    "symbols",
    "chain_node",
    "research_question",
    "required_evidence",
    "source_routes",
    "output_target",
    "status",
    "next_decision",
)
RESEARCH_TASK_PRIORITIES = {"P0", "P1", "P2", "P3"}
RESEARCH_TASK_SOURCES = {
    "information_lead",
    "holding_gap",
    "selection_strategy",
    "loophole",
    "monitor_signal",
    "go_report",
}
RESEARCH_TASK_STATUSES = {"queued", "in_progress", "done", "blocked", "rejected"}
EVIDENCE_REVIEW_FILE = "04_证据核验记录.md"
SELECTION_OBSERVATION_FILE = Path("research_system/reports/selection_observation_panel.json")
DEFAULT_GO_ROOT = Path("/Users/franciscoqi/Desktop/Go")
LOCAL_SOURCE_ROUTES = (
    {
        "source_id": "a_stock_selection_observation",
        "source_system": "A_Stock",
        "title": "四因子观察池",
        "path": "research_system/reports/selection_observation_panel.json",
        "use_for": "把关注池转成主动挖掘焦点，定位最弱因子和硬证据缺口。",
        "next_action": "先处理 company_performance、H1、订单、现金流和替代比较缺口。",
        "fresh_days": 2,
    },
    {
        "source_id": "a_stock_h1_hard_trigger_report",
        "source_system": "A_Stock",
        "title": "AI主线H1硬触发报告",
        "path": "research_system/reports/ai_mainline_h1_hard_trigger_2026-06-05.json",
        "use_for": "确认A0是否仍为空、H1硬触发是否已出现、路线是否受限。",
        "next_action": "若 stale，只作为历史基线；必须补最新公告/交易所路线。",
        "fresh_days": 5,
    },
    {
        "source_id": "go_next_trigger_matrix",
        "source_system": "Go",
        "title": "Go AI下一触发矩阵",
        "path": "AIPC/ai_2026_2027_next_trigger_execution_matrix_2026-06-04.md",
        "use_for": "查每个AI主线标的的触发证据、误判过滤器和run-to-open。",
        "next_action": "只按矩阵证据开研究包；不能把矩阵排名当买入理由。",
        "fresh_days": 5,
    },
    {
        "source_id": "go_h1_watch_checklist",
        "source_system": "Go",
        "title": "Go H1披露监控清单",
        "path": "AIPC/ai_2026_2027_h1_disclosure_watch_checklist_2026-06-02.md",
        "use_for": "查A1/A2/A3当前H1披露监控范围和最新no-change说明。",
        "next_action": "若最新刷新较旧，只能视为历史监控基线，不当作今日无公告证明。",
        "fresh_days": 3,
    },
    {
        "source_id": "go_leader_queue",
        "source_system": "Go",
        "title": "Go leader autopilot queue",
        "path": "AIPC/ai_2026_2027_leader_autopilot_queue.md",
        "use_for": "查AI主线队列顺序和优先级压缩。",
        "next_action": "把队列前排标的转成证据包，而不是盘中追强。",
        "fresh_days": 5,
    },
    {
        "source_id": "go_current_signal_dashboard",
        "source_system": "Go",
        "title": "Go当前信号控制面",
        "path": "AIPC/ai_2026_2027_current_signal_dashboard_2026-06-02.md",
        "use_for": "查当前信号颜色、A0/A1/A2/A3层级和暂停/恢复条件。",
        "next_action": "信号面板过期时只当基线；今日动作仍需A_Stock证据包。",
        "fresh_days": 3,
    },
)
CONFIRMED_EVIDENCE_SOURCE_FIELDS = (
    "source_title",
    "source_path_or_url",
    "checked_at",
    "key_finding",
)
SOURCE_PLACEHOLDER_TOKENS = ("待补", "待核验", "待确认", "待查")
PLAN_DRAFT_TOKENS = ("待填写", "待盘前", "未填写前", "草稿", "占位")
PRIMARY_SOURCE_TOKENS = (
    "公司公告",
    "公告",
    "定期报告",
    "半年报",
    "年报",
    "季报",
    "交易所",
    "上交所",
    "深交所",
    "北交所",
    "巨潮",
    "cninfo",
    "sse.com.cn",
    "szse.cn",
    "公司官网",
    "投资者关系",
    "official",
    "independent_web",
    "独立网页",
    "http://",
    "https://",
)
SECONDARY_SOURCE_TOKENS = ("雪球", "xueqiu", "蚂蚁财富", "股吧", "博主", "twitter.com", "x.com")
GO_SOURCE_TOKENS = ("Go调研输出", "Go调研", "Go报告", "Go 输出")
OFFICIAL_ROUTE_TOKENS = (
    "公司公告",
    "公告",
    "定期报告",
    "财报",
    "交易所",
    "问询",
    "互动",
    "公司官网",
    "投资者关系",
    "巨潮",
    "CNINFO",
    "SSE",
    "SZSE",
)
OFFICIAL_CONFIRMATION_TOKENS = (
    "公司公告",
    "公告",
    "定期报告",
    "半年报",
    "年报",
    "季报",
    "交易所",
    "上交所",
    "深交所",
    "北交所",
    "问询",
    "互动",
    "巨潮",
    "cninfo",
    "sse.com.cn",
    "szse.cn",
    "公司官网",
    "投资者关系",
    "official_filing",
)
OFFICIAL_EVIDENCE_TOKENS = (
    "H1",
    "半年度",
    "预告",
    "公告",
    "财报",
    "定期报告",
    "订单",
    "客户",
    "产能",
    "设备",
    "收入",
    "毛利",
    "现金流",
    "负债",
    "回款",
    "扣非",
    "财务",
    "公司级",
)
EVIDENCE_RESULT_REQUIRED_FIELDS = (
    "agenda_id",
    "evidence_id",
    "symbol",
    "status",
    "source_title",
    "source_path_or_url",
    "checked_at",
    "key_finding",
    "impact",
)
EVIDENCE_RESULT_STATUSES = {"confirmed", "contradicted", "route_limited", "missing"}
ENTRY_CARD_REQUIRED_FIELDS = (
    "card_id",
    "symbol",
    "name",
    "source_lead_ids",
    "thesis",
    "g0_eligibility",
    "g1_chain_position",
    "g2_company_evidence",
    "g3_financial_quality",
    "g4_valuation_crowding",
    "g5_trade_structure",
    "g6_portfolio_risk",
    "four_factor_summary",
    "fund_or_index_alternative",
    "position_budget",
    "invalidation",
    "forbidden_conditions",
    "status",
)
ENTRY_CARD_STATUSES = {
    "approved_observation",
    "waiting_evidence",
    "rejected",
    "violation_review_only",
}
BUY_TRADE_SOURCE_FIELDS = (
    "signal_origin",
    "pre_trade_plan_status",
    "secondary_source_influence",
    "entry_card_id",
)
TRADE_SIGNAL_ORIGINS = {
    "own_research",
    "system_monitor",
    "entry_card",
    "secondary_platform",
    "emotion_compensation",
    "risk_reduction",
    "unknown",
}
PRE_TRADE_PLAN_STATUSES = {
    "approved_entry_card",
    "existing_t_plan",
    "risk_reduction",
    "no_card_violation",
    "plan_deviation",
}
SECONDARY_SOURCE_INFLUENCES = {
    "none",
    "x",
    "xueqiu",
    "ant_fortune",
    "other_secondary",
    "not_clear",
}
POSITION_CALIBRATION_FILE = "50_持仓板块校准.md"
POSITION_CALIBRATION_REQUIRED_FIELDS = (
    "symbol",
    "name",
    "calibrated_sector",
    "strategy_bucket",
    "confidence",
    "evidence_route",
)


class HarnessError(RuntimeError):
    """Raised for expected harness failures."""


class DashboardLock:
    def __init__(self, path: Path, owner_pid: int, generation: int):
        self.path = path
        self.owner_pid = owner_pid
        self.generation = generation
        self._released = False

    def release(self) -> None:
        if self._released:
            return
        self._released = True
        release_dashboard_lock(self)

    def __enter__(self) -> DashboardLock:
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.release()


_DASHBOARD_LOCKS: dict[Path, dict[str, Any]] = {}
_DASHBOARD_LOCKS_GUARD = threading.RLock()
_DASHBOARD_LOCK_GENERATION = 0


def next_dashboard_lock_generation() -> int:
    global _DASHBOARD_LOCK_GENERATION
    _DASHBOARD_LOCK_GENERATION += 1
    return _DASHBOARD_LOCK_GENERATION


def reset_dashboard_locks_after_fork() -> None:
    global _DASHBOARD_LOCKS, _DASHBOARD_LOCKS_GUARD, _DASHBOARD_LOCK_GENERATION
    for state in _DASHBOARD_LOCKS.values():
        try:
            state["handle"].close()
        except OSError:
            pass
    _DASHBOARD_LOCKS = {}
    _DASHBOARD_LOCKS_GUARD = threading.RLock()
    _DASHBOARD_LOCK_GENERATION += 1


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=reset_dashboard_locks_after_fork)


def dashboard_lock_path(root: Path = ROOT) -> Path:
    return root / "data" / WEB_DASHBOARD_LOCK_FILE


def dashboard_lock_metadata(host: str | None = None, port: int | str | None = None) -> dict[str, Any]:
    return {
        "pid": os.getpid(),
        "host": str(host or os.environ.get(WEB_DASHBOARD_HOST_ENV) or "unknown"),
        "port": str(port if port is not None else os.environ.get(WEB_DASHBOARD_PORT_ENV) or "unknown"),
        "started_at": datetime.now().astimezone().isoformat(timespec="seconds"),
    }


def read_dashboard_lock_metadata(handle: Any) -> dict[str, Any]:
    try:
        handle.seek(0)
        value = json.loads(handle.read() or "{}")
    except (OSError, json.JSONDecodeError):
        return {}
    return value if isinstance(value, dict) else {}


def discard_inherited_dashboard_lock(path: Path, state: dict[str, Any]) -> None:
    try:
        state["handle"].close()
    finally:
        del _DASHBOARD_LOCKS[path]


def acquire_dashboard_lock(root: Path = ROOT, *, host: str | None = None, port: int | str | None = None) -> DashboardLock:
    path = dashboard_lock_path(root).resolve()
    with _DASHBOARD_LOCKS_GUARD:
        state = _DASHBOARD_LOCKS.get(path)
        if state is not None:
            if state.get("owner_pid") == os.getpid():
                state["references"] += 1
                return DashboardLock(path, os.getpid(), state["generation"])
            discard_inherited_dashboard_lock(path, state)

        path.parent.mkdir(parents=True, exist_ok=True)
        handle = path.open("a+", encoding="utf-8")
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            metadata = read_dashboard_lock_metadata(handle)
            handle.close()
            raise HarnessError(
                "Web dashboard is already running "
                f"(PID {metadata.get('pid', 'unknown')}, "
                f"host {metadata.get('host', 'unknown')}, "
                f"port {metadata.get('port', 'unknown')})."
            ) from exc

        metadata = dashboard_lock_metadata(host, port)
        try:
            handle.seek(0)
            handle.truncate()
            json.dump(metadata, handle, ensure_ascii=True, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        except OSError:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            handle.close()
            raise
        generation = next_dashboard_lock_generation()
        _DASHBOARD_LOCKS[path] = {
            "generation": generation,
            "handle": handle,
            "owner_pid": os.getpid(),
            "references": 1,
        }
    return DashboardLock(path, os.getpid(), generation)


def dashboard_lock_is_current(lock: DashboardLock | None) -> bool:
    if lock is None or lock._released or lock.owner_pid != os.getpid():
        return False
    with _DASHBOARD_LOCKS_GUARD:
        state = _DASHBOARD_LOCKS.get(lock.path)
        return bool(
            state
            and state.get("owner_pid") == lock.owner_pid
            and state.get("generation") == lock.generation
        )


def release_dashboard_lock(lock: DashboardLock) -> None:
    with _DASHBOARD_LOCKS_GUARD:
        state = _DASHBOARD_LOCKS.get(lock.path)
        if state is None:
            return
        if state.get("owner_pid") != os.getpid():
            discard_inherited_dashboard_lock(lock.path, state)
            return
        if (
            lock.owner_pid != os.getpid()
            or state.get("owner_pid") != lock.owner_pid
            or state.get("generation") != lock.generation
        ):
            return
        state["references"] -= 1
        if state["references"] > 0:
            return
        handle = state["handle"]
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        finally:
            handle.close()
            del _DASHBOARD_LOCKS[lock.path]


def ensure_date(value: str) -> str:
    try:
        return datetime.strptime(value, "%Y-%m-%d").strftime("%Y-%m-%d")
    except ValueError as exc:
        raise HarnessError(f"Invalid date '{value}', expected YYYY-MM-DD") from exc


def day_dir_for(date: str, root: Path = ROOT) -> Path:
    return root / "股票" / "实盘" / ensure_date(date)


def db_path_for(root: Path = ROOT, db_path: Path | None = None) -> Path:
    return db_path or root / "data" / "a_stock.db"


def schema_path_for(root: Path = ROOT) -> Path:
    return root / "db" / "schema.sql"


def json_text(value: Any) -> str:
    if value is None:
        value = {}
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


def json_arg(value: str, expected_type: type, label: str) -> Any:
    if not value:
        return expected_type()
    try:
        parsed = json.loads(value)
    except json.JSONDecodeError as exc:
        raise HarnessError(f"{label} must be valid JSON") from exc
    if not isinstance(parsed, expected_type):
        raise HarnessError(f"{label} must be a {expected_type.__name__}")
    return parsed


def normalize_account_name(value: Any = "") -> str:
    text = str(value or "").strip()
    return text or DEFAULT_ACCOUNT_NAME


def account_name_from_record(record: dict[str, Any] | None, fallback: str = DEFAULT_ACCOUNT_NAME) -> str:
    if not isinstance(record, dict):
        return normalize_account_name(fallback)
    return normalize_account_name(
        record.get("account_profile")
        or record.get("account_name")
        or fallback
    )


def day_account_name(day_dir: Path, fallback: str = DEFAULT_ACCOUNT_NAME) -> str:
    try:
        record = first_json_block(day_dir / "input" / INPUT_TEMPLATE)
    except HarnessError:
        record = {}
    return account_name_from_record(record, fallback)


def as_number(value: Any) -> float | None:
    if value in ("", None):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def as_bool_int(value: Any) -> int | None:
    if value in ("", None):
        return None
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (int, float)):
        return int(bool(value))
    lowered = str(value).strip().lower()
    if lowered in {"true", "yes", "y", "1", "是"}:
        return 1
    if lowered in {"false", "no", "n", "0", "否"}:
        return 0
    return None


def connect(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, timeout=SQLITE_BUSY_TIMEOUT_SECONDS)
    conn.row_factory = sqlite3.Row
    conn.execute(f"PRAGMA busy_timeout = {SQLITE_BUSY_TIMEOUT_MS}")
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA synchronous = NORMAL")
    conn.execute(f"PRAGMA wal_autocheckpoint = {SQLITE_WAL_AUTOCHECKPOINT_PAGES}")
    return conn


def enable_wal_mode(db_path: Path) -> str:
    """Explicitly switch one SQLite database to WAL without doing so per connection."""
    path = Path(db_path)
    if str(path) != ":memory:":
        path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with connect(path) as conn:
            mode = str(conn.execute("PRAGMA journal_mode = WAL").fetchone()[0]).lower()
            if mode != "wal":
                raise HarnessError(f"SQLite WAL mode was not enabled for {path}: PRAGMA returned {mode}")
            conn.execute("PRAGMA synchronous = NORMAL")
            conn.execute(f"PRAGMA wal_autocheckpoint = {SQLITE_WAL_AUTOCHECKPOINT_PAGES}")
    except sqlite3.Error as exc:
        raise HarnessError(f"Unable to enable SQLite WAL mode for {path}: {exc}") from exc
    return mode


def quote_identifier(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def sqlite_table_exists(conn: sqlite3.Connection, table: str) -> bool:
    row = conn.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?",
        (table,),
    ).fetchone()
    return bool(row)


def sqlite_table_columns(conn: sqlite3.Connection, table: str) -> list[str]:
    if not sqlite_table_exists(conn, table):
        return []
    return [str(row["name"]) for row in conn.execute(f"PRAGMA table_info({quote_identifier(table)})").fetchall()]


def factor_refresh_manifest_status(
    conn: sqlite3.Connection,
    trading_day: str,
    source_status: str = FACTOR_REFRESH_MANIFEST_SOURCE_STATUS,
) -> dict[str, Any]:
    if not sqlite_table_exists(conn, FACTOR_REFRESH_MANIFEST_TABLE):
        return {"state": "legacy", "is_complete": True, "legacy": True}
    columns = set(sqlite_table_columns(conn, FACTOR_REFRESH_MANIFEST_TABLE))
    if not {"trading_day", "state"}.issubset(columns):
        return {"state": "legacy", "is_complete": True, "legacy": True}
    where = "trading_day = ?"
    params: tuple[Any, ...] = (trading_day,)
    if "source_status" in columns:
        where += " AND source_status = ?"
        params = (trading_day, source_status)
    row = conn.execute(
        f"""
        SELECT *
        FROM {FACTOR_REFRESH_MANIFEST_TABLE}
        WHERE {where}
        ORDER BY started_at DESC, id DESC
        LIMIT 1
        """,
        params,
    ).fetchone()
    if not row:
        return {"state": "legacy", "is_complete": True, "legacy": True}
    result = dict(row)
    result["state"] = str(result.get("state") or "failed")
    result["is_complete"] = result["state"] == "complete"
    result["legacy"] = False
    return result


def latest_complete_factor_snapshot_date(
    conn: sqlite3.Connection,
    requested_date: str | None = None,
    source_status: str | None = None,
    symbol: str | None = None,
) -> str | None:
    if not sqlite_table_exists(conn, "factor_snapshots"):
        return None
    where: list[str] = []
    params: list[Any] = []
    if requested_date:
        where.append("trading_day <= ?")
        params.append(requested_date)
    if source_status:
        where.append("source_status = ?")
        params.append(source_status)
    if symbol:
        where.append("symbol = ?")
        params.append(symbol)
    candidate_before: str | None = None
    manifest_source_status = source_status or FACTOR_REFRESH_MANIFEST_SOURCE_STATUS
    while True:
        candidate_where = list(where)
        candidate_params = list(params)
        if candidate_before:
            candidate_where.append("trading_day < ?")
            candidate_params.append(candidate_before)
        clause = f"WHERE {' AND '.join(candidate_where)}" if candidate_where else ""
        row = conn.execute(
            f"SELECT MAX(trading_day) AS trading_day FROM factor_snapshots {clause}",
            tuple(candidate_params),
        ).fetchone()
        trading_day = str(row["trading_day"] or "") if row else ""
        if not trading_day:
            return None
        if factor_refresh_manifest_status(
            conn,
            trading_day,
            source_status=manifest_source_status,
        )["is_complete"]:
            return trading_day
        candidate_before = trading_day


def create_table_sql(schema_text: str, table: str) -> str:
    match = re.search(
        rf"CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+{re.escape(table)}\s*\(",
        schema_text,
        re.IGNORECASE,
    )
    if not match:
        raise HarnessError(f"Create-table SQL not found for: {table}")
    start = match.start()
    depth = 0
    for index in range(match.end() - 1, len(schema_text)):
        char = schema_text[index]
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                semicolon = schema_text.find(";", index)
                if semicolon == -1:
                    raise HarnessError(f"Create-table SQL missing semicolon for: {table}")
                return schema_text[start:semicolon + 1]
    raise HarnessError(f"Create-table SQL did not close for: {table}")


def rebuild_table_preserving_columns(
    conn: sqlite3.Connection,
    schema_text: str,
    table: str,
    default_account: str = DEFAULT_ACCOUNT_NAME,
    suffix: str = "schema_rebuild",
) -> None:
    old_columns = sqlite_table_columns(conn, table)
    if not old_columns:
        return
    legacy_table = f"{table}__{suffix}_{int(datetime.now().timestamp())}"
    conn.execute(f"ALTER TABLE {quote_identifier(table)} RENAME TO {quote_identifier(legacy_table)}")
    conn.execute(create_table_sql(schema_text, table))
    target_columns = sqlite_table_columns(conn, table)
    insert_columns: list[str] = []
    select_exprs: list[str] = []
    params: list[Any] = []
    for column in target_columns:
        if column in old_columns:
            insert_columns.append(column)
            select_exprs.append(quote_identifier(column))
        elif column == "account_name":
            insert_columns.append(column)
            select_exprs.append("?")
            params.append(default_account)
    if insert_columns:
        conn.execute(
            f"""
            INSERT INTO {quote_identifier(table)}
              ({", ".join(quote_identifier(column) for column in insert_columns)})
            SELECT {", ".join(select_exprs)}
            FROM {quote_identifier(legacy_table)}
            """,
            tuple(params),
        )
    conn.execute(f"DROP TABLE {quote_identifier(legacy_table)}")


def rebuild_account_scoped_table(
    conn: sqlite3.Connection,
    schema_text: str,
    table: str,
    default_account: str = DEFAULT_ACCOUNT_NAME,
) -> None:
    rebuild_table_preserving_columns(conn, schema_text, table, default_account, suffix="account_migration")


def migrate_account_scoped_tables(conn: sqlite3.Connection, schema_text: str) -> None:
    needs_migration = any(
        sqlite_table_exists(conn, table) and "account_name" not in sqlite_table_columns(conn, table)
        for table in ACCOUNT_SCOPED_TABLES
    )
    if not needs_migration:
        return

    conn.commit()
    conn.execute("PRAGMA foreign_keys = OFF")
    try:
        for table in ACCOUNT_SCOPED_TABLES:
            if sqlite_table_exists(conn, table) and "account_name" not in sqlite_table_columns(conn, table):
                rebuild_account_scoped_table(conn, schema_text, table)
        conn.commit()
    finally:
        conn.execute("PRAGMA foreign_keys = ON")


def repair_signal_events_foreign_key(conn: sqlite3.Connection, schema_text: str) -> None:
    if not sqlite_table_exists(conn, "signal_events"):
        return
    foreign_keys = conn.execute("PRAGMA foreign_key_list(signal_events)").fetchall()
    needs_rebuild = any(
        str(row["from"]) == "rule_id" and str(row["table"]) != "monitor_rules"
        for row in foreign_keys
    )
    if not needs_rebuild:
        return

    conn.commit()
    conn.execute("PRAGMA foreign_keys = OFF")
    try:
        rebuild_table_preserving_columns(conn, schema_text, "signal_events", suffix="fk_repair")
        conn.commit()
    finally:
        conn.execute("PRAGMA foreign_keys = ON")


def init_db(root: Path = ROOT, db_path: Path | None = None) -> Path:
    path = db_path_for(root, db_path)
    schema_path = schema_path_for(root)
    if not schema_path.exists():
        raise HarnessError(f"Schema not found: {schema_path}")
    path.parent.mkdir(parents=True, exist_ok=True)
    schema_text = schema_path.read_text(encoding="utf-8")
    with connect(path) as conn:
        conn.executescript(schema_text)
        migrate_account_scoped_tables(conn, schema_text)
        repair_signal_events_foreign_key(conn, schema_text)
    return path


def copy_template(src: Path, dest: Path) -> None:
    if dest.exists():
        return
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(src.read_text(encoding="utf-8"), encoding="utf-8")


def init_day(date: str, root: Path = ROOT) -> Path:
    date = ensure_date(date)
    day_dir = day_dir_for(date, root)
    input_dir = day_dir / "input"
    output_dir = day_dir / "output"
    (input_dir / "screenshots").mkdir(parents=True, exist_ok=True)
    output_dir.mkdir(parents=True, exist_ok=True)

    copy_template(root / "templates" / INPUT_TEMPLATE, input_dir / INPUT_TEMPLATE)
    for name in OUTPUT_TEMPLATES:
        copy_template(root / "templates" / name, output_dir / name)
    return day_dir


def screenshot_images(day_dir: Path) -> list[Path]:
    screenshots_dir = day_dir / "input" / "screenshots"
    if not screenshots_dir.exists():
        return []
    return sorted(
        p for p in screenshots_dir.iterdir()
        if p.is_file() and p.suffix.lower() in IMAGE_EXTENSIONS
    )


def validate_day(day_dir: Path, root: Path = ROOT, db_path: Path | None = None) -> list[str]:
    issues: list[str] = []
    if not day_dir.exists():
        return [f"Day directory does not exist: {day_dir}"]

    screenshots_dir = day_dir / "input" / "screenshots"
    if not screenshots_dir.exists():
        issues.append(f"Missing screenshots directory: {screenshots_dir}")
    elif not screenshot_images(day_dir):
        issues.append(f"No screenshot images found in: {screenshots_dir}")

    input_record = day_dir / "input" / INPUT_TEMPLATE
    if not input_record.exists():
        issues.append(f"Missing input record: {input_record}")

    for name in OUTPUT_TEMPLATES:
        path = day_dir / "output" / name
        if not path.exists():
            issues.append(f"Missing output file: {path}")

    issues.extend(validate_review_mode_config(day_dir))
    issues.extend(validate_advice_logic(day_dir))
    issues.extend(validate_trade_reviews(day_dir))
    issues.extend(validate_discovery_workflow(day_dir))
    issues.extend(validate_position_calibration(day_dir))

    db_path = db_path_for(root, db_path)
    if not db_path.exists():
        issues.append(f"Database does not exist: {db_path}; run init-db first")
    else:
        if not os.access(db_path, os.W_OK):
            issues.append(f"Database file is not writable: {db_path}")
        if not os.access(db_path.parent, os.W_OK):
            issues.append(f"Database directory is not writable: {db_path.parent}")
        try:
            with connect(db_path) as conn:
                conn.execute("SELECT 1").fetchone()
        except sqlite3.Error as exc:
            issues.append(f"Database is not readable/writable: {db_path} ({exc})")

    return issues


def validate_review_mode_config(day_dir: Path) -> list[str]:
    path = day_dir / "input" / INPUT_TEMPLATE
    if not path.exists():
        return []
    try:
        data = first_json_block(path)
    except HarnessError as exc:
        return [str(exc)]

    issues: list[str] = []
    review_mode = data.get("review_mode")
    if has_content(review_mode) and review_mode not in REVIEW_MODES:
        issues.append(
            f"{path}: review_mode must be one of: "
            + ", ".join(sorted(REVIEW_MODES))
        )

    symbol_modes = data.get("symbol_review_modes")
    if has_content(symbol_modes) and not isinstance(symbol_modes, dict):
        issues.append(f"{path}: symbol_review_modes must be an object")
    elif isinstance(symbol_modes, dict):
        for symbol, mode in symbol_modes.items():
            if not str(symbol).strip():
                issues.append(f"{path}: symbol_review_modes contains empty symbol")
            if mode not in REVIEW_MODES:
                issues.append(
                    f"{path}: symbol_review_modes[{symbol}] must be one of: "
                    + ", ".join(sorted(REVIEW_MODES))
                )

    trusted = data.get("user_trusted_universe")
    if has_content(trusted) and not isinstance(trusted, list):
        issues.append(f"{path}: user_trusted_universe must be a list")

    return issues


def first_json_block(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    text = path.read_text(encoding="utf-8")
    match = JSON_BLOCK_RE.search(text)
    if not match:
        return {}
    raw = match.group(1).strip()
    if not raw:
        return {}
    try:
        data = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise HarnessError(f"Invalid JSON block in {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise HarnessError(f"JSON block in {path} must be an object")
    return data


def write_json_block(path: Path, payload: dict[str, Any]) -> None:
    block = "```json\n" + json.dumps(payload, ensure_ascii=False, indent=2) + "\n```"
    if path.exists():
        text = path.read_text(encoding="utf-8")
    else:
        text = f"# {path.stem}\n\n```json\n{{}}\n```\n"
    if JSON_BLOCK_RE.search(text):
        text = JSON_BLOCK_RE.sub(lambda _match: block, text, count=1)
    else:
        if text and not text.endswith("\n"):
            text += "\n"
        text += "\n" + block + "\n"
    path.write_text(text, encoding="utf-8")


def has_content(value: Any) -> bool:
    if value is None:
        return False
    if isinstance(value, str):
        return bool(value.strip())
    if isinstance(value, (list, tuple, dict)):
        return bool(value)
    return True


def validate_decision_points(value: Any) -> list[str]:
    if not isinstance(value, list) or not value:
        return ["decision_points must be a non-empty list"]
    issues: list[str] = []
    for index, point in enumerate(value, start=1):
        if not isinstance(point, dict):
            issues.append(f"decision_points[{index}] must be an object")
            continue
        for field in ("factor", "watch", "if_yes", "if_no", "action"):
            if not has_content(point.get(field)):
                issues.append(f"decision_points[{index}] missing {field}")
    return issues


def validate_execution_steps(value: Any) -> list[str]:
    if not isinstance(value, list) or not value:
        return ["execution_steps must be a non-empty list"]
    issues = []
    for index, step in enumerate(value, start=1):
        if not has_content(step):
            issues.append(f"execution_steps[{index}] is empty")
    return issues


def validate_research_check(value: Any) -> list[str]:
    if not isinstance(value, dict):
        return ["research_check must be an object"]
    issues: list[str] = []
    for field in (
        "sector",
        "sector_source_type",
        "research_status",
        "sector_confidence",
        "sources",
        "unresolved_gaps",
    ):
        if not has_content(value.get(field)):
            issues.append(f"research_check missing {field}")

    source_type = value.get("sector_source_type")
    if has_content(source_type) and source_type not in RESEARCH_SOURCE_TYPES:
        issues.append(
            "research_check sector_source_type must be one of: "
            + ", ".join(sorted(RESEARCH_SOURCE_TYPES))
        )

    status = value.get("research_status")
    if has_content(status) and status not in RESEARCH_STATUSES:
        issues.append(
            "research_check research_status must be one of: "
            + ", ".join(sorted(RESEARCH_STATUSES))
        )

    confidence = value.get("sector_confidence")
    if has_content(confidence) and confidence not in SECTOR_CONFIDENCE_LEVELS:
        issues.append(
            "research_check sector_confidence must be one of: "
            + ", ".join(sorted(SECTOR_CONFIDENCE_LEVELS))
        )

    sources = value.get("sources")
    if isinstance(sources, list) and sources:
        for index, source in enumerate(sources, start=1):
            if not isinstance(source, dict):
                issues.append(f"research_check sources[{index}] must be an object")
                continue
            for field in ("title", "path_or_url", "checked_at", "key_finding"):
                if not has_content(source.get(field)):
                    issues.append(f"research_check sources[{index}] missing {field}")
    elif has_content(sources):
        issues.append("research_check sources must be a non-empty list")

    unresolved = value.get("unresolved_gaps")
    if has_content(unresolved) and not isinstance(unresolved, list):
        issues.append("research_check unresolved_gaps must be a list")

    return issues


def is_buy_trade(item: dict[str, Any]) -> bool:
    side = str(item.get("side") or item.get("action") or "").strip().lower()
    return side == "buy" or "买" in side


def entry_cards_by_id(day_dir: Path) -> dict[str, dict[str, Any]]:
    path = day_dir / "output" / ENTRY_CARD_FILE
    try:
        data = first_json_block(path)
    except HarnessError:
        return {}
    cards = data.get("entry_cards", []) or []
    if not isinstance(cards, list):
        return {}
    result: dict[str, dict[str, Any]] = {}
    for item in cards:
        if not isinstance(item, dict):
            continue
        card_id = str(item.get("card_id", "")).strip()
        if card_id:
            result[card_id] = item
    return result


def validate_trade_nodes(value: Any) -> list[str]:
    if not isinstance(value, list) or not value:
        return ["trade_nodes must be a non-empty list for T actions"]
    issues: list[str] = []
    for index, node in enumerate(value, start=1):
        if not isinstance(node, dict):
            issues.append(f"trade_nodes[{index}] must be an object")
            continue
        for field in (
            "time_or_condition",
            "observed_signal",
            "price_or_indicator_zone",
            "action",
            "share_count",
            "cancel_if",
        ):
            if not has_content(node.get(field)):
                issues.append(f"trade_nodes[{index}] missing {field}")
    return issues


def validate_discovery_workflow(day_dir: Path) -> list[str]:
    output_dir = day_dir / "output"
    discovery_path = output_dir / DISCOVERY_FILE
    task_path = output_dir / RESEARCH_TASK_FILE
    entry_card_path = output_dir / ENTRY_CARD_FILE
    evidence_path = output_dir / EVIDENCE_REVIEW_FILE
    issues: list[str] = []

    try:
        discovery = first_json_block(discovery_path)
    except HarnessError as exc:
        issues.append(str(exc))
        discovery = {}
    leads = discovery.get("information_leads", []) or []
    if not isinstance(leads, list):
        issues.append(f"{discovery_path}: information_leads must be a list")
        leads = []

    lead_ids: set[str] = set()
    for index, lead in enumerate(leads, start=1):
        label = f"{discovery_path}: information_leads[{index}]"
        if not isinstance(lead, dict):
            issues.append(f"{label} must be an object")
            continue
        for field in DISCOVERY_REQUIRED_FIELDS:
            if not has_content(lead.get(field)):
                issues.append(f"{label} missing {field}")
        lead_id = str(lead.get("lead_id", "")).strip()
        if lead_id:
            if lead_id in lead_ids:
                issues.append(f"{label} duplicate lead_id: {lead_id}")
            lead_ids.add(lead_id)
        status = lead.get("verification_status")
        if has_content(status) and status not in DISCOVERY_STATUSES:
            issues.append(
                f"{label} verification_status must be one of: "
                + ", ".join(sorted(DISCOVERY_STATUSES))
            )
        quality = lead.get("source_quality")
        if has_content(quality) and quality not in DISCOVERY_SOURCE_QUALITIES:
            issues.append(
                f"{label} source_quality must be one of: "
                + ", ".join(sorted(DISCOVERY_SOURCE_QUALITIES))
            )

    try:
        task_data = first_json_block(task_path)
    except HarnessError as exc:
        issues.append(str(exc))
        task_data = {}
    tasks = task_data.get("research_tasks", []) or []
    if not isinstance(tasks, list):
        issues.append(f"{task_path}: research_tasks must be a list")
        tasks = []

    task_ids: set[str] = set()
    linked_lead_ids: set[str] = set()
    for index, task in enumerate(tasks, start=1):
        label = f"{task_path}: research_tasks[{index}]"
        if not isinstance(task, dict):
            issues.append(f"{label} must be an object")
            continue
        for field in RESEARCH_TASK_REQUIRED_FIELDS:
            if not has_content(task.get(field)):
                issues.append(f"{label} missing {field}")

        task_id = str(task.get("task_id", "")).strip()
        if task_id:
            if task_id in task_ids:
                issues.append(f"{label} duplicate task_id: {task_id}")
            task_ids.add(task_id)

        priority = task.get("priority")
        if has_content(priority) and priority not in RESEARCH_TASK_PRIORITIES:
            issues.append(
                f"{label} priority must be one of: "
                + ", ".join(sorted(RESEARCH_TASK_PRIORITIES))
            )

        task_source = task.get("task_source")
        if has_content(task_source) and task_source not in RESEARCH_TASK_SOURCES:
            issues.append(
                f"{label} task_source must be one of: "
                + ", ".join(sorted(RESEARCH_TASK_SOURCES))
            )

        status = task.get("status")
        if has_content(status) and status not in RESEARCH_TASK_STATUSES:
            issues.append(
                f"{label} status must be one of: "
                + ", ".join(sorted(RESEARCH_TASK_STATUSES))
            )

        for list_field in ("linked_ids", "symbols", "required_evidence", "source_routes"):
            value = task.get(list_field)
            if has_content(value) and not isinstance(value, list):
                issues.append(f"{label} {list_field} must be a list")

        linked_ids = task.get("linked_ids")
        if isinstance(linked_ids, list):
            linked_lead_ids.update(str(item).strip() for item in linked_ids if str(item).strip())

    for lead in leads:
        if not isinstance(lead, dict):
            continue
        lead_id = str(lead.get("lead_id", "")).strip()
        if lead.get("verification_status") == "research_task" and lead_id and lead_id not in linked_lead_ids:
            issues.append(f"{task_path}: missing research task for lead_id: {lead_id}")

    try:
        entry_cards = first_json_block(entry_card_path)
    except HarnessError as exc:
        issues.append(str(exc))
        entry_cards = {}
    cards = entry_cards.get("entry_cards", []) or []
    if not isinstance(cards, list):
        issues.append(f"{entry_card_path}: entry_cards must be a list")
        cards = []

    card_ids: set[str] = set()
    for index, card in enumerate(cards, start=1):
        label = f"{entry_card_path}: entry_cards[{index}]"
        if not isinstance(card, dict):
            issues.append(f"{label} must be an object")
            continue
        for field in ENTRY_CARD_REQUIRED_FIELDS:
            if not has_content(card.get(field)):
                issues.append(f"{label} missing {field}")
        card_id = str(card.get("card_id", "")).strip()
        if card_id:
            if card_id in card_ids:
                issues.append(f"{label} duplicate card_id: {card_id}")
            card_ids.add(card_id)

        status = card.get("status")
        if has_content(status) and status not in ENTRY_CARD_STATUSES:
            issues.append(
                f"{label} status must be one of: "
                + ", ".join(sorted(ENTRY_CARD_STATUSES))
            )

        mode = card.get("mode")
        if has_content(mode) and mode not in REVIEW_MODES:
            issues.append(
                f"{label} mode must be one of: "
                + ", ".join(sorted(REVIEW_MODES))
            )
        verdict = card.get("technical_verdict")
        if has_content(verdict) and verdict not in TECHNICAL_VERDICTS:
            issues.append(
                f"{label} technical_verdict must be one of: "
                + ", ".join(sorted(TECHNICAL_VERDICTS))
            )

        source_lead_ids = card.get("source_lead_ids")
        if has_content(source_lead_ids) and not isinstance(source_lead_ids, list):
            issues.append(f"{label} source_lead_ids must be a list")
            source_lead_ids = []
        elif not isinstance(source_lead_ids, list):
            source_lead_ids = []

        if status == "approved_observation":
            if not source_lead_ids:
                issues.append(f"{label} approved cards require at least one source_lead_id")
            for lead_id in source_lead_ids:
                if str(lead_id).strip() not in lead_ids:
                    issues.append(f"{label} source_lead_id not found in discovery inbox: {lead_id}")

    try:
        evidence_data = first_json_block(evidence_path)
    except HarnessError as exc:
        issues.append(str(exc))
        evidence_data = {}
    evidence_results = evidence_data.get("evidence_results", []) or []
    if not isinstance(evidence_results, list):
        issues.append(f"{evidence_path}: evidence_results must be a list")
        evidence_results = []

    seen_evidence: set[tuple[str, str]] = set()
    for index, item in enumerate(evidence_results, start=1):
        label = f"{evidence_path}: evidence_results[{index}]"
        if not isinstance(item, dict):
            issues.append(f"{label} must be an object")
            continue
        for field in EVIDENCE_RESULT_REQUIRED_FIELDS:
            if not has_content(item.get(field)):
                issues.append(f"{label} missing {field}")
        status = item.get("status")
        if has_content(status) and status not in EVIDENCE_RESULT_STATUSES:
            issues.append(
                f"{label} status must be one of: "
                + ", ".join(sorted(EVIDENCE_RESULT_STATUSES))
            )
        agenda_id = str(item.get("agenda_id", "")).strip()
        evidence_id = str(item.get("evidence_id", "")).strip()
        if evidence_id and not re.fullmatch(r"E\d{2}", evidence_id):
            issues.append(f"{label} evidence_id must look like E01")
        if agenda_id and evidence_id:
            key = (agenda_id, evidence_id)
            if key in seen_evidence:
                issues.append(f"{label} duplicate agenda_id/evidence_id: {agenda_id}/{evidence_id}")
            seen_evidence.add(key)

    return issues


def validate_advice_logic(day_dir: Path) -> list[str]:
    issues: list[str] = []
    output_dir = day_dir / "output"
    cards = entry_cards_by_id(day_dir)
    for filename, key in ADVICE_FILES:
        path = output_dir / filename
        if not path.exists():
            continue
        try:
            data = first_json_block(path)
        except HarnessError as exc:
            issues.append(str(exc))
            continue
        items = data.get(key, []) or []
        if not isinstance(items, list):
            issues.append(f"{path}: {key} must be a list")
            continue
        for index, item in enumerate(items, start=1):
            label = f"{path}: {key}[{index}]"
            if not isinstance(item, dict):
                issues.append(f"{label} must be an object")
                continue
            for field in ADVICE_REQUIRED_FIELDS:
                if not has_content(item.get(field)):
                    issues.append(f"{label} missing required advice logic field: {field}")
            for research_issue in validate_research_check(item.get("research_check")):
                issues.append(f"{label} {research_issue}")
            mode = item.get("mode")
            if has_content(mode) and mode not in REVIEW_MODES:
                issues.append(
                    f"{label} mode must be one of: "
                    + ", ".join(sorted(REVIEW_MODES))
                )
            verdict = item.get("technical_verdict")
            if has_content(verdict) and verdict not in TECHNICAL_VERDICTS:
                issues.append(
                    f"{label} technical_verdict must be one of: "
                    + ", ".join(sorted(TECHNICAL_VERDICTS))
                )
            if item.get("action") in {"买入观察", "正T", "反T"}:
                research_check = item.get("research_check")
                status = research_check.get("research_status") if isinstance(research_check, dict) else None
                if status != "verified":
                    issues.append(f"{label} verified research_check required before action: {item.get('action')}")
            if item.get("action") == "买入观察":
                card_id = str(item.get("entry_card_id", "")).strip()
                if not card_id:
                    issues.append(f"{label} entry_card_id required before action: 买入观察")
                else:
                    card = cards.get(card_id)
                    if not card:
                        issues.append(f"{label} entry_card_id not found: {card_id}")
                    else:
                        item_symbol = str(item.get("symbol", "")).strip()
                        card_symbol = str(card.get("symbol", "")).strip()
                        if item_symbol and card_symbol and item_symbol != card_symbol:
                            issues.append(f"{label} entry_card_id symbol mismatch: {card_id}")
                        if card.get("status") != "approved_observation":
                            issues.append(f"{label} entry_card_id must reference approved_observation card: {card_id}")
                execution_issues = action_plan_execution_issues(item)
                if execution_issues:
                    issues.append(
                        f"{label} buy action plan still draft or non-executable: "
                        + ", ".join(execution_issues)
                    )
            if item.get("action") in {"正T", "反T"}:
                for node_issue in validate_trade_nodes(item.get("trade_nodes")):
                    issues.append(f"{label} {node_issue}")
            for point_issue in validate_decision_points(item.get("decision_points")):
                issues.append(f"{label} {point_issue}")
            for step_issue in validate_execution_steps(item.get("execution_steps")):
                issues.append(f"{label} {step_issue}")
    return issues


def validate_trade_reviews(day_dir: Path) -> list[str]:
    path = day_dir / "output" / "10_操作复盘.md"
    if not path.exists():
        return []
    try:
        data = first_json_block(path)
    except HarnessError as exc:
        return [str(exc)]
    trades = data.get("trades", []) or []
    if not isinstance(trades, list):
        return [f"{path}: trades must be a list"]
    issues: list[str] = []
    cards = entry_cards_by_id(day_dir)
    for index, item in enumerate(trades, start=1):
        label = f"{path}: trades[{index}]"
        if not isinstance(item, dict):
            issues.append(f"{label} must be an object")
            continue
        for field in TRADE_REVIEW_REQUIRED_FIELDS:
            if not has_content(item.get(field)):
                issues.append(f"{label} missing required trade review field: {field}")
        if is_buy_trade(item):
            for field in BUY_TRADE_SOURCE_FIELDS:
                if not has_content(item.get(field)):
                    issues.append(f"{label} missing required buy source field: {field}")

            signal_origin = item.get("signal_origin")
            if has_content(signal_origin) and signal_origin not in TRADE_SIGNAL_ORIGINS:
                issues.append(
                    f"{label} signal_origin must be one of: "
                    + ", ".join(sorted(TRADE_SIGNAL_ORIGINS))
                )

            plan_status = item.get("pre_trade_plan_status")
            if has_content(plan_status) and plan_status not in PRE_TRADE_PLAN_STATUSES:
                issues.append(
                    f"{label} pre_trade_plan_status must be one of: "
                    + ", ".join(sorted(PRE_TRADE_PLAN_STATUSES))
                )

            secondary_influence = item.get("secondary_source_influence")
            if has_content(secondary_influence) and secondary_influence not in SECONDARY_SOURCE_INFLUENCES:
                issues.append(
                    f"{label} secondary_source_influence must be one of: "
                    + ", ".join(sorted(SECONDARY_SOURCE_INFLUENCES))
                )

            card_id = str(item.get("entry_card_id", "")).strip()
            if plan_status == "approved_entry_card":
                card = cards.get(card_id)
                if not card:
                    issues.append(f"{label} approved_entry_card requires existing entry_card_id: {card_id}")
                else:
                    trade_symbol = str(item.get("symbol", "")).strip()
                    card_symbol = str(card.get("symbol", "")).strip()
                    if trade_symbol and card_symbol and trade_symbol != card_symbol:
                        issues.append(f"{label} entry_card_id symbol mismatch: {card_id}")
                    if card.get("status") != "approved_observation":
                        issues.append(f"{label} entry_card_id must reference approved_observation card: {card_id}")

            needs_fix = (
                plan_status in {"no_card_violation", "plan_deviation"}
                or signal_origin in {"secondary_platform", "emotion_compensation", "unknown"}
            )
            if needs_fix and not has_content(item.get("violation_fix")):
                issues.append(f"{label} missing violation_fix for unplanned or secondary-source buy")
    return issues


def validate_position_calibration(day_dir: Path) -> list[str]:
    review_path = day_dir / "output" / "10_操作复盘.md"
    if not review_path.exists():
        return []
    try:
        review = first_json_block(review_path)
    except HarnessError as exc:
        return [str(exc)]
    positions = review.get("positions", []) or []
    if not positions:
        return []
    if not isinstance(positions, list):
        return [f"{review_path}: positions must be a list"]

    calibration_path = day_dir / "output" / POSITION_CALIBRATION_FILE
    if not calibration_path.exists():
        return [f"Missing position sector calibration file: {calibration_path}"]
    try:
        calibration = first_json_block(calibration_path)
    except HarnessError as exc:
        return [str(exc)]
    entries = calibration.get("positions", []) or []
    if not isinstance(entries, list):
        return [f"{calibration_path}: positions must be a list"]

    issues: list[str] = []
    by_symbol = {
        str(item.get("symbol", "")).strip(): item
        for item in entries
        if isinstance(item, dict) and str(item.get("symbol", "")).strip()
    }
    for index, position in enumerate(positions, start=1):
        if not isinstance(position, dict):
            issues.append(f"{review_path}: positions[{index}] must be an object")
            continue
        symbol = str(position.get("symbol", "")).strip()
        name = str(position.get("name", "")).strip()
        if not symbol:
            issues.append(f"{review_path}: positions[{index}] missing symbol")
            continue
        entry = by_symbol.get(symbol)
        label = f"{calibration_path}: calibration for {symbol} {name}".strip()
        if not entry:
            issues.append(f"{label} missing")
            continue
        for field in POSITION_CALIBRATION_REQUIRED_FIELDS:
            if not has_content(entry.get(field)):
                issues.append(f"{label} missing {field}")
    return issues


def upsert_trading_day(
    conn: sqlite3.Connection,
    date: str,
    account_name: str,
    record: dict[str, Any],
    review: dict[str, Any],
) -> None:
    daily_summary = review.get("review_summary") or record.get("daily_summary") or ""
    conn.execute(
        """
        INSERT INTO trading_days
          (trading_day, account_name, market_context, emotion_state, daily_summary, review_status, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
        ON CONFLICT(trading_day, account_name) DO UPDATE SET
          market_context = excluded.market_context,
          emotion_state = excluded.emotion_state,
          daily_summary = excluded.daily_summary,
          review_status = excluded.review_status,
          updated_at = CURRENT_TIMESTAMP
        """,
        (
            date,
            account_name,
            record.get("market_context", ""),
            record.get("emotion_state", ""),
            daily_summary,
            record.get("review_status", "draft"),
        ),
    )


def clear_day_rows(conn: sqlite3.Connection, date: str, account_name: str) -> None:
    for table in [
        "screenshot_facts",
        "information_leads",
        "research_tasks",
        "entry_cards",
        "evidence_reviews",
        "account_snapshots",
        "positions",
        "position_calibrations",
        "trades",
        "t_strategy_actions",
        "short_term_candidates",
        "daily_action_plans",
        "loophole_audits",
    ]:
        conn.execute(
            f"DELETE FROM {table} WHERE trading_day = ? AND account_name = ?",
            (date, account_name),
        )


def insert_information_leads(conn: sqlite3.Connection, date: str, account_name: str, data: dict[str, Any]) -> None:
    for item in data.get("information_leads", []) or []:
        conn.execute(
            """
            INSERT INTO information_leads
              (trading_day, account_name, lead_id, source_type, source_title, source_url_or_path,
               captured_at, raw_claim, claimed_symbols_json, claimed_theme,
               verification_question, verification_status, source_quality,
               next_step, fields_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                date,
                account_name,
                item.get("lead_id", ""),
                item.get("source_type", ""),
                item.get("source_title", ""),
                item.get("source_url_or_path", ""),
                item.get("captured_at", ""),
                item.get("raw_claim", ""),
                json_text(item.get("claimed_symbols", [])),
                item.get("claimed_theme", ""),
                item.get("verification_question", ""),
                item.get("verification_status", ""),
                item.get("source_quality", ""),
                item.get("next_step", ""),
                json_text(item),
            ),
        )


def insert_research_tasks(conn: sqlite3.Connection, date: str, account_name: str, data: dict[str, Any]) -> None:
    for item in data.get("research_tasks", []) or []:
        conn.execute(
            """
            INSERT INTO research_tasks
              (trading_day, account_name, task_id, priority, task_source, linked_ids_json,
               symbols_json, chain_node, research_question, required_evidence_json,
               source_routes_json, output_target, status, next_decision, fields_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                date,
                account_name,
                item.get("task_id", ""),
                item.get("priority", ""),
                item.get("task_source", ""),
                json_text(item.get("linked_ids", [])),
                json_text(item.get("symbols", [])),
                item.get("chain_node", ""),
                item.get("research_question", ""),
                json_text(item.get("required_evidence", [])),
                json_text(item.get("source_routes", [])),
                item.get("output_target", ""),
                item.get("status", ""),
                item.get("next_decision", ""),
                json_text(item),
            ),
        )


def insert_entry_cards(conn: sqlite3.Connection, date: str, account_name: str, data: dict[str, Any]) -> None:
    for item in data.get("entry_cards", []) or []:
        conn.execute(
            """
            INSERT INTO entry_cards
              (trading_day, account_name, card_id, symbol, name, source_lead_ids_json, thesis,
               status, position_budget, invalidation, forbidden_conditions,
               fields_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                date,
                account_name,
                item.get("card_id", ""),
                item.get("symbol", ""),
                item.get("name", ""),
                json_text(item.get("source_lead_ids", [])),
                item.get("thesis", ""),
                item.get("status", ""),
                item.get("position_budget", ""),
                item.get("invalidation", ""),
                item.get("forbidden_conditions", ""),
                json_text(item),
            ),
        )


def insert_evidence_reviews(conn: sqlite3.Connection, date: str, account_name: str, data: dict[str, Any]) -> None:
    for item in data.get("evidence_results", []) or []:
        conn.execute(
            """
            INSERT INTO evidence_reviews
              (trading_day, account_name, agenda_id, evidence_id, symbol, name, status,
               source_title, source_path_or_url, checked_at, key_finding,
               impact, note, fields_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                date,
                account_name,
                item.get("agenda_id", ""),
                item.get("evidence_id", ""),
                item.get("symbol", ""),
                item.get("name", ""),
                item.get("status", ""),
                item.get("source_title", ""),
                item.get("source_path_or_url", ""),
                item.get("checked_at", ""),
                item.get("key_finding", ""),
                item.get("impact", ""),
                item.get("note", ""),
                json_text(item),
            ),
        )


def insert_screenshot_facts(conn: sqlite3.Connection, date: str, account_name: str, data: dict[str, Any]) -> None:
    batch_id = data.get("batch_id", "")
    for item in data.get("screenshots", []) or []:
        conn.execute(
            """
            INSERT INTO screenshot_facts
              (trading_day, account_name, batch_id, screenshot_type, recognized_at, symbols_json,
               fields_json, confidence, unclear_fields_json, source_note)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                date,
                account_name,
                item.get("batch_id", batch_id),
                item.get("screenshot_type", ""),
                item.get("recognized_at", ""),
                json_text(item.get("symbols", [])),
                json_text(item.get("fields", {})),
                as_number(item.get("confidence")),
                json_text(item.get("unclear_fields", [])),
                item.get("source_note", ""),
            ),
        )


def insert_account_review(conn: sqlite3.Connection, date: str, account_name: str, data: dict[str, Any]) -> None:
    snapshot = data.get("account_snapshot") or {}
    if snapshot:
        conn.execute(
            """
            INSERT INTO account_snapshots
              (trading_day, account_name, total_assets, available_cash, position_value, daily_pnl,
               total_pnl, position_ratio, fields_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                date,
                account_name,
                as_number(snapshot.get("total_assets")),
                as_number(snapshot.get("available_cash")),
                as_number(snapshot.get("position_value")),
                as_number(snapshot.get("daily_pnl") if snapshot.get("daily_pnl") not in ("", None) else snapshot.get("daily_reference_pnl")),
                as_number(snapshot.get("total_pnl")),
                as_number(snapshot.get("position_ratio")),
                json_text(snapshot),
            ),
        )

    for item in data.get("positions", []) or []:
        conn.execute(
            """
            INSERT INTO positions
              (trading_day, account_name, symbol, name, quantity, available_quantity, cost_price,
               current_price, market_value, pnl, pnl_ratio, holding_type, fields_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                date,
                account_name,
                item.get("symbol", ""),
                item.get("name", ""),
                as_number(item.get("quantity")),
                as_number(item.get("available_quantity")),
                as_number(item.get("cost_price")),
                as_number(item.get("current_price")),
                as_number(item.get("market_value")),
                as_number(item.get("pnl")),
                as_number(item.get("pnl_ratio")),
                item.get("holding_type", ""),
                json_text(item),
            ),
        )

    for item in data.get("trades", []) or []:
        conn.execute(
            """
            INSERT INTO trades
              (trading_day, account_name, trade_time, symbol, name, side, price, quantity,
               amount, fee, source_batch_id, fields_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                date,
                account_name,
                item.get("trade_time", ""),
                item.get("symbol", ""),
                item.get("name", ""),
                item.get("side", ""),
                as_number(item.get("price")),
                as_number(item.get("quantity")),
                as_number(item.get("amount")),
                as_number(item.get("fee")),
                item.get("source_batch_id", ""),
                json_text(item),
            ),
        )


def insert_position_calibrations(conn: sqlite3.Connection, date: str, account_name: str, data: dict[str, Any]) -> None:
    for item in data.get("positions", []) or []:
        symbol = normalize_symbol(item.get("symbol"))
        if not symbol:
            continue
        conn.execute(
            """
            INSERT INTO position_calibrations
              (trading_day, account_name, symbol, name, calibrated_sector, strategy_bucket,
               confidence, evidence_route, note, fields_json, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(trading_day, account_name, symbol) DO UPDATE SET
              name = excluded.name,
              calibrated_sector = excluded.calibrated_sector,
              strategy_bucket = excluded.strategy_bucket,
              confidence = excluded.confidence,
              evidence_route = excluded.evidence_route,
              note = excluded.note,
              fields_json = excluded.fields_json,
              updated_at = CURRENT_TIMESTAMP
            """,
            (
                date,
                account_name,
                symbol,
                item.get("name", ""),
                item.get("calibrated_sector", ""),
                item.get("strategy_bucket", ""),
                item.get("confidence", ""),
                item.get("evidence_route", ""),
                item.get("note", ""),
                json_text({**item, "symbol": symbol}),
            ),
        )


def insert_t_actions(conn: sqlite3.Connection, date: str, account_name: str, data: dict[str, Any]) -> None:
    for item in data.get("t_strategy_actions", []) or []:
        conn.execute(
            """
            INSERT INTO t_strategy_actions
              (trading_day, account_name, symbol, name, action, trigger_condition,
               price_or_indicator_range, position_limit, base_position_protection,
               invalidation, forbidden_conditions, evidence_gap, execution_status,
               result_review, fields_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                date,
                account_name,
                item.get("symbol", ""),
                item.get("name", ""),
                item.get("action", ""),
                item.get("trigger_condition", ""),
                item.get("price_or_indicator_range", ""),
                item.get("position_limit", ""),
                item.get("base_position_protection", ""),
                item.get("invalidation", ""),
                item.get("forbidden_conditions", ""),
                item.get("evidence_gap", ""),
                item.get("execution_status", ""),
                item.get("result_review", ""),
                json_text(item),
            ),
        )


def insert_short_candidates(conn: sqlite3.Connection, date: str, account_name: str, data: dict[str, Any]) -> None:
    for item in data.get("short_term_candidates", []) or []:
        conn.execute(
            """
            INSERT INTO short_term_candidates
              (trading_day, account_name, symbol, name, auction_gain_pct, auction_amount,
               turnover_rate_pct, float_market_cap, ma_alignment, is_st,
               is_star_market, is_new_stock, selected_reason, reject_reason,
               action_plan, result, fields_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                date,
                account_name,
                item.get("symbol", ""),
                item.get("name", ""),
                as_number(item.get("auction_gain_pct")),
                as_number(item.get("auction_amount")),
                as_number(item.get("turnover_rate_pct")),
                as_number(item.get("float_market_cap")),
                item.get("ma_alignment", ""),
                as_bool_int(item.get("is_st")),
                as_bool_int(item.get("is_star_market")),
                as_bool_int(item.get("is_new_stock")),
                item.get("selected_reason", ""),
                item.get("reject_reason", ""),
                item.get("action_plan", ""),
                item.get("result", ""),
                json_text(item),
            ),
        )


def insert_action_plans(conn: sqlite3.Connection, date: str, account_name: str, data: dict[str, Any]) -> None:
    for item in data.get("daily_action_plans", []) or []:
        conn.execute(
            """
            INSERT INTO daily_action_plans
              (trading_day, account_name, symbol, name, action, trigger_condition,
               price_or_indicator_range, position_limit, base_position_protection,
               invalidation, forbidden_conditions, evidence_gap, priority,
               risk_level, status, fields_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                date,
                account_name,
                item.get("symbol", ""),
                item.get("name", ""),
                item.get("action", ""),
                item.get("trigger_condition", ""),
                item.get("price_or_indicator_range", ""),
                item.get("position_limit", ""),
                item.get("base_position_protection", ""),
                item.get("invalidation", ""),
                item.get("forbidden_conditions", ""),
                item.get("evidence_gap", ""),
                item.get("priority", ""),
                item.get("risk_level", ""),
                item.get("status", ""),
                json_text(item),
            ),
        )


def insert_loopholes(conn: sqlite3.Connection, date: str, account_name: str, data: dict[str, Any]) -> None:
    for item in data.get("loopholes", []) or []:
        conn.execute(
            """
            INSERT INTO loophole_audits
              (trading_day, account_name, question, loophole, fix_or_guardrail, status,
               severity, fields_json)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                date,
                account_name,
                item.get("question", "Are we factually 100% confident in this strategy?"),
                item.get("loophole", ""),
                item.get("fix_or_guardrail", ""),
                item.get("status", ""),
                item.get("severity", ""),
                json_text(item),
            ),
        )


def checksum_payload(payload: Any) -> str:
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def raw_event(
    conn: sqlite3.Connection,
    *,
    date: str | None,
    account_name: str,
    source: str,
    source_kind: str,
    external_id: str,
    payload: Any,
    fields: dict[str, Any] | None = None,
) -> None:
    payload_json = json_text(payload)
    conn.execute(
        """
        INSERT OR IGNORE INTO raw_ingest_events
          (trading_day, account_name, source, source_kind, external_id,
           payload_json, checksum, fields_json)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            date,
            account_name,
            source,
            source_kind,
            external_id,
            payload_json,
            checksum_payload(payload),
            json_text(fields or {}),
        ),
    )


def start_sync_run(
    conn: sqlite3.Connection,
    *,
    date: str | None,
    account_name: str,
    source: str,
    sync_type: str,
    fields: dict[str, Any] | None = None,
) -> str:
    stamp = datetime.now().strftime("%Y%m%d%H%M%S%f")
    run_key = f"{source}:{sync_type}:{date or 'global'}:{account_name}:{stamp}"
    conn.execute(
        """
        INSERT INTO sync_runs
          (run_key, trading_day, account_name, source, sync_type, status, fields_json)
        VALUES (?, ?, ?, ?, ?, 'running', ?)
        """,
        (run_key, date, account_name, source, sync_type, json_text(fields or {})),
    )
    return run_key


def finish_sync_run(
    conn: sqlite3.Connection,
    run_key: str,
    *,
    status: str,
    summary: dict[str, Any] | None = None,
    rows_inserted: int = 0,
    rows_updated: int = 0,
    error: str = "",
) -> None:
    conn.execute(
        """
        UPDATE sync_runs
        SET status = ?,
            finished_at = CURRENT_TIMESTAMP,
            rows_inserted = ?,
            rows_updated = ?,
            summary_json = ?,
            error = ?
        WHERE run_key = ?
        """,
        (
            status,
            rows_inserted,
            rows_updated,
            json_text(summary or {}),
            error,
            run_key,
        ),
    )


def empty_day_payload() -> dict[str, Any]:
    return {
        "record": {},
        "screenshots": {"screenshots": []},
        "information_leads": {"information_leads": []},
        "research_tasks": {"research_tasks": []},
        "entry_cards": {"entry_cards": []},
        "evidence_reviews": {"evidence_results": []},
        "review": {"account_snapshot": {}, "positions": [], "trades": []},
        "t_actions": {"t_strategy_actions": []},
        "short_candidates": {"short_term_candidates": []},
        "action_plans": {"daily_action_plans": []},
        "position_calibrations": {"positions": []},
        "loopholes": {"loopholes": []},
    }


def normalize_db_day_payload(payload: dict[str, Any], account_name: str) -> dict[str, Any]:
    data = empty_day_payload()
    data["record"].update(payload.get("record") or payload.get("trading_day") or {})
    data["record"].setdefault("account_profile", account_name)
    data["record"].setdefault("review_status", payload.get("review_status", "db_synced"))
    if payload.get("market_context"):
        data["record"]["market_context"] = payload.get("market_context")
    if payload.get("emotion_state"):
        data["record"]["emotion_state"] = payload.get("emotion_state")
    if payload.get("daily_summary"):
        data["record"]["daily_summary"] = payload.get("daily_summary")

    review = payload.get("review") if isinstance(payload.get("review"), dict) else {}
    data["review"].update(review)
    if "account_snapshot" in payload:
        data["review"]["account_snapshot"] = payload.get("account_snapshot") or {}
    if "positions" in payload:
        data["review"]["positions"] = payload.get("positions") or []
    if "trades" in payload:
        data["review"]["trades"] = payload.get("trades") or []
    data["review"].setdefault("review_summary", data["record"].get("daily_summary", "DB-first sync"))

    mapping = {
        "screenshots": "screenshots",
        "information_leads": "information_leads",
        "research_tasks": "research_tasks",
        "entry_cards": "entry_cards",
        "evidence_reviews": "evidence_reviews",
        "t_actions": "t_actions",
        "short_candidates": "short_candidates",
        "action_plans": "action_plans",
        "position_calibrations": "position_calibrations",
        "loopholes": "loopholes",
    }
    for source_key, target_key in mapping.items():
        value = payload.get(source_key)
        if isinstance(value, dict):
            data[target_key] = value
    return data


def ingest_db_day_payload(
    date: str,
    payload: dict[str, Any],
    root: Path = ROOT,
    db_path: Path | None = None,
    account_name: str | None = None,
    source: str = "db_payload",
) -> dict[str, Any]:
    date = ensure_date(date)
    path = db_path_for(root, db_path)
    scoped_account = normalize_account_name(account_name or payload.get("account_name"))
    data = normalize_db_day_payload(payload, scoped_account)

    init_db(root, path)
    with connect(path) as conn:
        run_key = start_sync_run(
            conn,
            date=date,
            account_name=scoped_account,
            source=source,
            sync_type="db_day_payload",
            fields={"payload_keys": sorted(payload.keys())},
        )
        try:
            upsert_trading_day(conn, date, scoped_account, data["record"], data["review"])
            clear_day_rows(conn, date, scoped_account)
            insert_screenshot_facts(conn, date, scoped_account, data["screenshots"])
            insert_information_leads(conn, date, scoped_account, data["information_leads"])
            insert_research_tasks(conn, date, scoped_account, data["research_tasks"])
            insert_entry_cards(conn, date, scoped_account, data["entry_cards"])
            insert_evidence_reviews(conn, date, scoped_account, data["evidence_reviews"])
            insert_account_review(conn, date, scoped_account, data["review"])
            insert_position_calibrations(conn, date, scoped_account, data["position_calibrations"])
            insert_t_actions(conn, date, scoped_account, data["t_actions"])
            insert_short_candidates(conn, date, scoped_account, data["short_candidates"])
            insert_action_plans(conn, date, scoped_account, data["action_plans"])
            insert_loopholes(conn, date, scoped_account, data["loopholes"])
            raw_event(
                conn,
                date=date,
                account_name=scoped_account,
                source=source,
                source_kind="db_day_payload",
                external_id=f"{date}:{scoped_account}",
                payload=payload,
            )
            counts = {
                "account_name": scoped_account,
                "screenshots": len(data["screenshots"].get("screenshots", []) or []),
                "information_leads": len(data["information_leads"].get("information_leads", []) or []),
                "research_tasks": len(data["research_tasks"].get("research_tasks", []) or []),
                "entry_cards": len(data["entry_cards"].get("entry_cards", []) or []),
                "evidence_reviews": len(data["evidence_reviews"].get("evidence_results", []) or []),
                "positions": len(data["review"].get("positions", []) or []),
                "trades": len(data["review"].get("trades", []) or []),
                "position_calibrations": len(data["position_calibrations"].get("positions", []) or []),
                "t_strategy_actions": len(data["t_actions"].get("t_strategy_actions", []) or []),
                "short_term_candidates": len(data["short_candidates"].get("short_term_candidates", []) or []),
                "daily_action_plans": len(data["action_plans"].get("daily_action_plans", []) or []),
                "loopholes": len(data["loopholes"].get("loopholes", []) or []),
            }
            finish_sync_run(
                conn,
                run_key,
                status="success",
                summary=counts,
                rows_inserted=sum(value for value in counts.values() if isinstance(value, int)),
            )
            conn.commit()
            return counts
        except Exception as exc:
            finish_sync_run(conn, run_key, status="failed", error=str(exc))
            conn.commit()
            raise


def validate_db_day(
    date: str,
    root: Path = ROOT,
    db_path: Path | None = None,
    account_name: str = DEFAULT_ACCOUNT_NAME,
    require_positions: bool = True,
    require_position_calibration: bool = False,
) -> list[str]:
    date = ensure_date(date)
    scoped_account = normalize_account_name(account_name)
    path = db_path_for(root, db_path)
    if not path.exists():
        return [f"Database does not exist: {path}; run init-db first"]

    issues: list[str] = []
    with connect(path) as conn:
        day = conn.execute(
            "SELECT id FROM trading_days WHERE trading_day = ? AND account_name = ?",
            (date, scoped_account),
        ).fetchone()
        if not day:
            issues.append(f"No trading_days row for {date} account={scoped_account}")

        snapshot = conn.execute(
            "SELECT id FROM account_snapshots WHERE trading_day = ? AND account_name = ?",
            (date, scoped_account),
        ).fetchone()
        if not snapshot:
            issues.append(f"No account_snapshots row for {date} account={scoped_account}")

        position_count = conn.execute(
            "SELECT COUNT(*) AS count FROM positions WHERE trading_day = ? AND account_name = ?",
            (date, scoped_account),
        ).fetchone()["count"]
        if require_positions and position_count <= 0:
            issues.append(f"No positions rows for {date} account={scoped_account}")
        if require_position_calibration and position_count > 0:
            if not sqlite_table_exists(conn, "position_calibrations"):
                issues.append("position_calibrations table does not exist; run init-db first")
                calibration_count = 0
            else:
                calibration_count = conn.execute(
                    "SELECT COUNT(*) AS count FROM position_calibrations WHERE trading_day = ? AND account_name = ?",
                    (date, scoped_account),
                ).fetchone()["count"]
            if calibration_count <= 0:
                issues.append(f"No position_calibrations rows for {date} account={scoped_account}")
    return issues


def parse_ths_wire_fields(buf: bytes) -> list[tuple[int, bytes | int]]:
    fields: list[tuple[int, bytes | int]] = []
    index = 0
    while index < len(buf):
        key = buf[index]
        index += 1
        field = key >> 3
        wire = key & 7
        if wire == 2:
            shift = 0
            size = 0
            while index < len(buf):
                byte = buf[index]
                index += 1
                size |= (byte & 0x7F) << shift
                if byte < 128:
                    break
                shift += 7
            fields.append((field, buf[index:index + size]))
            index += size
        elif wire == 0:
            shift = 0
            value = 0
            while index < len(buf):
                byte = buf[index]
                index += 1
                value |= (byte & 0x7F) << shift
                if byte < 128:
                    break
                shift += 7
            fields.append((field, value))
        else:
            break
    return fields


def ths_varint_group_id(buf: bytes) -> int | None:
    for field, value in parse_ths_wire_fields(buf):
        if field == 1 and isinstance(value, int):
            return value
    return None


def decode_ths_group_name(value: bytes) -> str:
    encoded = value.decode("ascii", errors="ignore")
    raw = base64.b64decode(encoded + "=" * ((4 - len(encoded) % 4) % 4))
    return raw.decode("gb18030")


def normalize_ths_symbol(token: str) -> str:
    token = token.strip()
    if re.fullmatch(r"\d{7}", token) and re.fullmatch(r"(00|30|60|68|51|52|56|58|15|16|92)\d{4}", token[-6:]):
        return token[-6:]
    return token


def parse_ths_symbol_list(value: bytes) -> list[str]:
    text = value.decode("ascii", errors="ignore")
    left = text.split(",", 1)[0]
    symbols: list[str] = []
    for token in left.split("|"):
        symbol = normalize_ths_symbol(token)
        if symbol and symbol not in symbols:
            symbols.append(symbol)
    return symbols


def load_ths_entity(path: Path) -> tuple[bytes | None, bytes | None]:
    obj = plistlib.load(path.open("rb"))
    if not isinstance(obj, dict) or "$objects" not in obj:
        return None, None
    objects = obj["$objects"]
    if len(objects) < 2 or not isinstance(objects[1], dict):
        return None, None
    entity = objects[1]
    if "self.ID" not in entity or "self.value" not in entity:
        return None, None
    return objects[entity["self.ID"].data], objects[entity["self.value"].data]


def parse_ths_blockstock_file(path: Path) -> dict[str, Any] | None:
    source_id, value = load_ths_entity(path)
    if not isinstance(source_id, bytes) or not isinstance(value, bytes):
        return None
    group_id = ths_varint_group_id(source_id)
    group_name = ""
    symbols: list[str] = []
    for field, data in parse_ths_wire_fields(value):
        if field == 1 and isinstance(data, bytes):
            try:
                group_name = decode_ths_group_name(data)
            except Exception:
                group_name = data.decode("ascii", errors="ignore")
        elif field in {2, 3} and isinstance(data, bytes):
            parsed = parse_ths_symbol_list(data)
            if parsed:
                symbols = parsed
    if not group_name or not symbols or group_name.startswith("{"):
        return None
    return {"group_id": group_id, "group_name": group_name, "symbols": symbols, "source_file": path.name}


def ths_default_blockstock_dir() -> Path | None:
    cloud = Path.home() / "Library/Containers/cn.com.10jqka.macstockPro/Data/Documents/cloud_store"
    candidates = sorted(cloud.glob("blockstock_*/public"), key=lambda path: path.stat().st_mtime, reverse=True)
    return candidates[0] if candidates else None


def ths_default_stockname_dir() -> Path:
    return Path.home() / "Library/Containers/cn.com.10jqka.macstockPro/Data/Documents/stockname"


def load_ths_stock_names(stockname_dir: Path | None) -> dict[str, str]:
    names: dict[str, str] = {}
    if not stockname_dir or not stockname_dir.exists():
        return names
    for filename in ("32_0.ini", "32_0_base.ini", "32_1.ini", "64_0.ini", "64_0_base.ini", "64_1.ini"):
        path = stockname_dir / filename
        if not path.exists():
            continue
        for line in path.read_text(encoding="gb18030", errors="ignore").splitlines():
            if "=" not in line:
                continue
            symbol, value = line.split("=", 1)
            symbol = symbol.strip()
            name = re.split(r"[|@]", value, 1)[0].strip()
            if symbol and name and symbol not in names:
                names[symbol] = name
    return names


def load_ths_watchlist_groups(blockstock_dir: Path) -> list[dict[str, Any]]:
    groups: list[dict[str, Any]] = []
    order_ids: list[int] = []
    for path in sorted(blockstock_dir.glob("*.dat")):
        parsed = parse_ths_blockstock_file(path)
        if parsed:
            groups.append(parsed)
            continue
        source_id, value = load_ths_entity(path)
        if not isinstance(source_id, bytes) or ths_varint_group_id(source_id) != 0 or not isinstance(value, bytes):
            continue
        for field, data in parse_ths_wire_fields(value):
            if field == 1 and isinstance(data, bytes):
                text = data.decode("ascii", errors="ignore")
                if re.search(r"[0-9A-F]{2,}", text):
                    order_ids = [int(item, 16) for item in re.findall(r"[0-9A-F]+", text)]
    order = {group_id: index for index, group_id in enumerate(order_ids)}
    return sorted(groups, key=lambda item: order.get(item.get("group_id"), 9999 + int(item.get("group_id") or 0)))


def sync_tonghuashun_watchlist(
    date: str | None = None,
    root: Path = ROOT,
    db_path: Path | None = None,
    account_name: str = DEFAULT_ACCOUNT_NAME,
    blockstock_dir: Path | None = None,
    stockname_dir: Path | None = None,
) -> dict[str, Any]:
    path = db_path_for(root, db_path)
    scoped_account = normalize_account_name(account_name)
    source_date = ensure_date(date) if date else None
    source_dir = blockstock_dir or ths_default_blockstock_dir()
    if not source_dir or not source_dir.exists():
        raise HarnessError("Tonghuashun blockstock directory not found")
    names = load_ths_stock_names(stockname_dir if stockname_dir is not None else ths_default_stockname_dir())
    groups = load_ths_watchlist_groups(source_dir)

    init_db(root, path)
    with connect(path) as conn:
        run_key = start_sync_run(
            conn,
            date=source_date,
            account_name=scoped_account,
            source="tonghuashun_local",
            sync_type="watchlist_groups",
            fields={"blockstock_dir": str(source_dir)},
        )
        try:
            item_count = 0
            unique_symbols: set[str] = set()
            for index, group in enumerate(groups, start=1):
                fields = {
                    "source": "tonghuashun_cloud_store",
                    "sync_scope": "full_group_from_local_cloud_store",
                    "ths_group_id": group.get("group_id"),
                    "ths_file": group.get("source_file"),
                }
                conn.execute(
                    """
                    INSERT INTO watchlist_groups (group_name, sort_order, note, fields_json, updated_at)
                    VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)
                    ON CONFLICT(group_name) DO UPDATE SET
                      sort_order = excluded.sort_order,
                      note = excluded.note,
                      fields_json = excluded.fields_json,
                      updated_at = excluded.updated_at
                    """,
                    (
                        group["group_name"],
                        100 + index,
                        "同花顺自选板块同步；来源为本机cloud_store/blockstock。",
                        json_text(fields),
                    ),
                )
                group_id = conn.execute(
                    "SELECT id FROM watchlist_groups WHERE group_name = ?",
                    (group["group_name"],),
                ).fetchone()["id"]
                conn.execute(
                    "DELETE FROM watchlist_items WHERE group_id = ? AND source = 'tonghuashun_cloud_store'",
                    (group_id,),
                )
                for symbol in group["symbols"]:
                    unique_symbols.add(symbol)
                    item_fields = {
                        **fields,
                        "ths_group": group["group_name"],
                        "trading_permission": "watch_only_not_buy_signal",
                    }
                    conn.execute(
                        """
                        INSERT INTO watchlist_items
                          (symbol, name, group_id, source, thesis, watch_status, evidence_state,
                           fields_json, priority, industry_bucket, strategy_bucket, updated_at)
                        VALUES (?, ?, ?, 'tonghuashun_cloud_store', ?, 'watching',
                                'imported_from_tonghuashun', ?, 'THS', ?, 'tonghuashun_board',
                                CURRENT_TIMESTAMP)
                        ON CONFLICT(symbol, group_id) DO UPDATE SET
                          name = excluded.name,
                          source = excluded.source,
                          thesis = excluded.thesis,
                          watch_status = excluded.watch_status,
                          evidence_state = excluded.evidence_state,
                          fields_json = excluded.fields_json,
                          priority = excluded.priority,
                          industry_bucket = excluded.industry_bucket,
                          strategy_bucket = excluded.strategy_bucket,
                          updated_at = excluded.updated_at
                        """,
                        (
                            symbol,
                            names.get(symbol, symbol),
                            group_id,
                            "同花顺自选同步，仅作观察分类，不构成买入理由。",
                            json_text(item_fields),
                            group["group_name"],
                        ),
                    )
                    item_count += 1
                raw_event(
                    conn,
                    date=source_date,
                    account_name=scoped_account,
                    source="tonghuashun_local",
                    source_kind="watchlist_group",
                    external_id=str(group.get("group_id") or group["group_name"]),
                    payload=group,
                    fields={"blockstock_dir": str(source_dir)},
                )
            summary = {
                "groups_synced": len(groups),
                "items_upserted": item_count,
                "unique_symbols": len(unique_symbols),
                "blockstock_dir": str(source_dir),
            }
            finish_sync_run(
                conn,
                run_key,
                status="success",
                summary=summary,
                rows_inserted=item_count,
                rows_updated=len(groups),
            )
            conn.commit()
            return summary
        except Exception as exc:
            finish_sync_run(conn, run_key, status="failed", error=str(exc))
            conn.commit()
            raise


def ths_field(item: dict[str, Any], *keys: str) -> Any:
    for key in keys:
        if key in item and item.get(key) not in ("", None):
            return item.get(key)
    return None


def ths_number(value: Any) -> float | None:
    if value in ("", None):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip()
    if text in {"-", "--", "- -", "—"}:
        return None
    text = text.replace(",", "").replace("%", "")
    text = re.sub(r"[^\d.+-]", "", text)
    if text in {"", "+", "-", ".", "+.", "-."}:
        return None
    try:
        return float(text)
    except ValueError:
        return None


def ths_account_summary_dict(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return dict(value)
    result: dict[str, Any] = {}
    if not isinstance(value, list):
        return result
    for item in value:
        if isinstance(item, dict):
            label = str(ths_field(item, "label", "name", "key", "字段", "项目") or "").strip()
            row_value = ths_field(item, "value", "text", "amount", "值", "数值")
        elif isinstance(item, (list, tuple)) and len(item) >= 2:
            label = str(item[0]).strip()
            row_value = item[1]
        else:
            continue
        if label:
            result[label] = row_value
    return result


def normalize_ths_account_snapshot(payload: dict[str, Any], account_name: str, positions: list[dict[str, Any]]) -> dict[str, Any]:
    raw_snapshot = ths_account_summary_dict(
        payload.get("account_snapshot")
        or payload.get("snapshot")
        or payload.get("account_summary")
        or payload.get("account_summary_rows")
        or {}
    )
    position_value = ths_number(ths_field(raw_snapshot, "position_value", "stock_market_value", "总市值", "股票市值", "证券市值"))
    if position_value is None:
        values = [ths_number(item.get("market_value")) for item in positions]
        position_value = sum(value for value in values if value is not None) if any(value is not None for value in values) else None
    total_assets = ths_number(ths_field(raw_snapshot, "total_assets", "总资产", "资产总值"))
    position_ratio = ths_number(ths_field(raw_snapshot, "position_ratio", "仓位", "持仓占比"))
    if position_ratio is None and total_assets and position_value is not None:
        position_ratio = round(position_value / total_assets * 100, 4)
    snapshot = {
        **raw_snapshot,
        "account_name": account_name,
        "total_assets": total_assets,
        "available_cash": ths_number(ths_field(raw_snapshot, "available_cash", "可用金额", "可用资金", "资金余额")),
        "position_value": position_value,
        "daily_pnl": ths_number(ths_field(raw_snapshot, "daily_pnl", "当日盈亏", "今日盈亏")),
        "total_pnl": ths_number(ths_field(raw_snapshot, "total_pnl", "总盈亏", "累计盈亏")),
        "position_ratio": position_ratio,
        "source": payload.get("source") or "tonghuashun_structured_export",
        "snapshot_status": "synced_from_tonghuashun_structured_payload",
    }
    return snapshot


def normalize_ths_position_row(row: Any) -> dict[str, Any]:
    if isinstance(row, (list, tuple)):
        values = list(row)
        raw = {
            "symbol": values[0] if len(values) > 0 else "",
            "name": values[1] if len(values) > 1 else "",
            "current_price": values[2] if len(values) > 2 else None,
            "pnl": values[3] if len(values) > 3 else None,
            "daily_pnl": values[4] if len(values) > 4 else None,
            "pnl_ratio": values[5] if len(values) > 5 else None,
            "quantity": values[6] if len(values) > 6 else None,
            "available_quantity": values[8] if len(values) > 8 else values[7] if len(values) > 7 else None,
            "frozen_quantity": values[9] if len(values) > 9 else None,
            "cost_price": values[10] if len(values) > 10 else None,
            "market_value": values[11] if len(values) > 11 else None,
            "position_ratio": values[12] if len(values) > 12 else None,
            "market": values[13] if len(values) > 13 else "",
            "shareholder_account": values[14] if len(values) > 14 else "",
            "raw_row": values,
        }
    elif isinstance(row, dict):
        raw = dict(row)
    else:
        return {}
    symbol = normalize_symbol(ths_field(raw, "symbol", "code", "证券代码", "代码"))
    if not symbol:
        return {}
    item = {
        **raw,
        "symbol": symbol,
        "name": str(ths_field(raw, "name", "security_name", "stock_name", "证券名称", "名称") or symbol).strip(),
        "quantity": ths_number(ths_field(raw, "quantity", "actual_quantity", "持仓数量", "实际数量", "股票余额", "证券数量")),
        "available_quantity": ths_number(ths_field(raw, "available_quantity", "可用余额", "可用数量", "可卖数量")),
        "cost_price": ths_number(ths_field(raw, "cost_price", "成本价", "持仓成本", "成本")),
        "current_price": ths_number(ths_field(raw, "current_price", "price", "市价", "现价", "最新价")),
        "market_value": ths_number(ths_field(raw, "market_value", "市值", "参考市值", "证券市值")),
        "pnl": ths_number(ths_field(raw, "pnl", "profit_loss", "浮动盈亏", "持仓盈亏", "盈亏")),
        "pnl_ratio": ths_number(ths_field(raw, "pnl_ratio", "profit_loss_ratio", "浮动盈亏比例", "持仓盈亏比例", "盈亏比例", "收益率")),
        "holding_type": str(ths_field(raw, "holding_type", "持仓类型") or "live_position").strip(),
        "source": raw.get("source") or "tonghuashun_structured_export",
    }
    return item


def normalize_ths_positions_payload(payload: dict[str, Any], account_name: str) -> dict[str, Any]:
    rows = (
        payload.get("positions")
        or payload.get("holdings")
        or payload.get("position_rows")
        or payload.get("持仓")
        or []
    )
    if not isinstance(rows, list):
        raise HarnessError("Tonghuashun positions payload must contain a positions/holdings list")
    positions = [item for item in (normalize_ths_position_row(row) for row in rows) if item]
    snapshot = normalize_ths_account_snapshot(payload, account_name, positions)
    trades = payload.get("trades") if isinstance(payload.get("trades"), list) else []
    return {
        "record": {
            "account_profile": account_name,
            "market_context": payload.get("market_context", ""),
            "emotion_state": payload.get("emotion_state", ""),
            "daily_summary": payload.get("daily_summary") or "同花顺结构化实盘同步",
            "review_status": payload.get("review_status", "ths_positions_synced"),
        },
        "review": {
            "review_summary": payload.get("daily_summary") or "同花顺结构化实盘同步",
            "account_snapshot": snapshot,
            "positions": positions,
            "trades": trades,
        },
    }


def upsert_trading_day_preserve_existing(
    conn: sqlite3.Connection,
    date: str,
    account_name: str,
    record: dict[str, Any],
    review: dict[str, Any],
) -> None:
    daily_summary = review.get("review_summary") or record.get("daily_summary") or ""
    conn.execute(
        """
        INSERT INTO trading_days
          (trading_day, account_name, market_context, emotion_state, daily_summary, review_status, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
        ON CONFLICT(trading_day, account_name) DO UPDATE SET
          market_context = COALESCE(NULLIF(excluded.market_context, ''), trading_days.market_context),
          emotion_state = COALESCE(NULLIF(excluded.emotion_state, ''), trading_days.emotion_state),
          daily_summary = COALESCE(NULLIF(excluded.daily_summary, ''), trading_days.daily_summary),
          review_status = excluded.review_status,
          updated_at = CURRENT_TIMESTAMP
        """,
        (
            date,
            account_name,
            record.get("market_context", ""),
            record.get("emotion_state", ""),
            daily_summary,
            record.get("review_status", "ths_positions_synced"),
        ),
    )


def refresh_right_side_watchpool_after_position_sync(
    date: str,
    root: Path = ROOT,
    db_path: Path | None = None,
    account_name: str = DEFAULT_ACCOUNT_NAME,
) -> dict[str, Any]:
    date = ensure_date(date)
    scoped_account = normalize_account_name(account_name)
    path = db_path_for(root, db_path)
    try:
        from tools import a_stock_monitor as monitor
        from tools import right_side_watchpool

        launch_status = monitor.launch_agent_status(date, scoped_account)
        plist_exists = bool(launch_status.get("plist_exists"))
        with connect(path) as conn:
            monitor.ensure_monitor_tables(conn)
            row = one(
                conn,
                """
                SELECT COUNT(*) AS count
                FROM monitor_rules
                WHERE target_day = ? AND account_name = ?
                """,
                (date, scoped_account),
            )
        existing_rules = int(row.get("count") or 0) if row else 0
        if existing_rules <= 0 and not plist_exists:
            return {
                "status": "skipped",
                "reason": "no_existing_monitor",
                "target_day": date,
                "account_name": scoped_account,
            }
        result = right_side_watchpool.install_watchpool(
            date,
            install_agent=plist_exists,
            interval_seconds=60,
            account_name=scoped_account,
            root=root,
            db_path=path,
        )
        return {
            "status": "refreshed",
            "target_day": date,
            "account_name": scoped_account,
            "rules": result.get("rules", 0),
            "launch_agent_refreshed": bool(result.get("launch_agent")),
        }
    except Exception as exc:
        return {
            "status": "failed",
            "target_day": date,
            "account_name": scoped_account,
            "error": str(exc),
        }


def sync_tonghuashun_positions(
    date: str,
    payload: dict[str, Any],
    root: Path = ROOT,
    db_path: Path | None = None,
    account_name: str = DEFAULT_ACCOUNT_NAME,
    source: str = "tonghuashun_local",
    replace_trades: bool = False,
) -> dict[str, Any]:
    date = ensure_date(date)
    path = db_path_for(root, db_path)
    scoped_account = normalize_account_name(account_name or payload.get("account_name"))
    data = normalize_ths_positions_payload(payload, scoped_account)
    positions = data["review"].get("positions", []) or []
    if not positions:
        raise HarnessError("Tonghuashun positions payload did not contain any valid positions")
    init_db(root, path)
    with connect(path) as conn:
        run_key = start_sync_run(
            conn,
            date=date,
            account_name=scoped_account,
            source=source,
            sync_type="ths_positions",
            fields={"replace_trades": replace_trades},
        )
        try:
            upsert_trading_day_preserve_existing(conn, date, scoped_account, data["record"], data["review"])
            conn.execute("DELETE FROM account_snapshots WHERE trading_day = ? AND account_name = ?", (date, scoped_account))
            conn.execute("DELETE FROM positions WHERE trading_day = ? AND account_name = ?", (date, scoped_account))
            if replace_trades:
                conn.execute("DELETE FROM trades WHERE trading_day = ? AND account_name = ?", (date, scoped_account))
            review = dict(data["review"])
            if not replace_trades:
                review["trades"] = []
            insert_account_review(conn, date, scoped_account, review)
            raw_event(
                conn,
                date=date,
                account_name=scoped_account,
                source=source,
                source_kind="ths_positions",
                external_id=f"{date}:{scoped_account}",
                payload=payload,
            )
            summary = {
                "account_name": scoped_account,
                "positions": len(positions),
                "trades": len(review.get("trades", []) or []),
                "snapshot": 1 if review.get("account_snapshot") else 0,
                "mode": "db_only_incremental_ths_positions",
            }
            finish_sync_run(
                conn,
                run_key,
                status="success",
                summary=summary,
                rows_inserted=summary["positions"] + summary["trades"] + summary["snapshot"],
            )
            conn.commit()
            summary["monitor_refresh"] = refresh_right_side_watchpool_after_position_sync(
                date,
                root=root,
                db_path=path,
                account_name=scoped_account,
            )
            return summary
        except Exception as exc:
            finish_sync_run(conn, run_key, status="failed", error=str(exc))
            conn.commit()
            raise


def init_db_day(
    date: str,
    root: Path = ROOT,
    db_path: Path | None = None,
    account_name: str = DEFAULT_ACCOUNT_NAME,
    daily_summary: str = "",
    market_context: str = "",
    emotion_state: str = "",
    review_status: str = "db_initialized",
) -> dict[str, Any]:
    date = ensure_date(date)
    scoped_account = normalize_account_name(account_name)
    path = init_db(root, db_path)
    record = {
        "daily_summary": daily_summary,
        "market_context": market_context,
        "emotion_state": emotion_state,
        "review_status": review_status,
    }
    with connect(path) as conn:
        upsert_trading_day_preserve_existing(conn, date, scoped_account, record, {"review_summary": daily_summary})
        raw_event(
            conn,
            date=date,
            account_name=scoped_account,
            source="a_stock_harness",
            source_kind="db_day_init",
            external_id=f"{date}:{scoped_account}",
            payload=record,
        )
        conn.commit()
    return {
        "date": date,
        "account_name": scoped_account,
        "mode": "db_only_day_initialized",
        "db_path": str(path),
    }


def normalize_position_calibration_payload(payload: dict[str, Any]) -> dict[str, Any]:
    rows = (
        payload.get("positions")
        or payload.get("position_calibrations")
        or payload.get("calibrations")
        or payload.get("持仓板块校准")
        or []
    )
    if not isinstance(rows, list):
        raise HarnessError("Position calibration payload must contain a positions/calibrations list")
    normalized = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        symbol = normalize_symbol(ths_field(row, "symbol", "code", "证券代码", "代码"))
        if not symbol:
            continue
        normalized.append({
            **row,
            "symbol": symbol,
            "name": str(ths_field(row, "name", "security_name", "证券名称", "名称") or symbol).strip(),
            "calibrated_sector": str(ths_field(row, "calibrated_sector", "sector", "板块", "校准板块") or "").strip(),
            "strategy_bucket": str(ths_field(row, "strategy_bucket", "bucket", "策略分组", "策略桶") or "").strip(),
            "confidence": str(ths_field(row, "confidence", "置信度") or "").strip(),
            "evidence_route": str(ths_field(row, "evidence_route", "source", "来源", "证据路线") or "").strip(),
            "note": str(ths_field(row, "note", "备注") or "").strip(),
        })
    return {"positions": normalized}


def sync_position_calibrations(
    date: str,
    payload: dict[str, Any],
    root: Path = ROOT,
    db_path: Path | None = None,
    account_name: str = DEFAULT_ACCOUNT_NAME,
    source: str = "position_calibration_payload",
) -> dict[str, Any]:
    date = ensure_date(date)
    scoped_account = normalize_account_name(account_name or payload.get("account_name"))
    data = normalize_position_calibration_payload(payload)
    if not data["positions"]:
        raise HarnessError("Position calibration payload did not contain any valid rows")
    path = init_db(root, db_path)
    with connect(path) as conn:
        run_key = start_sync_run(
            conn,
            date=date,
            account_name=scoped_account,
            source=source,
            sync_type="position_calibrations",
            fields={"row_count": len(data["positions"])},
        )
        try:
            upsert_trading_day_preserve_existing(
                conn,
                date,
                scoped_account,
                {"daily_summary": payload.get("daily_summary", ""), "review_status": "position_calibration_synced"},
                {},
            )
            conn.execute(
                "DELETE FROM position_calibrations WHERE trading_day = ? AND account_name = ?",
                (date, scoped_account),
            )
            insert_position_calibrations(conn, date, scoped_account, data)
            raw_event(
                conn,
                date=date,
                account_name=scoped_account,
                source=source,
                source_kind="position_calibrations",
                external_id=f"{date}:{scoped_account}",
                payload=payload,
            )
            summary = {
                "account_name": scoped_account,
                "position_calibrations": len(data["positions"]),
                "mode": "db_only_position_calibrations",
            }
            finish_sync_run(
                conn,
                run_key,
                status="success",
                summary=summary,
                rows_inserted=len(data["positions"]),
            )
            conn.commit()
            return summary
        except Exception as exc:
            finish_sync_run(conn, run_key, status="failed", error=str(exc))
            conn.commit()
            raise


def finalize_db_day(
    date: str,
    next_date: str,
    root: Path = ROOT,
    db_path: Path | None = None,
    account_name: str = DEFAULT_ACCOUNT_NAME,
) -> dict[str, Any]:
    date = ensure_date(date)
    next_date = ensure_date(next_date)
    scoped_account = normalize_account_name(account_name)
    issues = validate_db_day(date, root, db_path, account_name=scoped_account)
    if issues:
        raise HarnessError("; ".join(issues))
    from tools import a_stock_monitor
    monitor_result = a_stock_monitor.schedule_monitor(
        date,
        next_date,
        root=root,
        db_path=db_path,
        account_name=scoped_account,
        materialize_day_dir=False,
    )
    return {
        "validate": "ok",
        "mode": "db_first",
        "account_name": scoped_account,
        "monitor": monitor_result,
    }


def ingest_day(
    date: str,
    root: Path = ROOT,
    db_path: Path | None = None,
    account_name: str | None = None,
) -> dict[str, Any]:
    date = ensure_date(date)
    day_dir = day_dir_for(date, root)
    path = db_path_for(root, db_path)
    if not path.exists():
        raise HarnessError(f"Database does not exist: {path}; run init-db first")
    if not day_dir.exists():
        raise HarnessError(f"Day directory does not exist: {day_dir}")

    record = first_json_block(day_dir / "input" / INPUT_TEMPLATE)
    screenshots = first_json_block(day_dir / "output" / "01_截图识别台账.md")
    discovery = first_json_block(day_dir / "output" / DISCOVERY_FILE)
    research_tasks = first_json_block(day_dir / "output" / RESEARCH_TASK_FILE)
    entry_cards = first_json_block(day_dir / "output" / ENTRY_CARD_FILE)
    evidence_reviews = first_json_block(day_dir / "output" / EVIDENCE_REVIEW_FILE)
    review = first_json_block(day_dir / "output" / "10_操作复盘.md")
    position_calibrations = first_json_block(day_dir / "output" / POSITION_CALIBRATION_FILE)
    t_actions = first_json_block(day_dir / "output" / "20_做T策略.md")
    short_candidates = first_json_block(day_dir / "output" / "30_短线机会.md")
    action_plans = first_json_block(day_dir / "output" / "40_明日操作计划.md")
    loopholes = first_json_block(day_dir / "output" / "99_漏洞审计.md")
    scoped_account = normalize_account_name(account_name) if account_name else account_name_from_record(record)

    init_db(root, path)
    with connect(path) as conn:
        upsert_trading_day(conn, date, scoped_account, record, review)
        clear_day_rows(conn, date, scoped_account)
        insert_screenshot_facts(conn, date, scoped_account, screenshots)
        insert_information_leads(conn, date, scoped_account, discovery)
        insert_research_tasks(conn, date, scoped_account, research_tasks)
        insert_entry_cards(conn, date, scoped_account, entry_cards)
        insert_evidence_reviews(conn, date, scoped_account, evidence_reviews)
        insert_account_review(conn, date, scoped_account, review)
        insert_position_calibrations(conn, date, scoped_account, position_calibrations)
        insert_t_actions(conn, date, scoped_account, t_actions)
        insert_short_candidates(conn, date, scoped_account, short_candidates)
        insert_action_plans(conn, date, scoped_account, action_plans)
        insert_loopholes(conn, date, scoped_account, loopholes)
        conn.commit()

    return {
        "account_name": scoped_account,
        "screenshots": len(screenshots.get("screenshots", []) or []),
        "information_leads": len(discovery.get("information_leads", []) or []),
        "research_tasks": len(research_tasks.get("research_tasks", []) or []),
        "entry_cards": len(entry_cards.get("entry_cards", []) or []),
        "evidence_reviews": len(evidence_reviews.get("evidence_results", []) or []),
        "positions": len(review.get("positions", []) or []),
        "trades": len(review.get("trades", []) or []),
        "position_calibrations": len(position_calibrations.get("positions", []) or []),
        "t_strategy_actions": len(t_actions.get("t_strategy_actions", []) or []),
        "short_term_candidates": len(short_candidates.get("short_term_candidates", []) or []),
        "daily_action_plans": len(action_plans.get("daily_action_plans", []) or []),
        "loopholes": len(loopholes.get("loopholes", []) or []),
    }


def rows(conn: sqlite3.Connection, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    return [dict(row) for row in conn.execute(sql, params).fetchall()]


def one(conn: sqlite3.Connection, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
    row = conn.execute(sql, params).fetchone()
    return dict(row) if row else None


def query_summary(
    date: str,
    root: Path = ROOT,
    db_path: Path | None = None,
    account_name: str = DEFAULT_ACCOUNT_NAME,
) -> dict[str, Any]:
    date = ensure_date(date)
    scoped_account = normalize_account_name(account_name)
    path = db_path_for(root, db_path)
    if not path.exists():
        raise HarnessError(f"Database does not exist: {path}; run init-db first")

    with connect(path) as conn:
        position_calibrations = []
        if sqlite_table_exists(conn, "position_calibrations"):
            position_calibrations = rows(
                conn,
                "SELECT * FROM position_calibrations WHERE trading_day = ? AND account_name = ? ORDER BY id",
                (date, scoped_account),
            )
        return {
            "account_name": scoped_account,
            "trading_day": one(
                conn,
                "SELECT * FROM trading_days WHERE trading_day = ? AND account_name = ?",
                (date, scoped_account),
            ),
            "account_snapshot": one(
                conn,
                "SELECT * FROM account_snapshots WHERE trading_day = ? AND account_name = ?",
                (date, scoped_account),
            ),
            "information_leads": rows(conn, "SELECT * FROM information_leads WHERE trading_day = ? AND account_name = ? ORDER BY id", (date, scoped_account)),
            "research_tasks": rows(conn, "SELECT * FROM research_tasks WHERE trading_day = ? AND account_name = ? ORDER BY id", (date, scoped_account)),
            "entry_cards": rows(conn, "SELECT * FROM entry_cards WHERE trading_day = ? AND account_name = ? ORDER BY id", (date, scoped_account)),
            "evidence_reviews": rows(conn, "SELECT * FROM evidence_reviews WHERE trading_day = ? AND account_name = ? ORDER BY agenda_id, evidence_id, id", (date, scoped_account)),
            "positions": rows(conn, "SELECT * FROM positions WHERE trading_day = ? AND account_name = ? ORDER BY market_value DESC", (date, scoped_account)),
            "position_calibrations": position_calibrations,
            "trades": rows(conn, "SELECT * FROM trades WHERE trading_day = ? AND account_name = ? ORDER BY trade_time, id", (date, scoped_account)),
            "t_strategy_actions": rows(conn, "SELECT * FROM t_strategy_actions WHERE trading_day = ? AND account_name = ? ORDER BY id", (date, scoped_account)),
            "short_term_candidates": rows(conn, "SELECT * FROM short_term_candidates WHERE trading_day = ? AND account_name = ? ORDER BY id", (date, scoped_account)),
            "daily_action_plans": rows(conn, "SELECT * FROM daily_action_plans WHERE trading_day = ? AND account_name = ? ORDER BY id", (date, scoped_account)),
            "loopholes": rows(conn, "SELECT * FROM loophole_audits WHERE trading_day = ? AND account_name = ? ORDER BY id", (date, scoped_account)),
        }


def open_investment_account(
    name: str,
    root: Path = ROOT,
    db_path: Path | None = None,
    account_type: str = "manual_holding_account",
    strategy_profile: str = "",
    base_currency: str = "CNY",
    target_allocation: dict[str, Any] | None = None,
    risk_policy: dict[str, Any] | None = None,
    source_note: str = "",
    status: str = "active",
    fields: dict[str, Any] | None = None,
) -> dict[str, Any]:
    account_name = str(name).strip()
    if not account_name:
        raise HarnessError("account name is required")
    if status not in INVESTMENT_ACCOUNT_STATUSES:
        raise HarnessError(
            "account status must be one of: "
            + ", ".join(sorted(INVESTMENT_ACCOUNT_STATUSES))
        )
    path = init_db(root, db_path)
    with connect(path) as conn:
        conn.execute(
            """
            INSERT INTO investment_accounts
              (account_name, account_type, strategy_profile, base_currency,
               target_allocation_json, risk_policy_json, source_note, status,
               fields_json, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(account_name) DO UPDATE SET
              account_type = excluded.account_type,
              strategy_profile = excluded.strategy_profile,
              base_currency = excluded.base_currency,
              target_allocation_json = excluded.target_allocation_json,
              risk_policy_json = excluded.risk_policy_json,
              source_note = excluded.source_note,
              status = excluded.status,
              fields_json = excluded.fields_json,
              updated_at = CURRENT_TIMESTAMP
            """,
            (
                account_name,
                account_type,
                strategy_profile,
                base_currency,
                json_text(target_allocation or {}),
                json_text(risk_policy or {}),
                source_note,
                status,
                json_text(fields or {}),
            ),
        )
        conn.commit()
    matches = [
        item for item in query_investment_accounts(root, path)
        if item.get("account_name") == account_name
    ]
    return matches[0] if matches else {}


def query_investment_accounts(
    root: Path = ROOT,
    db_path: Path | None = None,
) -> list[dict[str, Any]]:
    path = db_path_for(root, db_path)
    if not path.exists():
        raise HarnessError(f"Database does not exist: {path}; run init-db first")
    with connect(path) as conn:
        accounts = rows(
            conn,
            """
            SELECT * FROM investment_accounts
            ORDER BY status = 'active' DESC, account_name
            """,
        )
    for item in accounts:
        item["target_allocation"] = json.loads(item.pop("target_allocation_json") or "{}")
        item["risk_policy"] = json.loads(item.pop("risk_policy_json") or "{}")
        item["fields"] = json.loads(item.pop("fields_json") or "{}")
    return accounts


def normalize_symbol(value: Any) -> str:
    return str(value or "").strip().upper().split(".")[0]


def load_day_output_json(date: str, filename: str, root: Path = ROOT) -> dict[str, Any]:
    return first_json_block(day_dir_for(date, root) / "output" / filename)


DB_JSON_COLUMN_KEYS: dict[str, dict[str, str]] = {
    "information_leads": {"claimed_symbols_json": "claimed_symbols"},
    "research_tasks": {
        "linked_ids_json": "linked_ids",
        "symbols_json": "symbols",
        "required_evidence_json": "required_evidence",
        "source_routes_json": "source_routes",
    },
    "entry_cards": {"source_lead_ids_json": "source_lead_ids"},
}

DB_DAY_OUTPUTS: dict[str, tuple[str, str, str]] = {
    DISCOVERY_FILE: ("information_leads", "information_leads", "id"),
    RESEARCH_TASK_FILE: ("research_tasks", "research_tasks", "id"),
    ENTRY_CARD_FILE: ("entry_cards", "entry_cards", "id"),
    EVIDENCE_REVIEW_FILE: ("evidence_reviews", "evidence_results", "id"),
    POSITION_CALIBRATION_FILE: ("position_calibrations", "positions", "id"),
    "40_明日操作计划.md": ("daily_action_plans", "daily_action_plans", "id"),
}


def parse_json_fallback(raw: Any, fallback: Any) -> Any:
    if raw in (None, ""):
        return fallback
    try:
        return json.loads(str(raw))
    except (TypeError, json.JSONDecodeError):
        return fallback


def db_row_to_day_item(row: sqlite3.Row, table: str) -> dict[str, Any]:
    data = dict(row)
    item = parse_json_fallback(data.get("fields_json"), {})
    if not isinstance(item, dict):
        item = {}
    else:
        item = dict(item)

    json_key_map = DB_JSON_COLUMN_KEYS.get(table, {})
    for column, key in json_key_map.items():
        if key not in item or item.get(key) in (None, "", []):
            item[key] = parse_json_fallback(data.get(column), [])

    skip = {"id", "trading_day", "account_name", "created_at", "fields_json"} | set(json_key_map)
    for key, value in data.items():
        if key in skip:
            continue
        if value is None:
            continue
        if key not in item or item.get(key) in (None, ""):
            item[key] = value
    return item


def db_has_trading_day(conn: sqlite3.Connection, date: str, account_name: str) -> bool:
    if not sqlite_table_exists(conn, "trading_days"):
        return False
    row = conn.execute(
        "SELECT 1 FROM trading_days WHERE trading_day = ? AND account_name = ?",
        (date, account_name),
    ).fetchone()
    return bool(row)


def db_day_output_json(
    conn: sqlite3.Connection,
    date: str,
    filename: str,
    account_name: str,
) -> dict[str, Any] | None:
    if filename == "10_操作复盘.md":
        snapshot = {}
        if sqlite_table_exists(conn, "account_snapshots"):
            row = conn.execute(
                "SELECT * FROM account_snapshots WHERE trading_day = ? AND account_name = ?",
                (date, account_name),
            ).fetchone()
            if row:
                snapshot = db_row_to_day_item(row, "account_snapshots")
        positions = []
        if sqlite_table_exists(conn, "positions"):
            positions = [
                db_row_to_day_item(row, "positions")
                for row in conn.execute(
                    """
                    SELECT * FROM positions
                    WHERE trading_day = ? AND account_name = ?
                    ORDER BY market_value DESC, id
                    """,
                    (date, account_name),
                ).fetchall()
            ]
        trades = []
        if sqlite_table_exists(conn, "trades"):
            trades = [
                db_row_to_day_item(row, "trades")
                for row in conn.execute(
                    """
                    SELECT * FROM trades
                    WHERE trading_day = ? AND account_name = ?
                    ORDER BY trade_time, id
                    """,
                    (date, account_name),
                ).fetchall()
            ]
        return {"account_snapshot": snapshot, "positions": positions, "trades": trades}

    mapping = DB_DAY_OUTPUTS.get(filename)
    if mapping is None:
        return None
    table, payload_key, order_column = mapping
    if not sqlite_table_exists(conn, table):
        return {payload_key: []}
    rows = conn.execute(
        f"""
        SELECT * FROM {quote_identifier(table)}
        WHERE trading_day = ? AND account_name = ?
        ORDER BY {quote_identifier(order_column)}
        """,
        (date, account_name),
    ).fetchall()
    return {payload_key: [db_row_to_day_item(row, table) for row in rows]}


def load_day_output_json_db_first(
    date: str,
    filename: str,
    root: Path = ROOT,
    account_name: str | None = None,
    db_path: Path | None = None,
    allow_legacy_markdown: bool = False,
) -> dict[str, Any]:
    date = ensure_date(date)
    scoped_account = normalize_account_name(account_name)
    path = db_path_for(root, db_path)
    if path.exists():
        with connect(path) as conn:
            if db_has_trading_day(conn, date, scoped_account):
                payload = db_day_output_json(conn, date, filename, scoped_account)
                if payload is not None:
                    return payload
    if allow_legacy_markdown:
        return load_day_output_json(date, filename, root)
    raise HarnessError(
        "DB-first read requires an initialized DB day; "
        f"run init-db-day --date {date} --account {scoped_account} first. "
        "Legacy Markdown reads require allow_legacy_markdown=True."
    )


def db_day_write_available(
    date: str,
    root: Path = ROOT,
    account_name: str | None = None,
    db_path: Path | None = None,
) -> bool:
    path = db_path_for(root, db_path)
    if not path.exists():
        return False
    with connect(path) as conn:
        return db_has_trading_day(conn, ensure_date(date), normalize_account_name(account_name))


def require_db_day_write(date: str, root: Path = ROOT, account_name: str | None = None, db_path: Path | None = None) -> None:
    scoped_account = normalize_account_name(account_name)
    path = db_path_for(root, db_path)
    raise HarnessError(
        "DB-first write requires an initialized DB day; "
        f"run init-db-day --date {ensure_date(date)} --account {scoped_account} first. "
        "Legacy Markdown writes require allow_legacy_markdown=True."
    )


def upsert_evidence_review_db(
    conn: sqlite3.Connection,
    date: str,
    account_name: str,
    item: dict[str, Any],
) -> str:
    existing = conn.execute(
        """
        SELECT 1 FROM evidence_reviews
        WHERE trading_day = ? AND account_name = ? AND agenda_id = ? AND evidence_id = ?
        """,
        (date, account_name, item.get("agenda_id", ""), item.get("evidence_id", "")),
    ).fetchone()
    conn.execute(
        """
        INSERT INTO evidence_reviews
          (trading_day, account_name, agenda_id, evidence_id, symbol, name, status,
           source_title, source_path_or_url, checked_at, key_finding, impact, note, fields_json)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(trading_day, account_name, agenda_id, evidence_id) DO UPDATE SET
          symbol = excluded.symbol,
          name = excluded.name,
          status = excluded.status,
          source_title = excluded.source_title,
          source_path_or_url = excluded.source_path_or_url,
          checked_at = excluded.checked_at,
          key_finding = excluded.key_finding,
          impact = excluded.impact,
          note = excluded.note,
          fields_json = excluded.fields_json
        """,
        (
            date,
            account_name,
            item.get("agenda_id", ""),
            item.get("evidence_id", ""),
            item.get("symbol", ""),
            item.get("name", ""),
            item.get("status", ""),
            item.get("source_title", ""),
            item.get("source_path_or_url", ""),
            item.get("checked_at", ""),
            item.get("key_finding", ""),
            item.get("impact", ""),
            item.get("note", ""),
            json_text(item),
        ),
    )
    return "updated" if existing else "inserted"


def upsert_entry_card_db(
    conn: sqlite3.Connection,
    date: str,
    account_name: str,
    card: dict[str, Any],
) -> str:
    existing = conn.execute(
        """
        SELECT 1 FROM entry_cards
        WHERE trading_day = ? AND account_name = ? AND card_id = ?
        """,
        (date, account_name, card.get("card_id", "")),
    ).fetchone()
    conn.execute(
        """
        INSERT INTO entry_cards
          (trading_day, account_name, card_id, symbol, name, source_lead_ids_json,
           thesis, status, position_budget, invalidation, forbidden_conditions, fields_json)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(trading_day, account_name, card_id) DO UPDATE SET
          symbol = excluded.symbol,
          name = excluded.name,
          source_lead_ids_json = excluded.source_lead_ids_json,
          thesis = excluded.thesis,
          status = excluded.status,
          position_budget = excluded.position_budget,
          invalidation = excluded.invalidation,
          forbidden_conditions = excluded.forbidden_conditions,
          fields_json = excluded.fields_json
        """,
        (
            date,
            account_name,
            card.get("card_id", ""),
            card.get("symbol", ""),
            card.get("name", ""),
            json_text(card.get("source_lead_ids", [])),
            card.get("thesis", ""),
            card.get("status", ""),
            card.get("position_budget", ""),
            card.get("invalidation", ""),
            card.get("forbidden_conditions", ""),
            json_text(card),
        ),
    )
    return "updated" if existing else "inserted"


def upsert_action_plan_db(
    conn: sqlite3.Connection,
    date: str,
    account_name: str,
    plan: dict[str, Any],
) -> str:
    plan_card_id = str(plan.get("entry_card_id", "")).strip()
    plan_symbol = normalize_symbol(plan.get("symbol"))
    existing_id: int | None = None
    for row in conn.execute(
        """
        SELECT * FROM daily_action_plans
        WHERE trading_day = ? AND account_name = ?
        ORDER BY id
        """,
        (date, account_name),
    ).fetchall():
        existing = db_row_to_day_item(row, "daily_action_plans")
        same_card = bool(plan_card_id and str(existing.get("entry_card_id", "")).strip() == plan_card_id)
        same_wait = (
            not plan_card_id
            and normalize_symbol(existing.get("symbol")) == plan_symbol
            and str(existing.get("action", "")).strip() == str(plan.get("action", "")).strip()
        )
        if same_card or same_wait:
            existing_id = int(row["id"])
            break

    values = (
        plan.get("symbol", ""),
        plan.get("name", ""),
        plan.get("action", ""),
        plan.get("trigger_condition", ""),
        plan.get("price_or_indicator_range", ""),
        plan.get("position_limit", ""),
        plan.get("base_position_protection", ""),
        plan.get("invalidation", ""),
        plan.get("forbidden_conditions", ""),
        plan.get("evidence_gap", ""),
        plan.get("priority", ""),
        plan.get("risk_level", ""),
        plan.get("status", ""),
        json_text(plan),
    )
    if existing_id is not None:
        conn.execute(
            """
            UPDATE daily_action_plans
            SET symbol = ?, name = ?, action = ?, trigger_condition = ?,
                price_or_indicator_range = ?, position_limit = ?,
                base_position_protection = ?, invalidation = ?,
                forbidden_conditions = ?, evidence_gap = ?, priority = ?,
                risk_level = ?, status = ?, fields_json = ?
            WHERE id = ?
            """,
            (*values, existing_id),
        )
        return "updated"
    conn.execute(
        """
        INSERT INTO daily_action_plans
          (trading_day, account_name, symbol, name, action, trigger_condition,
           price_or_indicator_range, position_limit, base_position_protection,
           invalidation, forbidden_conditions, evidence_gap, priority,
           risk_level, status, fields_json)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (date, account_name, *values),
    )
    return "inserted"


def classify_pre_trade_action(action: str) -> str:
    text = str(action or "").strip().lower()
    if not text:
        return "unknown"

    normalized = re.sub(r"\s+", " ", text)
    observation_actions = {
        "观察",
        "持仓观察",
        "不操作",
        "等待补证据",
        "watch",
        "review",
        "hold",
        "observe",
        "no-trade",
        "no_trade",
        "no trade",
    }
    if normalized in observation_actions:
        return "observation_only"

    english_tokens = set(re.findall(r"[a-z]+", text))
    increases_risk = bool(english_tokens & {"buy", "add", "increase", "buyback"}) or any(
        token in text
        for token in ("买入", "建仓", "加仓", "增仓", "补仓", "正t", "买回", "回补", "反t")
    )
    reduces_risk = bool(english_tokens & {"sell", "reduce", "exit"}) or any(
        token in text
        for token in ("卖出", "减仓", "清仓", "止损", "止盈")
    )
    if increases_risk:
        # Mixed buy/sell or T-like wording still needs the complete buy-side gate.
        return "risk_increasing_or_complex_buyback"
    if reduces_risk:
        return "risk_reducing"
    return "unknown"


RESEARCH_ONLY_NEUTRAL_ACTION = "研究观察/等待补证据"
RESEARCH_ONLY_DEFENSIVE_ACTION = "防御风险复核"
RESEARCH_ONLY_ZERO_FIELDS = {
    "position",
    "position_budget",
    "position_limit",
    "position_size",
}
RESEARCH_ONLY_CLEAR_FIELDS = {
    "decision_points",
    "execution_steps",
    "nodes",
    "steps",
    "trade_nodes",
}
RESEARCH_ONLY_ACTION_FIELDS = {
    "action",
    "action_plan",
    "action_state",
    "next_action",
    "planned_action",
    "recommended_action",
    "trade_action",
    "trade_sequence",
    "trade_state",
    "trade_status",
    "t_sequence",
    "execution_sequence",
    "transaction_sequence",
    "sequence_action",
}
RESEARCH_ONLY_SHARE_QUANTITY_RE = re.compile(
    r"(?<![\d.])(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?\s*(?:万|千)?\s*(?:股(?!份|东)|手)"
)


def output_field_key(value: Any) -> str:
    text = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", str(value or ""))
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")


def quantity_or_share_field(value: Any) -> bool:
    raw = str(value or "")
    tokens = set(output_field_key(raw).split("_"))
    return bool(tokens & {"qty", "quantity", "share", "shares"}) or any(
        token in raw for token in ("数量", "股数")
    )


def research_only_action_label(value: Any) -> str:
    action = str(value or "").strip()
    if action in {RESEARCH_ONLY_NEUTRAL_ACTION, RESEARCH_ONLY_DEFENSIVE_ACTION, "研究模式隐藏"}:
        return action
    classification = classify_pre_trade_action(action)
    if classification == "risk_reducing":
        return RESEARCH_ONLY_DEFENSIVE_ACTION
    if classification in {"risk_increasing_or_complex_buyback", "unknown"}:
        return RESEARCH_ONLY_NEUTRAL_ACTION
    return action


def sanitize_operational_research_only_output(payload: Any) -> Any:
    """Return a research-only copy without mutating persisted or gate input data."""
    if not OPERATIONAL_RESEARCH_ONLY:
        return payload

    def sanitize(value: Any) -> Any:
        if isinstance(value, list):
            return [sanitize(item) for item in value]
        if isinstance(value, tuple):
            return [sanitize(item) for item in value]
        if isinstance(value, str):
            return RESEARCH_ONLY_SHARE_QUANTITY_RE.sub("数量已隐藏", value)
        if not isinstance(value, dict):
            return value

        result: dict[str, Any] = {}
        for key, raw in value.items():
            normalized = output_field_key(key)
            if normalized == "fields_json" and isinstance(raw, str):
                try:
                    parsed = json.loads(raw)
                except (TypeError, json.JSONDecodeError):
                    result[key] = "{}"
                    continue
                if not isinstance(parsed, (dict, list)):
                    result[key] = "{}"
                    continue
                result[key] = json.dumps(sanitize(parsed), ensure_ascii=False, sort_keys=True)
                continue
            if normalized in RESEARCH_ONLY_ACTION_FIELDS or normalized.endswith("_action") or str(key) in {"动作", "交易动作", "操作动作"}:
                result[key] = sanitize(raw) if isinstance(raw, (dict, list, tuple)) else research_only_action_label(raw)
                continue
            if normalized == "trade_permission":
                if isinstance(raw, dict) and {"scope", "order_automation"}.issubset(raw):
                    permission_detail = sanitize(raw)
                    permission_detail["granted"] = False
                    result[key] = permission_detail
                else:
                    result[key] = False
                continue
            if normalized in RESEARCH_ONLY_ZERO_FIELDS or quantity_or_share_field(key):
                if isinstance(raw, (dict, list, tuple)):
                    result[key] = sanitize(raw)
                elif isinstance(raw, str) and any(
                    token in normalized for token in ("note", "text", "description", "summary")
                ):
                    result[key] = sanitize(raw)
                else:
                    result[key] = 0
                continue
            if normalized in RESEARCH_ONLY_CLEAR_FIELDS:
                result[key] = []
                continue
            result[key] = sanitize(raw)
        return result

    return sanitize(payload)


def pre_trade_check(
    date: str,
    symbol: str,
    action: str,
    root: Path = ROOT,
    go_root: Path = DEFAULT_GO_ROOT,
    account_name: str | None = None,
    db_path: Path | None = None,
    allow_legacy_markdown: bool = False,
) -> dict[str, Any]:
    date = ensure_date(date)
    symbol = normalize_symbol(symbol)
    action = str(action or "").strip()
    if not symbol:
        raise HarnessError("symbol is required")

    cards_data = load_day_output_json_db_first(date, ENTRY_CARD_FILE, root, account_name, db_path, allow_legacy_markdown)
    tasks_data = load_day_output_json_db_first(date, RESEARCH_TASK_FILE, root, account_name, db_path, allow_legacy_markdown)
    plans_data = load_day_output_json_db_first(date, "40_明日操作计划.md", root, account_name, db_path, allow_legacy_markdown)

    cards = [
        item for item in cards_data.get("entry_cards", []) or []
        if isinstance(item, dict) and normalize_symbol(item.get("symbol")) == symbol
    ]
    tasks = [
        item for item in tasks_data.get("research_tasks", []) or []
        if isinstance(item, dict) and symbol in {normalize_symbol(s) for s in item.get("symbols", []) or []}
    ]
    plans = [
        item for item in plans_data.get("daily_action_plans", []) or []
        if isinstance(item, dict) and normalize_symbol(item.get("symbol")) == symbol
    ]

    action_classification = classify_pre_trade_action(action)
    result: dict[str, Any] = {
        "date": date,
        "symbol": symbol,
        "action": action,
        "action_classification": action_classification,
        "decision": "blocked",
        "reason": "",
        "matched_entry_cards": cards,
        "matched_research_tasks": tasks,
        "matched_action_plans": plans,
        "next_steps": [],
        "scope": "只检查本地建仓卡、证据回连和静态行动计划完整性；不构成交易许可。",
        "not_checked": list(PRE_TRADE_NOT_CHECKED),
        "trade_permission": False,
        "live_trigger_checked": False,
        "account_freshness_checked": False,
        "portfolio_risk_checked": False,
        "t1_checked": False,
        "cli_exit_code": PRE_TRADE_CLI_EXIT_CODES["blocked"],
        "cli_exit_code_contract": dict(PRE_TRADE_CLI_EXIT_CODES),
    }

    if action_classification == "unknown":
        result["reason"] = (
            "无法把动作明确归类为新增风险、减风险或纯观察；为避免绕过完整闸门，未知动作已阻断。"
        )
        result["next_steps"].append("请改用明确动作，例如 买入/加仓/正T、卖出/减仓，或 不操作/观察。")
        return sanitize_operational_research_only_output(result)

    if action_classification in {"risk_reducing", "observation_only"}:
        result["decision"] = "review"
        result["cli_exit_code"] = PRE_TRADE_CLI_EXIT_CODES["review"]
        if action_classification == "risk_reducing":
            result["reason"] = "明确减风险动作不需要建仓卡，但仍必须遵守当日计划、T+1、可用股数、底仓保护和风险约束。"
        else:
            result["reason"] = "纯观察/不操作不需要建仓卡；本检查不生成任何交易许可。"
        if plans and action_classification == "risk_reducing":
            result["next_steps"].append("按 matched_action_plans 中的触发/失效/禁止条件执行。")
        elif plans:
            result["next_steps"].append("只复核 matched_action_plans，不执行交易。")
        elif action_classification == "observation_only":
            result["next_steps"].append("保持观察，不新增交易动作。")
        else:
            result["next_steps"].append("未找到同标的当日计划；只能作为风险减仓复盘，不得改成新买入。")
        return sanitize_operational_research_only_output(result)

    approved_cards = [item for item in cards if item.get("status") == "approved_observation"]
    if not approved_cards:
        result["reason"] = "未找到 approved_observation 建仓卡，禁止新增买入。"
        if cards:
            statuses = ", ".join(str(item.get("status", "")) for item in cards)
            result["next_steps"].append(f"已有建仓卡状态为 {statuses}，不能触发买入。")
        else:
            result["next_steps"].append("先把线索写入 SQLite information_leads，再完成 research_tasks 和 entry_cards。")
        if tasks:
            result["next_steps"].append("先完成 matched_research_tasks 中列出的证据任务。")
        return sanitize_operational_research_only_output(result)

    card_evidence_gates = {
        str(item.get("card_id", "")).strip() or f"card:{index}": approved_card_evidence_gate(
            date,
            item,
            root,
            go_root,
            account_name=account_name,
            db_path=db_path,
            allow_legacy_markdown=allow_legacy_markdown,
        )
        for index, item in enumerate(approved_cards, start=1)
    }
    evidence_backed_cards = [
        item for item in approved_cards
        if card_evidence_gates.get(str(item.get("card_id", "")).strip() or "") is not None
        and card_evidence_gates[str(item.get("card_id", "")).strip() or ""]["status"] == "passed"
    ]
    result["entry_card_evidence_gates"] = card_evidence_gates
    if not evidence_backed_cards:
        result["reason"] = "存在 approved_observation 建仓卡，但没有通过当前证据回连复核，禁止新增买入。"
        result["next_steps"].append("先补齐 SQLite evidence_reviews，并确认 research-decision 返回 ready_for_card。")
        result["next_steps"].append("如果建仓卡缺 agenda_id，先用 entry-card-draft 从 research-decision 重新生成。")
        return sanitize_operational_research_only_output(result)
    approved_cards = evidence_backed_cards

    approved_card_ids = {str(item.get("card_id", "")).strip() for item in approved_cards}
    buy_plans = [
        item for item in plans
        if item.get("action") == "买入观察"
        and str(item.get("entry_card_id", "")).strip() in approved_card_ids
    ]
    if not buy_plans:
        result["reason"] = "存在 approved_observation 建仓卡，但没有当日买入观察计划引用它，禁止盘中临时买入。"
        result["next_steps"].append("把建仓卡转入 SQLite daily_action_plans 的买入观察，并写清触发、仓位上限、失效和禁止条件。")
        return sanitize_operational_research_only_output(result)

    plan_issues = {
        str(item.get("entry_card_id", "")).strip() or f"plan:{index}": action_plan_execution_issues(item)
        for index, item in enumerate(buy_plans, start=1)
    }
    executable_plans = [
        item for item in buy_plans
        if not action_plan_execution_issues(item)
    ]
    if not executable_plans:
        result["reason"] = "存在买入观察计划，但触发条件、价格/指标区间或执行状态仍是草稿/占位，禁止盘中临时买入。"
        result["plan_execution_issues"] = plan_issues
        result["next_steps"].append("先把 SQLite daily_action_plans 补成具体触发条件、价格/指标区间、仓位上限和失效条件。")
        result["next_steps"].append(
            f"补完后再次运行 pre-trade-check；{PRE_TRADE_PLAN_READY_DECISION} 只表示静态计划齐备，仍不能直接买入。"
        )
        return sanitize_operational_research_only_output(result)

    result["matched_action_plans"] = executable_plans
    result["decision"] = PRE_TRADE_PLAN_READY_DECISION
    result["cli_exit_code"] = PRE_TRADE_CLI_EXIT_CODES[PRE_TRADE_PLAN_READY_DECISION]
    result["reason"] = (
        "本地 approved_observation 建仓卡、证据回连和当日静态买入观察计划已齐备；"
        "本检查未核验盘中触发、账户新鲜度、组合风险或 T+1/可用数量，不构成交易许可。"
    )
    result["next_steps"].append("继续等待 matched_action_plans 的盘中触发条件真实出现；不得因本状态抢跑。")
    result["next_steps"].append("触发后另行核验最新账户、组合风险和 T+1/可用数量，再由人工决定。")
    return sanitize_operational_research_only_output(result)


def action_plan_execution_issues(plan: dict[str, Any]) -> list[str]:
    issues: list[str] = []
    status_text = " ".join(
        str(plan.get(field, "") or "")
        for field in ("execution_status", "status")
    )
    if "draft" in status_text or "草稿" in status_text:
        issues.append("execution_status_is_draft")
    for field in (
        "trigger_condition",
        "price_or_indicator_range",
        "position_limit",
        "invalidation",
        "forbidden_conditions",
    ):
        value = str(plan.get(field, "") or "").strip()
        if not value:
            issues.append(f"{field}_missing")
            continue
        if any(token in value for token in PLAN_DRAFT_TOKENS):
            issues.append(f"{field}_placeholder")
    return issues


def technical_right_side_card_issues(card: dict[str, Any]) -> list[dict[str, Any]] | None:
    mode = str(card.get("mode", "") or "").strip()
    if mode != "technical_right_side_mode":
        return None

    issues: list[dict[str, Any]] = []
    verdict = str(card.get("technical_verdict", "") or "").strip()
    allowed_verdicts = {"right_side_pass", "right_side_watch"}
    if verdict not in allowed_verdicts:
        issues.append({
            "issue": "technical_verdict_not_passed",
            "message": "technical_right_side_mode 建仓卡必须给出 right_side_pass 或 right_side_watch，才能跳过基本面 research-decision 复核。",
            "technical_verdict": verdict,
        })

    for field in (
        "g4_valuation_crowding",
        "g5_trade_structure",
        "g6_portfolio_risk",
        "position_budget",
        "invalidation",
        "forbidden_conditions",
    ):
        if not has_content(card.get(field)):
            issues.append({
                "issue": f"{field}_missing",
                "message": "technical_right_side_mode 必须补齐估值拥挤、交易结构、组合风险、仓位、失效和禁止条件。",
            })

    return issues


def approved_card_evidence_gate(
    date: str,
    card: dict[str, Any],
    root: Path = ROOT,
    go_root: Path = DEFAULT_GO_ROOT,
    account_name: str | None = None,
    db_path: Path | None = None,
    allow_legacy_markdown: bool = False,
) -> dict[str, Any]:
    card_id = str(card.get("card_id", "") or "").strip()
    agenda_id = str(card.get("agenda_id", "") or "").strip()
    issues: list[dict[str, Any]] = []
    if card.get("status") != "approved_observation":
        return {
            "status": "skipped",
            "card_id": card_id,
            "agenda_id": agenda_id,
            "decision": "",
            "issues": [],
            "rule": "只复核 approved_observation 建仓卡。",
        }
    if not list_strings(card.get("source_lead_ids")):
        issues.append({
            "issue": "missing_source_lead_ids",
            "message": "approved_observation 建仓卡必须回溯到 SQLite information_leads。",
        })

    technical_issues = technical_right_side_card_issues(card)
    if technical_issues is not None:
        issues.extend(technical_issues)
        return {
            "status": "blocked" if issues else "passed",
            "card_id": card_id,
            "agenda_id": agenda_id,
            "decision": "technical_right_side_mode",
            "reason": "用户认可标的池的短中线买点按技术右侧、仓位、T+1和失效条件复核，不强制要求 H1/订单/现金流 research-decision 通过。",
            "issues": issues,
            "rule": "technical_right_side_mode 只跳过基本面证据闸门；仍必须有 source_lead_ids、right_side_pass/right_side_watch、仓位、失效和禁止条件。",
        }

    if not agenda_id:
        issues.append({
            "issue": "missing_agenda_id",
            "message": "approved_observation 建仓卡缺少 agenda_id，无法回连 research-decision。",
        })
    decision = ""
    reason = ""
    if agenda_id:
        try:
            recheck = research_decision(
                date,
                agenda_id=agenda_id,
                root=root,
                go_root=go_root,
                account_name=account_name,
                db_path=db_path,
                allow_legacy_markdown=allow_legacy_markdown,
            )
            decision = str(recheck.get("decision", ""))
            reason = str(recheck.get("reason", ""))
            agenda_item = recheck.get("agenda_item", {})
            agenda_symbol = normalize_symbol(agenda_item.get("symbol")) if isinstance(agenda_item, dict) else ""
            card_symbol = normalize_symbol(card.get("symbol"))
            if agenda_symbol and card_symbol and agenda_symbol != card_symbol:
                issues.append({
                    "issue": "agenda_symbol_mismatch",
                    "message": "建仓卡 agenda_id 对应的研究标的与卡片标的不一致。",
                    "agenda_symbol": agenda_symbol,
                    "card_symbol": card_symbol,
                })
            expected_leads = set(source_lead_ids_for_agenda(
                date,
                agenda_item,
                root,
                account_name=account_name,
                db_path=db_path,
                allow_legacy_markdown=allow_legacy_markdown,
            )) if isinstance(agenda_item, dict) else set()
            card_leads = set(list_strings(card.get("source_lead_ids")))
            if expected_leads and not card_leads.intersection(expected_leads):
                issues.append({
                    "issue": "source_lead_mismatch",
                    "message": "建仓卡 source_lead_ids 不能回连到 agenda_id 对应的信息线索。",
                    "expected_source_lead_ids": sorted(expected_leads),
                    "card_source_lead_ids": sorted(card_leads),
                })
            if decision != "ready_for_card":
                issues.append({
                    "issue": "research_decision_not_ready",
                    "decision": decision,
                    "message": "当前证据判定不是 ready_for_card，不能把该卡用于新增买入。",
                    "reason": reason,
                })
        except HarnessError as exc:
            issues.append({
                "issue": "research_decision_recheck_failed",
                "message": str(exc),
            })
    return {
        "status": "blocked" if issues else "passed",
        "card_id": card_id,
        "agenda_id": agenda_id,
        "decision": decision,
        "reason": reason,
        "issues": issues,
        "rule": "approved_observation 建仓卡必须能用当前 SQLite evidence_reviews 重新得到 ready_for_card。",
    }


def list_strings(value: Any) -> list[str]:
    if isinstance(value, list):
        return [str(item).strip() for item in value if str(item).strip()]
    if has_content(value):
        return [str(value).strip()]
    return []


def has_meaningful_gap(value: Any) -> bool:
    if not has_content(value):
        return False
    text = str(value).strip()
    return text not in {"无", "暂无", "无明显", "不适用", "-", "none", "None"}


def task_ids_by_symbol(tasks: list[Any]) -> dict[str, list[str]]:
    result: dict[str, list[str]] = {}
    for task in tasks:
        if not isinstance(task, dict):
            continue
        task_id = str(task.get("task_id", "")).strip()
        status = str(task.get("status", "")).strip()
        if not task_id or status in {"done", "rejected"}:
            continue
        for symbol in list_strings(task.get("symbols")):
            result.setdefault(normalize_symbol(symbol), []).append(task_id)
    return result


def card_ids_by_symbol(cards: list[Any]) -> dict[str, list[str]]:
    result: dict[str, list[str]] = {}
    for card in cards:
        if not isinstance(card, dict):
            continue
        card_id = str(card.get("card_id", "")).strip()
        symbol = normalize_symbol(card.get("symbol"))
        if card_id and symbol:
            result.setdefault(symbol, []).append(card_id)
    return result


def selection_weighted_score(scores: dict[str, Any], weights: dict[str, Any]) -> float | None:
    total = 0.0
    total_weight = 0.0
    for key, weight in weights.items():
        score = as_number(scores.get(key))
        weight_value = as_number(weight)
        if score is None or weight_value is None:
            continue
        total += score * weight_value
        total_weight += weight_value
    if not total_weight:
        return None
    return round(total / total_weight, 1)


def load_selection_observation(root: Path = ROOT) -> dict[str, Any]:
    path = root / SELECTION_OBSERVATION_FILE
    if not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError:
        return {}
    return data if isinstance(data, dict) else {}


def selection_observation_candidates(root: Path = ROOT) -> list[dict[str, Any]]:
    data = load_selection_observation(root)
    raw_candidates = data.get("candidates", []) or []
    if not isinstance(raw_candidates, list):
        return []
    weights = data.get("weights", {}) or {}
    if not isinstance(weights, dict):
        weights = {}

    result: list[dict[str, Any]] = []
    for raw in raw_candidates:
        if not isinstance(raw, dict):
            continue
        symbol = normalize_symbol(raw.get("symbol"))
        if not symbol:
            continue
        scores = raw.get("scores", {}) or {}
        if not isinstance(scores, dict):
            scores = {}
        composite = as_number(raw.get("composite"))
        if composite is None:
            composite = selection_weighted_score(scores, weights)
        company_score = as_number(scores.get("company_performance"))
        gaps = list_strings(raw.get("gaps"))
        action_gate = str(raw.get("action_gate", "")).strip()
        needs_evidence = bool(gaps) or (company_score is not None and company_score < 70)
        if not needs_evidence:
            continue
        result.append({
            **raw,
            "symbol": symbol,
            "scores": scores,
            "composite": composite,
            "gaps": gaps,
            "action_gate": action_gate,
        })

    return sorted(
        result,
        key=lambda item: (
            item.get("composite") is None,
            -(item.get("composite") or 0),
            item.get("rank") or 999,
            item.get("symbol") or "",
        ),
    )


def selection_mining_focus(root: Path = ROOT, limit: int = 3) -> list[dict[str, Any]]:
    focus = []
    for item in selection_observation_candidates(root)[:limit]:
        scores = item.get("scores", {}) or {}
        weakest_factor = ""
        if isinstance(scores, dict) and scores:
            weakest_factor = min(scores.items(), key=lambda pair: as_number(pair[1]) or 0)[0]
        focus.append({
            "symbol": item.get("symbol", ""),
            "name": item.get("name", ""),
            "chain_node": item.get("chain_node", ""),
            "composite": item.get("composite"),
            "state": item.get("state", ""),
            "trade_state": item.get("trade_state", ""),
            "weakest_factor": weakest_factor,
            "action_gate": item.get("action_gate", ""),
            "gaps": item.get("gaps", [])[:3],
            "source_routes": ["selection_observation_panel.json", "selection_strategy.md", "公司公告", "定期报告", "Go调研输出"],
            "next_step": "按证据包补H1/订单/收入/毛利/现金流硬证据；未闭环前只观察，不买入。",
        })
    return focus


def source_route_status(updated_at: str, exists: bool, fresh_days: int) -> str:
    if not exists:
        return "missing"
    try:
        updated = datetime.fromisoformat(updated_at)
    except ValueError:
        return "usable"
    age_days = max(0, (datetime.now() - updated).days)
    return "fresh" if age_days <= fresh_days else "stale"


def source_radar(root: Path = ROOT, go_root: Path = DEFAULT_GO_ROOT) -> dict[str, Any]:
    routes = []
    counts = {"fresh": 0, "usable": 0, "stale": 0, "missing": 0}
    for route in LOCAL_SOURCE_ROUTES:
        base = go_root if route["source_system"] == "Go" else root
        path = base / str(route["path"])
        exists = path.exists()
        updated_at = datetime.fromtimestamp(path.stat().st_mtime).isoformat(timespec="seconds") if exists else ""
        status = source_route_status(updated_at, exists, int(route.get("fresh_days") or 0))
        counts[status] = counts.get(status, 0) + 1
        routes.append({
            **route,
            "absolute_path": str(path),
            "exists": exists,
            "updated_at": updated_at,
            "status": status,
        })

    if counts["missing"]:
        radar_state = "route_gap"
    elif counts["fresh"] == 0 and counts["stale"]:
        radar_state = "stale_only"
    else:
        radar_state = "usable"

    return {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "go_root": str(go_root),
        "counts": counts,
        "radar_state": radar_state,
        "routes": routes,
        "rule": "来源雷达只说明从哪里挖证据；不生成买入、卖出或T动作。",
    }


def parse_iso_date(value: str) -> Any:
    text = str(value or "").strip()
    if not text:
        return None
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).date()
    except ValueError:
        try:
            return datetime.strptime(text[:10], "%Y-%m-%d").date()
        except ValueError:
            return None


def evidence_checked_recently(checked_at: str, trade_date: str, max_days: int = 2) -> bool:
    checked_date = parse_iso_date(checked_at)
    target_date = parse_iso_date(trade_date)
    if checked_date is None or target_date is None:
        return False
    return abs((checked_date - target_date).days) <= max_days


def source_text_for_evidence(item: dict[str, Any]) -> str:
    return " ".join(
        str(item.get(field, "") or "")
        for field in (
            "source_title",
            "source_path_or_url",
            "key_finding",
            "note",
        )
    )


def evidence_has_fresh_primary_source(item: dict[str, Any], trade_date: str) -> bool:
    text = source_text_for_evidence(item)
    lowered = text.lower()
    if any(token.lower() in lowered for token in SECONDARY_SOURCE_TOKENS):
        return False
    if any(token in text or token.lower() in lowered for token in PRIMARY_SOURCE_TOKENS):
        return evidence_checked_recently(str(item.get("checked_at", "")), trade_date)
    return False


def evidence_has_fresh_official_source(item: dict[str, Any], trade_date: str) -> bool:
    text = source_text_for_evidence(item)
    lowered = text.lower()
    if any(token.lower() in lowered for token in SECONDARY_SOURCE_TOKENS):
        return False
    if any(token in text or token.lower() in lowered for token in OFFICIAL_CONFIRMATION_TOKENS):
        return evidence_checked_recently(str(item.get("checked_at", "")), trade_date)
    return False


def official_refresh_gate(
    trade_date: str,
    evaluated_evidence: list[dict[str, Any]],
    refresh_tasks: list[dict[str, Any]],
) -> dict[str, Any]:
    by_evidence_id = {
        str(item.get("evidence_id", "")).strip(): item
        for item in evaluated_evidence
        if isinstance(item, dict)
    }
    issues: list[dict[str, Any]] = []
    for task in refresh_tasks:
        if not isinstance(task, dict):
            continue
        evidence_id = str(task.get("evidence_id", "")).strip()
        item = by_evidence_id.get(evidence_id, {})
        status = str(item.get("status", "unsubmitted") or "unsubmitted")
        if status != "confirmed":
            issues.append({
                "evidence_id": evidence_id,
                "refresh_id": task.get("refresh_id", ""),
                "issue": "official_refresh_not_confirmed",
                "status": status,
                "message": "需要官方/交易所路线刷新的证据尚未 confirmed；不能升级建仓卡。",
                "routes_to_try": task.get("routes_to_try", []),
                "failure_policy": task.get("failure_policy", ""),
            })
            continue
        if not evidence_has_fresh_official_source(item, trade_date):
            issues.append({
                "evidence_id": evidence_id,
                "refresh_id": task.get("refresh_id", ""),
                "issue": "missing_official_refresh",
                "status": status,
                "message": "该证据虽标记 confirmed，但没有同日核验的公告、定期报告、交易所互动/问询或公司官方来源。",
                "routes_to_try": task.get("routes_to_try", []),
                "failure_policy": task.get("failure_policy", ""),
            })

    return {
        "status": "blocked" if issues else "passed",
        "issues": issues,
        "task_count": len(refresh_tasks),
        "rule": "涉及公司级、订单、H1、收入、毛利、现金流或财务质量的证据，必须先完成官方/交易所路线刷新。",
    }


def referenced_radar_routes(item: dict[str, Any], radar: dict[str, Any]) -> list[dict[str, Any]]:
    text = source_text_for_evidence(item)
    lowered = text.lower()
    routes: list[dict[str, Any]] = []
    for route in radar.get("routes", []) or []:
        if not isinstance(route, dict):
            continue
        route_values = [
            route.get("source_id", ""),
            route.get("title", ""),
            route.get("path", ""),
            Path(str(route.get("path", ""))).name,
        ]
        if any(str(value) and str(value) in text for value in route_values):
            routes.append(route)
            continue
        if route.get("source_system") == "Go" and any(token in text for token in GO_SOURCE_TOKENS):
            routes.append(route)
            continue
        if route.get("source_id") == "a_stock_selection_observation" and (
            "四因子观察池" in text or "selection_observation" in lowered
        ):
            routes.append(route)
            continue
        if route.get("source_id") == "a_stock_h1_hard_trigger_report" and (
            "AI主线H1" in text or "H1硬触发报告" in text
        ):
            routes.append(route)
    return routes


def source_freshness_gate(
    trade_date: str,
    evaluated_evidence: list[dict[str, Any]],
    radar: dict[str, Any],
) -> dict[str, Any]:
    issues: list[dict[str, Any]] = []
    for item in evaluated_evidence:
        if item.get("status") != "confirmed":
            continue
        evidence_id = str(item.get("evidence_id", "")).strip()
        missing_fields = [
            field
            for field in CONFIRMED_EVIDENCE_SOURCE_FIELDS
            if not str(item.get(field, "") or "").strip()
        ]
        if missing_fields:
            issues.append({
                "evidence_id": evidence_id,
                "issue": "missing_source_detail",
                "message": "confirmed 证据缺少来源标题、路径/URL、核验时间或关键发现，不能升级建仓卡。",
                "fields": missing_fields,
            })
            continue

        source_path = str(item.get("source_path_or_url", "") or "")
        if any(token in source_path for token in SOURCE_PLACEHOLDER_TOKENS):
            issues.append({
                "evidence_id": evidence_id,
                "issue": "placeholder_source",
                "message": "confirmed 证据仍含待补/待核验来源，必须补成可复核来源后才能升级。",
                "source_path_or_url": source_path,
            })
            continue

        has_primary_source = evidence_has_fresh_primary_source(item, trade_date)
        for route in referenced_radar_routes(item, radar):
            route_status = str(route.get("status", ""))
            if route_status in {"missing", "stale"} and not has_primary_source:
                issues.append({
                    "evidence_id": evidence_id,
                    "issue": f"{route_status}_local_source",
                    "message": "confirmed 证据引用了过期或缺失的本地来源；必须刷新该路线，或补同日核验的公告/交易所/独立来源。",
                    "source_id": route.get("source_id", ""),
                    "title": route.get("title", ""),
                    "status": route_status,
                    "updated_at": route.get("updated_at", ""),
                    "next_action": route.get("next_action", ""),
                })

    return {
        "status": "blocked" if issues else "passed",
        "issues": issues,
        "rule": "confirmed 证据必须有可复核来源；若依赖 stale/missing 本地来源，不能进入 ready_for_card。",
        "radar_state": radar.get("radar_state", ""),
        "counts": radar.get("counts", {}),
    }


def research_agenda(
    date: str,
    root: Path = ROOT,
    limit: int = 3,
    account_name: str | None = None,
    db_path: Path | None = None,
    allow_legacy_markdown: bool = False,
) -> dict[str, Any]:
    date = ensure_date(date)
    try:
        limit = max(0, int(limit))
    except (TypeError, ValueError):
        limit = 3

    discovery = load_day_output_json_db_first(date, DISCOVERY_FILE, root, account_name, db_path, allow_legacy_markdown)
    tasks_data = load_day_output_json_db_first(date, RESEARCH_TASK_FILE, root, account_name, db_path, allow_legacy_markdown)
    cards_data = load_day_output_json_db_first(date, ENTRY_CARD_FILE, root, account_name, db_path, allow_legacy_markdown)
    review = load_day_output_json_db_first(date, "10_操作复盘.md", root, account_name, db_path, allow_legacy_markdown)
    plans_data = load_day_output_json_db_first(date, "40_明日操作计划.md", root, account_name, db_path, allow_legacy_markdown)

    leads = discovery.get("information_leads", []) or []
    tasks = tasks_data.get("research_tasks", []) or []
    cards = cards_data.get("entry_cards", []) or []
    positions = review.get("positions", []) or []
    trades = review.get("trades", []) or []
    plans = plans_data.get("daily_action_plans", []) or []

    tasks_for_symbol = task_ids_by_symbol(tasks)
    cards_for_symbol = card_ids_by_symbol(cards)
    name_by_symbol = {
        normalize_symbol(item.get("symbol")): str(item.get("name", "")).strip()
        for item in list(positions) + list(cards) + list(plans)
        if isinstance(item, dict) and normalize_symbol(item.get("symbol"))
    }

    candidates: list[dict[str, Any]] = []
    seen_symbols: set[str] = set()

    def add_candidate(item: dict[str, Any]) -> None:
        symbol = normalize_symbol(item.get("symbol"))
        if symbol:
            if symbol in seen_symbols:
                return
            seen_symbols.add(symbol)
        item["symbol"] = symbol
        item["existing_task_ids"] = tasks_for_symbol.get(symbol, [])
        item["existing_card_ids"] = cards_for_symbol.get(symbol, [])
        candidates.append(item)

    for trade in trades:
        if not isinstance(trade, dict) or not is_buy_trade(trade):
            continue
        symbol = normalize_symbol(trade.get("symbol"))
        plan_status = str(trade.get("pre_trade_plan_status", "")).strip()
        signal_origin = str(trade.get("signal_origin", "")).strip()
        secondary = str(trade.get("secondary_source_influence", "")).strip()
        if (
            plan_status in {"no_card_violation", "plan_deviation"}
            or signal_origin in {"secondary_platform", "emotion_compensation", "unknown"}
            or secondary in {"x", "xueqiu", "ant_fortune", "other_secondary", "not_clear"}
        ):
            add_candidate({
                "priority": "P0",
                "source": "trade_violation",
                "linked_ids": [f"trade:{trade.get('trade_time', '')}", plan_status or signal_origin],
                "symbol": symbol,
                "name": trade.get("name") or name_by_symbol.get(symbol, ""),
                "chain_node": "无卡买入/情绪补偿/二手信息闸门",
                "research_question": f"{trade.get('name') or symbol} 这笔买入是否有公司级证据足以保留，还是必须降回观察或减仓？",
                "required_evidence": [
                    "原始信息来源和触发点",
                    "公司公告、财报、订单、客户或产能证据",
                    "收入、毛利、现金流、负债或回款质量",
                    "是否优于基金、ETF或指数替代",
                    "买点是否满足既有触发条件而非追高",
                ],
                "source_routes": ["sqlite:information_leads", "sqlite:research_tasks", "sqlite:entry_cards", "公司公告", "定期报告", "Go调研输出", "本地UZI报告", "东财行情"],
                "output_target": "sqlite:entry_cards / sqlite:daily_action_plans",
                "decision_impact": "未闭环则禁止新增买入；若已持有，只能写风险降级或仓位上限。",
                "next_decision": "补证据后决定 rejected、waiting_evidence 或 approved_observation。",
            })

    for card in cards:
        if not isinstance(card, dict):
            continue
        status = str(card.get("status", "")).strip()
        if status not in {"waiting_evidence", "violation_review_only"}:
            continue
        symbol = normalize_symbol(card.get("symbol"))
        add_candidate({
            "priority": "P1",
            "source": "entry_card_gap",
            "linked_ids": [str(card.get("card_id", "")).strip()],
            "symbol": symbol,
            "name": card.get("name") or name_by_symbol.get(symbol, ""),
            "chain_node": "建仓卡证据缺口",
            "research_question": f"{card.get('name') or symbol} 的建仓卡能否从 {status} 转为可交易观察，还是应拒绝？",
            "required_evidence": ["产业链位置", "公司级收入/订单证据", "财务质量", "估值和拥挤度", "组合仓位约束", "基金/ETF替代比较"],
            "source_routes": ["sqlite:entry_cards", "公司公告", "定期报告", "交易所互动/问询", "Go调研输出", "本地UZI报告"],
            "output_target": "sqlite:entry_cards",
            "decision_impact": "决定该标的是否继续留在观察池，未闭环不能买入观察。",
            "next_decision": "证据闭环才允许 approved_observation；否则保持 waiting_evidence 或 rejected。",
        })

    for lead in leads:
        if not isinstance(lead, dict):
            continue
        status = str(lead.get("verification_status", "")).strip()
        if status not in {"unverified", "research_task", "build_card_ready"}:
            continue
        symbols = list_strings(lead.get("claimed_symbols"))
        symbol = normalize_symbol(symbols[0]) if symbols else ""
        add_candidate({
            "priority": "P1" if status == "research_task" else "P2",
            "source": "information_lead_gap",
            "linked_ids": [str(lead.get("lead_id", "")).strip()],
            "symbol": symbol,
            "name": name_by_symbol.get(symbol, ""),
            "chain_node": lead.get("claimed_theme") or "信息线索验证",
            "research_question": lead.get("verification_question") or "这条线索是否能形成公司级证据，而不是二手叙事？",
            "required_evidence": ["线索原始出处", "独立来源验证", "公司级证据", "财务或订单证据", "交易结构"],
            "source_routes": ["sqlite:information_leads", "公司公告", "定期报告", "Go调研输出", "独立网页"],
            "output_target": "sqlite:research_tasks / sqlite:entry_cards",
            "decision_impact": "决定线索 rejected、watch_only、research_task 或 build_card_ready。",
            "next_decision": "不能验证则拒绝或仅观察；不能直接变成买点。",
        })

    for selection in selection_observation_candidates(root):
        symbol = normalize_symbol(selection.get("symbol"))
        gaps = list_strings(selection.get("gaps"))
        required_evidence = [
            "H1、半年度预告、重大订单、经营数据或客户认证硬触发",
            "收入、毛利、扣非、经营现金流和应收存货质量",
            "产业链位置是否能落到公司收入而非题材映射",
            "是否优于基金、ETF或指数替代",
            "高位成交拥挤、趋势结构和组合仓位约束",
        ]
        if gaps:
            required_evidence.extend(gaps[:2])
        add_candidate({
            "priority": "P2",
            "source": "selection_observation_gap",
            "linked_ids": [f"selection:{selection.get('rank', '')}".rstrip(":")],
            "symbol": symbol,
            "name": selection.get("name") or name_by_symbol.get(symbol, ""),
            "chain_node": selection.get("chain_node") or "四因子观察池",
            "research_question": f"{selection.get('name') or symbol} 能否从四因子观察转成建仓卡，还是必须保持等待补证据？",
            "required_evidence": required_evidence,
            "source_routes": ["research_system/reports/selection_observation_panel.json", "research_system/selection_strategy.md", "公司公告", "定期报告", "交易所互动/问询", "Go调研输出", "东财行情"],
            "output_target": "sqlite:information_leads / sqlite:research_tasks / sqlite:entry_cards",
            "decision_impact": "把观察池分数转成硬证据任务；证据未闭环不能变成买点。",
            "next_decision": "全硬证据确认才允许建卡；否则保持 waiting_evidence、watch_only 或 rejected。",
        })

    for task in tasks:
        if not isinstance(task, dict):
            continue
        status = str(task.get("status", "")).strip()
        if status not in {"open", "research_task", "waiting_evidence", "active"}:
            continue
        symbols = list_strings(task.get("symbols"))
        symbol = normalize_symbol(symbols[0]) if symbols else ""
        if not symbol:
            continue
        add_candidate({
            "priority": task.get("priority") or "P3",
            "source": task.get("task_source") or "research_task",
            "linked_ids": list_strings(task.get("linked_ids")) or [str(task.get("task_id", "")).strip()],
            "symbol": symbol,
            "name": task.get("name") or name_by_symbol.get(symbol, ""),
            "chain_node": task.get("chain_node") or "主动研究任务",
            "research_question": task.get("research_question") or "这项主动研究任务能否闭合公司级证据？",
            "required_evidence": list_strings(task.get("required_evidence")),
            "source_routes": list_strings(task.get("source_routes")) or ["公司公告", "定期报告", "交易所互动/问询"],
            "output_target": task.get("output_target") or "sqlite:evidence_reviews",
            "decision_impact": task.get("decision_impact") or "证据未闭环不能升级建仓卡或行动计划。",
            "next_decision": task.get("next_decision") or "证据闭环才允许进入建仓卡；否则保持 waiting_evidence。",
        })

    for position in positions:
        if not isinstance(position, dict):
            continue
        symbol = normalize_symbol(position.get("symbol"))
        holding_type = str(position.get("holding_type", "")).strip()
        pnl_ratio = as_number(position.get("pnl_ratio"))
        needs_check = (
            any(keyword in holding_type for keyword in ("待验证", "观察", "非核心", "深套"))
            or (pnl_ratio is not None and pnl_ratio <= -5)
        )
        if not needs_check:
            continue
        priority = "P1" if (pnl_ratio is not None and pnl_ratio <= -5) or "深套" in holding_type else "P2"
        add_candidate({
            "priority": priority,
            "source": "holding_gap",
            "linked_ids": [f"position:{symbol}"],
            "symbol": symbol,
            "name": position.get("name") or name_by_symbol.get(symbol, ""),
            "chain_node": holding_type or "持仓待校验",
            "research_question": f"{position.get('name') or symbol} 继续占用仓位的理由是否强于清理或基金/ETF替代？",
            "required_evidence": ["当前持仓角色", "产业链真实位置", "公司级证据", "亏损或盈利处理线", "是否一进一出", "组合集中度影响"],
            "source_routes": ["sqlite:positions", "sqlite:position_calibrations", "公司公告", "定期报告", "Go调研输出", "本地UZI报告"],
            "output_target": "sqlite:daily_action_plans / sqlite:loophole_audits",
            "decision_impact": "决定继续持有、降级观察、减仓或等待补证据。",
            "next_decision": "不能证明仓位价值时，优先降复杂度而不是补仓摊平。",
        })

    for plan in plans:
        if not isinstance(plan, dict) or not has_meaningful_gap(plan.get("evidence_gap")):
            continue
        symbol = normalize_symbol(plan.get("symbol"))
        if not symbol:
            continue
        add_candidate({
            "priority": "P2",
            "source": "action_plan_gap",
            "linked_ids": [f"plan:{plan.get('action', '')}"],
            "symbol": symbol,
            "name": plan.get("name") or name_by_symbol.get(symbol, ""),
            "chain_node": "行动计划证据缺口",
            "research_question": f"{plan.get('name') or symbol} 的计划证据缺口是否足以阻止执行？",
            "required_evidence": list_strings(plan.get("evidence_gap")) or ["补齐计划中的证据缺口"],
            "source_routes": ["sqlite:daily_action_plans", "公司公告", "定期报告", "行情结构", "Go调研输出"],
            "output_target": "sqlite:daily_action_plans",
            "decision_impact": "决定该计划明天继续有效、降级等待或删除。",
            "next_decision": "证据缺口未补齐前不能升级为买入观察。",
        })

    priority_rank = {"P0": 0, "P1": 1, "P2": 2, "P3": 3}
    ordered = sorted(
        candidates,
        key=lambda item: (
            priority_rank.get(str(item.get("priority")), 9),
            str(item.get("symbol") or ""),
            str(item.get("source") or ""),
        ),
    )
    selected = ordered[:limit]
    for index, item in enumerate(selected, start=1):
        item["agenda_id"] = f"A{date.replace('-', '')}-{index:03d}"

    return {
        "date": date,
        "limit": limit,
        "candidate_count": len(ordered),
        "agenda_items": selected,
        "selection_mining_focus": selection_mining_focus(root),
        "source_radar": source_radar(root),
        "overflow_count": max(0, len(ordered) - len(selected)),
        "default_action": "没有研究队列时默认等待，不为了交易而临时寻找题材。",
    }


def route_use(route: str) -> str:
    route = str(route)
    if "公告" in route or "定期报告" in route or "交易所" in route:
        return "确认公司自己披露的事实，优先级最高。"
    if "selection_observation" in route or "selection_strategy" in route or "选股策略" in route:
        return "读取本地四因子观察池和选股规则，明确需要补哪条硬证据。"
    if "Go" in route or "UZI" in route or "复盘" in route or "建仓卡" in route or "信息线索" in route or "主动研究" in route:
        return "读取本地已有证据和历史判断，避免重复研究。"
    if "东财" in route or "行情" in route:
        return "确认价格、成交、涨跌幅、换手和拥挤度。"
    if "独立网页" in route:
        return "交叉验证二手说法，不能单独作为买入依据。"
    return "辅助交叉验证。"


def evidence_standard(evidence: str, source: str) -> tuple[str, str]:
    text = str(evidence)
    if any(keyword in text for keyword in ("原始信息", "触发点", "线索")):
        return (
            "必须记录原始出处、时间、原话、涉及标的和可验证问题；不能只写博主结论。",
            "查不到原始出处时，该问题只能保留为线索，不能进入建仓卡。",
        )
    if any(keyword in text for keyword in ("毛利", "现金流", "负债", "回款", "扣非", "财务")):
        return (
            "必须说明收入质量、毛利变化、扣非利润、经营现金流、应收/存货/负债压力中的至少两个核心指标。",
            "财务质量无法支撑时，不允许 approved_observation；已有持仓只能写仓位上限或减仓条件。",
        )
    if any(keyword in text for keyword in ("H1", "半年度", "预告", "硬触发", "公告", "财报", "定期报告", "订单", "客户", "产能", "设备", "收入")):
        return (
            "必须来自公司公告、定期报告、交易所互动/问询或能回溯到公司披露的来源，并能说明金额、客户、进度或收入占比。",
            "只能找到传闻或行业热度时，建仓卡保持 waiting_evidence 或 rejected。",
        )
    if any(keyword in text for keyword in ("基金", "ETF", "指数", "替代")):
        return (
            "必须解释为什么个股证据强于买基金/ETF/指数，或者承认个股没有信息优势。",
            "不能证明个股优势时，默认不新增个股仓位。",
        )
    if any(keyword in text for keyword in ("买点", "触发", "交易结构", "追高", "拥挤", "换手", "估值")):
        return (
            "必须对应到 SQLite daily_action_plans 的触发条件、价格/指标区间、仓位上限、失效和禁止条件。",
            "只看到强势上涨或题材热度时，不能把研究结论转成买入观察。",
        )
    if any(keyword in text for keyword in ("持仓", "仓位", "亏损", "盈利", "集中度")):
        return (
            "必须说明该仓位的组合角色、占用资金、亏损/盈利处理线，以及一进一出约束。",
            "说不清仓位价值时，优先降复杂度，不能补仓摊平。",
        )
    return (
        "必须找到可复核来源，并写出该证据如何改变 rejected、waiting_evidence 或 approved_observation 判断。",
        "证据无法复核时，默认等待补证据。",
    )


def priority_routes_for_evidence(evidence: str, routes: list[str]) -> list[str]:
    text = str(evidence)
    if any(keyword in text for keyword in ("H1", "半年度", "预告", "硬触发", "公告", "财报", "定期报告", "订单", "客户", "产能", "设备", "收入", "毛利", "现金流", "负债", "回款", "扣非", "财务")):
        preferred = [route for route in routes if any(token in route for token in ("公告", "定期报告", "交易所", "Go", "UZI"))]
    elif any(keyword in text for keyword in ("买点", "触发", "交易结构", "追高", "拥挤", "换手", "估值")):
        preferred = (
            [route for route in routes if "daily_action_plans" in route or "40_" in route]
            + [route for route in routes if any(token in route for token in ("东财", "行情"))]
            + [route for route in routes if "entry_cards" in route or "建仓卡" in route]
        )
    elif any(keyword in text for keyword in ("原始信息", "触发点", "线索")):
        preferred = [
            route for route in routes
            if any(token in route for token in ("information_leads", "research_tasks", "02_", "信息线索", "03_", "主动研究"))
        ]
    else:
        preferred = list(routes)
    result: list[str] = []
    for route in preferred + routes:
        if route and route not in result:
            result.append(route)
        if len(result) >= 3:
            break
    return result


def requires_official_refresh(evidence: str, routes: list[str]) -> bool:
    text = str(evidence)
    if any(token in text for token in OFFICIAL_EVIDENCE_TOKENS):
        return True
    return any(any(token in str(route) for token in OFFICIAL_ROUTE_TOKENS) for route in routes)


def official_refresh_routes(routes: list[str]) -> list[str]:
    result = [
        route
        for route in routes
        if any(token in str(route) for token in OFFICIAL_ROUTE_TOKENS)
    ]
    for route in ("公司公告", "定期报告", "交易所互动/问询"):
        if route not in result:
            result.append(route)
    return result[:4]


def exchange_for_symbol(symbol: str) -> str:
    code = normalize_symbol(symbol)
    if code.startswith("6"):
        return "SSE"
    if code.startswith(("0", "3")):
        return "SZSE"
    if code.startswith(("4", "8")):
        return "BSE"
    return "UNKNOWN"


def official_route_search_query(symbol: str, name: str, evidence: str, route: str) -> str:
    terms = [normalize_symbol(symbol), str(name or "").strip()]
    route_text = str(route or "")
    if "定期报告" in route_text or "财报" in route_text:
        terms.extend(["定期报告", "半年度", "年报", "季报"])
    elif "交易所" in route_text or "问询" in route_text or "互动" in route_text:
        terms.extend(["交易所", "互动", "问询"])
    elif "公司官网" in route_text or "投资者关系" in route_text:
        terms.extend(["公司官网", "投资者关系"])
    else:
        terms.append("公告")
    terms.append(str(evidence or "").strip())
    return " ".join(term for term in terms if term)


def official_route_attempt(route: str, symbol: str, name: str, evidence: str, rank: int) -> dict[str, Any]:
    route_text = str(route or "").strip()
    exchange = exchange_for_symbol(symbol)
    query = official_route_search_query(symbol, name, evidence, route_text)
    cninfo_url = f"https://www.cninfo.com.cn/new/fulltextSearch?notautosubmit=&keyWord={quote(query)}"
    exchange_urls = {
        "SSE": "https://www.sse.com.cn/disclosure/listedinfo/announcement/",
        "SZSE": "https://www.szse.cn/disclosure/listed/notice/index.html",
    }
    platform = "CNINFO"
    primary_url = cninfo_url
    fallback_url = exchange_urls.get(exchange, "")
    if "交易所" in route_text or "问询" in route_text:
        platform = exchange if exchange != "UNKNOWN" else "Exchange/CNINFO"
        primary_url = fallback_url or cninfo_url
        fallback_url = cninfo_url if primary_url != cninfo_url else ""
    elif "公司官网" in route_text or "投资者关系" in route_text:
        platform = "Company IR"
        primary_url = cninfo_url
        fallback_url = exchange_urls.get(exchange, "")
    return {
        "route": route_text,
        "authority_rank": rank,
        "official_platform": platform,
        "exchange": exchange,
        "search_query": query,
        "primary_url": primary_url,
        "fallback_url": fallback_url,
        "route_status": "not_checked",
        "source_title": "",
        "source_path_or_url": "",
        "checked_at": "",
        "key_finding": "",
        "route_error": "",
        "check_rule": "官方路线失败是路线限制，不是无公告证明；失败时记录 route_error 并写 route_limited/missing。",
    }


def official_refresh_tasks_for_packet(
    symbol: str,
    name: str,
    evidence_checklist: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    tasks = []
    for evidence in evidence_checklist:
        evidence_id = str(evidence.get("evidence_id", "")).strip()
        priority_routes = list_strings(evidence.get("priority_routes"))
        if not requires_official_refresh(str(evidence.get("evidence", "")), priority_routes):
            continue
        routes_to_try = official_refresh_routes(priority_routes)
        tasks.append({
            "refresh_id": f"OR-{evidence_id}",
            "evidence_id": evidence_id,
            "symbol": symbol,
            "name": name,
            "evidence": evidence.get("evidence", ""),
            "routes_to_try": routes_to_try,
            "search_objective": "确认公司自己披露的事实；必须能回溯到公告、定期报告、交易所互动/问询或公司投资者关系。",
            "record_result_in": "sqlite:evidence_reviews",
            "required_result_fields": [
                "source_title",
                "source_path_or_url",
                "checked_at",
                "key_finding",
                "impact",
            ],
            "failure_policy": "官方路线未查、失败或只有二手解读时，该证据写 route_limited/missing，不能写 confirmed。",
        })
    return tasks


def split_output_targets(value: Any) -> list[str]:
    targets: list[str] = []
    for item in re.split(r"[/、,，]+", str(value or "")):
        text = item.strip()
        if text:
            targets.append(text)
    return targets


def research_packet(
    date: str,
    agenda_id: str = "",
    symbol: str = "",
    root: Path = ROOT,
    account_name: str | None = None,
    db_path: Path | None = None,
    allow_legacy_markdown: bool = False,
) -> dict[str, Any]:
    date = ensure_date(date)
    agenda = research_agenda(
        date,
        root,
        limit=50,
        account_name=account_name,
        db_path=db_path,
        allow_legacy_markdown=allow_legacy_markdown,
    )
    agenda_id = str(agenda_id or "").strip()
    symbol = normalize_symbol(symbol)

    selected: dict[str, Any] | None = None
    for item in agenda["agenda_items"]:
        if agenda_id and item.get("agenda_id") == agenda_id:
            selected = item
            break
        if symbol and normalize_symbol(item.get("symbol")) == symbol:
            selected = item
            break
    if selected is None:
        label = agenda_id or symbol or "<first>"
        raise HarnessError(f"Research agenda item not found: {label}")

    output_targets = split_output_targets(selected.get("output_target"))
    route_names: list[str] = []
    for route in list_strings(selected.get("source_routes")) + output_targets:
        if route not in route_names:
            route_names.append(route)

    source_routes = [
        {
            "route": route,
            "use_for": route_use(route),
            "query_hint": " / ".join(
                value for value in [
                    str(selected.get("symbol") or "").strip(),
                    str(selected.get("name") or "").strip(),
                    route,
                    str(selected.get("chain_node") or "").strip(),
                ]
                if value
            ),
        }
        for route in route_names
    ]

    evidence_checklist = []
    for index, evidence in enumerate(selected.get("required_evidence", []) or [], start=1):
        standard, missing_action = evidence_standard(str(evidence), str(selected.get("source", "")))
        evidence_checklist.append({
            "evidence_id": f"E{index:02d}",
            "evidence": evidence,
            "priority_routes": priority_routes_for_evidence(
                str(evidence),
                [item["route"] for item in source_routes],
            ),
            "acceptance_standard": standard,
            "if_missing": missing_action,
            "record_result_as": "confirmed / contradicted / route_limited / missing",
        })
    official_refresh_tasks = official_refresh_tasks_for_packet(
        str(selected.get("symbol") or "").strip(),
        str(selected.get("name") or "").strip(),
        evidence_checklist,
    )

    return {
        "date": date,
        "agenda_item": selected,
        "working_rule": "先补证据，再改建仓卡或行动计划；二手信息只能生成线索，不能生成买点。",
        "source_routes": source_routes,
        "evidence_checklist": evidence_checklist,
        "official_refresh_tasks": official_refresh_tasks,
        "decision_rules": [
            "核心公司级证据和财务质量都确认后，才允许考虑 approved_observation。",
            "公司级证据确认但财务或交易结构不足时，只能 waiting_evidence。",
            "需要公司公告、定期报告、订单、财务等证据时，必须先完成官方/交易所路线刷新。",
            "confirmed 证据必须有可复核来源；依赖 stale/missing 本地来源时必须先刷新或补官方/独立来源。",
            "证据被证伪、只有二手叙事、或基金/ETF替代更优时，写 rejected 或防守计划。",
            "涉及 trade_violation 时，未完成本研究包前禁止新增买入。",
        ],
        "record_targets": [
            {
                "file": target,
                "write": "只记录证据、缺口、降级动作和下一步，不写确定性市场结果。",
            }
            for target in output_targets
        ],
        "forbidden_shortcuts": [
            "不能用 X/雪球/蚂蚁财富博主结论替代公告、财报或可回溯来源。",
            "不能用单日上涨、逼近涨停、主力净流入单独升级为买入观察。",
            "不能为已经发生的违规买入倒找理由。",
        ],
    }


def official_refresh_evidence_stub(
    packet: dict[str, Any],
    task: dict[str, Any],
    status: str,
    checked_at: str,
) -> dict[str, Any]:
    agenda_item = packet.get("agenda_item", {})
    routes = list_strings(task.get("routes_to_try"))
    route_label = " / ".join(routes)
    evidence = str(task.get("evidence", "") or "")
    symbol = str(task.get("symbol") or agenda_item.get("symbol") or "").strip()
    name = str(task.get("name") or agenda_item.get("name") or "").strip()
    return {
        "agenda_id": str(agenda_item.get("agenda_id", "")).strip(),
        "evidence_id": str(task.get("evidence_id", "")).strip(),
        "symbol": symbol,
        "name": name,
        "status": status,
        "source_title": f"{task.get('refresh_id', '')} 官方路线刷新：{route_label}",
        "source_path_or_url": f"待填写实际公告/定期报告/交易所链接；已规划路线：{route_label}",
        "checked_at": checked_at,
        "key_finding": f"尚未完成“{evidence}”的官方路线刷新；不能把二手解读或旧本地资料写成 confirmed。",
        "impact": "官方刷新未完成前不能升级建仓卡；维持 blocked 或 waiting_evidence。",
        "note": (
            f"refresh_id={task.get('refresh_id', '')}; "
            "查完后若有官方证据，把 status 改为 confirmed，并替换 source_path_or_url/key_finding；"
            "若路线失败或无披露，保留 missing 或改 route_limited。"
        ),
        "official_refresh_attempts": [
            official_route_attempt(route, symbol, name, evidence, index)
            for index, route in enumerate(routes, start=1)
        ],
    }


def official_refresh_sheet(
    date: str,
    agenda_id: str = "",
    symbol: str = "",
    root: Path = ROOT,
    default_status: str = "missing",
    account_name: str | None = None,
    db_path: Path | None = None,
    allow_legacy_markdown: bool = False,
) -> dict[str, Any]:
    date = ensure_date(date)
    if default_status not in {"missing", "route_limited"}:
        raise HarnessError("default_status must be missing or route_limited")
    packet = research_packet(
        date,
        agenda_id=agenda_id,
        symbol=symbol,
        root=root,
        account_name=account_name,
        db_path=db_path,
        allow_legacy_markdown=allow_legacy_markdown,
    )
    checked_at = datetime.now().astimezone().isoformat(timespec="seconds")
    evidence_results = [
        official_refresh_evidence_stub(packet, task, default_status, checked_at)
        for task in packet["official_refresh_tasks"]
    ]
    scoped_account = normalize_account_name(account_name)
    write_back_target = (
        f"sqlite:evidence_reviews:{date}:{scoped_account}"
        if db_day_write_available(date, root, scoped_account, db_path)
        else f"sqlite:evidence_reviews:{date}:{scoped_account} (requires init-db-day)"
    )
    record_command = cli_command(
        "record-evidence",
        ("date", date),
        ("account", scoped_account),
        ("agenda_id", packet["agenda_item"].get("agenda_id", "")),
        ("evidence_id", "E01"),
        ("status", default_status),
    )
    return {
        "date": date,
        "agenda_item": packet["agenda_item"],
        "write_back_target": write_back_target,
        "default_status": default_status,
        "allowed_record_statuses": ["confirmed", "contradicted", "route_limited", "missing"],
        "official_refresh_tasks": packet["official_refresh_tasks"],
        "evidence_results": evidence_results,
        "json_block": {"evidence_results": evidence_results},
        "instructions": [
            "先逐条尝试 routes_to_try；只记录可回溯的公告、定期报告、交易所互动/问询或公司官方来源。",
            "如果官方路线失败，记录 route_error，并把该证据保留 missing 或 route_limited。",
            "只有填入真实 source_title、source_path_or_url、checked_at、key_finding 和 impact 后，才可把 status 改为 confirmed。",
            f"用 record-evidence 写回当前账户证据库后，再运行 research-decision；示例：{record_command}",
        ],
    }


def evidence_status_defaults(status: str, evidence: str, routes: list[str]) -> dict[str, str]:
    route_label = " / ".join(routes) if routes else "证据包优先路线"
    if status == "missing":
        return {
            "source_title": f"待补证据：{evidence}",
            "source_path_or_url": f"已规划路线：{route_label}",
            "key_finding": f"尚未找到可确认“{evidence}”的可复核来源。",
            "impact": "不能升级建仓卡；维持 blocked 或 waiting_evidence。",
        }
    if status == "route_limited":
        return {
            "source_title": f"路线受限：{evidence}",
            "source_path_or_url": f"已尝试但未完成路线：{route_label}",
            "key_finding": f"“{evidence}”的核验路线受限；不能把路线失败解释成无公告或已确认。",
            "impact": "不能升级建仓卡；维持 blocked 或 waiting_evidence，并记录 route_error 后继续补证据。",
        }
    if status == "contradicted":
        return {
            "source_title": "",
            "source_path_or_url": "",
            "key_finding": "",
            "impact": "关键证据被证伪；该研究问题必须进入 rejected 或防守计划。",
        }
    return {
        "source_title": "",
        "source_path_or_url": "",
        "key_finding": "",
        "impact": "证据已确认；只允许进入 research-decision 判定，不等于可以买入。",
    }


def require_record_source_detail(item: dict[str, Any], status: str) -> None:
    if status not in {"confirmed", "contradicted"}:
        return
    for field in ("source_title", "source_path_or_url", "key_finding"):
        value = str(item.get(field, "") or "").strip()
        if not value:
            raise HarnessError(f"{status} evidence requires {field}")
        if any(token in value for token in SOURCE_PLACEHOLDER_TOKENS):
            raise HarnessError(f"{status} evidence {field} still looks like a placeholder")


def update_official_attempt(
    attempts: list[dict[str, Any]],
    attempt_route: str,
    status: str,
    item: dict[str, Any],
    route_error: str,
) -> list[dict[str, Any]]:
    route = str(attempt_route or "").strip()
    if not route:
        return attempts
    updated = False
    for attempt in attempts:
        if route in {
            str(attempt.get("route", "")).strip(),
            str(attempt.get("official_platform", "")).strip(),
        }:
            attempt["route_status"] = status
            attempt["source_title"] = item.get("source_title", "")
            attempt["source_path_or_url"] = item.get("source_path_or_url", "")
            attempt["checked_at"] = item.get("checked_at", "")
            attempt["key_finding"] = item.get("key_finding", "")
            attempt["route_error"] = route_error
            updated = True
    if not updated:
        attempts.append({
            "route": route,
            "authority_rank": len(attempts) + 1,
            "official_platform": route,
            "exchange": "",
            "search_query": "",
            "primary_url": "",
            "fallback_url": "",
            "route_status": status,
            "source_title": item.get("source_title", ""),
            "source_path_or_url": item.get("source_path_or_url", ""),
            "checked_at": item.get("checked_at", ""),
            "key_finding": item.get("key_finding", ""),
            "route_error": route_error,
            "check_rule": "官方路线失败是路线限制，不是无公告证明；失败时记录 route_error 并写 route_limited/missing。",
        })
    return attempts


def record_evidence_result(
    date: str,
    evidence_id: str,
    status: str,
    agenda_id: str = "",
    symbol: str = "",
    source_title: str = "",
    source_path_or_url: str = "",
    key_finding: str = "",
    impact: str = "",
    checked_at: str = "",
    note: str = "",
    attempt_route: str = "",
    route_error: str = "",
    root: Path = ROOT,
    go_root: Path = DEFAULT_GO_ROOT,
    account_name: str | None = None,
    db_path: Path | None = None,
    allow_legacy_markdown: bool = False,
) -> dict[str, Any]:
    date = ensure_date(date)
    status = str(status or "").strip()
    if status not in EVIDENCE_RESULT_STATUSES:
        raise HarnessError(
            "status must be one of: " + ", ".join(sorted(EVIDENCE_RESULT_STATUSES))
        )
    evidence_id = str(evidence_id or "").strip()
    if not evidence_id:
        raise HarnessError("evidence_id is required")
    packet = research_packet(
        date,
        agenda_id=agenda_id,
        symbol=symbol,
        root=root,
        account_name=account_name,
        db_path=db_path,
        allow_legacy_markdown=allow_legacy_markdown,
    )
    agenda_item = packet["agenda_item"]
    evidence = next(
        (item for item in packet["evidence_checklist"] if item.get("evidence_id") == evidence_id),
        None,
    )
    if evidence is None:
        raise HarnessError(f"Evidence item not found in packet: {evidence_id}")

    defaults = evidence_status_defaults(
        status,
        str(evidence.get("evidence", "")),
        list_strings(evidence.get("priority_routes")),
    )
    item = {
        "agenda_id": str(agenda_item.get("agenda_id", "")).strip(),
        "evidence_id": evidence_id,
        "symbol": str(agenda_item.get("symbol", "")).strip(),
        "name": str(agenda_item.get("name", "")).strip(),
        "status": status,
        "source_title": str(source_title or defaults["source_title"]).strip(),
        "source_path_or_url": str(source_path_or_url or defaults["source_path_or_url"]).strip(),
        "checked_at": str(checked_at or datetime.now().astimezone().isoformat(timespec="seconds")).strip(),
        "key_finding": str(key_finding or defaults["key_finding"]).strip(),
        "impact": str(impact or defaults["impact"]).strip(),
        "note": str(note or "").strip(),
    }
    if route_error:
        item["route_error"] = str(route_error).strip()
        if not item["note"]:
            item["note"] = f"route_error={route_error}"
    require_record_source_detail(item, status)

    official_stub: dict[str, Any] = {}
    for task in packet["official_refresh_tasks"]:
        if str(task.get("evidence_id", "")).strip() == evidence_id:
            official_stub = official_refresh_evidence_stub(packet, task, "missing", item["checked_at"])
            break
    attempts = [
        dict(attempt)
        for attempt in official_stub.get("official_refresh_attempts", []) or []
        if isinstance(attempt, dict)
    ]
    if attempts or attempt_route:
        item["official_refresh_attempts"] = update_official_attempt(
            attempts,
            attempt_route,
            status,
            item,
            str(route_error or "").strip(),
        )

    scoped_account = normalize_account_name(account_name)
    path = db_path_for(root, db_path)
    if path.exists():
        with connect(path) as conn:
            if db_has_trading_day(conn, date, scoped_account):
                mode = upsert_evidence_review_db(conn, date, scoped_account, item)
                conn.commit()
                decision = research_decision(
                    date,
                    agenda_id=item["agenda_id"],
                    root=root,
                    go_root=go_root,
                    account_name=scoped_account,
                    db_path=path,
                    allow_legacy_markdown=allow_legacy_markdown,
                )
                return {
                    "date": date,
                    "mode": mode,
                    "write_back_target": f"sqlite:evidence_reviews:{date}:{scoped_account}",
                    "recorded": item,
                    "decision": decision,
                    "next_step": decision["next_step"],
                }

    if not allow_legacy_markdown:
        require_db_day_write(date, root, scoped_account, db_path)

    target = day_dir_for(date, root) / "output" / EVIDENCE_REVIEW_FILE
    if not target.parent.exists():
        raise HarnessError(f"Day output directory does not exist: {target.parent}; run init-day first")
    data = first_json_block(target)
    items = data.get("evidence_results", []) if isinstance(data, dict) else []
    if not isinstance(items, list):
        raise HarnessError(f"{EVIDENCE_REVIEW_FILE} evidence_results must be a list")
    mode = "inserted"
    next_items: list[dict[str, Any]] = []
    for existing in items:
        existing_symbol = normalize_symbol(existing.get("symbol")) if isinstance(existing, dict) else ""
        if (
            isinstance(existing, dict)
            and str(existing.get("agenda_id", "")).strip() == item["agenda_id"]
            and str(existing.get("evidence_id", "")).strip() == evidence_id
            and (not existing_symbol or existing_symbol == normalize_symbol(item["symbol"]))
        ):
            next_items.append(item)
            mode = "updated"
        else:
            next_items.append(existing)
    if mode == "inserted":
        next_items.append(item)
    data["evidence_results"] = next_items
    write_json_block(target, data)

    decision = research_decision(
        date,
        agenda_id=item["agenda_id"],
        evidence_results=[
            existing
            for existing in next_items
            if (
                isinstance(existing, dict)
                and str(existing.get("agenda_id", "")).strip() == item["agenda_id"]
                and normalize_symbol(existing.get("symbol")) == normalize_symbol(item["symbol"])
            )
        ],
        root=root,
        go_root=go_root,
        account_name=account_name,
        db_path=db_path,
        allow_legacy_markdown=allow_legacy_markdown,
    )
    return {
        "date": date,
        "mode": mode,
        "write_back_target": str(target),
        "recorded": item,
        "decision": decision,
        "next_step": decision["next_step"],
    }


def split_csv(value: str | None) -> list[str]:
    if not value:
        return []
    return [item.strip() for item in str(value).split(",") if item.strip()]


def load_evidence_results(path: Path) -> list[dict[str, Any]]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise HarnessError(f"Invalid evidence result JSON: {path} ({exc})") from exc
    if isinstance(payload, dict):
        payload = payload.get("evidence_results", [])
    if not isinstance(payload, list):
        raise HarnessError("evidence result JSON must be a list or an object with evidence_results")
    result: list[dict[str, Any]] = []
    for index, item in enumerate(payload, start=1):
        if not isinstance(item, dict):
            raise HarnessError(f"evidence_results[{index}] must be an object")
        result.append(item)
    return result


def day_evidence_results(
    date: str,
    agenda_id: str = "",
    symbol: str = "",
    root: Path = ROOT,
    account_name: str | None = None,
    db_path: Path | None = None,
    allow_legacy_markdown: bool = False,
) -> list[dict[str, Any]]:
    data = load_day_output_json_db_first(date, EVIDENCE_REVIEW_FILE, root, account_name, db_path, allow_legacy_markdown)
    items = data.get("evidence_results", []) or []
    if not isinstance(items, list):
        return []
    agenda_id = str(agenda_id or "").strip()
    symbol = normalize_symbol(symbol)
    result = []
    for item in items:
        if not isinstance(item, dict):
            continue
        if agenda_id and str(item.get("agenda_id", "")).strip() != agenda_id:
            continue
        if symbol and normalize_symbol(item.get("symbol")) != symbol:
            continue
        result.append(item)
    if not result and agenda_id and symbol:
        for item in items:
            if not isinstance(item, dict):
                continue
            if normalize_symbol(item.get("symbol")) != symbol:
                continue
            result.append(item)
    return result


def evidence_results_from_status_sets(
    confirmed: list[str] | None = None,
    contradicted: list[str] | None = None,
    route_limited: list[str] | None = None,
    missing: list[str] | None = None,
) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    for status, ids in (
        ("confirmed", confirmed or []),
        ("contradicted", contradicted or []),
        ("route_limited", route_limited or []),
        ("missing", missing or []),
    ):
        for evidence_id in ids:
            if str(evidence_id).strip():
                result.append({"evidence_id": str(evidence_id).strip(), "status": status})
    return result


def research_decision(
    date: str,
    agenda_id: str = "",
    symbol: str = "",
    evidence_results: list[dict[str, Any]] | None = None,
    root: Path = ROOT,
    go_root: Path = DEFAULT_GO_ROOT,
    account_name: str | None = None,
    db_path: Path | None = None,
    allow_legacy_markdown: bool = False,
) -> dict[str, Any]:
    packet = research_packet(
        date,
        agenda_id=agenda_id,
        symbol=symbol,
        root=root,
        account_name=account_name,
        db_path=db_path,
        allow_legacy_markdown=allow_legacy_markdown,
    )
    if evidence_results is None:
        evidence_results = day_evidence_results(
            date,
            agenda_id=str(packet["agenda_item"].get("agenda_id", "")),
            symbol=str(packet["agenda_item"].get("symbol", "")),
            root=root,
            account_name=account_name,
            db_path=db_path,
            allow_legacy_markdown=allow_legacy_markdown,
        )
    allowed_statuses = {"confirmed", "contradicted", "route_limited", "missing"}
    supplied: dict[str, dict[str, Any]] = {}
    for index, item in enumerate(evidence_results, start=1):
        evidence_id = str(item.get("evidence_id", "")).strip()
        if not evidence_id:
            raise HarnessError(f"evidence_results[{index}] missing evidence_id")
        status = str(item.get("status", "")).strip()
        if status not in allowed_statuses:
            raise HarnessError(
                f"evidence_results[{index}] status must be one of: "
                + ", ".join(sorted(allowed_statuses))
            )
        supplied[evidence_id] = item

    evaluated = []
    counts = {status: 0 for status in allowed_statuses}
    counts["unsubmitted"] = 0
    for evidence in packet["evidence_checklist"]:
        evidence_id = evidence["evidence_id"]
        item = supplied.get(evidence_id)
        status = str(item.get("status")) if item else "unsubmitted"
        counts[status] = counts.get(status, 0) + 1
        evaluated.append({
            **evidence,
            "status": status,
            "source_title": item.get("source_title", "") if item else "",
            "source_path_or_url": item.get("source_path_or_url", "") if item else "",
            "checked_at": item.get("checked_at", "") if item else "",
            "key_finding": item.get("key_finding", "") if item else "",
            "impact": item.get("impact", "") if item else "",
            "note": item.get("note", "") if item else "",
        })

    freshness_gate = source_freshness_gate(date, evaluated, source_radar(root, go_root))
    official_gate = official_refresh_gate(date, evaluated, packet["official_refresh_tasks"])
    if counts["contradicted"]:
        decision = "rejected"
        reason = "至少一项关键证据被证伪，不能升级建仓卡或买入观察。"
        next_step = "把证据写回建仓卡为 rejected 或防守计划，避免继续用原叙事交易。"
    elif counts["missing"] or counts["route_limited"] or counts["unsubmitted"]:
        source = packet["agenda_item"].get("source")
        decision = "blocked" if source == "trade_violation" else "waiting_evidence"
        reason = "仍有证据缺失、路线受限或未提交，不能进入 approved_observation。"
        next_step = "继续按证据包补证据；已有持仓只能写仓位上限、减仓条件或等待补证据。"
    elif freshness_gate["issues"]:
        source = packet["agenda_item"].get("source")
        decision = "blocked" if source == "trade_violation" else "waiting_evidence"
        reason = "证据项虽已标记 confirmed，但来源细节或本地来源新鲜度未过闸，不能进入 approved_observation。"
        next_step = "补齐可复核来源细节；若引用了 stale/missing 本地来源，先刷新来源或补同日核验的公告/交易所/独立来源。"
    elif official_gate["issues"]:
        source = packet["agenda_item"].get("source")
        decision = "blocked" if source == "trade_violation" else "waiting_evidence"
        reason = "证据项虽已标记 confirmed，但官方/交易所刷新闸门未通过，不能进入 approved_observation。"
        next_step = "先完成公告、定期报告、交易所互动/问询或公司官方来源刷新；刷新失败则写 route_limited/missing，而不是 confirmed。"
    else:
        decision = "ready_for_card"
        reason = "证据项均已确认，可进入建仓卡重写环节，但仍不等于立即买入。"
        next_step = "更新 SQLite entry_cards；若要买入观察，还必须在 daily_action_plans 写触发、仓位、失效和禁止条件。"

    return {
        "date": packet["date"],
        "agenda_item": packet["agenda_item"],
        "decision": decision,
        "reason": reason,
        "next_step": next_step,
        "counts": counts,
        "source_freshness_gate": freshness_gate,
        "official_refresh_gate": official_gate,
        "evaluated_evidence": evaluated,
        "decision_rules": packet["decision_rules"],
        "forbidden_shortcuts": packet["forbidden_shortcuts"],
        "record_targets": packet["record_targets"],
    }


def source_lead_ids_for_agenda(
    date: str,
    agenda_item: dict[str, Any],
    root: Path = ROOT,
    account_name: str | None = None,
    db_path: Path | None = None,
    allow_legacy_markdown: bool = False,
) -> list[str]:
    discovery = load_day_output_json_db_first(date, DISCOVERY_FILE, root, account_name, db_path, allow_legacy_markdown)
    leads = [
        lead for lead in discovery.get("information_leads", []) or []
        if isinstance(lead, dict)
    ]
    lead_by_id = {str(lead.get("lead_id", "")).strip(): lead for lead in leads}
    linked_ids = [
        item for item in list_strings(agenda_item.get("linked_ids"))
        if item.startswith("L") and item in lead_by_id
    ]
    symbol = normalize_symbol(agenda_item.get("symbol"))
    matched = []
    if symbol:
        for lead in leads:
            claimed = {normalize_symbol(item) for item in list_strings(lead.get("claimed_symbols"))}
            lead_id = str(lead.get("lead_id", "")).strip()
            if symbol in claimed and lead_id:
                matched.append(lead_id)
    result: list[str] = []
    for lead_id in linked_ids + matched:
        if lead_id and lead_id not in result:
            result.append(lead_id)
    return result


def entry_card_id_for_agenda(date: str, agenda_item: dict[str, Any]) -> str:
    for linked_id in list_strings(agenda_item.get("linked_ids")):
        if linked_id.startswith("C"):
            return linked_id
    agenda_id = str(agenda_item.get("agenda_id", "")).strip()
    suffix = agenda_id.split("-")[-1] if "-" in agenda_id else "001"
    return f"C{date.replace('-', '')}-{suffix or '001'}"


def evidence_summary(decision: dict[str, Any], keywords: tuple[str, ...] = ()) -> str:
    lines = []
    for item in decision.get("evaluated_evidence", []) or []:
        if not isinstance(item, dict) or item.get("status") != "confirmed":
            continue
        text = " ".join(
            str(item.get(field, "") or "")
            for field in ("evidence", "key_finding", "source_title", "source_path_or_url")
        )
        if keywords and not any(keyword in text for keyword in keywords):
            continue
        finding = str(item.get("key_finding") or item.get("evidence") or "").strip()
        if finding:
            lines.append(f"{item.get('evidence_id', '')}: {finding}")
    if not lines:
        return "未形成可自动归类的确认摘要；保持等待补证据或人工复核。"
    return "；".join(lines[:3])


def entry_card_status_from_decision(decision: dict[str, Any], source_lead_ids: list[str]) -> str:
    if decision.get("decision") == "rejected":
        return "rejected"
    if decision.get("decision") == "ready_for_card" and source_lead_ids:
        return "approved_observation"
    return "waiting_evidence"


def build_entry_card_from_decision(
    date: str,
    decision: dict[str, Any],
    source_lead_ids: list[str],
) -> dict[str, Any]:
    agenda_item = decision.get("agenda_item", {})
    symbol = str(agenda_item.get("symbol", "")).strip()
    name = str(agenda_item.get("name", "")).strip()
    status = entry_card_status_from_decision(decision, source_lead_ids)
    approved = status == "approved_observation"
    decision_label = str(decision.get("decision", ""))
    company_summary = evidence_summary(
        decision,
        ("公司", "公告", "订单", "客户", "产能", "收入", "H1", "半年度"),
    )
    finance_summary = evidence_summary(
        decision,
        ("毛利", "现金流", "负债", "回款", "扣非", "财务", "收入质量"),
    )
    all_summary = evidence_summary(decision)
    if not source_lead_ids:
        lead_note = "未找到可回溯到 SQLite information_leads 的 lead_id，不能批准为买入观察。"
    else:
        lead_note = "已回溯到线索收件箱：" + "、".join(source_lead_ids)
    position_budget = (
        "新增观察仓上限不超过总资产2%；未写入 SQLite daily_action_plans 且未过 pre-trade-check 前，实际可执行仓位为0。"
        if approved
        else "0，等待补证据或降级处理。"
    )
    return {
        "card_id": entry_card_id_for_agenda(date, agenda_item),
        "agenda_id": str(agenda_item.get("agenda_id", "")).strip(),
        "symbol": symbol,
        "name": name,
        "source_lead_ids": source_lead_ids,
        "thesis": (
            f"{name or symbol} 只有在证据闸门维持 {decision_label}、且后续 SQLite daily_action_plans 写清触发/仓位/失效/禁止条件后，"
            f"才允许进入交易观察。核心证据：{all_summary}"
        ),
        "g0_eligibility": (
            "条件通过：仅限主板、非ST、非新股且同花顺结构化同步/行情无冲突；若任一条件不满足，本卡自动失效。"
            if approved
            else "未通过：当前不能确认全部准入条件或证据闸门未过。"
        ),
        "g1_chain_position": (
            f"产业链位置：{agenda_item.get('chain_node') or '待验证'}；{lead_note}"
        ),
        "g2_company_evidence": f"公司级证据：{company_summary}",
        "g3_financial_quality": f"财务质量：{finance_summary}",
        "g4_valuation_crowding": (
            "只作为观察：估值、涨幅、换手和拥挤度必须在 SQLite daily_action_plans 中再次约束；高位放量滞涨或热榜追高直接失效。"
        ),
        "g5_trade_structure": (
            "只允许等待右侧触发：必须另写买入观察计划，包含价格/指标区间、仓位上限、失效条件和禁止操作条件。"
        ),
        "g6_portfolio_risk": (
            "组合约束：同主题已有持仓时必须一进一出；不得因亏损摊平或二手信息刺激提高仓位。"
        ),
        "four_factor_summary": (
            "行业景气、资金流向、公司业绩、市场情绪只能作为观察框架；公司证据和财务质量不过闸时不得买入。"
        ),
        "fund_or_index_alternative": (
            "若不能证明个股信息优势强于基金/ETF/指数替代，默认选择板块观察而不是新增个股仓位。"
        ),
        "position_budget": position_budget,
        "invalidation": (
            "任一 confirmed 证据被证伪、官方路线转为 route_limited/missing、SQLite daily_action_plans 未给触发条件、或 pre-trade-check 未通过。"
        ),
        "forbidden_conditions": (
            "禁止因 X/雪球/蚂蚁财富博主观点、热榜、单日大涨、未写行动计划、未过 pre-trade-check 而直接买入。"
        ),
        "status": status,
        "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "decision_reason": decision.get("reason", ""),
        "decision_next_step": decision.get("next_step", ""),
    }


def write_entry_card(
    date: str,
    card: dict[str, Any],
    root: Path = ROOT,
    account_name: str | None = None,
    db_path: Path | None = None,
    allow_legacy_markdown: bool = False,
) -> str:
    date = ensure_date(date)
    scoped_account = normalize_account_name(account_name)
    path = db_path_for(root, db_path)
    if path.exists():
        with connect(path) as conn:
            if db_has_trading_day(conn, date, scoped_account):
                mode = upsert_entry_card_db(conn, date, scoped_account, card)
                conn.commit()
                return mode

    if not allow_legacy_markdown:
        require_db_day_write(date, root, scoped_account, db_path)

    target = day_dir_for(date, root) / "output" / ENTRY_CARD_FILE
    if not target.parent.exists():
        raise HarnessError(f"Day output directory does not exist: {target.parent}; run init-day first")
    data = first_json_block(target)
    cards = data.get("entry_cards", []) if isinstance(data, dict) else []
    if not isinstance(cards, list):
        raise HarnessError(f"{ENTRY_CARD_FILE} entry_cards must be a list")
    mode = "inserted"
    card_id = str(card.get("card_id", "")).strip()
    next_cards = []
    for existing in cards:
        if isinstance(existing, dict) and str(existing.get("card_id", "")).strip() == card_id:
            next_cards.append(card)
            mode = "updated"
        else:
            next_cards.append(existing)
    if mode == "inserted":
        next_cards.append(card)
    data["entry_cards"] = next_cards
    write_json_block(target, data)
    return mode


def entry_card_draft(
    date: str,
    agenda_id: str = "",
    symbol: str = "",
    root: Path = ROOT,
    go_root: Path = DEFAULT_GO_ROOT,
    write: bool = False,
    account_name: str | None = None,
    db_path: Path | None = None,
    allow_legacy_markdown: bool = False,
) -> dict[str, Any]:
    date = ensure_date(date)
    decision = research_decision(
        date,
        agenda_id=agenda_id,
        symbol=symbol,
        root=root,
        go_root=go_root,
        account_name=account_name,
        db_path=db_path,
        allow_legacy_markdown=allow_legacy_markdown,
    )
    source_lead_ids = source_lead_ids_for_agenda(
        date,
        decision["agenda_item"],
        root,
        account_name=account_name,
        db_path=db_path,
        allow_legacy_markdown=allow_legacy_markdown,
    )
    card = build_entry_card_from_decision(date, decision, source_lead_ids)
    scoped_account = normalize_account_name(account_name)
    target = (
        f"sqlite:entry_cards:{date}:{scoped_account}"
        if db_day_write_available(date, root, scoped_account, db_path)
        else (
            str(day_dir_for(date, root) / "output" / ENTRY_CARD_FILE)
            if allow_legacy_markdown
            else f"sqlite:entry_cards:{date}:{scoped_account} (requires init-db-day)"
        )
    )
    mode = "preview"
    if write:
        mode = write_entry_card(
            date,
            card,
            root,
            account_name=account_name,
            db_path=db_path,
            allow_legacy_markdown=allow_legacy_markdown,
        )
    return {
        "date": date,
        "mode": mode,
        "write_back_target": target,
        "card": card,
        "decision": decision,
        "write_rule": "写入建仓卡不等于可以买；新增买入仍必须进入 SQLite daily_action_plans，并通过 pre-trade-check。",
    }


def select_entry_card_for_plan(
    date: str,
    card_id: str = "",
    symbol: str = "",
    root: Path = ROOT,
    account_name: str | None = None,
    db_path: Path | None = None,
    allow_legacy_markdown: bool = False,
) -> dict[str, Any]:
    cards_data = load_day_output_json_db_first(date, ENTRY_CARD_FILE, root, account_name, db_path, allow_legacy_markdown)
    cards = [
        item for item in cards_data.get("entry_cards", []) or []
        if isinstance(item, dict)
    ]
    card_id = str(card_id or "").strip()
    symbol = normalize_symbol(symbol)
    if card_id:
        for card in cards:
            if str(card.get("card_id", "")).strip() == card_id:
                return card
        raise HarnessError(f"Entry card not found: {card_id}")
    matched = [
        card for card in cards
        if symbol and normalize_symbol(card.get("symbol")) == symbol
    ]
    if not matched:
        label = symbol or "<first approved>"
        matched = [card for card in cards if card.get("status") == "approved_observation"]
        if not matched:
            raise HarnessError(f"Entry card not found: {label}")
    approved = [card for card in matched if card.get("status") == "approved_observation"]
    return approved[0] if approved else matched[0]


def research_check_from_entry_card(card: dict[str, Any]) -> dict[str, Any]:
    approved = card.get("status") == "approved_observation"
    return {
        "sector": str(card.get("g1_chain_position") or card.get("name") or "建仓卡来源").strip(),
        "sector_source_type": "go_report",
        "research_status": "verified" if approved else "route_limited",
        "sector_confidence": "medium" if approved else "low",
        "sources": [{
            "title": f"建仓卡 {card.get('card_id', '')}",
            "path_or_url": "sqlite:daily_action_plans -> sqlite:entry_cards",
            "checked_at": datetime.now().astimezone().isoformat(timespec="seconds"),
            "key_finding": str(card.get("thesis") or "建仓卡未给出完整论点。").strip(),
        }],
        "unresolved_gaps": (
            ["无未解决的板块归类缺口；交易触发仍需按 SQLite daily_action_plans 和 pre-trade-check 执行。"]
            if approved
            else ["建仓卡尚未 approved_observation"]
        ),
    }


def build_action_plan_from_entry_card(card: dict[str, Any]) -> dict[str, Any]:
    approved = card.get("status") == "approved_observation"
    action = "买入观察" if approved else "等待补证据"
    card_id = str(card.get("card_id", "")).strip()
    source_lead_ids = list_strings(card.get("source_lead_ids"))
    name = str(card.get("name", "") or "").strip()
    symbol = str(card.get("symbol", "") or "").strip()
    trigger_condition = (
        "待盘前填写：必须补成具体市场触发，例如回踩支撑后放量站回分时均价线；未填写前禁止执行。"
        if approved
        else "证据或建仓卡未过闸，默认等待补证据。"
    )
    price_range = (
        "待填写具体价格/指标区间；未填写前 position_limit 视为0。"
        if approved
        else "无买入区间。"
    )
    position_limit = (
        f"草稿占位：不得超过建仓卡预算（{card.get('position_budget', '')}）；未补具体触发前为0。"
        if approved
        else "0。"
    )
    invalidation = (
        f"草稿失效：{card.get('invalidation', '')}；或触发条件未在盘前补实。"
        if approved
        else str(card.get("invalidation") or "证据未闭环。")
    )
    forbidden = (
        f"{card.get('forbidden_conditions', '')}；禁止在本草稿未补具体触发、未重新通过 validate-db-day 和 pre-trade-check 前买入。"
        if approved
        else "禁止新增买入；只能继续补证据或降级。"
    )
    return {
        "symbol": symbol,
        "name": name,
        "action": action,
        "trigger_condition": trigger_condition,
        "price_or_indicator_range": price_range,
        "position_limit": position_limit,
        "base_position_protection": "不动用底仓保护；无既有可用股时不得做T；新增买入前必须再次检查组合暴露。",
        "invalidation": invalidation,
        "forbidden_conditions": forbidden,
        "evidence_gap": (
            "行动计划草稿缺具体触发、价格/指标区间和盘中确认；补齐前不能执行。"
            if approved
            else "建仓卡或证据未过闸。"
        ),
        "priority": "P1" if approved else "P3",
        "risk_level": "medium" if approved else "high",
        "status": "draft_requires_manual_trigger" if approved else "blocked_by_card_status",
        "execution_status": "draft_requires_manual_trigger" if approved else "blocked_by_card_status",
        "source_lead_ids": source_lead_ids,
        "entry_card_id": card_id if approved else "",
        "logic_summary": (
            f"{name or symbol} 已有 approved_observation 建仓卡，但交易层仍缺具体盘前触发；本计划只生成观察草稿。"
            if approved
            else f"{name or symbol} 建仓卡状态为 {card.get('status', '')}，不能转买入观察。"
        ),
        "reason_category": "标的逻辑" if approved else "证据不足",
        "tomorrow_watch": "盘前补具体触发价/指标、成交量、分时均价线、板块强度和组合仓位；补不齐则不操作。",
        "research_check": research_check_from_entry_card(card),
        "trade_nodes": [],
        "decision_points": [{
            "factor": "计划是否补成可执行",
            "watch": "trigger_condition、price_or_indicator_range、position_limit 是否不再是草稿/占位。",
            "if_yes": "重新运行 validate-db-day 和 pre-trade-check。",
            "if_no": "保持不操作。",
            "action": f"未返回 {PRE_TRADE_PLAN_READY_DECISION} 时计划尚未齐备；返回后仍需等待触发和独立风控。",
        }],
        "execution_steps": [
            "先补具体触发条件和价格/指标区间。",
            "再运行 validate-db-day。",
            "盘中只在触发条件出现后运行 pre-trade-check。",
            f"pre-trade-check 未返回 {PRE_TRADE_PLAN_READY_DECISION} 时计划尚未齐备；返回后也不能视为交易许可。",
        ],
    }


def write_action_plan(
    date: str,
    plan: dict[str, Any],
    root: Path = ROOT,
    account_name: str | None = None,
    db_path: Path | None = None,
    allow_legacy_markdown: bool = False,
) -> str:
    date = ensure_date(date)
    scoped_account = normalize_account_name(account_name)
    path = db_path_for(root, db_path)
    if path.exists():
        with connect(path) as conn:
            if db_has_trading_day(conn, date, scoped_account):
                mode = upsert_action_plan_db(conn, date, scoped_account, plan)
                conn.commit()
                return mode

    if not allow_legacy_markdown:
        require_db_day_write(date, root, scoped_account, db_path)

    target = day_dir_for(date, root) / "output" / "40_明日操作计划.md"
    if not target.parent.exists():
        raise HarnessError(f"Day output directory does not exist: {target.parent}; run init-day first")
    data = first_json_block(target)
    plans = data.get("daily_action_plans", []) if isinstance(data, dict) else []
    if not isinstance(plans, list):
        raise HarnessError("40_明日操作计划.md daily_action_plans must be a list")
    mode = "inserted"
    next_plans = []
    plan_card_id = str(plan.get("entry_card_id", "")).strip()
    plan_symbol = normalize_symbol(plan.get("symbol"))
    for existing in plans:
        same_card = plan_card_id and str(existing.get("entry_card_id", "")).strip() == plan_card_id if isinstance(existing, dict) else False
        same_wait = (
            not plan_card_id
            and isinstance(existing, dict)
            and normalize_symbol(existing.get("symbol")) == plan_symbol
            and existing.get("action") == plan.get("action")
        )
        if same_card or same_wait:
            next_plans.append(plan)
            mode = "updated"
        else:
            next_plans.append(existing)
    if mode == "inserted":
        next_plans.append(plan)
    data["daily_action_plans"] = next_plans
    write_json_block(target, data)
    return mode


def action_plan_draft(
    date: str,
    card_id: str = "",
    symbol: str = "",
    root: Path = ROOT,
    write: bool = False,
    account_name: str | None = None,
    db_path: Path | None = None,
    allow_legacy_markdown: bool = False,
) -> dict[str, Any]:
    date = ensure_date(date)
    card = select_entry_card_for_plan(
        date,
        card_id=card_id,
        symbol=symbol,
        root=root,
        account_name=account_name,
        db_path=db_path,
        allow_legacy_markdown=allow_legacy_markdown,
    )
    plan = build_action_plan_from_entry_card(card)
    scoped_account = normalize_account_name(account_name)
    target = (
        f"sqlite:daily_action_plans:{date}:{scoped_account}"
        if db_day_write_available(date, root, scoped_account, db_path)
        else (
            str(day_dir_for(date, root) / "output" / "40_明日操作计划.md")
            if allow_legacy_markdown
            else f"sqlite:daily_action_plans:{date}:{scoped_account} (requires init-db-day)"
        )
    )
    mode = "preview"
    if write:
        mode = write_action_plan(
            date,
            plan,
            root,
            account_name=account_name,
            db_path=db_path,
            allow_legacy_markdown=allow_legacy_markdown,
        )
    execution_issues = action_plan_execution_issues(plan) if plan.get("action") == "买入观察" else []
    return {
        "date": date,
        "mode": mode,
        "write_back_target": target,
        "plan": plan,
        "execution_issues": execution_issues,
        "write_rule": "这是买入观察草稿，不是交易许可；补齐具体触发并通过 validate-db-day/pre-trade-check 前不能买入。",
    }


def reject_placeholder_value(field: str, value: str) -> None:
    text = str(value or "").strip()
    if not text:
        raise HarnessError(f"{field} is required")
    if any(token in text for token in PLAN_DRAFT_TOKENS):
        raise HarnessError(f"{field} still looks like a draft placeholder")


def existing_action_plan_for_card(
    date: str,
    card_id: str,
    root: Path = ROOT,
    account_name: str | None = None,
    db_path: Path | None = None,
    allow_legacy_markdown: bool = False,
) -> dict[str, Any] | None:
    data = load_day_output_json_db_first(date, "40_明日操作计划.md", root, account_name, db_path, allow_legacy_markdown)
    for item in data.get("daily_action_plans", []) or []:
        if isinstance(item, dict) and str(item.get("entry_card_id", "")).strip() == card_id:
            return item
    return None


def complete_action_plan(
    date: str,
    card_id: str,
    trigger_condition: str,
    price_or_indicator_range: str,
    position_limit: str,
    invalidation: str,
    forbidden_conditions: str,
    root: Path = ROOT,
    base_position_protection: str = "不动用底仓；新增买入不影响既有风控线。",
    evidence_gap: str = "无新增证据缺口；若盘中出现新证据冲突则立即停止。",
    tomorrow_watch: str = "",
    status: str = "waiting",
    execution_status: str = "waiting",
    go_root: Path = DEFAULT_GO_ROOT,
    account_name: str | None = None,
    db_path: Path | None = None,
    allow_legacy_markdown: bool = False,
) -> dict[str, Any]:
    date = ensure_date(date)
    card = select_entry_card_for_plan(
        date,
        card_id=card_id,
        root=root,
        account_name=account_name,
        db_path=db_path,
        allow_legacy_markdown=allow_legacy_markdown,
    )
    if card.get("status") != "approved_observation":
        raise HarnessError("Only approved_observation entry cards can be completed into a buy observation plan")
    evidence_gate = approved_card_evidence_gate(
        date,
        card,
        root,
        go_root,
        account_name=account_name,
        db_path=db_path,
        allow_legacy_markdown=allow_legacy_markdown,
    )
    if evidence_gate["status"] != "passed":
        messages = [
            str(item.get("message") or item.get("issue") or "")
            for item in evidence_gate.get("issues", [])
            if isinstance(item, dict)
        ]
        raise HarnessError("approved entry card evidence recheck failed: " + "; ".join(messages))
    for field, value in (
        ("trigger_condition", trigger_condition),
        ("price_or_indicator_range", price_or_indicator_range),
        ("position_limit", position_limit),
        ("invalidation", invalidation),
        ("forbidden_conditions", forbidden_conditions),
        ("base_position_protection", base_position_protection),
        ("evidence_gap", evidence_gap),
    ):
        reject_placeholder_value(field, value)

    card_id = str(card.get("card_id", "")).strip()
    plan = existing_action_plan_for_card(
        date,
        card_id,
        root,
        account_name=account_name,
        db_path=db_path,
        allow_legacy_markdown=allow_legacy_markdown,
    ) or build_action_plan_from_entry_card(card)
    plan.update({
        "action": "买入观察",
        "trigger_condition": str(trigger_condition).strip(),
        "price_or_indicator_range": str(price_or_indicator_range).strip(),
        "position_limit": str(position_limit).strip(),
        "base_position_protection": str(base_position_protection).strip(),
        "invalidation": str(invalidation).strip(),
        "forbidden_conditions": str(forbidden_conditions).strip(),
        "evidence_gap": str(evidence_gap).strip(),
        "status": str(status or "waiting").strip(),
        "execution_status": str(execution_status or "waiting").strip(),
        "entry_card_id": card_id,
        "source_lead_ids": list_strings(card.get("source_lead_ids")),
        "logic_summary": (
            f"{card.get('name') or card.get('symbol')} 的 pre-trade-check 最多返回 {PRE_TRADE_PLAN_READY_DECISION}，"
            "只表示静态计划齐备；盘中触发和独立风险检查仍未通过；"
            f"建仓卡逻辑：{card.get('thesis', '')}"
        ),
        "tomorrow_watch": str(tomorrow_watch or "观察触发条件、板块强度、成交量、分时均价线和组合仓位是否同时满足。").strip(),
        "decision_points": [{
            "factor": "盘中触发是否出现",
            "watch": str(trigger_condition).strip(),
            "if_yes": f"记录触发事实；{PRE_TRADE_PLAN_READY_DECISION} 仍只证明静态计划齐备，继续独立核验账户、组合风险和 T+1。",
            "if_no": "不操作。",
            "action": "等待触发，不追高。",
        }],
        "execution_steps": [
            "盘前确认本计划已通过 validate-db-day。",
            f"运行 pre-trade-check，确认静态计划是否达到 {PRE_TRADE_PLAN_READY_DECISION}。",
            "盘中继续观察 trigger_condition 是否真实出现。",
            "触发后另行核验最新账户、组合风险和 T+1/可用数量，再由人工决定。",
        ],
    })
    issues = action_plan_execution_issues(plan)
    if issues:
        raise HarnessError("completed action plan is still non-executable: " + ", ".join(issues))
    mode = write_action_plan(
        date,
        plan,
        root,
        account_name=account_name,
        db_path=db_path,
        allow_legacy_markdown=allow_legacy_markdown,
    )
    check = pre_trade_check(
        date,
        str(card.get("symbol", "")),
        "买入",
        root,
        go_root,
        account_name=account_name,
        db_path=db_path,
        allow_legacy_markdown=allow_legacy_markdown,
    )
    return {
        "date": date,
        "mode": mode,
        "write_back_target": (
            f"sqlite:daily_action_plans:{date}:{normalize_account_name(account_name)}"
            if db_day_write_available(date, root, account_name, db_path)
            else (
                str(day_dir_for(date, root) / "output" / "40_明日操作计划.md")
                if allow_legacy_markdown
                else f"sqlite:daily_action_plans:{date}:{normalize_account_name(account_name)} (requires init-db-day)"
            )
        ),
        "plan": plan,
        "entry_card_evidence_gate": evidence_gate,
        "pre_trade_check": check,
        "write_rule": "计划补实只表示本地闸门可检查；盘中仍必须等触发条件出现，且不能自动下单。",
    }


def cli_command(command: str, *args: tuple[str, Any]) -> str:
    parts = ["python3", "tools/a_stock_harness.py", command]
    for key, value in args:
        if value is None or value is False:
            continue
        parts.append("--" + key.replace("_", "-"))
        if value is not True:
            parts.append(str(value))
    return " ".join(shlex.quote(part) for part in parts)


def summarize_entry_card(card: dict[str, Any]) -> dict[str, Any]:
    return {
        "card_id": str(card.get("card_id", "")).strip(),
        "agenda_id": str(card.get("agenda_id", "")).strip(),
        "symbol": normalize_symbol(card.get("symbol")),
        "name": str(card.get("name", "")).strip(),
        "status": str(card.get("status", "")).strip(),
        "source_lead_ids": list_strings(card.get("source_lead_ids")),
        "position_budget": str(card.get("position_budget", "")).strip(),
        "forbidden_conditions": str(card.get("forbidden_conditions", "")).strip(),
    }


def summarize_action_plan(plan: dict[str, Any]) -> dict[str, Any]:
    return {
        "symbol": normalize_symbol(plan.get("symbol")),
        "name": str(plan.get("name", "")).strip(),
        "action": str(plan.get("action", "")).strip(),
        "entry_card_id": str(plan.get("entry_card_id", "")).strip(),
        "status": str(plan.get("status", "")).strip(),
        "execution_status": str(plan.get("execution_status", "")).strip(),
        "execution_issues": action_plan_execution_issues(plan) if plan.get("action") == "买入观察" else [],
        "trigger_condition": str(plan.get("trigger_condition", "")).strip(),
        "price_or_indicator_range": str(plan.get("price_or_indicator_range", "")).strip(),
        "position_limit": str(plan.get("position_limit", "")).strip(),
    }


def first_evidence_blocker(decision: dict[str, Any]) -> dict[str, Any]:
    for gate_name in ("official_refresh_gate", "source_freshness_gate"):
        gate = decision.get(gate_name, {})
        issues = gate.get("issues", []) if isinstance(gate, dict) else []
        if issues:
            issue = dict(issues[0])
            issue["gate"] = gate_name
            return issue
    for item in decision.get("evaluated_evidence", []) or []:
        if isinstance(item, dict) and item.get("status") != "confirmed":
            return {
                "gate": "evidence_results",
                "evidence_id": item.get("evidence_id", ""),
                "status": item.get("status", ""),
                "evidence": item.get("evidence", ""),
                "message": "该证据尚未 confirmed。",
            }
    return {}


def matching_entry_cards(
    date: str,
    symbol: str = "",
    card_id: str = "",
    root: Path = ROOT,
    account_name: str | None = None,
    db_path: Path | None = None,
    allow_legacy_markdown: bool = False,
) -> list[dict[str, Any]]:
    data = load_day_output_json_db_first(date, ENTRY_CARD_FILE, root, account_name, db_path, allow_legacy_markdown)
    cards = [item for item in data.get("entry_cards", []) or [] if isinstance(item, dict)]
    card_id = str(card_id or "").strip()
    symbol = normalize_symbol(symbol)
    result = []
    for card in cards:
        if card_id and str(card.get("card_id", "")).strip() != card_id:
            continue
        if symbol and normalize_symbol(card.get("symbol")) != symbol:
            continue
        result.append(card)
    return result


def daily_readiness(
    date: str,
    agenda_id: str = "",
    symbol: str = "",
    card_id: str = "",
    action: str = "买入",
    root: Path = ROOT,
    go_root: Path = DEFAULT_GO_ROOT,
    account_name: str | None = None,
    db_path: Path | None = None,
    allow_legacy_markdown: bool = False,
) -> dict[str, Any]:
    date = ensure_date(date)
    agenda_id = str(agenda_id or "").strip()
    symbol = normalize_symbol(symbol)
    card_id = str(card_id or "").strip()
    action = str(action or "买入").strip()
    scoped_account = normalize_account_name(account_name)
    account_arg = ("account", scoped_account)

    selected_card = None
    card_matches = matching_entry_cards(
        date,
        symbol=symbol,
        card_id=card_id,
        root=root,
        account_name=account_name,
        db_path=db_path,
        allow_legacy_markdown=allow_legacy_markdown,
    )
    if card_matches:
        approved = [card for card in card_matches if card.get("status") == "approved_observation"]
        selected_card = approved[0] if approved else card_matches[0]
        if not symbol:
            symbol = normalize_symbol(selected_card.get("symbol"))

    agenda = research_agenda(
        date,
        root,
        limit=50,
        account_name=account_name,
        db_path=db_path,
        allow_legacy_markdown=allow_legacy_markdown,
    )
    agenda_items = agenda.get("agenda_items", []) or []
    selected_agenda = None
    for item in agenda_items:
        if agenda_id and item.get("agenda_id") == agenda_id:
            selected_agenda = item
            break
        if symbol and normalize_symbol(item.get("symbol")) == symbol:
            selected_agenda = item
            break
    if selected_agenda is None and agenda_items and not agenda_id and not symbol:
        selected_agenda = agenda_items[0]
    if selected_agenda:
        agenda_id = str(selected_agenda.get("agenda_id", "")).strip()
        if not symbol:
            symbol = normalize_symbol(selected_agenda.get("symbol"))

    stages: list[dict[str, Any]] = [{
        "name": "research_agenda",
        "status": "ready" if selected_agenda else "empty",
        "candidate_count": agenda.get("candidate_count", 0),
        "selected_agenda_id": agenda_id,
    }]
    packet: dict[str, Any] | None = None
    decision: dict[str, Any] | None = None
    entry_preview: dict[str, Any] | None = None
    if selected_agenda:
        packet = research_packet(
            date,
            agenda_id=agenda_id,
            root=root,
            account_name=account_name,
            db_path=db_path,
            allow_legacy_markdown=allow_legacy_markdown,
        )
        stages.append({
            "name": "research_packet",
            "status": "ready",
            "evidence_count": len(packet.get("evidence_checklist", [])),
            "official_refresh_task_count": len(packet.get("official_refresh_tasks", [])),
        })
        decision = research_decision(
            date,
            agenda_id=agenda_id,
            root=root,
            go_root=go_root,
            account_name=account_name,
            db_path=db_path,
            allow_legacy_markdown=allow_legacy_markdown,
        )
        stages.append({
            "name": "research_decision",
            "status": decision.get("decision", ""),
            "counts": decision.get("counts", {}),
        })
        entry_preview = entry_card_draft(
            date,
            agenda_id=agenda_id,
            root=root,
            go_root=go_root,
            account_name=account_name,
            db_path=db_path,
            allow_legacy_markdown=allow_legacy_markdown,
        )
        stages.append({
            "name": "entry_card_draft_preview",
            "status": entry_preview["card"].get("status", ""),
            "mode": "preview",
        })

    if not card_matches and symbol:
        card_matches = matching_entry_cards(
            date,
            symbol=symbol,
            root=root,
            account_name=account_name,
            db_path=db_path,
            allow_legacy_markdown=allow_legacy_markdown,
        )
        if card_matches and selected_card is None:
            approved = [card for card in card_matches if card.get("status") == "approved_observation"]
            selected_card = approved[0] if approved else card_matches[0]
    card_summaries = [summarize_entry_card(card) for card in card_matches]
    stages.append({
        "name": "entry_cards",
        "status": "approved_found" if any(card.get("status") == "approved_observation" for card in card_matches) else "not_approved",
        "matched_count": len(card_matches),
    })

    action_plan_preview: dict[str, Any] | None = None
    if selected_card:
        try:
            action_plan_preview = action_plan_draft(
                date,
                card_id=str(selected_card.get("card_id", "")),
                root=root,
                account_name=account_name,
                db_path=db_path,
                allow_legacy_markdown=allow_legacy_markdown,
            )
            stages.append({
                "name": "action_plan_draft_preview",
                "status": action_plan_preview["plan"].get("status", ""),
                "action": action_plan_preview["plan"].get("action", ""),
                "execution_issues": action_plan_preview.get("execution_issues", []),
            })
        except HarnessError as exc:
            stages.append({
                "name": "action_plan_draft_preview",
                "status": "error",
                "error": str(exc),
            })

    plans_data = load_day_output_json_db_first(date, "40_明日操作计划.md", root, account_name, db_path, allow_legacy_markdown)
    plans = [
        item for item in plans_data.get("daily_action_plans", []) or []
        if isinstance(item, dict) and (not symbol or normalize_symbol(item.get("symbol")) == symbol)
    ]
    plan_summaries = [summarize_action_plan(plan) for plan in plans]
    stages.append({
        "name": "current_action_plans",
        "status": "ready" if plans else "missing",
        "matched_count": len(plans),
    })

    pre_trade: dict[str, Any] | None = None
    if symbol:
        pre_trade = pre_trade_check(
            date,
            symbol,
            action,
            root,
            go_root,
            account_name=account_name,
            db_path=db_path,
            allow_legacy_markdown=allow_legacy_markdown,
        )
        stages.append({
            "name": "pre_trade_check",
            "status": pre_trade.get("decision", ""),
            "reason": pre_trade.get("reason", ""),
        })

    forbidden_shortcuts = [
        "不能用 X/雪球/蚂蚁财富博主结论替代公告、财报或可回溯来源。",
        "不能用单日上涨、逼近涨停、主力净流入单独升级为买入观察。",
        f"不能把 pre-trade-check={PRE_TRADE_PLAN_READY_DECISION} 当成交易许可；它不核验实时触发、账户新鲜度、组合风险或 T+1。",
    ]
    if packet:
        forbidden_shortcuts = list_strings(packet.get("forbidden_shortcuts")) + forbidden_shortcuts

    final_state = "blocked_no_research_item"
    current_blocker = "没有选中的主动研究项；默认等待，不为了交易临时找题材。"
    next_command = cli_command("research-agenda", ("date", date), account_arg)

    if decision and decision.get("decision") in {"blocked", "waiting_evidence"}:
        blocker = first_evidence_blocker(decision)
        final_state = str(decision.get("decision"))
        current_blocker = str(decision.get("reason", ""))
        evidence_id = str(blocker.get("evidence_id", "") or "").strip()
        if blocker.get("gate") == "official_refresh_gate":
            next_command = cli_command("official-refresh-sheet", ("date", date), ("agenda_id", agenda_id), account_arg)
        elif evidence_id:
            next_command = cli_command(
                "record-evidence",
                ("date", date),
                ("agenda_id", agenda_id),
                account_arg,
                ("evidence_id", evidence_id),
                ("status", "confirmed"),
                ("source_title", "<真实来源标题>"),
                ("source_path_or_url", "<公告或可复核URL/路径>"),
                ("key_finding", "<这条证据确认了什么>"),
                ("impact", "<如何影响建仓卡判定>"),
            )
        else:
            next_command = cli_command("research-decision", ("date", date), ("agenda_id", agenda_id))
    elif decision and decision.get("decision") == "rejected":
        final_state = "rejected"
        current_blocker = str(decision.get("reason", "证据被证伪或不足。"))
        next_command = cli_command("entry-card-draft", ("date", date), ("agenda_id", agenda_id), account_arg, ("write", True))
    elif decision and decision.get("decision") == "ready_for_card" and not any(
        card.get("status") == "approved_observation" for card in card_matches
    ):
        final_state = "ready_for_entry_card"
        current_blocker = "证据已过闸，但还没有写入 approved_observation 建仓卡。"
        next_command = cli_command("entry-card-draft", ("date", date), ("agenda_id", agenda_id), account_arg, ("write", True))
    elif pre_trade and pre_trade.get("decision") == "blocked":
        final_state = "blocked_by_pre_trade_check"
        current_blocker = str(pre_trade.get("reason", "pre-trade-check 未通过。"))
        reason = current_blocker
        selected_card_id = str((selected_card or {}).get("card_id", "")).strip()
        if "没有当日买入观察计划" in reason and selected_card_id:
            next_command = cli_command("action-plan-draft", ("date", date), ("card_id", selected_card_id), account_arg, ("write", True))
        elif "草稿/占位" in reason and selected_card_id:
            next_command = cli_command(
                "complete-action-plan",
                ("date", date),
                ("card_id", selected_card_id),
                account_arg,
                ("trigger_condition", "<具体盘中触发条件>"),
                ("price_or_indicator_range", "<具体价格或指标区间>"),
                ("position_limit", "<仓位上限>"),
                ("invalidation", "<失效条件>"),
                ("forbidden_conditions", "<禁止操作条件>"),
            )
        elif agenda_id:
            next_command = cli_command("research-decision", ("date", date), ("agenda_id", agenda_id), account_arg)
        else:
            next_command = cli_command("research-agenda", ("date", date), account_arg)
    elif pre_trade and pre_trade.get("decision") == PRE_TRADE_PLAN_READY_DECISION:
        final_state = "plan_ready_wait_trigger"
        current_blocker = "静态计划已齐备，但盘中触发、账户新鲜度、组合风险和 T+1/可用数量均未由本检查核验。"
        next_command = cli_command("pre-trade-check", ("date", date), ("symbol", symbol), ("action", action), account_arg)

    readiness_result = {
        "date": date,
        "input": {
            "agenda_id": agenda_id,
            "symbol": symbol,
            "card_id": card_id,
            "action": action,
            "account_name": scoped_account,
        },
        "final_state": final_state,
        "current_blocker": current_blocker,
        "next_command": next_command,
        "stages": stages,
        "selected_agenda_item": selected_agenda or {},
        "evidence_blocker": first_evidence_blocker(decision) if decision else {},
        "research_decision": {
            "decision": decision.get("decision", "") if decision else "",
            "reason": decision.get("reason", "") if decision else "",
            "next_step": decision.get("next_step", "") if decision else "",
            "counts": decision.get("counts", {}) if decision else {},
            "source_freshness_gate": decision.get("source_freshness_gate", {}) if decision else {},
            "official_refresh_gate": decision.get("official_refresh_gate", {}) if decision else {},
        },
        "entry_card_preview": entry_preview.get("card", {}) if entry_preview else {},
        "matched_entry_cards": card_summaries,
        "action_plan_preview": action_plan_preview.get("plan", {}) if action_plan_preview else {},
        "matched_action_plans": plan_summaries,
        "pre_trade_check": pre_trade or {},
        "trade_permission": {
            "granted": False,
            "local_gate": pre_trade.get("decision", "not_checked") if pre_trade else "not_checked",
            "live_trigger_required": True,
            "order_automation": "forbidden",
            "scope": f"pre-trade-check={PRE_TRADE_PLAN_READY_DECISION} 仅表示静态计划齐备，不确认实时触发、账户新鲜度、组合风险或 T+1；系统不自动下单。",
        },
        "trade_permission_granted": False,
        "forbidden_shortcuts": list(dict.fromkeys(forbidden_shortcuts)),
        "operator_checklist": [
            "先看 final_state 和 current_blocker，不从二手信息直接下单。",
            "按 next_command 补证据、写建仓卡或补具体计划。",
            "任何 confirmed 证据都必须有 source_title、source_path_or_url、checked_at 和 key_finding。",
            f"买入观察的静态计划准备状态只认 pre-trade-check={PRE_TRADE_PLAN_READY_DECISION}，但该状态不是交易许可。",
            "必须等待盘中触发并另行核验账户新鲜度、组合风险和 T+1/可用数量；禁止抢跑和自动下单。",
        ],
    }
    return sanitize_operational_research_only_output(readiness_result)


def position_brief(item: dict[str, Any]) -> dict[str, Any]:
    return {
        "symbol": normalize_symbol(item.get("symbol")),
        "name": str(item.get("name", "")).strip(),
        "quantity": item.get("quantity"),
        "market_value": item.get("market_value"),
        "pnl": item.get("pnl"),
        "pnl_ratio": item.get("pnl_ratio"),
        "holding_type": str(item.get("holding_type", "")).strip(),
    }


def top_positions_by_pnl(positions: list[dict[str, Any]], reverse: bool) -> list[dict[str, Any]]:
    ranked = sorted(
        [item for item in positions if as_number(item.get("pnl_ratio")) is not None],
        key=lambda item: as_number(item.get("pnl_ratio")) or 0,
        reverse=reverse,
    )
    return [position_brief(item) for item in ranked[:5]]


def theme_exposure(calibration_positions: list[dict[str, Any]]) -> list[dict[str, Any]]:
    buckets: dict[str, dict[str, Any]] = {}
    for item in calibration_positions:
        if not isinstance(item, dict):
            continue
        sector = str(item.get("calibrated_sector", "") or "未校准").strip()
        key = sector.split("/")[0].split("／")[0] if sector else "未校准"
        bucket = buckets.setdefault(key, {"theme": key, "symbols": [], "count": 0})
        bucket["count"] += 1
        bucket["symbols"].append({
            "symbol": normalize_symbol(item.get("symbol")),
            "name": str(item.get("name", "")).strip(),
            "strategy_bucket": str(item.get("strategy_bucket", "")).strip(),
            "confidence": str(item.get("confidence", "")).strip(),
        })
    return sorted(buckets.values(), key=lambda item: (-int(item["count"]), str(item["theme"])))


def rotation_signal_summary(rotation: dict[str, Any]) -> dict[str, Any]:
    signal = rotation.get("latest_signal") or {}
    if not signal:
        return {
            "status": "missing",
            "state": "",
            "headline": "未找到当日中美科技轮动采样。",
            "next_command": "python3 tools/a_stock_harness.py tech-rotation-once --date <DATE> --dry-run",
        }
    groups = (signal.get("fields_json") or {}).get("groups", {})
    return {
        "status": "ready",
        "captured_at": signal.get("captured_at", ""),
        "state": signal.get("state", ""),
        "headline": signal.get("headline", ""),
        "action_bias": signal.get("action_bias", ""),
        "scores": {
            "a_share_high_ai": signal.get("high_ai_score"),
            "a_share_low_tech": signal.get("low_tech_score"),
            "us_ai": signal.get("us_ai_score"),
            "us_low_tech": signal.get("us_low_tech_score"),
        },
        "a_share_groups": {
            "high_ai": {
                "avg_pct_change": groups.get("high_ai", {}).get("avg_pct_change"),
                "positive_ratio": groups.get("high_ai", {}).get("positive_ratio"),
                "score": groups.get("high_ai", {}).get("score"),
            },
            "low_tech": {
                "avg_pct_change": groups.get("low_tech", {}).get("avg_pct_change"),
                "positive_ratio": groups.get("low_tech", {}).get("positive_ratio"),
                "score": groups.get("low_tech", {}).get("score"),
            },
        },
        "us_groups": {
            "us_ai": {
                "avg_pct_change": groups.get("us_ai", {}).get("avg_pct_change"),
                "positive_ratio": groups.get("us_ai", {}).get("positive_ratio"),
                "score": groups.get("us_ai", {}).get("score"),
            },
            "us_low_tech": {
                "avg_pct_change": groups.get("us_low_tech", {}).get("avg_pct_change"),
                "positive_ratio": groups.get("us_low_tech", {}).get("positive_ratio"),
                "score": groups.get("us_low_tech", {}).get("score"),
            },
        },
        "observation_guide": signal.get("observation_guide_json", []),
        "loopholes": signal.get("loopholes_json", []),
    }


def market_context_draft(
    date: str,
    root: Path = ROOT,
    write: bool = False,
    run_rotation: bool = False,
    evidence_state: str = "h1_unconfirmed",
    account_name: str | None = None,
    db_path: Path | None = None,
    allow_legacy_markdown: bool = False,
) -> dict[str, Any]:
    date = ensure_date(date)
    scoped_account = normalize_account_name(account_name)
    if run_rotation:
        from tools import a_stock_rotation
        rotation_sample = a_stock_rotation.rotation_once(
            date,
            root=root,
            dry_run=True,
            send=False,
            evidence_state=evidence_state,
            market_windows_only=False,
        )
    else:
        rotation_sample = None

    from tools import a_stock_rotation
    rotation = a_stock_rotation.latest_rotation(date, root=root)
    review = load_day_output_json_db_first(
        date,
        "10_操作复盘.md",
        root,
        scoped_account,
        db_path,
        allow_legacy_markdown,
    )
    calibration = load_day_output_json_db_first(
        date,
        "50_持仓板块校准.md",
        root,
        scoped_account,
        db_path,
        allow_legacy_markdown,
    )
    plans = load_day_output_json_db_first(
        date,
        "40_明日操作计划.md",
        root,
        scoped_account,
        db_path,
        allow_legacy_markdown,
    )
    positions = [
        item for item in review.get("positions", []) or []
        if isinstance(item, dict) and as_number(item.get("quantity")) not in (None, 0)
    ]
    account = review.get("account_snapshot", {}) if isinstance(review.get("account_snapshot"), dict) else {}
    calibration_positions = [
        item for item in calibration.get("positions", []) or []
        if isinstance(item, dict)
    ]
    rotation_summary = rotation_signal_summary(rotation)
    state = str(rotation_summary.get("state", "")).strip()
    if not state:
        tomorrow_bias = "先补中美科技轮动采样，再准备明日映射；没有横向数据时默认不扩大交易。"
    elif state == "不切换":
        tomorrow_bias = "不切换战场；A股仍以科技主线观察为主，但执行上先收缩持仓、避免追高。"
    elif state == "观察切换":
        tomorrow_bias = "只观察高低切，不做一键切换；低位科技需要次日竞价和公司级证据共同确认。"
    elif state == "禁止追高":
        tomorrow_bias = "低位科技过热，明日只等回踩和证据，不追高切换。"
    elif state == "source-route limitation":
        tomorrow_bias = "行情源受限，先修复同花顺结构化同步或行情源，不根据缺失数据调整持仓。"
    else:
        tomorrow_bias = str(rotation_summary.get("action_bias", "") or "按轮动信号作为观察偏向，不直接生成交易。")

    context = {
        "date": date,
        "account_name": scoped_account,
        "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "source_files": [
            "sqlite:positions/trades/account_snapshots",
            "sqlite:daily_action_plans",
            "sqlite:position_calibrations",
            "tech_rotation_latest",
        ],
        "a_share_horizontal": {
            "position_ratio": account.get("position_ratio"),
            "active_position_count": len(positions),
            "strong_positions": top_positions_by_pnl(positions, True),
            "weak_positions": top_positions_by_pnl(positions, False),
            "theme_exposure": theme_exposure(calibration_positions),
            "rotation": rotation_summary.get("a_share_groups", {}),
        },
        "us_mapping": {
            "use": "只用于第二天 A 股映射预测，不直接生成买点。",
            "rotation": rotation_summary.get("us_groups", {}),
            "overnight_watch": rotation_summary.get("observation_guide", [])[:2],
        },
        "rotation_signal": rotation_summary,
        "tomorrow_operation_bias": tomorrow_bias,
        "current_plan_bias": [
            {
                "symbol": plan.get("symbol", ""),
                "name": plan.get("name", ""),
                "action": plan.get("action", ""),
                "priority": plan.get("priority", ""),
                "status": plan.get("status", ""),
                "forbidden_conditions": plan.get("forbidden_conditions", ""),
            }
            for plan in plans.get("daily_action_plans", []) or []
            if isinstance(plan, dict)
        ],
        "next_commands": [
            "python3 tools/a_stock_harness.py tech-rotation-once --date " + date + " --dry-run",
            "python3 tools/a_stock_harness.py market-context --date " + date + " --account " + shlex.quote(scoped_account) + " --write",
            "python3 tools/a_stock_harness.py daily-readiness --date " + date + " --account " + shlex.quote(scoped_account) + " --agenda-id A" + date.replace("-", "") + "-001",
        ],
        "run_rotation_sample": rotation_sample,
        "rule": "横向市场结论只能改变观察顺序和仓位约束；新增买入仍必须经过建仓卡、SQLite daily_action_plans 和 pre-trade-check。",
    }
    db_target = db_day_write_available(date, root, scoped_account, db_path)
    target = (
        f"sqlite:trading_days.market_context:{date}:{scoped_account}"
        if db_target
        else (
            str(day_dir_for(date, root) / "output" / "60_市场横向对比.md")
            if allow_legacy_markdown
            else f"sqlite:trading_days.market_context:{date}:{scoped_account} (requires init-db-day)"
        )
    )
    mode = "preview"
    if write:
        if db_target:
            path = db_path_for(root, db_path)
            with connect(path) as conn:
                conn.execute(
                    """
                    UPDATE trading_days
                    SET market_context = ?, updated_at = CURRENT_TIMESTAMP
                    WHERE trading_day = ? AND account_name = ?
                    """,
                    (json_text(context), date, scoped_account),
                )
        elif allow_legacy_markdown:
            file_target = day_dir_for(date, root) / "output" / "60_市场横向对比.md"
            if not file_target.exists():
                copy_template(root / "templates" / "60_市场横向对比.md", file_target)
            data = first_json_block(file_target)
            data["market_context"] = context
            write_json_block(file_target, data)
        else:
            require_db_day_write(date, root, scoped_account, db_path)
        mode = "written"
    return {
        "date": date,
        "account_name": scoped_account,
        "mode": mode,
        "write_back_target": target,
        "market_context": context,
    }


def ingest_research_report(file_path: Path, root: Path = ROOT, db_path: Path | None = None) -> dict[str, int | str]:
    path = db_path_for(root, db_path)
    if not path.exists():
        raise HarnessError(f"Database does not exist: {path}; run init-db first")
    if not file_path.exists():
        raise HarnessError(f"Research report payload does not exist: {file_path}")

    try:
        payload = json.loads(file_path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise HarnessError(f"Invalid research report JSON: {file_path} ({exc})") from exc
    if not isinstance(payload, dict):
        raise HarnessError("Research report payload must be a JSON object")

    report = payload.get("report") or {}
    if not isinstance(report, dict):
        raise HarnessError("Research report payload field 'report' must be an object")
    for field in ("report_key", "report_date", "title"):
        if not has_content(report.get(field)):
            raise HarnessError(f"Research report missing required field: report.{field}")

    report_date = ensure_date(str(report["report_date"]))
    metrics = payload.get("metrics", []) or []
    assets = payload.get("assets", []) or []
    evidence = payload.get("evidence", []) or []
    loopholes = payload.get("loopholes", []) or []
    for key, value in (("metrics", metrics), ("assets", assets), ("evidence", evidence), ("loopholes", loopholes)):
        if not isinstance(value, list):
            raise HarnessError(f"Research report payload field '{key}' must be a list")

    with connect(path) as conn:
        conn.execute(
            """
            INSERT INTO research_reports
              (report_key, report_date, title, theme, status, decision, summary,
               source_path, source_url, fields_json, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
            ON CONFLICT(report_key) DO UPDATE SET
              report_date = excluded.report_date,
              title = excluded.title,
              theme = excluded.theme,
              status = excluded.status,
              decision = excluded.decision,
              summary = excluded.summary,
              source_path = excluded.source_path,
              source_url = excluded.source_url,
              fields_json = excluded.fields_json,
              updated_at = CURRENT_TIMESTAMP
            """,
            (
                report["report_key"],
                report_date,
                report["title"],
                report.get("theme", ""),
                report.get("status", ""),
                report.get("decision", ""),
                report.get("summary", ""),
                report.get("source_path", ""),
                report.get("source_url", ""),
                json_text(report.get("fields", {})),
            ),
        )
        report_id = conn.execute(
            "SELECT id FROM research_reports WHERE report_key = ?",
            (report["report_key"],),
        ).fetchone()["id"]

        for table in (
            "research_report_metrics",
            "research_report_assets",
            "research_report_evidence",
            "research_report_loopholes",
        ):
            conn.execute(f"DELETE FROM {table} WHERE report_id = ?", (report_id,))

        for index, item in enumerate(metrics, start=1):
            if not isinstance(item, dict):
                raise HarnessError(f"metrics[{index}] must be an object")
            conn.execute(
                """
                INSERT INTO research_report_metrics
                  (report_id, metric_key, label, value, unit, sort_order, fields_json)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    report_id,
                    item.get("metric_key", f"metric_{index}"),
                    item.get("label", ""),
                    str(item.get("value", "")),
                    item.get("unit", ""),
                    int(item.get("sort_order", index)),
                    json_text(item.get("fields", {})),
                ),
            )

        for index, item in enumerate(assets, start=1):
            if not isinstance(item, dict):
                raise HarnessError(f"assets[{index}] must be an object")
            conn.execute(
                """
                INSERT INTO research_report_assets
                  (report_id, bucket, symbol, name, role, signal_status, action_state,
                   leader_label, evidence_ids_json, notes, sort_order, fields_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    report_id,
                    item.get("bucket", ""),
                    item.get("symbol", ""),
                    item.get("name", ""),
                    item.get("role", ""),
                    item.get("signal_status", ""),
                    item.get("action_state", ""),
                    item.get("leader_label", ""),
                    json_text(item.get("evidence_ids", [])),
                    item.get("notes", ""),
                    int(item.get("sort_order", index)),
                    json_text(item.get("fields", {})),
                ),
            )

        for index, item in enumerate(evidence, start=1):
            if not isinstance(item, dict):
                raise HarnessError(f"evidence[{index}] must be an object")
            conn.execute(
                """
                INSERT INTO research_report_evidence
                  (report_id, evidence_id, source_type, source_url, claim, summary,
                   confidence, limitations, tickers_json, themes_json, sort_order, fields_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    report_id,
                    item.get("evidence_id", f"EVID{index:03d}"),
                    item.get("source_type", ""),
                    item.get("source_url", ""),
                    item.get("claim", ""),
                    item.get("summary", ""),
                    item.get("confidence", ""),
                    item.get("limitations", ""),
                    json_text(item.get("tickers", [])),
                    json_text(item.get("themes", [])),
                    int(item.get("sort_order", index)),
                    json_text(item.get("fields", {})),
                ),
            )

        for index, item in enumerate(loopholes, start=1):
            if not isinstance(item, dict):
                raise HarnessError(f"loopholes[{index}] must be an object")
            conn.execute(
                """
                INSERT INTO research_report_loopholes
                  (report_id, loophole, fix_or_guardrail, status, severity,
                   sort_order, fields_json)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    report_id,
                    item.get("loophole", ""),
                    item.get("fix_or_guardrail", ""),
                    item.get("status", ""),
                    item.get("severity", ""),
                    int(item.get("sort_order", index)),
                    json_text(item.get("fields", {})),
                ),
            )
        conn.commit()

    return {
        "report_id": report_id,
        "report_key": str(report["report_key"]),
        "metrics": len(metrics),
        "assets": len(assets),
        "evidence": len(evidence),
        "loopholes": len(loopholes),
    }


def query_research_reports(root: Path = ROOT, db_path: Path | None = None) -> list[dict[str, Any]]:
    path = db_path_for(root, db_path)
    if not path.exists():
        raise HarnessError(f"Database does not exist: {path}; run init-db first")
    with connect(path) as conn:
        return rows(
            conn,
            """
            SELECT
              r.*,
              COUNT(DISTINCT a.id) AS asset_count,
              COUNT(DISTINCT e.id) AS evidence_count
            FROM research_reports r
            LEFT JOIN research_report_assets a ON a.report_id = r.id
            LEFT JOIN research_report_evidence e ON e.report_id = r.id
            GROUP BY r.id
            ORDER BY r.report_date DESC, r.id DESC
            """,
        )


def serve(host: str, port: int) -> None:
    if str(ROOT) not in sys.path:
        sys.path.insert(0, str(ROOT))
    previous_host = os.environ.get(WEB_DASHBOARD_HOST_ENV)
    previous_port = os.environ.get(WEB_DASHBOARD_PORT_ENV)
    previous_process = os.environ.get(WEB_DASHBOARD_PROCESS_ENV)
    lock: DashboardLock | None = None
    try:
        os.environ[WEB_DASHBOARD_HOST_ENV] = host
        os.environ[WEB_DASHBOARD_PORT_ENV] = str(port)
        os.environ[WEB_DASHBOARD_PROCESS_ENV] = "1"
        lock = acquire_dashboard_lock(ROOT, host=host, port=port)
        enable_wal_mode(Path(os.environ.get("A_STOCK_DB", db_path_for(ROOT))))
        try:
            import uvicorn
            from web.app import app
        except ImportError as exc:
            raise HarnessError("FastAPI dashboard dependencies are missing") from exc
        uvicorn.run(app, host=host, port=port)
    finally:
        if lock is not None:
            lock.release()
        if previous_host is None:
            os.environ.pop(WEB_DASHBOARD_HOST_ENV, None)
        else:
            os.environ[WEB_DASHBOARD_HOST_ENV] = previous_host
        if previous_port is None:
            os.environ.pop(WEB_DASHBOARD_PORT_ENV, None)
        else:
            os.environ[WEB_DASHBOARD_PORT_ENV] = previous_port
        if previous_process is None:
            os.environ.pop(WEB_DASHBOARD_PROCESS_ENV, None)
        else:
            os.environ[WEB_DASHBOARD_PROCESS_ENV] = previous_process


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="A_Stock local daily-review harness")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init-db", help="Create or update the local SQLite database")

    open_account_parser = sub.add_parser("open-account", help="Create or update a manual investment account profile")
    open_account_parser.add_argument("--name", required=True)
    open_account_parser.add_argument("--account-type", default="manual_holding_account")
    open_account_parser.add_argument("--strategy-profile", default="")
    open_account_parser.add_argument("--base-currency", default="CNY")
    open_account_parser.add_argument("--target-allocation-json", default="{}")
    open_account_parser.add_argument("--risk-policy-json", default="{}")
    open_account_parser.add_argument("--source-note", default="")
    open_account_parser.add_argument("--status", default="active", choices=sorted(INVESTMENT_ACCOUNT_STATUSES))
    open_account_parser.add_argument("--fields-json", default="{}")

    sub.add_parser("query-accounts", help="Print manual investment account profiles")

    init_db_day_parser = sub.add_parser("init-db-day", help="Create one DB-only trading day row without Markdown files")
    init_db_day_parser.add_argument("--date", required=True)
    init_db_day_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)
    init_db_day_parser.add_argument("--daily-summary", default="")
    init_db_day_parser.add_argument("--market-context", default="")
    init_db_day_parser.add_argument("--emotion-state", default="")
    init_db_day_parser.add_argument("--review-status", default="db_initialized")

    init_day_parser = sub.add_parser("init-day", help="LEGACY: create one Markdown/screenshot daily review directory")
    init_day_parser.add_argument("--date", required=True)
    init_day_parser.add_argument("--allow-legacy-markdown", action="store_true", help="Required for legacy Markdown/screenshot workflow")

    validate_parser = sub.add_parser("validate-day", help="LEGACY: validate a Markdown/screenshot daily review directory")
    validate_parser.add_argument("day_dir")
    validate_parser.add_argument("--allow-legacy-markdown", action="store_true", help="Required for legacy Markdown/screenshot workflow")

    ingest_parser = sub.add_parser("ingest-day", help="LEGACY: ingest one Markdown daily review into SQLite")
    ingest_parser.add_argument("--date", required=True)
    ingest_parser.add_argument("--account", help="Override account name; omitted reads 00_当日记录.md and defaults to 兴业")
    ingest_parser.add_argument("--schedule-monitor-target-date", help="Also create monitor rules for the next trading day")
    ingest_parser.add_argument("--allow-legacy-markdown", action="store_true", help="Required for legacy Markdown/screenshot workflow")

    ingest_db_parser = sub.add_parser("ingest-db-day", help="Ingest one DB-first JSON payload into SQLite without Markdown files")
    ingest_db_parser.add_argument("--date", required=True)
    ingest_db_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)
    ingest_db_parser.add_argument("--payload-file", required=True)
    ingest_db_parser.add_argument("--source", default="db_payload")

    validate_db_parser = sub.add_parser("validate-db-day", help="Validate a DB-first daily record without screenshot files")
    validate_db_parser.add_argument("--date", required=True)
    validate_db_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)
    validate_db_parser.add_argument("--allow-empty-positions", action="store_true")
    validate_db_parser.add_argument("--require-position-calibration", action="store_true")

    sync_ths_parser = sub.add_parser("sync-ths-watchlist", help="Sync Tonghuashun local watchlist groups directly into SQLite")
    sync_ths_parser.add_argument("--date")
    sync_ths_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)
    sync_ths_parser.add_argument("--blockstock-dir")
    sync_ths_parser.add_argument("--stockname-dir")

    sync_ths_positions_parser = sub.add_parser("sync-ths-positions", help="Sync Tonghuashun structured positions directly into SQLite")
    sync_ths_positions_parser.add_argument("--date", required=True)
    sync_ths_positions_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)
    sync_ths_positions_parser.add_argument("--payload-file", required=True)
    sync_ths_positions_parser.add_argument("--source", default="tonghuashun_local")
    sync_ths_positions_parser.add_argument("--replace-trades", action="store_true")

    sync_position_calibration_parser = sub.add_parser("sync-position-calibration", help="Sync position sector calibration directly into SQLite")
    sync_position_calibration_parser.add_argument("--date", required=True)
    sync_position_calibration_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)
    sync_position_calibration_parser.add_argument("--payload-file", required=True)
    sync_position_calibration_parser.add_argument("--source", default="position_calibration_payload")

    finalize_parser = sub.add_parser("finalize-day", help="LEGACY: validate/ingest Markdown day and schedule monitoring")
    finalize_parser.add_argument("--date", required=True)
    finalize_parser.add_argument("--next-date", required=True)
    finalize_parser.add_argument("--interval-seconds", type=int, default=60)
    finalize_parser.add_argument("--no-install-monitor-agent", dest="install_monitor_agent", action="store_false")
    finalize_parser.add_argument("--allow-legacy-markdown", action="store_true", help="Required for legacy Markdown/screenshot workflow")
    finalize_parser.set_defaults(install_monitor_agent=True)

    finalize_db_parser = sub.add_parser("finalize-db-day", help="Finalize one DB-first day without Markdown or screenshot files")
    finalize_db_parser.add_argument("--date", required=True)
    finalize_db_parser.add_argument("--next-date", required=True)
    finalize_db_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)

    query_parser = sub.add_parser("query-summary", help="Print one day summary from SQLite")
    query_parser.add_argument("--date", required=True)
    query_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)

    pre_trade_parser = sub.add_parser(
        "pre-trade-check",
        help="Check static plan readiness; this does not grant trade permission",
        description=(
            "Static-plan audit only. Exit codes: review=0, blocked=2, "
            f"{PRE_TRADE_PLAN_READY_DECISION}=3. No result grants trade permission."
        ),
    )
    pre_trade_parser.add_argument("--date", required=True)
    pre_trade_parser.add_argument("--symbol", required=True)
    pre_trade_parser.add_argument("--action", required=True, help="Manual action to check, e.g. 买入, buy, 卖出")
    pre_trade_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)

    agenda_parser = sub.add_parser("research-agenda", help="Generate today's read-only active research queue")
    agenda_parser.add_argument("--date", required=True)
    agenda_parser.add_argument("--limit", type=int, default=3)
    agenda_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)

    source_radar_parser = sub.add_parser("source-radar", help="Show local source-route freshness for active research")
    source_radar_parser.add_argument("--go-root", default=str(DEFAULT_GO_ROOT))

    strategy_mine_parser = sub.add_parser("strategy-mine", help="Run an executable market-mining strategy")
    strategy_mine_parser.add_argument("--strategy", default="mimiwftt_cycle_capital_low_absorb")
    strategy_mine_parser.add_argument("--universe", default="mainboard", choices=("mainboard", "all_a"))
    strategy_mine_parser.add_argument("--symbols", default="", help="Comma-separated symbols; uses Eastmoney ulist instead of full-market clist")
    strategy_mine_parser.add_argument("--market-limit", type=int, default=30, help="Realtime shortlist size before K-line checks")
    strategy_mine_parser.add_argument("--result-limit", type=int, default=20)
    strategy_mine_parser.add_argument("--page-size", type=int, default=100)
    strategy_mine_parser.add_argument("--max-pages", type=int, default=0, help="0 means fetch all Eastmoney pages (default)")
    strategy_mine_parser.add_argument("--sort", default="amount", choices=("amount", "pct_change", "main_net_inflow", "turnover"))
    strategy_mine_parser.add_argument("--mock-market")
    strategy_mine_parser.add_argument("--mock-kline-dir")
    strategy_mine_parser.add_argument("--write", action="store_true", help="Write latest and timestamped strategy mining report JSON")
    strategy_mine_parser.set_defaults(require_trade_grade=True)
    strategy_mine_parser.add_argument("--require-trade-grade", dest="require_trade_grade", action="store_true", help="Fail closed unless the mining run reaches trade-grade data quality (default)")
    strategy_mine_parser.add_argument("--allow-research-mode", dest="require_trade_grade", action="store_false", help="Expose research/close-grade candidates without trade-grade fail-closed")

    strategy_preflight_parser = sub.add_parser("strategy-preflight", help="Check data-source readiness for an executable market-mining strategy")
    strategy_preflight_parser.add_argument("--strategy", default="mimiwftt_cycle_capital_low_absorb")
    strategy_preflight_parser.add_argument("--universe", default="mainboard", choices=("mainboard", "all_a"))
    strategy_preflight_parser.add_argument("--symbols", default="", help="Comma-separated probe symbols; omitted uses Eastmoney market snapshot")
    strategy_preflight_parser.add_argument("--page-size", type=int, default=20)
    strategy_preflight_parser.add_argument("--sort", default="amount", choices=("amount", "pct_change", "main_net_inflow", "turnover"))

    x_sentiment_parser = sub.add_parser("x-sentiment", help="Summarize x.com Chinese A-share/US-stock discussion samples")
    x_sentiment_parser.add_argument("--input-file", help="JSON/JSONL/CSV/plain-text x.com samples copied or exported from Chrome")
    x_sentiment_parser.add_argument("--as-of", help="Window end time; defaults to now in Asia/Shanghai")
    x_sentiment_parser.add_argument("--days", type=int, default=7)
    x_sentiment_parser.add_argument("--query", action="append", default=[], help="Additional/default X search query; can be repeated")
    x_sentiment_parser.add_argument("--exclude-undated", action="store_true", help="Drop samples without created_at/captured_at")
    x_sentiment_parser.add_argument("--max-evidence", type=int, default=12)
    x_sentiment_parser.add_argument("--write", action="store_true", help="Write latest/timestamped x sentiment reports")
    x_sentiment_parser.add_argument("--ingest-report", action="store_true", help="Write and ingest the report into SQLite research_reports")
    x_sentiment_parser.add_argument("--write-dataset", action="store_true", help="Append input samples to the raw x.com dataset JSONL")
    x_sentiment_parser.add_argument("--use-dataset", action="store_true", help="Analyze the accumulated raw dataset instead of only the input file")
    x_sentiment_parser.add_argument("--dataset-file", help="Override dataset JSONL file for --use-dataset")
    x_sentiment_parser.add_argument("--target-count", type=int, default=1000, help="Collection target for metadata/progress")
    x_sentiment_parser.add_argument("--replace-dataset", action="store_true", help="Replace the raw dataset instead of appending")

    x_collect_parser = sub.add_parser("x-collect", help="Collect x.com Chinese market posts through official X API when configured")
    x_collect_parser.add_argument("--as-of", help="Window end time; defaults to now in Asia/Shanghai")
    x_collect_parser.add_argument("--days", type=int, default=7)
    x_collect_parser.add_argument("--query", action="append", default=[], help="X API recent-search query; can be repeated")
    x_collect_parser.add_argument("--target-count", type=int, default=1000)
    x_collect_parser.add_argument("--max-post-pages", type=int, default=10)
    x_collect_parser.add_argument("--max-reply-pages-per-post", type=int, default=5)
    x_collect_parser.add_argument("--no-replies", action="store_true", help="Collect seed posts only; default also fetches conversation replies")
    x_collect_parser.add_argument("--replace-dataset", action="store_true", help="Replace the raw dataset instead of appending")
    x_collect_parser.add_argument("--dry-run", action="store_true", help="Check route/token and write collection status without appending new rows")

    packet_parser = sub.add_parser("research-packet", help="Generate source routes and evidence standards for one agenda item")
    packet_parser.add_argument("--date", required=True)
    packet_parser.add_argument("--agenda-id", default="")
    packet_parser.add_argument("--symbol", default="")
    packet_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)

    official_refresh_parser = sub.add_parser("official-refresh-sheet", help="Generate write-back-ready official route refresh evidence stubs")
    official_refresh_parser.add_argument("--date", required=True)
    official_refresh_parser.add_argument("--agenda-id", default="")
    official_refresh_parser.add_argument("--symbol", default="")
    official_refresh_parser.add_argument("--default-status", default="missing", choices=("missing", "route_limited"))
    official_refresh_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)

    record_evidence_parser = sub.add_parser("record-evidence", help="Write one verified evidence result into SQLite")
    record_evidence_parser.add_argument("--date", required=True)
    record_evidence_parser.add_argument("--agenda-id", default="")
    record_evidence_parser.add_argument("--symbol", default="")
    record_evidence_parser.add_argument("--evidence-id", required=True)
    record_evidence_parser.add_argument("--status", required=True, choices=sorted(EVIDENCE_RESULT_STATUSES))
    record_evidence_parser.add_argument("--source-title", default="")
    record_evidence_parser.add_argument("--source-path-or-url", default="")
    record_evidence_parser.add_argument("--key-finding", default="")
    record_evidence_parser.add_argument("--impact", default="")
    record_evidence_parser.add_argument("--checked-at", default="")
    record_evidence_parser.add_argument("--note", default="")
    record_evidence_parser.add_argument("--attempt-route", default="")
    record_evidence_parser.add_argument("--route-error", default="")
    record_evidence_parser.add_argument("--go-root", default=str(DEFAULT_GO_ROOT))
    record_evidence_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)
    record_evidence_parser.add_argument("--allow-legacy-markdown", action="store_true", help="Allow writing old Markdown day files")

    decision_parser = sub.add_parser("research-decision", help="Evaluate evidence results against a research packet gate")
    decision_parser.add_argument("--date", required=True)
    decision_parser.add_argument("--agenda-id", default="")
    decision_parser.add_argument("--symbol", default="")
    decision_parser.add_argument("--result-file", help="JSON file with evidence_results list")
    decision_parser.add_argument("--go-root", default=str(DEFAULT_GO_ROOT))
    decision_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)

    entry_card_parser = sub.add_parser("entry-card-draft", help="Generate a gated entry-card draft from research-decision")
    entry_card_parser.add_argument("--date", required=True)
    entry_card_parser.add_argument("--agenda-id", default="")
    entry_card_parser.add_argument("--symbol", default="")
    entry_card_parser.add_argument("--go-root", default=str(DEFAULT_GO_ROOT))
    entry_card_parser.add_argument("--write", action="store_true", help="Write or update the draft in SQLite")
    entry_card_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)
    entry_card_parser.add_argument("--allow-legacy-markdown", action="store_true", help="Allow writing old Markdown day files")

    action_plan_parser = sub.add_parser("action-plan-draft", help="Generate a non-executable action-plan draft from an entry card")
    action_plan_parser.add_argument("--date", required=True)
    action_plan_parser.add_argument("--card-id", default="")
    action_plan_parser.add_argument("--symbol", default="")
    action_plan_parser.add_argument("--write", action="store_true", help="Write or update the draft in SQLite")
    action_plan_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)
    action_plan_parser.add_argument("--allow-legacy-markdown", action="store_true", help="Allow writing old Markdown day files")

    complete_plan_parser = sub.add_parser("complete-action-plan", help="Fill concrete trigger fields for a buy observation plan")
    complete_plan_parser.add_argument("--date", required=True)
    complete_plan_parser.add_argument("--card-id", required=True)
    complete_plan_parser.add_argument("--trigger-condition", required=True)
    complete_plan_parser.add_argument("--price-or-indicator-range", required=True)
    complete_plan_parser.add_argument("--position-limit", required=True)
    complete_plan_parser.add_argument("--invalidation", required=True)
    complete_plan_parser.add_argument("--forbidden-conditions", required=True)
    complete_plan_parser.add_argument("--base-position-protection", default="不动用底仓；新增买入不影响既有风控线。")
    complete_plan_parser.add_argument("--evidence-gap", default="无新增证据缺口；若盘中出现新证据冲突则立即停止。")
    complete_plan_parser.add_argument("--tomorrow-watch", default="")
    complete_plan_parser.add_argument("--status", default="waiting")
    complete_plan_parser.add_argument("--execution-status", default="waiting")
    complete_plan_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)
    complete_plan_parser.add_argument("--allow-legacy-markdown", action="store_true", help="Allow writing old Markdown day files")

    readiness_parser = sub.add_parser("daily-readiness", help="Audit the full discovery-to-trade chain for one symbol or agenda item")
    readiness_parser.add_argument("--date", required=True)
    readiness_parser.add_argument("--agenda-id", default="")
    readiness_parser.add_argument("--symbol", default="")
    readiness_parser.add_argument("--card-id", default="")
    readiness_parser.add_argument("--action", default="买入")
    readiness_parser.add_argument("--go-root", default=str(DEFAULT_GO_ROOT))
    readiness_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)

    market_context_parser = sub.add_parser("market-context", help="Build A-share horizontal context and US mapping watch for one day")
    market_context_parser.add_argument("--date", required=True)
    market_context_parser.add_argument("--write", action="store_true", help="Write market context into SQLite")
    market_context_parser.add_argument("--run-rotation", action="store_true", help="Run one dry-run tech rotation sample before building context")
    market_context_parser.add_argument(
        "--evidence-state",
        default="h1_unconfirmed",
        choices=("h1_unconfirmed", "hard_trigger_confirmed"),
    )
    market_context_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)
    market_context_parser.add_argument("--allow-legacy-markdown", action="store_true", help="Allow writing old Markdown day files")

    research_ingest_parser = sub.add_parser("ingest-research-report", help="Ingest a research report JSON payload into SQLite")
    research_ingest_parser.add_argument("--file", required=True)

    sub.add_parser("query-research-reports", help="Print research reports from SQLite")

    serve_parser = sub.add_parser("serve", help="Start the read-only local dashboard")
    serve_parser.add_argument("--host", default="127.0.0.1")
    serve_parser.add_argument("--port", type=int, default=8765)

    schedule_monitor_parser = sub.add_parser("schedule-monitor", help="Create monitor rules for a target trading day")
    schedule_monitor_parser.add_argument("--source-date", required=True)
    schedule_monitor_parser.add_argument("--target-date", required=True)
    schedule_monitor_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)
    schedule_monitor_parser.add_argument("--db-only", action="store_true", help="Write monitor_rules only; do not create target-day Markdown files")

    monitor_once_parser = sub.add_parser("monitor-once", help="Run one signal-monitoring pass")
    monitor_once_parser.add_argument("--date", required=True)
    monitor_once_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)
    monitor_once_parser.add_argument("--mock-quotes")
    monitor_once_parser.add_argument("--dry-run", action="store_true")
    monitor_once_parser.add_argument("--send-discord", action="store_true")
    monitor_once_parser.add_argument("--market-hours-only", action="store_true")

    monitor_run_parser = sub.add_parser("monitor-run", help="Run timed signal monitoring until stopped")
    monitor_run_parser.add_argument("--date", required=True)
    monitor_run_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)
    monitor_run_parser.add_argument("--interval-seconds", type=int, default=60)
    monitor_run_parser.add_argument("--until", help="Stop time in HH:MM local time")
    monitor_run_parser.add_argument("--mock-quotes")
    monitor_run_parser.add_argument("--dry-run", action="store_true")
    monitor_run_parser.add_argument("--send-discord", action="store_true")
    monitor_run_parser.add_argument("--market-hours-only", action="store_true")

    install_agent_parser = sub.add_parser("install-monitor-agent", help="Install a macOS LaunchAgent for timed monitoring")
    install_agent_parser.add_argument("--date", required=True)
    install_agent_parser.add_argument("--interval-seconds", type=int, default=60)
    install_agent_parser.add_argument("--dry-run", action="store_true")
    install_agent_parser.add_argument("--send-discord", action="store_true", default=True)
    install_agent_parser.add_argument("--no-send-discord", dest="send_discord", action="store_false")
    install_agent_parser.add_argument("--market-hours-only", action="store_true", default=True)
    install_agent_parser.add_argument("--all-day", dest="market_hours_only", action="store_false")
    install_agent_parser.add_argument("--no-load", dest="load", action="store_false")
    install_agent_parser.add_argument("--python-path")
    install_agent_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)
    install_agent_parser.set_defaults(load=True)

    uninstall_agent_parser = sub.add_parser("uninstall-monitor-agent", help="Uninstall the macOS LaunchAgent for one day")
    uninstall_agent_parser.add_argument("--date", required=True)
    uninstall_agent_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)

    status_agent_parser = sub.add_parser("monitor-agent-status", help="Show macOS LaunchAgent status for one day")
    status_agent_parser.add_argument("--date", required=True)
    status_agent_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)

    health_parser = sub.add_parser("monitor-health", help="Show monitor readiness for one trading day")
    health_parser.add_argument("--date", required=True)
    health_parser.add_argument("--account", default=DEFAULT_ACCOUNT_NAME)
    health_parser.add_argument("--test-quotes", action="store_true")

    quote_template_parser = sub.add_parser("quote-template", help="Print a live quote JSON template for one monitor day")
    quote_template_parser.add_argument("--date", required=True)

    update_quotes_parser = sub.add_parser("update-live-quotes", help="Update App Support live quotes for monitoring")
    update_quotes_parser.add_argument("--date", required=True)
    update_quotes_parser.add_argument("--quotes-file", help="JSON file with quotes; if omitted, try the network quote provider")

    test_discord_parser = sub.add_parser("test-discord", help="Send one Discord webhook test message")
    test_discord_parser.add_argument("--message", default="A_Stock Discord webhook test")

    rotation_once_parser = sub.add_parser("tech-rotation-once", help="Run one China/US technology-rotation monitoring pass")
    rotation_once_parser.add_argument("--date", required=True)
    rotation_once_parser.add_argument("--mock-quotes")
    rotation_once_parser.add_argument("--dry-run", action="store_true")
    rotation_once_parser.add_argument("--send-discord", action="store_true")
    rotation_once_parser.add_argument("--market-windows-only", action="store_true")
    rotation_once_parser.add_argument(
        "--evidence-state",
        default="h1_unconfirmed",
        choices=("h1_unconfirmed", "hard_trigger_confirmed"),
        help="Whether H1/order/company-level hard evidence is already confirmed",
    )

    rotation_run_parser = sub.add_parser("tech-rotation-run", help="Run timed China/US technology-rotation monitoring")
    rotation_run_parser.add_argument("--date", required=True)
    rotation_run_parser.add_argument("--interval-seconds", type=int, default=300)
    rotation_run_parser.add_argument("--until", help="Stop time in HH:MM local time")
    rotation_run_parser.add_argument("--mock-quotes")
    rotation_run_parser.add_argument("--dry-run", action="store_true")
    rotation_run_parser.add_argument("--send-discord", action="store_true")
    rotation_run_parser.add_argument("--market-windows-only", action="store_true")
    rotation_run_parser.add_argument(
        "--evidence-state",
        default="h1_unconfirmed",
        choices=("h1_unconfirmed", "hard_trigger_confirmed"),
    )

    rotation_health_parser = sub.add_parser("tech-rotation-health", help="Show technology-rotation monitor readiness")
    rotation_health_parser.add_argument("--date", required=True)
    rotation_health_parser.add_argument("--test-quotes", action="store_true")

    install_rotation_parser = sub.add_parser("install-rotation-agent", help="Install a macOS LaunchAgent for technology rotation monitoring")
    install_rotation_parser.add_argument("--date", required=True)
    install_rotation_parser.add_argument("--interval-seconds", type=int, default=300)
    install_rotation_parser.add_argument("--dry-run", action="store_true")
    install_rotation_parser.add_argument("--send-discord", action="store_true", default=True)
    install_rotation_parser.add_argument("--no-send-discord", dest="send_discord", action="store_false")
    install_rotation_parser.add_argument("--market-windows-only", action="store_true", default=True)
    install_rotation_parser.add_argument("--all-day", dest="market_windows_only", action="store_false")
    install_rotation_parser.add_argument(
        "--evidence-state",
        default="h1_unconfirmed",
        choices=("h1_unconfirmed", "hard_trigger_confirmed"),
    )
    install_rotation_parser.add_argument("--no-load", dest="load", action="store_false")
    install_rotation_parser.add_argument("--python-path")
    install_rotation_parser.set_defaults(load=True)

    uninstall_rotation_parser = sub.add_parser("uninstall-rotation-agent", help="Uninstall the macOS LaunchAgent for technology rotation monitoring")
    uninstall_rotation_parser.add_argument("--date", required=True)

    rotation_status_parser = sub.add_parser("rotation-agent-status", help="Show macOS LaunchAgent status for technology rotation monitoring")
    rotation_status_parser.add_argument("--date", required=True)

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        if args.command == "init-db":
            path = init_db()
            print(f"Database ready: {path}")
        elif args.command == "open-account":
            result = open_investment_account(
                args.name,
                account_type=args.account_type,
                strategy_profile=args.strategy_profile,
                base_currency=args.base_currency,
                target_allocation=json_arg(args.target_allocation_json, dict, "--target-allocation-json"),
                risk_policy=json_arg(args.risk_policy_json, dict, "--risk-policy-json"),
                source_note=args.source_note,
                status=args.status,
                fields=json_arg(args.fields_json, dict, "--fields-json"),
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "query-accounts":
            result = query_investment_accounts()
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "init-db-day":
            result = init_db_day(
                args.date,
                account_name=args.account,
                daily_summary=args.daily_summary,
                market_context=args.market_context,
                emotion_state=args.emotion_state,
                review_status=args.review_status,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "init-day":
            if not args.allow_legacy_markdown:
                raise HarnessError("init-day is the legacy Markdown/screenshot workflow; use init-db-day for v2 DB-first days, or pass --allow-legacy-markdown for old files.")
            path = init_day(args.date)
            print(f"Day ready: {path}")
        elif args.command == "validate-day":
            if not args.allow_legacy_markdown:
                raise HarnessError("validate-day is the legacy Markdown/screenshot workflow; use validate-db-day for v2 DB-first days, or pass --allow-legacy-markdown for old files.")
            issues = validate_day(Path(args.day_dir))
            if issues:
                for issue in issues:
                    print(f"ERROR: {issue}", file=sys.stderr)
                return 1
            print(f"Validation OK: {args.day_dir}")
        elif args.command == "ingest-day":
            if not args.allow_legacy_markdown:
                raise HarnessError("ingest-day is the legacy Markdown workflow; use sync-ths-positions or ingest-db-day for v2 DB-first data, or pass --allow-legacy-markdown for old files.")
            counts = ingest_day(args.date, account_name=args.account)
            result: dict[str, Any] = {"ingest": counts}
            if args.schedule_monitor_target_date:
                from tools import a_stock_monitor
                result["monitor"] = a_stock_monitor.schedule_monitor(
                    args.date,
                    args.schedule_monitor_target_date,
                    account_name=counts.get("account_name", DEFAULT_ACCOUNT_NAME),
                )
            print(json.dumps(result if args.schedule_monitor_target_date else counts, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "ingest-db-day":
            payload_path = Path(args.payload_file)
            payload = json_arg(payload_path.read_text(encoding="utf-8"), dict, "--payload-file")
            counts = ingest_db_day_payload(
                args.date,
                payload,
                account_name=args.account,
                source=args.source,
            )
            print(json.dumps(counts, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "validate-db-day":
            issues = validate_db_day(
                args.date,
                account_name=args.account,
                require_positions=not args.allow_empty_positions,
                require_position_calibration=args.require_position_calibration,
            )
            if issues:
                for issue in issues:
                    print(f"ERROR: {issue}", file=sys.stderr)
                return 1
            print(f"DB validation OK: {args.date} account={normalize_account_name(args.account)}")
        elif args.command == "sync-ths-watchlist":
            result = sync_tonghuashun_watchlist(
                date=args.date,
                account_name=args.account,
                blockstock_dir=Path(args.blockstock_dir) if args.blockstock_dir else None,
                stockname_dir=Path(args.stockname_dir) if args.stockname_dir else None,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "sync-ths-positions":
            payload_path = Path(args.payload_file)
            payload = json_arg(payload_path.read_text(encoding="utf-8"), dict, "--payload-file")
            result = sync_tonghuashun_positions(
                args.date,
                payload,
                account_name=args.account,
                source=args.source,
                replace_trades=args.replace_trades,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "sync-position-calibration":
            payload_path = Path(args.payload_file)
            payload = json_arg(payload_path.read_text(encoding="utf-8"), dict, "--payload-file")
            result = sync_position_calibrations(
                args.date,
                payload,
                account_name=args.account,
                source=args.source,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "finalize-db-day":
            result = finalize_db_day(args.date, args.next_date, account_name=args.account)
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "finalize-day":
            if not args.allow_legacy_markdown:
                raise HarnessError("finalize-day is the legacy Markdown workflow; use finalize-db-day for v2 DB-first days, or pass --allow-legacy-markdown for old files.")
            day_dir = day_dir_for(args.date)
            issues = validate_day(day_dir)
            if issues:
                for issue in issues:
                    print(f"ERROR: {issue}", file=sys.stderr)
                return 1
            counts = ingest_day(args.date)
            from tools import a_stock_monitor
            monitor_result = a_stock_monitor.schedule_monitor(
                args.date,
                args.next_date,
                account_name=counts.get("account_name", DEFAULT_ACCOUNT_NAME),
            )
            result = {"validate": "ok", "ingest": counts, "monitor": monitor_result}
            if args.install_monitor_agent:
                result["launch_agent"] = a_stock_monitor.install_launch_agent(
                    args.next_date,
                    interval_seconds=args.interval_seconds,
                    send=True,
                    dry_run=False,
                    market_hours_only=True,
                )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "query-summary":
            summary = query_summary(args.date, account_name=args.account)
            print(json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "pre-trade-check":
            result = pre_trade_check(args.date, args.symbol, args.action, account_name=args.account)
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
            return PRE_TRADE_CLI_EXIT_CODES.get(str(result.get("decision") or ""), PRE_TRADE_CLI_EXIT_CODES["blocked"])
        elif args.command == "research-agenda":
            result = research_agenda(args.date, limit=args.limit, account_name=args.account)
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "source-radar":
            result = source_radar(ROOT, Path(args.go_root))
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "strategy-mine":
            from tools import a_stock_strategy_miner
            result = a_stock_strategy_miner.mine_strategy(
                strategy=args.strategy,
                universe=args.universe,
                symbols=[item.strip() for item in args.symbols.split(",") if item.strip()] if args.symbols else None,
                market_limit=args.market_limit,
                result_limit=args.result_limit,
                page_size=args.page_size,
                max_pages=args.max_pages,
                sort=args.sort,
                mock_market=Path(args.mock_market) if args.mock_market else None,
                mock_kline_dir=Path(args.mock_kline_dir) if args.mock_kline_dir else None,
                require_trade_grade=args.require_trade_grade,
            )
            if args.write:
                result["written_reports"] = a_stock_strategy_miner.write_latest_report(result, ROOT)
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
            if args.require_trade_grade and not (result.get("trade_grade_gate") or {}).get("passed"):
                return 3
        elif args.command == "strategy-preflight":
            from tools import a_stock_strategy_miner
            result = a_stock_strategy_miner.strategy_data_preflight(
                strategy=args.strategy,
                universe=args.universe,
                symbols=[item.strip() for item in args.symbols.split(",") if item.strip()] if args.symbols else None,
                page_size=args.page_size,
                sort=args.sort,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "x-sentiment":
            from tools import x_sentiment_aggregator
            input_file = Path(args.input_file) if args.input_file else None
            input_items = x_sentiment_aggregator.load_items(input_file) if input_file else []
            dataset_write = None
            if args.write_dataset:
                dataset_write = x_sentiment_aggregator.write_dataset(
                    input_items,
                    root=ROOT,
                    source_file=input_file,
                    target_count=args.target_count,
                    append=not args.replace_dataset,
                    collection={
                        "source_method": "cli_import",
                        "source_query": "; ".join(args.query or []),
                        "fetch_status": "sample_only",
                    },
                )
            if args.use_dataset or args.write_dataset or args.dataset_file:
                analyze_items = x_sentiment_aggregator.read_dataset(
                    ROOT,
                    Path(args.dataset_file) if args.dataset_file else None,
                )
            else:
                analyze_items = input_items
            result = x_sentiment_aggregator.analyze_items(
                analyze_items,
                as_of=args.as_of,
                days=args.days,
                queries=args.query or None,
                include_undated=not args.exclude_undated,
                max_evidence=args.max_evidence,
            )
            if dataset_write:
                result["dataset_write"] = dataset_write
            if args.write or args.ingest_report:
                result["written_reports"] = x_sentiment_aggregator.write_reports(result, ROOT)
            if args.ingest_report:
                result["ingested_report"] = ingest_research_report(Path(result["written_reports"]["latest"]))
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "x-collect":
            from tools import x_api_collector
            result = x_api_collector.collect_x_api(
                root=ROOT,
                queries=args.query or None,
                as_of=args.as_of,
                days=args.days,
                target_count=args.target_count,
                include_replies=not args.no_replies,
                max_post_pages=args.max_post_pages,
                max_reply_pages_per_post=args.max_reply_pages_per_post,
                append=not args.replace_dataset,
                write_dataset=not args.dry_run,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "research-packet":
            result = research_packet(
                args.date,
                agenda_id=args.agenda_id,
                symbol=args.symbol,
                account_name=args.account,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "official-refresh-sheet":
            result = official_refresh_sheet(
                args.date,
                agenda_id=args.agenda_id,
                symbol=args.symbol,
                default_status=args.default_status,
                account_name=args.account,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "record-evidence":
            result = record_evidence_result(
                args.date,
                agenda_id=args.agenda_id,
                symbol=args.symbol,
                evidence_id=args.evidence_id,
                status=args.status,
                source_title=args.source_title,
                source_path_or_url=args.source_path_or_url,
                key_finding=args.key_finding,
                impact=args.impact,
                checked_at=args.checked_at,
                note=args.note,
                attempt_route=args.attempt_route,
                route_error=args.route_error,
                go_root=Path(args.go_root),
                account_name=args.account,
                allow_legacy_markdown=args.allow_legacy_markdown,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "research-decision":
            evidence_results = load_evidence_results(Path(args.result_file)) if args.result_file else None
            result = research_decision(
                args.date,
                agenda_id=args.agenda_id,
                symbol=args.symbol,
                evidence_results=evidence_results,
                go_root=Path(args.go_root),
                account_name=args.account,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "entry-card-draft":
            result = entry_card_draft(
                args.date,
                agenda_id=args.agenda_id,
                symbol=args.symbol,
                go_root=Path(args.go_root),
                write=args.write,
                account_name=args.account,
                allow_legacy_markdown=args.allow_legacy_markdown,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "action-plan-draft":
            result = action_plan_draft(
                args.date,
                card_id=args.card_id,
                symbol=args.symbol,
                write=args.write,
                account_name=args.account,
                allow_legacy_markdown=args.allow_legacy_markdown,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "complete-action-plan":
            result = complete_action_plan(
                args.date,
                card_id=args.card_id,
                trigger_condition=args.trigger_condition,
                price_or_indicator_range=args.price_or_indicator_range,
                position_limit=args.position_limit,
                invalidation=args.invalidation,
                forbidden_conditions=args.forbidden_conditions,
                base_position_protection=args.base_position_protection,
                evidence_gap=args.evidence_gap,
                tomorrow_watch=args.tomorrow_watch,
                status=args.status,
                execution_status=args.execution_status,
                account_name=args.account,
                allow_legacy_markdown=args.allow_legacy_markdown,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "daily-readiness":
            result = daily_readiness(
                args.date,
                agenda_id=args.agenda_id,
                symbol=args.symbol,
                card_id=args.card_id,
                action=args.action,
                go_root=Path(args.go_root),
                account_name=args.account,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "market-context":
            result = market_context_draft(
                args.date,
                write=args.write,
                run_rotation=args.run_rotation,
                evidence_state=args.evidence_state,
                account_name=args.account,
                allow_legacy_markdown=args.allow_legacy_markdown,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "ingest-research-report":
            result = ingest_research_report(Path(args.file))
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "query-research-reports":
            result = query_research_reports()
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "serve":
            serve(args.host, args.port)
        elif args.command == "schedule-monitor":
            from tools import a_stock_monitor
            result = a_stock_monitor.schedule_monitor(
                args.source_date,
                args.target_date,
                account_name=args.account,
                materialize_day_dir=not args.db_only,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "monitor-once":
            from tools import a_stock_monitor
            mock_quotes = Path(args.mock_quotes) if args.mock_quotes else None
            result = a_stock_monitor.monitor_once(
                args.date,
                mock_quotes=mock_quotes,
                dry_run=args.dry_run,
                send=args.send_discord,
                market_hours_only=args.market_hours_only,
                account_name=args.account,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "monitor-run":
            from tools import a_stock_monitor
            mock_quotes = Path(args.mock_quotes) if args.mock_quotes else None
            a_stock_monitor.monitor_run(
                args.date,
                interval_seconds=args.interval_seconds,
                until=args.until,
                mock_quotes=mock_quotes,
                dry_run=args.dry_run,
                send=args.send_discord,
                market_hours_only=args.market_hours_only,
                account_name=args.account,
            )
        elif args.command == "install-monitor-agent":
            from tools import a_stock_monitor
            result = a_stock_monitor.install_launch_agent(
                args.date,
                interval_seconds=args.interval_seconds,
                send=args.send_discord,
                dry_run=args.dry_run,
                market_hours_only=args.market_hours_only,
                load=args.load,
                python_path=args.python_path,
                account_name=args.account,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "uninstall-monitor-agent":
            from tools import a_stock_monitor
            result = a_stock_monitor.uninstall_launch_agent(args.date, account_name=args.account)
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "monitor-agent-status":
            from tools import a_stock_monitor
            result = a_stock_monitor.launch_agent_status(args.date, account_name=args.account)
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "monitor-health":
            from tools import a_stock_monitor
            result = a_stock_monitor.monitor_health(args.date, test_quotes=args.test_quotes, account_name=args.account)
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "quote-template":
            from tools import a_stock_monitor
            result = a_stock_monitor.live_quote_template(args.date)
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "update-live-quotes":
            from tools import a_stock_monitor
            quotes_file = Path(args.quotes_file) if args.quotes_file else None
            result = a_stock_monitor.update_live_quotes(args.date, quotes_file=quotes_file)
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "test-discord":
            from tools import a_stock_monitor
            result = a_stock_monitor.test_discord(args.message)
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "tech-rotation-once":
            from tools import a_stock_rotation
            mock_quotes = Path(args.mock_quotes) if args.mock_quotes else None
            result = a_stock_rotation.rotation_once(
                args.date,
                mock_quotes=mock_quotes,
                dry_run=args.dry_run,
                send=args.send_discord,
                evidence_state=args.evidence_state,
                market_windows_only=args.market_windows_only,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "tech-rotation-run":
            from tools import a_stock_rotation
            mock_quotes = Path(args.mock_quotes) if args.mock_quotes else None
            a_stock_rotation.rotation_run(
                args.date,
                interval_seconds=args.interval_seconds,
                until=args.until,
                mock_quotes=mock_quotes,
                dry_run=args.dry_run,
                send=args.send_discord,
                evidence_state=args.evidence_state,
                market_windows_only=args.market_windows_only,
            )
        elif args.command == "tech-rotation-health":
            from tools import a_stock_rotation
            result = a_stock_rotation.rotation_health(args.date, test_quotes=args.test_quotes)
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "install-rotation-agent":
            from tools import a_stock_rotation
            result = a_stock_rotation.install_rotation_launch_agent(
                args.date,
                interval_seconds=args.interval_seconds,
                send=args.send_discord,
                dry_run=args.dry_run,
                evidence_state=args.evidence_state,
                market_windows_only=args.market_windows_only,
                load=args.load,
                python_path=args.python_path,
            )
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "uninstall-rotation-agent":
            from tools import a_stock_rotation
            result = a_stock_rotation.uninstall_rotation_launch_agent(args.date)
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        elif args.command == "rotation-agent-status":
            from tools import a_stock_rotation
            result = a_stock_rotation.rotation_launch_agent_status(args.date)
            print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
        return 0
    except (HarnessError, RuntimeError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
