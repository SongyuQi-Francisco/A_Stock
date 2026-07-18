from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import io
import json
import os
import plistlib
import re
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.request import urlopen

from fastapi.testclient import TestClient

from tools import a_stock_monitor as monitor
from tools import a_stock_rotation as rotation
from tools import a_stock_harness as harness
from tools import a_stock_strategy_miner as strategy_miner
from tools import right_side_watchpool
from tools import x_api_collector
from tools import x_sentiment_aggregator
from web.app import (
    DEFAULT_DB_PATH,
    ProductionDashboardLockGuard,
    ProductionDashboardLockMiddleware,
    connect,
    create_app,
    dashboard_tracking_pools,
    ensure_core_feature_schema,
    ensure_factor_refresh_storage,
    factor_refresh_snapshot_metadata,
    factor_refresh_status_payload,
    fetch_stock_quant_indicators,
    has_market_quote_snapshot,
    latest_factor_snapshot_date,
    latest_market_snapshot_date,
    materialize_industry_flow_from_market_snapshot,
    materialize_watchlist_quote_snapshots_from_market_factors,
    merge_market_factor_snapshot_quotes,
    production_dashboard_identity,
    quant_factor_screener_rows,
    run_factor_refresh_job,
    seed_factor_snapshots_from_market_rows,
)


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def write_json_block(path: Path, payload: dict) -> None:
    path.write_text(
        "# Test\n\n```json\n"
        + json.dumps(payload, ensure_ascii=False, indent=2)
        + "\n```\n",
        encoding="utf-8",
    )


def varint_bytes(value: int) -> bytes:
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def wire_bytes(field: int, value: bytes) -> bytes:
    return bytes([(field << 3) | 2]) + varint_bytes(len(value)) + value


def wire_varint(field: int, value: int) -> bytes:
    return bytes([(field << 3) | 0]) + varint_bytes(value)


def write_fake_ths_group(path: Path, group_id: int, group_name: str, symbols: list[str]) -> None:
    name_payload = base64.b64encode(group_name.encode("gb18030"))
    symbol_payload = ("|".join(symbols) + "|,33|17|").encode("ascii")
    archive = {
        "$version": 100000,
        "$archiver": "NSKeyedArchiver",
        "$top": {"root": plistlib.UID(1)},
        "$objects": [
            "$null",
            {"self.ID": plistlib.UID(2), "self.value": plistlib.UID(3)},
            wire_varint(1, group_id),
            wire_bytes(1, name_payload) + wire_bytes(2, b"") + wire_bytes(3, symbol_payload),
        ],
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("wb") as handle:
        plistlib.dump(archive, handle, fmt=plistlib.FMT_BINARY)


def advice_logic(**overrides: object) -> dict:
    base = {
        "logic_summary": "测试建议的逻辑来自资金面和技术面同时确认。",
        "reason_category": "资金面",
        "tomorrow_watch": "观察竞价金额、换手率、分时均线和板块强度。",
        "research_check": {
            "sector": "测试板块",
            "sector_source_type": "go_report",
            "research_status": "verified",
            "sector_confidence": "high",
            "sources": [{
                "title": "测试调研报告",
                "path_or_url": "/tmp/test_report.md",
                "checked_at": "2026-06-03T15:00:00+08:00",
                "key_finding": "测试股份属于测试板块。",
            }],
            "unresolved_gaps": ["测试环境无真实市场数据"],
        },
        "decision_points": [{
            "factor": "板块强度",
            "watch": "板块是否放量走强",
            "if_yes": "保留计划",
            "if_no": "降级等待",
            "action": "只在确认后执行",
        }],
        "execution_steps": ["先看竞价", "再看分时", "满足条件才执行"],
    }
    base.update(overrides)
    return base


def discovery_lead(**overrides: object) -> dict:
    base = {
        "lead_id": "L20260603-001",
        "source_type": "go_report",
        "source_title": "测试调研线索",
        "source_url_or_path": "/tmp/test_lead.md",
        "captured_at": "2026-06-03T09:30:00+08:00",
        "raw_claim": "测试股份具备测试产业链映射。",
        "claimed_symbols": ["000001"],
        "claimed_theme": "测试板块",
        "verification_question": "测试股份是否有公司级证据和财务证据？",
        "verification_status": "build_card_ready",
        "source_quality": "independent",
        "next_step": "转建仓卡并继续验证。",
    }
    base.update(overrides)
    return base


def entry_card(**overrides: object) -> dict:
    base = {
        "card_id": "C20260603-001",
        "agenda_id": "A20260603-001",
        "symbol": "000001",
        "name": "测试股份",
        "source_lead_ids": ["L20260603-001"],
        "thesis": "测试股份在公司级证据和右侧结构成立时才进入买入观察。",
        "g0_eligibility": "通过：主板、非ST、非新股。",
        "g1_chain_position": "通过：测试产业链核心节点。",
        "g2_company_evidence": "通过：测试调研报告有公司级证据。",
        "g3_financial_quality": "通过：测试财务质量改善。",
        "g4_valuation_crowding": "通过：未见高位拥挤。",
        "g5_trade_structure": "通过：回踩确认后才观察。",
        "g6_portfolio_risk": "通过：不突破组合仓位门。",
        "four_factor_summary": "行业、资金、业绩和情绪均满足测试门槛。",
        "fund_or_index_alternative": "个股证据优于测试指数替代。",
        "position_budget": "总资产2%，只做观察仓。",
        "invalidation": "跌破支撑或证据被证伪。",
        "forbidden_conditions": "禁止二手信息刺激追高。",
        "status": "approved_observation",
    }
    base.update(overrides)
    return base


def research_task(**overrides: object) -> dict:
    base = {
        "task_id": "R20260603-001",
        "priority": "P1",
        "task_source": "information_lead",
        "linked_ids": ["L20260603-001"],
        "symbols": ["000001"],
        "chain_node": "测试板块",
        "research_question": "测试股份是否有公司级证据和财务证据？",
        "required_evidence": ["公司公告", "订单", "毛利", "现金流"],
        "source_routes": ["Go调研输出", "公司公告", "交易所"],
        "output_target": "35_建仓卡.md",
        "status": "queued",
        "next_decision": "证据不闭环则等待补证据。",
    }
    base.update(overrides)
    return base


def write_discovery_and_entry_card(day: Path, card: dict | None = None) -> None:
    write_json_block(day / "output" / "02_信息线索收件箱.md", {
        "information_leads": [discovery_lead()],
    })
    write_json_block(day / "output" / "03_主动研究任务.md", {
        "research_tasks": [research_task()],
    })
    write_json_block(day / "output" / "35_建仓卡.md", {
        "entry_cards": [card or entry_card()],
    })


def evidence_result(**overrides: object) -> dict:
    base = {
        "agenda_id": "A20260603-001",
        "evidence_id": "E01",
        "symbol": "000001",
        "name": "测试股份",
        "status": "confirmed",
        "source_title": "测试公告",
        "source_path_or_url": "/tmp/test_announcement.md",
        "checked_at": "2026-06-03T15:30:00+08:00",
        "key_finding": "测试证据已确认。",
        "impact": "允许进入下一项证据核验，不代表可以买入。",
        "note": "",
    }
    base.update(overrides)
    return base


def confirmed_evidence_set() -> list[dict]:
    return [
        evidence_result(evidence_id=f"E{index:02d}")
        for index in range(1, 6)
    ]


def write_evidence_reviews(day: Path, *items: dict) -> None:
    write_json_block(day / "output" / "04_证据核验记录.md", {
        "evidence_results": list(items),
    })


def ingest_legacy_fixture_into_db(root: Path, db_path: Path, date: str = "2026-06-03", account: str = "兴业") -> dict:
    return harness.ingest_day(date, root=root, db_path=db_path, account_name=account)


def write_selection_observation(root: Path) -> None:
    path = root / "research_system" / "reports" / "selection_observation_panel.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "title": "测试选股观察四因子",
        "as_of": "2026-06-03",
        "scope": "测试观察池",
        "summary": "用于验证量化因子选股。",
        "boundary": "筛选结果不能直接买入。",
        "weights": {
            "industry_prosperity": 30,
            "fund_flow": 25,
            "company_performance": 30,
            "market_sentiment": 15,
        },
        "factor_definitions": [
            {"key": "industry_prosperity", "label": "行业景气度", "short_label": "景气", "weight": 30, "pass_threshold": 70, "description": "行业链条质量。"},
            {"key": "fund_flow", "label": "资金流向", "short_label": "资金", "weight": 25, "pass_threshold": 65, "description": "资金承接质量。"},
            {"key": "company_performance", "label": "公司业绩", "short_label": "业绩", "weight": 30, "pass_threshold": 70, "description": "公司级证据质量。"},
            {"key": "market_sentiment", "label": "市场情绪", "short_label": "情绪", "weight": 15, "pass_threshold": 60, "description": "情绪窗口质量。"},
        ],
        "score_bands": [
            {"min": 65, "max": 100, "label": "买入观察", "action_state": "等待触发", "meaning": "测试分层。"},
            {"min": 0, "max": 64.9, "label": "等待补证据", "action_state": "等待补证据", "meaning": "测试分层。"},
        ],
        "hard_gates": [{"key": "h1_hard_trigger", "label": "H1硬触发门", "rule": "缺硬证据不升级。"}],
        "source_anchors": [],
        "daily_use_rules": [],
        "candidates": [{
            "rank": 1,
            "symbol": "002463",
            "name": "沪电股份",
            "bucket": "P0",
            "chain_node": "AI PCB硬瓶颈第一观察",
            "scores": {
                "industry_prosperity": 90,
                "fund_flow": 75,
                "company_performance": 55,
                "market_sentiment": 72,
            },
            "state": "等待H1硬触发",
            "trade_state": "观察，不追高升级",
            "action_gate": "H1/订单/毛利/现金流硬证据闭环后才允许建卡。",
            "gaps": ["H1硬触发未出现", "现金流和订单仍需验证"],
            "guardrails": ["禁止因AI PCB热度直接追高"],
        }],
    }
    path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")


def write_strategy_mining_latest_report(root: Path) -> Path:
    path = root / "research_system" / "reports" / "strategy_mining_latest.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "generated_at": "2026-06-04 10:00:00",
        "strategy": "mimiwftt_cycle_capital_low_absorb",
        "universe": "mainboard",
        "candidate_exposure": {
            "visible_candidate_scope": "trade_grade_visible",
            "direct_order_eligible": False,
            "requires_entry_card": True,
            "requires_pre_trade_check": True,
        },
        "boundary": "策略挖掘只生成研究候选；不能替代公司公告、证据核验、建仓卡和交易前检查。",
        "all_candidates": [{
            "symbol": "002185",
            "name": "华天科技",
            "industry": "半导体",
            "score": 96,
            "status": "mining_hit",
            "signal_scope": "trade_grade_research_candidate",
            "market_data_trade_grade": True,
            "market_data_trade_grade_source": "independent_full_universe_live_consensus",
            "scores": {"trend": 92, "fund_flow": 88, "liquidity": 85, "position": 72, "slope": 80, "risk": 76},
            "evidence_gaps": ["公司级证据待补"],
            "hard_blocks": [],
            "quote": {"amount": 123456789, "pct_change": 3.2},
            "technical": {"last_close": 18.7},
            "strategy_reasons": ["趋势转强"],
            "source_routes": ["Sina/Tencent盘中实时共识行情", "公司公告"],
            "next_step": "写入信息线索和主动研究任务，补证据；未过建仓卡前不买入。",
        }],
    }
    path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    return path


def write_go_source(root: Path, route_path: str, text: str = "# Test Go source\n") -> Path:
    path = root / route_path
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def write_strategy_mining_mocks(root: Path, days: int = 260) -> tuple[Path, Path]:
    market_path = root / "mock_market.json"
    kline_dir = root / "klines"
    kline_dir.mkdir(parents=True, exist_ok=True)
    market_path.write_text(json.dumps({
        "data": {
            "total": 2,
            "diff": [
                {
                    "f12": "000001",
                    "f14": "测试趋势",
                    "f2": 13.0,
                    "f3": 2.5,
                    "f4": 0.3,
                    "f5": 300000,
                    "f6": 500000000,
                    "f7": 3.0,
                    "f8": 3.0,
                    "f9": 20.0,
                    "f10": 1.2,
                    "f15": 13.2,
                    "f16": 12.8,
                    "f17": 12.9,
                    "f18": 12.7,
                    "f20": 30000000000,
                    "f21": 20000000000,
                    "f23": 2.0,
                    "f62": 100000000,
                    "f100": "测试行业",
                },
                {
                    "f12": "000002",
                    "f14": "涨停测试",
                    "f2": 20.0,
                    "f3": 10.0,
                    "f4": 1.8,
                    "f5": 200000,
                    "f6": 400000000,
                    "f7": 12.0,
                    "f8": 5.0,
                    "f9": 30.0,
                    "f10": 2.0,
                    "f15": 20.0,
                    "f16": 18.0,
                    "f17": 18.2,
                    "f18": 18.2,
                    "f20": 20000000000,
                    "f21": 15000000000,
                    "f23": 3.0,
                    "f62": 50000000,
                    "f100": "测试行业",
                },
            ],
        }
    }, ensure_ascii=False), encoding="utf-8")
    rows = []
    start = datetime(2025, 1, 1)
    for index in range(days):
        close = 10 + index * 0.012
        high = close * 1.01
        if index == days - 30:
            high = close * 1.35
        low = close * 0.99
        rows.append(
            f"{(start).strftime('%Y-%m-%d')},{close:.2f},{close:.2f},{high:.2f},{low:.2f},100000,120000000,2.0,0.1,0.01,2.0"
        )
        start = start + timedelta(days=1)
    (kline_dir / "000001.json").write_text(json.dumps({"klines": rows}, ensure_ascii=False), encoding="utf-8")
    (kline_dir / "000002.json").write_text(json.dumps({"klines": rows}, ensure_ascii=False), encoding="utf-8")
    return market_path, kline_dir


class HarnessTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        shutil.copytree(PROJECT_ROOT / "templates", self.root / "templates")
        shutil.copytree(PROJECT_ROOT / "db", self.root / "db")
        self.old_app_support = os.environ.get("A_STOCK_APP_SUPPORT_DIR")
        os.environ["A_STOCK_APP_SUPPORT_DIR"] = str(self.root / "app_support")

    def tearDown(self) -> None:
        if self.old_app_support is None:
            os.environ.pop("A_STOCK_APP_SUPPORT_DIR", None)
        else:
            os.environ["A_STOCK_APP_SUPPORT_DIR"] = self.old_app_support
        self.tmp.cleanup()

    def copy_web_runtime(self, name: str) -> Path:
        runtime = self.root / name
        ignore = shutil.ignore_patterns("__pycache__", "*.pyc")
        shutil.copytree(PROJECT_ROOT / "tools", runtime / "tools", ignore=ignore)
        shutil.copytree(PROJECT_ROOT / "web", runtime / "web", ignore=ignore)
        return runtime

    def web_runtime_env(self, runtime: Path) -> dict[str, str]:
        env = os.environ.copy()
        env["PYTHONPATH"] = str(runtime)
        env.pop("A_STOCK_DB", None)
        env.pop(harness.WEB_DASHBOARD_PROCESS_ENV, None)
        env.pop(harness.WEB_DASHBOARD_HOST_ENV, None)
        env.pop(harness.WEB_DASHBOARD_PORT_ENV, None)
        return env

    def unused_local_port(self) -> int:
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            return int(listener.getsockname()[1])

    def test_dashboard_lock_writes_metadata_and_is_reentrant(self) -> None:
        lock_path = harness.dashboard_lock_path(self.root)
        lock_path.parent.mkdir(parents=True)
        lock_path.write_text('{"pid": 999999, "port": "stale"}\n', encoding="utf-8")
        first = harness.acquire_dashboard_lock(self.root, host="127.0.0.1", port=8765)
        second = harness.acquire_dashboard_lock(self.root)
        try:
            metadata = json.loads(lock_path.read_text(encoding="utf-8"))
            self.assertEqual(os.getpid(), metadata["pid"])
            self.assertEqual("127.0.0.1", metadata["host"])
            self.assertEqual("8765", metadata["port"])
            self.assertTrue(metadata["started_at"])
        finally:
            second.release()
            first.release()

    def test_production_identity_resolves_aliases_and_explicit_database(self) -> None:
        root_alias = self.root / "project_alias"
        root_alias.symlink_to(PROJECT_ROOT, target_is_directory=True)
        required, effective_root, effective_db = production_dashboard_identity(DEFAULT_DB_PATH, root_alias)
        self.assertTrue(required)
        self.assertEqual(PROJECT_ROOT.resolve(), effective_root)
        self.assertEqual(DEFAULT_DB_PATH.resolve(), effective_db)

        with patch.dict(os.environ, {"A_STOCK_DB": str(root_alias / "data" / "a_stock.db")}):
            required_from_env, _, env_db = production_dashboard_identity(None, root_alias)
        self.assertTrue(required_from_env)
        self.assertEqual(DEFAULT_DB_PATH.resolve(), env_db)

        temporary_db = self.root / "temporary.db"
        temporary_required, _, _ = production_dashboard_identity(temporary_db, root_alias)
        self.assertFalse(temporary_required)

        token = Mock()
        with patch.object(harness, "acquire_dashboard_lock", return_value=token) as acquire, \
             patch.object(harness, "dashboard_lock_is_current", side_effect=lambda value: value is token):
            with TestClient(create_app(DEFAULT_DB_PATH, root_alias)):
                pass
        acquire.assert_called_once_with(PROJECT_ROOT.resolve())
        token.release.assert_called_once_with()

    def test_app_lock_guard_balances_repeated_startup_and_shutdown(self) -> None:
        guard = ProductionDashboardLockGuard(self.root)
        first = guard.ensure(startup=True)
        second = guard.ensure(startup=True)
        self.assertIs(first, second)
        self.assertTrue(guard.has_current_token())

        guard.shutdown()
        self.assertTrue(guard.has_current_token())
        guard.shutdown()
        self.assertFalse(guard.has_current_token())

        reacquired = harness.acquire_dashboard_lock(self.root)
        reacquired.release()

    def test_request_lock_middleware_fails_closed_for_http_and_websocket(self) -> None:
        reached: list[str] = []

        async def downstream(scope: dict, receive: object, send: object) -> None:
            reached.append(str(scope["type"]))

        guard = Mock()
        guard.ensure.side_effect = harness.HarnessError("lock unavailable")
        middleware = ProductionDashboardLockMiddleware(downstream, guard)
        for scope_type in ("http", "websocket"):
            with self.assertRaises(harness.HarnessError):
                asyncio.run(middleware({"type": scope_type}, None, None))
        self.assertEqual([], reached)
        self.assertEqual(2, guard.ensure.call_count)

    def test_dashboard_lock_blocks_an_independent_process_and_releases(self) -> None:
        script = (
            "import sys\n"
            "from pathlib import Path\n"
            "from tools import a_stock_harness as harness\n"
            "lock = harness.acquire_dashboard_lock(Path(sys.argv[1]))\n"
            "print('acquired')\n"
            "lock.release()\n"
        )
        first = harness.acquire_dashboard_lock(self.root, host="127.0.0.1", port=8765)
        try:
            blocked = subprocess.run(
                [sys.executable, "-c", script, str(self.root)],
                cwd=PROJECT_ROOT,
                check=False,
                capture_output=True,
                text=True,
            )
            self.assertEqual(1, blocked.returncode)
            self.assertIn(f"PID {os.getpid()}", blocked.stderr)
            self.assertIn("port 8765", blocked.stderr)
        finally:
            first.release()

        acquired = subprocess.run(
            [sys.executable, "-c", script, str(self.root)],
            cwd=PROJECT_ROOT,
            check=False,
            capture_output=True,
            text=True,
        )
        self.assertEqual(0, acquired.returncode, acquired.stderr)
        self.assertIn("acquired", acquired.stdout)

    @unittest.skipUnless(hasattr(os, "fork"), "requires POSIX fork")
    def test_dashboard_lock_forked_child_cannot_reenter_parent_lock(self) -> None:
        first = harness.acquire_dashboard_lock(self.root, host="127.0.0.1", port=8765)
        read_fd, write_fd = os.pipe()
        child_pid = os.fork()
        if child_pid == 0:
            os.close(read_fd)
            try:
                try:
                    child_lock = harness.acquire_dashboard_lock(self.root)
                except harness.HarnessError as exc:
                    message = f"blocked:{exc}".encode("utf-8")
                except BaseException as exc:
                    message = f"error:{type(exc).__name__}:{exc}".encode("utf-8")
                else:
                    child_lock.release()
                    message = b"acquired"
                os.write(write_fd, message)
            finally:
                os.close(write_fd)
            os._exit(0)

        os.close(write_fd)
        try:
            message = os.read(read_fd, 4096).decode("utf-8")
            _, status = os.waitpid(child_pid, 0)
            self.assertEqual(0, os.waitstatus_to_exitcode(status))
            self.assertTrue(message.startswith("blocked:"), message)
            self.assertIn(f"PID {os.getpid()}", message)
            self.assertIn("port 8765", message)
        finally:
            os.close(read_fd)
            first.release()

    @unittest.skipUnless(hasattr(os, "fork"), "requires POSIX fork")
    def test_inherited_old_token_cannot_release_child_new_lock(self) -> None:
        first = harness.acquire_dashboard_lock(self.root)
        ready_read, ready_write = os.pipe()
        go_read, go_write = os.pipe()
        result_read, result_write = os.pipe()
        child_pid = os.fork()
        if child_pid == 0:
            os.close(ready_read)
            os.close(go_write)
            os.close(result_read)
            try:
                os.write(ready_write, b"1")
                os.close(ready_write)
                os.read(go_read, 1)
                os.close(go_read)
                try:
                    child_lock = harness.acquire_dashboard_lock(self.root)
                    first.release()
                    preserved = harness.dashboard_lock_is_current(child_lock)
                    child_lock.release()
                    message = b"preserved" if preserved else b"released"
                except BaseException as exc:
                    message = f"error:{type(exc).__name__}:{exc}".encode("utf-8")
                os.write(result_write, message)
            finally:
                os.close(result_write)
            os._exit(0)

        os.close(ready_write)
        os.close(go_read)
        os.close(result_write)
        try:
            self.assertEqual(b"1", os.read(ready_read, 1))
            first.release()
            os.write(go_write, b"1")
            message = os.read(result_read, 4096).decode("utf-8")
            _, status = os.waitpid(child_pid, 0)
            self.assertEqual(0, os.waitstatus_to_exitcode(status))
            self.assertEqual("preserved", message)
        finally:
            os.close(ready_read)
            os.close(go_write)
            os.close(result_read)
            first.release()

    @unittest.skipUnless(hasattr(os, "fork"), "requires POSIX fork")
    def test_forked_child_does_not_extend_parent_lock_lifetime(self) -> None:
        fork_root = self.root / "fork_parent_exit"
        marker = self.root / "child_pid.txt"
        stop = self.root / "child_stop"
        done = self.root / "child_done"
        script = (
            "import os, sys, time\n"
            "from pathlib import Path\n"
            "from tools import a_stock_harness as harness\n"
            "root, marker, stop, done = map(Path, sys.argv[1:5])\n"
            "lock = harness.acquire_dashboard_lock(root)\n"
            "pid = os.fork()\n"
            "if pid == 0:\n"
            "    deadline = time.monotonic() + 5\n"
            "    while time.monotonic() < deadline and not stop.exists():\n"
            "        time.sleep(0.01)\n"
            "    done.write_text('done', encoding='utf-8')\n"
            "    os._exit(0)\n"
            "marker.write_text(str(pid), encoding='utf-8')\n"
            "os._exit(0)\n"
        )
        result = subprocess.run(
            [sys.executable, "-c", script, str(fork_root), str(marker), str(stop), str(done)],
            cwd=PROJECT_ROOT,
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=10,
        )
        self.assertEqual(0, result.returncode)
        child_pid = int(marker.read_text(encoding="utf-8"))
        os.kill(child_pid, 0)
        try:
            lock = harness.acquire_dashboard_lock(fork_root)
            lock.release()
        finally:
            stop.write_text("stop", encoding="utf-8")
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline and not done.exists():
                time.sleep(0.01)
        self.assertTrue(done.exists())

    def test_serve_conflict_returns_one_from_main(self) -> None:
        stderr = io.StringIO()
        error = harness.HarnessError("Web dashboard is already running (PID 123, host 127.0.0.1, port 8765).")
        with patch.object(harness, "acquire_dashboard_lock", side_effect=error), contextlib.redirect_stderr(stderr):
            self.assertEqual(1, harness.main(["serve"]))
        self.assertIn("PID 123", stderr.getvalue())
        self.assertIn("port 8765", stderr.getvalue())

    def test_serve_releases_lock_after_uvicorn_returns(self) -> None:
        def fake_run(app: object, *, host: str, port: int) -> None:
            metadata = json.loads(harness.dashboard_lock_path(self.root).read_text(encoding="utf-8"))
            self.assertEqual("127.0.0.1", metadata["host"])
            self.assertEqual("8765", metadata["port"])
            self.assertEqual("127.0.0.1", os.environ[harness.WEB_DASHBOARD_HOST_ENV])
            self.assertEqual("8765", os.environ[harness.WEB_DASHBOARD_PORT_ENV])
            self.assertEqual("1", os.environ[harness.WEB_DASHBOARD_PROCESS_ENV])

        with patch.object(harness, "ROOT", self.root), patch("uvicorn.run", side_effect=fake_run):
            harness.serve("127.0.0.1", 8765)
        lock = harness.acquire_dashboard_lock(self.root)
        lock.release()

    def test_direct_script_serve_shares_registry_through_real_startup(self) -> None:
        runtime = self.copy_web_runtime("direct_serve_runtime")
        port = self.unused_local_port()
        process = subprocess.Popen(
            [
                sys.executable,
                str(runtime / "tools" / "a_stock_harness.py"),
                "serve",
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
            ],
            cwd=runtime,
            env=self.web_runtime_env(runtime),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            deadline = time.monotonic() + 10
            response_status = None
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    stdout, stderr = process.communicate()
                    self.fail(f"direct serve exited before startup\nstdout={stdout}\nstderr={stderr}")
                try:
                    with urlopen(f"http://127.0.0.1:{port}/docs", timeout=0.25) as response:
                        response_status = response.status
                    break
                except OSError:
                    time.sleep(0.05)
            self.assertEqual(200, response_status)
            metadata = json.loads(harness.dashboard_lock_path(runtime).read_text(encoding="utf-8"))
            self.assertEqual(process.pid, metadata["pid"])
            self.assertEqual(str(port), metadata["port"])
        finally:
            if process.poll() is None:
                process.terminate()
            try:
                process.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.communicate(timeout=5)

    def test_direct_uvicorn_lifespan_off_fails_before_serving_when_locked(self) -> None:
        runtime = self.copy_web_runtime("lifespan_off_runtime")
        port = self.unused_local_port()
        lock = harness.acquire_dashboard_lock(runtime, host="127.0.0.1", port=port)
        try:
            result = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "uvicorn",
                    "web.app:app",
                    "--lifespan",
                    "off",
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(port),
                ],
                cwd=runtime,
                env=self.web_runtime_env(runtime),
                check=False,
                capture_output=True,
                text=True,
                timeout=10,
            )
        finally:
            lock.release()
        self.assertNotEqual(0, result.returncode)
        output = result.stdout + result.stderr
        self.assertIn("Web dashboard is already running", output)
        self.assertIn(f"PID {os.getpid()}", output)

    def test_production_app_startup_uses_dashboard_lock_helper(self) -> None:
        lock = Mock()
        with patch.object(harness, "acquire_dashboard_lock", return_value=lock) as acquire, \
             patch.object(harness, "dashboard_lock_is_current", side_effect=lambda value: value is lock):
            with TestClient(create_app()) as client:
                self.assertEqual(200, client.get("/docs").status_code)
        acquire.assert_called_once_with(PROJECT_ROOT.resolve())
        lock.release.assert_called_once_with()

    def test_custom_app_startup_does_not_use_production_dashboard_lock(self) -> None:
        db_path = harness.init_db(self.root)
        with patch.object(harness, "acquire_dashboard_lock") as acquire:
            with TestClient(create_app(db_path, self.root)) as client:
                self.assertEqual(200, client.get("/docs").status_code)
        acquire.assert_not_called()

    def ingest_research_only_leak_fixture(self) -> Path:
        db_path = harness.init_db(self.root)
        common = {
            "symbol": "000001",
            "name": "测试股份",
            "trigger_condition": "盘中触发",
            "price_or_indicator_range": "10-11",
            "base_position_protection": "保留底仓",
            "invalidation": "跌破10",
            "forbidden_conditions": "禁止追高",
            "evidence_gap": "无",
            "priority": "P1",
            "risk_level": "medium",
            "status": "waiting",
            "execution_status": "waiting",
            "source_lead_ids": ["L20260603-001"],
            "entry_card_id": "C20260603-001",
            **advice_logic(),
        }
        plans = [
            {
                **common,
                "action": "正T",
                "action_plan": "正T/买入观察",
                "trade_status": "加仓",
                "trade_sequence": "反T：先卖后买",
                "t_sequence": "正T：先买后卖",
                "execution_sequence": "先买入后卖出",
                "transaction_sequence": "先卖出后买回",
                "sequence_action": "加仓",
                "position": "600股",
                "position_budget": "600股",
                "position_limit": "700股",
                "base_position_protection": "价格10.50元、风险2%不变；保留100股、500手、1.5万股和2千股",
                "quantity": 700,
                "available_quantity": 600,
                "share_count": "600股",
                "trade_permission": True,
                "trade_nodes": [{"action": "加仓", "quantity": 700, "share_count": "600股"}],
                "execution_steps": ["先买入600股，再卖出700股"],
                "decision_points": [{"action": "加仓", "quantity": 700}],
                "fields_json": {
                    "action": "加仓",
                    "action_plan": "买入观察",
                    "trade_status": "正T",
                    "trade_sequence": "反T：先卖后买",
                    "position_limit": "600股",
                    "quantity": 600,
                    "share_count": 700,
                    "trade_nodes": [{"quantity": 600}],
                    "execution_steps": ["买入600股"],
                    "decision_points": [{"action": "加仓"}],
                },
            },
            {
                **common,
                "action": "卖出/减仓",
                "position_limit": "600股",
                "quantity": 600,
                "trade_nodes": [{"action": "减仓", "quantity": 600}],
                "execution_steps": ["卖出600股"],
                "decision_points": [{"action": "减仓"}],
            },
        ]
        harness.ingest_db_day_payload(
            "2026-06-03",
            {
                "daily_summary": "research-only output sanitizer fixture",
                "account_snapshot": {"total_assets": 100000, "position_value": 7000},
                "positions": [{
                    "symbol": "000001",
                    "name": "测试股份",
                    "quantity": 700,
                    "available_quantity": 600,
                    "current_price": 10,
                    "market_value": 7000,
                }],
                "information_leads": {"information_leads": [discovery_lead()]},
                "research_tasks": {"research_tasks": [research_task()]},
                "entry_cards": {"entry_cards": [entry_card(position_budget="600股")]},
                "evidence_reviews": {"evidence_results": confirmed_evidence_set()},
                "action_plans": {"daily_action_plans": plans},
            },
            root=self.root,
            db_path=db_path,
            account_name="兴业",
            source="research_only_output_sanitizer_test",
        )
        return db_path

    def test_init_db_is_idempotent(self) -> None:
        db_path = harness.init_db(self.root)
        harness.init_db(self.root)
        self.assertTrue(db_path.exists())

    def test_sqlite_connections_share_busy_timeout_and_foreign_key_settings(self) -> None:
        db_path = harness.init_db(self.root)
        for factory in (harness.connect, connect):
            with factory(db_path) as conn:
                self.assertGreaterEqual(conn.execute("PRAGMA busy_timeout").fetchone()[0], 30_000)
                self.assertEqual(1, conn.execute("PRAGMA foreign_keys").fetchone()[0])
                self.assertEqual(1, conn.execute("PRAGMA synchronous").fetchone()[0])
                self.assertEqual(
                    harness.SQLITE_WAL_AUTOCHECKPOINT_PAGES,
                    conn.execute("PRAGMA wal_autocheckpoint").fetchone()[0],
                )

    def test_enable_wal_mode_configures_temporary_database(self) -> None:
        db_path = self.root / "wal" / "temporary.sqlite"

        self.assertEqual("wal", harness.enable_wal_mode(db_path))
        self.assertTrue(db_path.exists())
        with harness.connect(db_path) as conn:
            self.assertEqual("wal", conn.execute("PRAGMA journal_mode").fetchone()[0].lower())
            self.assertEqual(1, conn.execute("PRAGMA synchronous").fetchone()[0])
            self.assertEqual(
                harness.SQLITE_WAL_AUTOCHECKPOINT_PAGES,
                conn.execute("PRAGMA wal_autocheckpoint").fetchone()[0],
            )

    def test_enable_wal_mode_reports_sqlite_failure_as_harness_error(self) -> None:
        with patch.object(harness, "connect", side_effect=sqlite3.OperationalError("database is locked")):
            with self.assertRaisesRegex(harness.HarnessError, "Unable to enable SQLite WAL mode"):
                harness.enable_wal_mode(self.root / "wal" / "locked.sqlite")

    def test_enable_wal_mode_rejects_non_wal_result(self) -> None:
        journal_result = Mock()
        journal_result.fetchone.return_value = ("delete",)
        fake_conn = Mock()
        fake_conn.execute.return_value = journal_result
        with patch.object(harness, "connect", return_value=contextlib.nullcontext(fake_conn)):
            with self.assertRaisesRegex(harness.HarnessError, "PRAGMA returned delete"):
                harness.enable_wal_mode(self.root / "wal" / "non-wal.sqlite")

    def test_serve_does_not_start_uvicorn_when_wal_is_unavailable(self) -> None:
        lock = Mock()
        with patch.object(harness, "ROOT", self.root), \
             patch.object(harness, "acquire_dashboard_lock", return_value=lock), \
             patch.object(harness, "enable_wal_mode", side_effect=harness.HarnessError("WAL unavailable")), \
             patch("uvicorn.run") as run:
            with self.assertRaisesRegex(harness.HarnessError, "WAL unavailable"):
                harness.serve("127.0.0.1", 8765)
        run.assert_not_called()
        lock.release.assert_called_once_with()

    def test_init_db_repairs_signal_events_foreign_key_after_account_migration(self) -> None:
        db_path = harness.init_db(self.root)
        with harness.connect(db_path) as conn:
            conn.execute(
                """
                INSERT INTO monitor_rules
                  (target_day, account_name, source_day, source_kind, source_table, source_id,
                   symbol, name, action, priority, reason_category, status, rule_json)
                VALUES ('2026-06-05', '兴业', '2026-06-04', 'right_side', 'watchlist_items',
                        1, '002463', '沪电股份', '买入观察', 'A', '技术面', 'active', '{}')
                """
            )
            conn.execute(
                """
                INSERT INTO signal_events
                  (target_day, rule_id, symbol, name, signal_key, signal_type, message, quote_json)
                VALUES ('2026-06-05', 1, '002463', '沪电股份',
                        '2026-06-05:right_side:1:test', 'test', 'message', '{}')
                """
            )
            conn.commit()

        schema_text = (self.root / "db" / "schema.sql").read_text(encoding="utf-8")
        with sqlite3.connect(db_path) as conn:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute("ALTER TABLE monitor_rules RENAME TO monitor_rules__account_migration_test")
            conn.execute(harness.create_table_sql(schema_text, "monitor_rules"))
            columns = harness.sqlite_table_columns(conn, "monitor_rules")
            column_sql = ", ".join(harness.quote_identifier(column) for column in columns)
            conn.execute(
                f"""
                INSERT INTO monitor_rules ({column_sql})
                SELECT {column_sql}
                FROM monitor_rules__account_migration_test
                """
            )
            conn.execute("DROP TABLE monitor_rules__account_migration_test")
            conn.commit()
            fk_targets = [str(row["table"]) for row in conn.execute("PRAGMA foreign_key_list(signal_events)")]
            self.assertIn("monitor_rules__account_migration_test", fk_targets)

        harness.init_db(self.root, db_path)
        with harness.connect(db_path) as conn:
            fk_targets = [str(row["table"]) for row in conn.execute("PRAGMA foreign_key_list(signal_events)")]
            event_count = conn.execute("SELECT COUNT(*) FROM signal_events").fetchone()[0]
            fk_issues = conn.execute("PRAGMA foreign_key_check").fetchall()
        self.assertIn("monitor_rules", fk_targets)
        self.assertNotIn("monitor_rules__account_migration_test", fk_targets)
        self.assertEqual(1, event_count)
        self.assertEqual([], fk_issues)

    def test_init_day_creates_expected_files(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        self.assertTrue((day / "input" / "00_当日记录.md").exists())
        self.assertTrue((day / "input" / "screenshots").is_dir())
        self.assertTrue((day / "output" / "02_信息线索收件箱.md").exists())
        self.assertTrue((day / "output" / "03_主动研究任务.md").exists())
        self.assertTrue((day / "output" / "04_证据核验记录.md").exists())
        self.assertTrue((day / "output" / "35_建仓卡.md").exists())
        self.assertTrue((day / "output" / "40_明日操作计划.md").exists())
        self.assertTrue((day / "output" / "60_市场横向对比.md").exists())

    def test_validate_day_fails_without_screenshots_or_db(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        issues = harness.validate_day(day, self.root)
        self.assertTrue(any("No screenshot images" in issue for issue in issues))
        self.assertTrue(any("Database does not exist" in issue for issue in issues))

    def test_validate_day_accepts_image_and_database(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")
        issues = harness.validate_day(day, self.root, db_path)
        self.assertEqual([], issues)

    def test_db_first_ingest_and_validate_does_not_require_screenshots_or_markdown(self) -> None:
        db_path = harness.init_db(self.root)
        payload = {
            "market_context": "DB-first sync",
            "daily_summary": "同花顺直连同步日",
            "account_snapshot": {
                "total_assets": 123456.78,
                "available_cash": 456.78,
                "position_value": 123000,
                "position_ratio": 99.63,
            },
            "positions": [{
                "symbol": "000001",
                "name": "平安银行",
                "quantity": 100,
                "available_quantity": 100,
                "cost_price": 10,
                "current_price": 11,
                "market_value": 1100,
                "holding_type": "db_first_position",
            }],
        }

        counts = harness.ingest_db_day_payload(
            "2026-06-03",
            payload,
            root=self.root,
            db_path=db_path,
            account_name="方正",
            source="tonghuashun_local",
        )
        issues = harness.validate_db_day("2026-06-03", self.root, db_path, account_name="方正")
        summary = harness.query_summary("2026-06-03", self.root, db_path, account_name="方正")

        self.assertEqual(1, counts["positions"])
        self.assertEqual([], issues)
        self.assertFalse((self.root / "股票" / "实盘" / "2026-06-03").exists())
        self.assertEqual("方正", summary["account_name"])
        self.assertEqual("000001", summary["positions"][0]["symbol"])
        client = TestClient(create_app(db_path))
        api_summary = client.get("/api/summary?date=2026-06-03&account=方正").json()
        self.assertTrue(api_summary["db_first_status"]["ready"])
        self.assertEqual(1, api_summary["db_first_status"]["position_count"])
        self.assertEqual("tonghuashun_local", api_summary["latest_sync_runs"][0]["source"])
        sync_runs = client.get("/api/sync-runs?date=2026-06-03&account=方正").json()["runs"]
        self.assertEqual("db_day_payload", sync_runs[0]["sync_type"])
        positions_page = client.get("/positions?date=2026-06-03&account=方正").text
        self.assertIn("数据库就绪", positions_page)
        self.assertIn("tonghuashun_local · db_day_payload", positions_page)
        with sqlite3.connect(db_path) as conn:
            self.assertEqual(1, conn.execute("SELECT COUNT(*) FROM sync_runs WHERE sync_type = 'db_day_payload'").fetchone()[0])
            self.assertEqual(1, conn.execute("SELECT COUNT(*) FROM raw_ingest_events WHERE source_kind = 'db_day_payload'").fetchone()[0])

    def test_finalize_db_day_schedules_monitor_without_target_markdown(self) -> None:
        db_path = harness.init_db(self.root)
        payload = {
            "daily_summary": "DB-first finalize test",
            "account_snapshot": {"total_assets": 100000, "position_value": 50000},
            "positions": [{
                "symbol": "000001",
                "name": "平安银行",
                "quantity": 100,
                "available_quantity": 100,
                "current_price": 11,
                "market_value": 1100,
            }],
            "action_plans": {
                "daily_action_plans": [{
                    "symbol": "000001",
                    "name": "平安银行",
                    "action": "不操作",
                    "trigger_condition": "DB-first测试触发",
                    "price_or_indicator_range": "11附近",
                    "position_limit": "0",
                    "base_position_protection": "保留底仓",
                    "invalidation": "不适用",
                    "forbidden_conditions": "禁止自动下单",
                    "evidence_gap": "测试环境",
                    "priority": "P1",
                    "risk_level": "low",
                    "status": "waiting",
                    **advice_logic(reason_category="组合管理"),
                }]
            },
        }
        harness.ingest_db_day_payload(
            "2026-06-03",
            payload,
            root=self.root,
            db_path=db_path,
            account_name="方正",
        )

        result = harness.finalize_db_day(
            "2026-06-03",
            "2026-06-04",
            self.root,
            db_path,
            account_name="方正",
        )

        self.assertEqual("db_first", result["mode"])
        self.assertEqual(1, result["monitor"]["rules"])
        self.assertFalse(result["monitor"]["rules_file_written"])
        self.assertFalse((self.root / "股票" / "实盘" / "2026-06-04").exists())
        with sqlite3.connect(db_path) as conn:
            rule_count = conn.execute(
                "SELECT COUNT(*) FROM monitor_rules WHERE target_day = '2026-06-04' AND account_name = '方正'"
            ).fetchone()[0]
        self.assertEqual(1, rule_count)

    def test_sync_tonghuashun_watchlist_from_local_blockstock(self) -> None:
        db_path = harness.init_db(self.root)
        blockstock_dir = self.root / "ths" / "cloud_store" / "blockstock_1" / "public"
        stockname_dir = self.root / "ths" / "stockname"
        write_fake_ths_group(
            blockstock_dir / "blockstock_1__public__TEST.dat",
            287,
            "测试板块",
            ["000001", "600000"],
        )
        stockname_dir.mkdir(parents=True, exist_ok=True)
        (stockname_dir / "32_0.ini").write_text(
            "000001=平安银行|PAYH@f\n600000=浦发银行|PFYH@f\n",
            encoding="gb18030",
        )

        result = harness.sync_tonghuashun_watchlist(
            date="2026-06-03",
            root=self.root,
            db_path=db_path,
            account_name="方正",
            blockstock_dir=blockstock_dir,
            stockname_dir=stockname_dir,
        )

        self.assertEqual(1, result["groups_synced"])
        self.assertEqual(2, result["items_upserted"])
        with sqlite3.connect(db_path) as conn:
            rows = conn.execute(
                """
                SELECT g.group_name, i.symbol, i.name, i.source, i.evidence_state
                FROM watchlist_items i
                JOIN watchlist_groups g ON g.id = i.group_id
                ORDER BY i.symbol
                """
            ).fetchall()
            self.assertEqual([
                ("测试板块", "000001", "平安银行", "tonghuashun_cloud_store", "imported_from_tonghuashun"),
                ("测试板块", "600000", "浦发银行", "tonghuashun_cloud_store", "imported_from_tonghuashun"),
            ], rows)
            self.assertEqual(1, conn.execute("SELECT COUNT(*) FROM sync_runs WHERE sync_type = 'watchlist_groups'").fetchone()[0])
            self.assertEqual(1, conn.execute("SELECT COUNT(*) FROM raw_ingest_events WHERE source_kind = 'watchlist_group'").fetchone()[0])

    def test_dashboard_auto_update_initializes_trade_day_and_local_imports(self) -> None:
        db_path = harness.init_db(self.root)
        harness.open_investment_account("方正", root=self.root, db_path=db_path)
        blockstock_dir = self.root / "ths" / "cloud_store" / "blockstock_1" / "public"
        stockname_dir = self.root / "ths" / "stockname"
        write_fake_ths_group(
            blockstock_dir / "blockstock_1__public__AUTO.dat",
            288,
            "自动同步板块",
            ["000001"],
        )
        stockname_dir.mkdir(parents=True, exist_ok=True)
        (stockname_dir / "32_0.ini").write_text("000001=平安银行|PAYH@f\n", encoding="gb18030")
        imports_dir = self.root / "data" / "imports"
        imports_dir.mkdir(parents=True, exist_ok=True)
        (imports_dir / "ths_fangzheng_positions_2026-06-04.json").write_text(
            json.dumps({
                "source": "test_payload",
                "daily_summary": "自动同步测试",
                "account_snapshot": {"总资产": 100000, "总市值": 1000, "可用金额": 500},
                "positions": [{"代码": "000001", "名称": "平安银行", "现价": 10, "实际数量": 100, "市值": 1000}],
            }, ensure_ascii=False),
            encoding="utf-8",
        )

        with patch.object(harness, "ths_default_blockstock_dir", return_value=blockstock_dir), \
             patch.object(harness, "ths_default_stockname_dir", return_value=stockname_dir):
            client = TestClient(create_app(db_path, self.root, auto_update=True, auto_update_today="2026-06-04"))
            summary = client.get("/api/summary?account=方正").json()

        self.assertEqual("2026-06-04", summary["selected_date"])
        self.assertEqual("方正", summary["selected_account"])
        self.assertTrue(summary["auto_update"]["initialized_day"])
        self.assertEqual("synced", summary["auto_update"]["watchlist"]["status"])
        self.assertEqual("synced", summary["auto_update"]["positions"]["status"])
        self.assertEqual("000001", summary["positions"][0]["symbol"])
        self.assertFalse((self.root / "股票" / "实盘" / "2026-06-04").exists())
        with sqlite3.connect(db_path) as conn:
            self.assertEqual(
                [("ths_positions", "success"), ("watchlist_groups", "success")],
                conn.execute(
                    """
                    SELECT sync_type, status
                    FROM sync_runs
                    WHERE trading_day = '2026-06-04' AND account_name = '方正'
                    ORDER BY sync_type
                    """
                ).fetchall(),
            )

    def test_dashboard_auto_update_does_not_create_weekend_day(self) -> None:
        db_path = harness.init_db(self.root)
        harness.init_db_day("2026-06-05", self.root, db_path, account_name="方正")
        client = TestClient(create_app(db_path, self.root, auto_update=True, auto_update_today="2026-06-06"))
        summary = client.get("/api/summary?account=方正").json()

        self.assertEqual("2026-06-05", summary["selected_date"])
        self.assertFalse(summary["auto_update"]["trading_day_candidate"])
        with sqlite3.connect(db_path) as conn:
            self.assertIsNone(conn.execute(
                "SELECT 1 FROM trading_days WHERE trading_day = '2026-06-06' AND account_name = '方正'"
            ).fetchone())

    def test_sync_tonghuashun_positions_replaces_holdings_without_day_markdown(self) -> None:
        db_path = harness.init_db(self.root)
        harness.ingest_db_day_payload(
            "2026-06-03",
            {
                "daily_summary": "已有研究闸门不能被持仓同步擦掉",
                "account_snapshot": {"total_assets": 100000, "position_value": 1000},
                "positions": [{
                    "symbol": "999999",
                    "name": "旧持仓",
                    "quantity": 1,
                    "market_value": 1,
                }],
                "entry_cards": {"entry_cards": [entry_card()]},
                "evidence_reviews": {"evidence_results": confirmed_evidence_set()},
            },
            root=self.root,
            db_path=db_path,
            account_name="方正",
            source="pre_existing_gate_data",
        )
        payload = {
            "account_summary": [
                {"label": "总资产", "value": "200,000.00"},
                {"label": "总市值", "value": "2,820.00"},
                {"label": "资金余额", "value": "100.00"},
                {"label": "当日盈亏", "value": "-12.50"},
                {"label": "总盈亏", "value": "220.00"},
            ],
            "positions": [
                ["000001", "平安银行", "11.200", "120.00", "10.00", "12.50", "100", "100", "100", "0", "10.00", "1120.00", "0.56", "深圳Ａ股", "A1"],
                {
                    "证券代码": "600000",
                    "证券名称": "浦发银行",
                    "现价": "8.50",
                    "实际数量": "200",
                    "可用余额": "200",
                    "成本价": "8.00",
                    "市值": "1700.00",
                    "浮动盈亏": "100.00",
                    "浮动盈亏比例": "6.25%",
                },
            ],
        }

        result = harness.sync_tonghuashun_positions(
            "2026-06-03",
            payload,
            root=self.root,
            db_path=db_path,
            account_name="方正",
        )
        issues = harness.validate_db_day("2026-06-03", self.root, db_path, account_name="方正")

        self.assertEqual("db_only_incremental_ths_positions", result["mode"])
        self.assertEqual(2, result["positions"])
        self.assertEqual([], issues)
        self.assertFalse((self.root / "股票" / "实盘" / "2026-06-03").exists())
        with sqlite3.connect(db_path) as conn:
            positions = conn.execute(
                """
                SELECT symbol, name, quantity, available_quantity, current_price, market_value, pnl_ratio
                FROM positions
                WHERE trading_day = '2026-06-03' AND account_name = '方正'
                ORDER BY symbol
                """
            ).fetchall()
            snapshot = conn.execute(
                """
                SELECT total_assets, position_value, available_cash, daily_pnl, total_pnl
                FROM account_snapshots
                WHERE trading_day = '2026-06-03' AND account_name = '方正'
                """
            ).fetchone()
            card_count = conn.execute(
                "SELECT COUNT(*) FROM entry_cards WHERE trading_day = '2026-06-03' AND account_name = '方正'"
            ).fetchone()[0]
            sync_type = conn.execute(
                "SELECT sync_type FROM sync_runs ORDER BY id DESC LIMIT 1"
            ).fetchone()[0]
            raw_kind = conn.execute(
                "SELECT source_kind FROM raw_ingest_events ORDER BY id DESC LIMIT 1"
            ).fetchone()[0]
        self.assertEqual([
            ("000001", "平安银行", 100.0, 100.0, 11.2, 1120.0, 12.5),
            ("600000", "浦发银行", 200.0, 200.0, 8.5, 1700.0, 6.25),
        ], positions)
        self.assertEqual((200000.0, 2820.0, 100.0, -12.5, 220.0), snapshot)
        self.assertEqual(1, card_count)
        self.assertEqual("ths_positions", sync_type)
        self.assertEqual("ths_positions", raw_kind)

        client = TestClient(create_app(db_path, self.root))
        api = client.post("/api/sync-ths-positions?date=2026-06-03&account=方正", json={
            "payload": {
                "account_snapshot": {"total_assets": "210000", "总市值": "900"},
                "positions": [{"代码": "000002", "名称": "万科A", "现价": "9", "实际数量": "100", "市值": "900"}],
            }
        })
        self.assertEqual(200, api.status_code)
        self.assertEqual(1, api.json()["positions"])
        with sqlite3.connect(db_path) as conn:
            self.assertEqual(
                [("000002", "万科A", 100.0, 900.0)],
                conn.execute(
                    """
                    SELECT symbol, name, quantity, market_value
                    FROM positions
                    WHERE trading_day = '2026-06-03' AND account_name = '方正'
                    """
                ).fetchall(),
            )
            self.assertEqual(
                1,
                conn.execute(
                    "SELECT COUNT(*) FROM entry_cards WHERE trading_day = '2026-06-03' AND account_name = '方正'"
                ).fetchone()[0],
            )

    def test_sync_tonghuashun_positions_refreshes_existing_watchpool_rules(self) -> None:
        db_path = harness.init_db(self.root)
        harness.init_db_day("2026-06-03", self.root, db_path, account_name="方正")
        with harness.connect(db_path) as conn:
            conn.execute(
                """
                INSERT INTO positions
                  (trading_day, account_name, symbol, name, quantity, available_quantity,
                   cost_price, current_price, market_value, pnl, pnl_ratio, fields_json)
                VALUES ('2026-06-03', '方正', '000001', '旧持仓', 100, 100,
                        8.5, 10.0, 1000, 150, 15.0, '{}')
                """
            )
            conn.commit()
        metrics = {
            "as_of": "2026-06-03",
            "prev_close": 10.0,
            "latest_high": 10.5,
            "latest_low": 9.6,
            "ma5": 9.8,
            "ma10": 9.9,
            "ma20": 9.6,
            "ma60": 8.9,
            "high20": 10.8,
            "avg20_volume": 1_000_000,
        }
        with patch.object(right_side_watchpool, "daily_metrics", return_value=metrics):
            right_side_watchpool.install_watchpool("2026-06-03", account_name="方正", root=self.root, db_path=db_path)

        with patch.object(monitor, "launch_agent_status", return_value={"plist_exists": False}), \
             patch.object(right_side_watchpool, "daily_metrics", return_value=metrics):
            result = harness.sync_tonghuashun_positions(
                "2026-06-03",
                {
                    "account_snapshot": {"total_assets": "210000", "总市值": "1800"},
                    "positions": [{"代码": "000002", "名称": "新持仓", "现价": "9", "实际数量": "200", "可用数量": "100", "市值": "1800"}],
                },
                root=self.root,
                db_path=db_path,
                account_name="方正",
            )

        self.assertEqual("refreshed", result["monitor_refresh"]["status"])
        with harness.connect(db_path) as conn:
            active = monitor.active_rules(conn, "2026-06-03", "方正")
            inactive_old = conn.execute(
                """
                SELECT COUNT(*)
                FROM monitor_rules
                WHERE target_day = '2026-06-03'
                  AND account_name = '方正'
                  AND symbol = '000001'
                  AND status = 'inactive'
                """
            ).fetchone()[0]
        holding_rule = next(rule for rule in active if rule["symbol"] == "000002")
        plan = holding_rule["right_side_plan"]
        self.assertEqual("holding_t1_watch", plan["watch_mode"])
        self.assertEqual("2026-06-03", plan["position_day"])
        self.assertEqual(200, plan["position_quantity"])
        self.assertEqual(100, plan["available_quantity"])
        self.assertEqual(1, inactive_old)

    def test_db_day_init_and_position_calibration_feed_market_context_without_markdown(self) -> None:
        db_path = harness.init_db(self.root)
        initialized = harness.init_db_day(
            "2026-06-03",
            self.root,
            db_path,
            account_name="方正",
            daily_summary="DB-only day init",
        )
        self.assertEqual("db_only_day_initialized", initialized["mode"])
        self.assertFalse((self.root / "股票" / "实盘" / "2026-06-03").exists())

        harness.sync_tonghuashun_positions(
            "2026-06-03",
            {
                "account_snapshot": {"total_assets": 100000, "position_value": 3000},
                "positions": [
                    {"代码": "000001", "名称": "测试股份", "现价": "10", "实际数量": "100", "市值": "1000"},
                    {"代码": "000002", "名称": "弱势股份", "现价": "20", "实际数量": "100", "市值": "2000"},
                ],
            },
            root=self.root,
            db_path=db_path,
            account_name="方正",
        )
        calibration = harness.sync_position_calibrations(
            "2026-06-03",
            {
                "positions": [
                    {"代码": "000001", "名称": "测试股份", "板块": "AI PCB/测试", "策略分组": "核心观察", "置信度": "high", "证据路线": "db_test"},
                    {"代码": "000002", "名称": "弱势股份", "板块": "商业航天/测试", "策略分组": "待验证", "置信度": "medium", "证据路线": "db_test"},
                ]
            },
            root=self.root,
            db_path=db_path,
            account_name="方正",
        )
        issues = harness.validate_db_day(
            "2026-06-03",
            self.root,
            db_path,
            account_name="方正",
            require_position_calibration=True,
        )
        context = harness.market_context_draft(
            "2026-06-03",
            root=self.root,
            db_path=db_path,
            account_name="方正",
        )

        self.assertEqual(2, calibration["position_calibrations"])
        self.assertEqual([], issues)
        self.assertFalse((self.root / "股票" / "实盘" / "2026-06-03").exists())
        self.assertIn("sqlite:position_calibrations", context["market_context"]["source_files"][2])
        self.assertEqual(
            ["AI PCB", "商业航天"],
            [item["theme"] for item in context["market_context"]["a_share_horizontal"]["theme_exposure"]],
        )
        with sqlite3.connect(db_path) as conn:
            self.assertEqual(
                2,
                conn.execute(
                    "SELECT COUNT(*) FROM position_calibrations WHERE trading_day = '2026-06-03' AND account_name = '方正'"
                ).fetchone()[0],
            )

        client = TestClient(create_app(db_path, self.root))
        api_init = client.post("/api/init-db-day", json={"date": "2026-06-04", "account": "方正"})
        self.assertEqual(200, api_init.status_code)
        api_calibration = client.post("/api/sync-position-calibration?date=2026-06-04&account=方正", json={
            "payload": {
                "positions": [
                    {"symbol": "000003", "name": "API测试", "calibrated_sector": "数据中心/测试", "strategy_bucket": "观察", "confidence": "high", "evidence_route": "api"}
                ]
            }
        })
        self.assertEqual(200, api_calibration.status_code)
        self.assertEqual(1, api_calibration.json()["position_calibrations"])
        api_summary = client.get("/api/summary?date=2026-06-04&account=方正").json()
        self.assertEqual("000003", api_summary["position_calibrations"][0]["symbol"])
        api_position_calibrations = client.get("/api/position-calibrations?date=2026-06-04&account=方正").json()
        self.assertEqual("数据中心/测试", api_position_calibrations[0]["calibrated_sector"])
        self.assertFalse((self.root / "股票" / "实盘" / "2026-06-04").exists())

    def test_market_context_draft_summarizes_portfolio_without_rotation(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        write_json_block(day / "output" / "10_操作复盘.md", {
            "account_snapshot": {"position_ratio": 60.5},
            "positions": [
                {"symbol": "000001", "name": "测试股份", "quantity": 100, "market_value": 1000, "pnl": 100, "pnl_ratio": 10, "holding_type": "测试强势"},
                {"symbol": "000002", "name": "弱势股份", "quantity": 100, "market_value": 900, "pnl": -50, "pnl_ratio": -5, "holding_type": "测试弱势"},
            ],
        })
        write_json_block(day / "output" / "50_持仓板块校准.md", {
            "positions": [
                {"symbol": "000001", "name": "测试股份", "calibrated_sector": "AI PCB/测试", "strategy_bucket": "核心观察", "confidence": "high", "evidence_route": "test"},
                {"symbol": "000002", "name": "弱势股份", "calibrated_sector": "商业航天/测试", "strategy_bucket": "待验证", "confidence": "medium", "evidence_route": "test"},
            ],
        })

        preview = harness.market_context_draft(
            "2026-06-03",
            root=self.root,
            allow_legacy_markdown=True,
        )
        written = harness.market_context_draft(
            "2026-06-03",
            root=self.root,
            write=True,
            allow_legacy_markdown=True,
        )
        data = harness.first_json_block(day / "output" / "60_市场横向对比.md")

        self.assertEqual("preview", preview["mode"])
        self.assertEqual(2, preview["market_context"]["a_share_horizontal"]["active_position_count"])
        self.assertEqual("missing", preview["market_context"]["rotation_signal"]["status"])
        self.assertIn("tech-rotation-once", preview["market_context"]["rotation_signal"]["next_command"])
        self.assertEqual("written", written["mode"])
        self.assertEqual("2026-06-03", data["market_context"]["date"])

    def test_validate_day_rejects_advice_without_logic(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")
        write_json_block(day / "output" / "40_明日操作计划.md", {
            "daily_action_plans": [{
                "symbol": "000001",
                "name": "测试股份",
                "action": "正T",
            }],
        })
        issues = harness.validate_day(day, self.root, db_path)
        self.assertTrue(any("missing required advice logic field: logic_summary" in issue for issue in issues))

    def test_validate_day_rejects_buy_without_verified_research(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")
        unverified = advice_logic(research_check={
            "sector": "用户待确认板块",
            "sector_source_type": "user_confirmed_pending_source",
            "research_status": "user_confirmed_needs_followup",
            "sector_confidence": "low",
            "sources": [{
                "title": "用户口头确认",
                "path_or_url": "conversation",
                "checked_at": "2026-06-03T15:00:00+08:00",
                "key_finding": "还没有Go报告、公告或独立网页来源。",
            }],
            "unresolved_gaps": ["需要独立调研"],
        })
        write_json_block(day / "output" / "40_明日操作计划.md", {
            "daily_action_plans": [{
                "symbol": "000001",
                "name": "测试股份",
                "action": "买入观察",
                **unverified,
            }],
        })

        issues = harness.validate_day(day, self.root, db_path)

        self.assertTrue(any("verified research_check required before action: 买入观察" in issue for issue in issues))

    def test_validate_day_rejects_research_task_lead_without_task(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")
        write_json_block(day / "output" / "02_信息线索收件箱.md", {
            "information_leads": [discovery_lead(verification_status="research_task")],
        })
        write_json_block(day / "output" / "03_主动研究任务.md", {
            "research_tasks": [],
        })

        issues = harness.validate_day(day, self.root, db_path)

        self.assertTrue(any("missing research task for lead_id: L20260603-001" in issue for issue in issues))

    def test_validate_day_rejects_buy_action_without_entry_card(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")
        write_json_block(day / "output" / "40_明日操作计划.md", {
            "daily_action_plans": [{
                "symbol": "000001",
                "name": "测试股份",
                "action": "买入观察",
                "trigger_condition": "回踩确认",
                "price_or_indicator_range": "10-11",
                "position_limit": "100股",
                "base_position_protection": "无",
                "invalidation": "跌破10",
                "forbidden_conditions": "禁止追高",
                "evidence_gap": "无",
                "priority": "P1",
                "risk_level": "medium",
                "status": "waiting",
                **advice_logic(),
            }],
        })

        issues = harness.validate_day(day, self.root, db_path)

        self.assertTrue(any("entry_card_id required before action: 买入观察" in issue for issue in issues))

    def test_validate_day_rejects_incomplete_evidence_review(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")
        write_evidence_reviews(day, evidence_result(
            status="maybe",
            source_title="",
            evidence_id="1",
        ))

        issues = harness.validate_day(day, self.root, db_path)

        self.assertTrue(any("missing source_title" in issue for issue in issues))
        self.assertTrue(any("status must be one of" in issue for issue in issues))
        self.assertTrue(any("evidence_id must look like E01" in issue for issue in issues))

    def test_validate_day_accepts_buy_action_with_entry_card(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")
        write_discovery_and_entry_card(day)
        write_json_block(day / "output" / "40_明日操作计划.md", {
            "daily_action_plans": [{
                "symbol": "000001",
                "name": "测试股份",
                "action": "买入观察",
                "trigger_condition": "回踩确认",
                "price_or_indicator_range": "10-11",
                "position_limit": "100股",
                "base_position_protection": "无",
                "invalidation": "跌破10",
                "forbidden_conditions": "禁止追高",
                "evidence_gap": "无",
                "priority": "P1",
                "risk_level": "medium",
                "status": "waiting",
                "source_lead_ids": ["L20260603-001"],
                "entry_card_id": "C20260603-001",
                **advice_logic(),
            }],
        })

        issues = harness.validate_day(day, self.root, db_path)

        self.assertEqual([], issues)

    def test_pre_trade_check_blocks_buy_without_approved_card(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day, entry_card(
            card_id="C20260603-VIOLATION",
            status="violation_review_only",
            position_budget="新增仓位0",
        ))

        result = harness.pre_trade_check("2026-06-03", "000001", "买入", self.root, allow_legacy_markdown=True)

        self.assertEqual("blocked", result["decision"])
        self.assertEqual(2, result["cli_exit_code"])
        self.assertFalse(result["trade_permission"])
        self.assertFalse(result["live_trigger_checked"])
        self.assertFalse(result["account_freshness_checked"])
        self.assertFalse(result["portfolio_risk_checked"])
        self.assertFalse(result["t1_checked"])
        self.assertIn("未找到 approved_observation", result["reason"])
        self.assertEqual("C20260603-VIOLATION", result["matched_entry_cards"][0]["card_id"])
        self.assertEqual("R20260603-001", result["matched_research_tasks"][0]["task_id"])

    def test_pre_trade_check_keeps_non_buy_action_as_review(self) -> None:
        harness.init_day("2026-06-03", self.root)

        result = harness.pre_trade_check(
            "2026-06-03",
            "000001",
            "卖出/减仓",
            self.root,
            allow_legacy_markdown=True,
        )

        self.assertEqual("review", result["decision"])
        self.assertEqual(0, result["cli_exit_code"])
        self.assertFalse(result["trade_permission"])
        self.assertEqual("risk_reducing", result["action_classification"])
        self.assertIn("减风险动作", result["reason"])

    def test_pre_trade_check_routes_risk_increasing_and_unknown_actions_fail_closed(self) -> None:
        harness.init_day("2026-06-03", self.root)

        for action in ("加仓", "正T", "反T", "add", "increase", "buyback"):
            with self.subTest(action=action):
                result = harness.pre_trade_check(
                    "2026-06-03",
                    "000001",
                    action,
                    self.root,
                    allow_legacy_markdown=True,
                )
                self.assertEqual("risk_increasing_or_complex_buyback", result["action_classification"])
                self.assertEqual("blocked", result["decision"])
                self.assertEqual(2, result["cli_exit_code"])
                self.assertIn("approved_observation", result["reason"])

        for action in ("调仓", "buyer"):
            with self.subTest(action=action):
                result = harness.pre_trade_check(
                    "2026-06-03",
                    "000001",
                    action,
                    self.root,
                    allow_legacy_markdown=True,
                )
                self.assertEqual("unknown", result["action_classification"])
                self.assertEqual("blocked", result["decision"])
                self.assertIn("未知动作已阻断", result["reason"])

        observation = harness.pre_trade_check(
            "2026-06-03",
            "000001",
            "不操作",
            self.root,
            allow_legacy_markdown=True,
        )
        self.assertEqual("observation_only", observation["action_classification"])
        self.assertEqual("review", observation["decision"])
        self.assertFalse(observation["trade_permission"])

    def test_pre_trade_check_marks_complete_buy_plan_ready_wait_trigger(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day)
        write_evidence_reviews(day, *confirmed_evidence_set())
        write_json_block(day / "output" / "40_明日操作计划.md", {
            "daily_action_plans": [{
                "symbol": "000001",
                "name": "测试股份",
                "action": "买入观察",
                "trigger_condition": "回踩确认",
                "price_or_indicator_range": "10-11",
                "position_limit": "100股",
                "base_position_protection": "无",
                "invalidation": "跌破10",
                "forbidden_conditions": "禁止追高",
                "evidence_gap": "无",
                "priority": "P1",
                "risk_level": "medium",
                "status": "waiting",
                "source_lead_ids": ["L20260603-001"],
                "entry_card_id": "C20260603-001",
                **advice_logic(),
            }],
        })

        result = harness.pre_trade_check("2026-06-03", "000001", "买入", self.root, allow_legacy_markdown=True)

        self.assertEqual("PLAN_READY_WAIT_TRIGGER", result["decision"])
        self.assertEqual(3, result["cli_exit_code"])
        self.assertEqual({
            "review": 0,
            "blocked": 2,
            "PLAN_READY_WAIT_TRIGGER": 3,
        }, result["cli_exit_code_contract"])
        self.assertFalse(result["trade_permission"])
        self.assertFalse(result["live_trigger_checked"])
        self.assertFalse(result["account_freshness_checked"])
        self.assertFalse(result["portfolio_risk_checked"])
        self.assertFalse(result["t1_checked"])
        self.assertIn("不构成交易许可", result["reason"])
        self.assertEqual({
            "live_trigger",
            "account_freshness",
            "portfolio_risk",
            "t_plus_one_and_available_quantity",
        }, set(result["not_checked"]))
        self.assertEqual("C20260603-001", result["matched_entry_cards"][0]["card_id"])

    def test_pre_trade_check_recursively_sanitizes_plan_output_without_mutating_sqlite(self) -> None:
        db_path = self.ingest_research_only_leak_fixture()

        result = harness.pre_trade_check(
            "2026-06-03",
            "000001",
            "正T",
            root=self.root,
            db_path=db_path,
        )

        self.assertEqual("blocked", result["decision"])
        self.assertEqual("risk_increasing_or_complex_buyback", result["action_classification"])
        self.assertEqual("研究观察/等待补证据", result["action"])
        risk_plan, defensive_plan = result["matched_action_plans"]
        self.assertEqual("研究观察/等待补证据", risk_plan["action"])
        self.assertEqual("研究观察/等待补证据", risk_plan["action_plan"])
        self.assertEqual("研究观察/等待补证据", risk_plan["trade_status"])
        self.assertEqual("研究观察/等待补证据", risk_plan["trade_sequence"])
        self.assertEqual("研究观察/等待补证据", risk_plan["t_sequence"])
        self.assertEqual("研究观察/等待补证据", risk_plan["execution_sequence"])
        self.assertEqual("研究观察/等待补证据", risk_plan["transaction_sequence"])
        self.assertEqual("研究观察/等待补证据", risk_plan["sequence_action"])
        self.assertEqual(0, risk_plan["position_limit"])
        self.assertEqual(0, risk_plan["position_budget"])
        self.assertEqual(0, risk_plan["quantity"])
        self.assertEqual(0, risk_plan["available_quantity"])
        self.assertEqual(0, risk_plan["share_count"])
        self.assertEqual(
            "价格10.50元、风险2%不变；保留数量已隐藏、数量已隐藏、数量已隐藏和数量已隐藏",
            risk_plan["base_position_protection"],
        )
        self.assertFalse(risk_plan["trade_permission"])
        self.assertEqual([], risk_plan["trade_nodes"])
        self.assertEqual([], risk_plan["execution_steps"])
        self.assertEqual([], risk_plan["decision_points"])
        self.assertEqual("研究观察/等待补证据", risk_plan["fields_json"]["action"])
        self.assertEqual("研究观察/等待补证据", risk_plan["fields_json"]["trade_sequence"])
        self.assertEqual(0, risk_plan["fields_json"]["quantity"])
        self.assertEqual([], risk_plan["fields_json"]["trade_nodes"])
        self.assertEqual("防御风险复核", defensive_plan["action"])
        self.assertEqual(0, result["matched_entry_cards"][0]["position_budget"])

        with sqlite3.connect(db_path) as conn:
            stored = conn.execute(
                "SELECT action, position_limit, fields_json FROM daily_action_plans WHERE action = '正T'"
            ).fetchone()
        stored_fields = json.loads(stored[2])
        self.assertEqual("正T", stored[0])
        self.assertEqual("700股", stored[1])
        self.assertEqual(700, stored_fields["quantity"])
        self.assertEqual("加仓", stored_fields["fields_json"]["action"])

        client = TestClient(create_app(db_path, self.root))
        api = client.get("/api/pre-trade-check?date=2026-06-03&symbol=000001&action=正T")
        page = client.get("/pre-trade-check?date=2026-06-03&symbol=000001&action=正T")
        self.assertEqual(200, api.status_code)
        self.assertEqual("研究观察/等待补证据", api.json()["matched_action_plans"][0]["action"])
        self.assertEqual(0, api.json()["matched_action_plans"][0]["position_limit"])
        self.assertEqual(200, page.status_code)
        self.assertIn("研究观察/等待补证据", page.text)
        self.assertNotIn("<td>正T</td>", page.text)
        self.assertNotIn("700股", page.text)
        self.assertNotIn("600股", page.text)

    def test_daily_readiness_api_recursively_sanitizes_all_plan_views(self) -> None:
        db_path = self.ingest_research_only_leak_fixture()
        client = TestClient(create_app(db_path, self.root))

        response = client.get(
            "/api/daily-readiness?date=2026-06-03&agenda_id=A20260603-001&symbol=000001&action=正T"
        )

        self.assertEqual(200, response.status_code)
        payload = response.json()
        self.assertFalse(payload["trade_permission"]["granted"])
        self.assertFalse(payload["trade_permission_granted"])
        self.assertEqual("研究观察/等待补证据", payload["input"]["action"])
        self.assertEqual("研究观察/等待补证据", payload["action_plan_preview"]["action"])
        self.assertEqual(0, payload["action_plan_preview"]["position_limit"])
        self.assertEqual([], payload["action_plan_preview"]["execution_steps"])
        self.assertEqual([], payload["action_plan_preview"]["decision_points"])
        self.assertEqual("研究观察/等待补证据", payload["matched_action_plans"][0]["action"])
        self.assertEqual(0, payload["matched_action_plans"][0]["position_limit"])
        self.assertEqual("研究观察/等待补证据", payload["pre_trade_check"]["matched_action_plans"][0]["action"])
        self.assertEqual(0, payload["matched_entry_cards"][0]["position_budget"])

    def test_pre_trade_check_cli_exit_codes_and_help_are_non_permissioning(self) -> None:
        cases = (
            ("review", 0),
            ("blocked", 2),
            ("PLAN_READY_WAIT_TRIGGER", 3),
        )
        for decision, expected_exit in cases:
            with self.subTest(decision=decision), \
                 patch.object(harness, "pre_trade_check", return_value={"decision": decision}), \
                 patch("builtins.print"):
                exit_code = harness.main([
                    "pre-trade-check",
                    "--date", "2026-06-03",
                    "--symbol", "000001",
                    "--action", "买入",
                ])
            self.assertEqual(expected_exit, exit_code)

        help_output = io.StringIO()
        with contextlib.redirect_stdout(help_output), self.assertRaises(SystemExit) as raised:
            harness.build_parser().parse_args(["pre-trade-check", "--help"])
        self.assertEqual(0, raised.exception.code)
        self.assertIn("review=0", help_output.getvalue())
        self.assertIn("blocked=2", help_output.getvalue())
        self.assertIn("PLAN_READY_WAIT_TRIGGER=3", help_output.getvalue())
        self.assertIn("No result grants trade permission", help_output.getvalue())

    def test_pre_trade_check_blocks_approved_card_without_evidence_recheck(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day)
        write_json_block(day / "output" / "40_明日操作计划.md", {
            "daily_action_plans": [{
                "symbol": "000001",
                "name": "测试股份",
                "action": "买入观察",
                "trigger_condition": "回踩确认",
                "price_or_indicator_range": "10-11",
                "position_limit": "100股",
                "base_position_protection": "无",
                "invalidation": "跌破10",
                "forbidden_conditions": "禁止追高",
                "evidence_gap": "无",
                "priority": "P1",
                "risk_level": "medium",
                "status": "waiting",
                "source_lead_ids": ["L20260603-001"],
                "entry_card_id": "C20260603-001",
                **advice_logic(),
            }],
        })

        result = harness.pre_trade_check("2026-06-03", "000001", "买入", self.root, allow_legacy_markdown=True)

        self.assertEqual("blocked", result["decision"])
        self.assertIn("证据回连复核", result["reason"])
        self.assertEqual("blocked", result["entry_card_evidence_gates"]["C20260603-001"]["status"])

    def test_pre_trade_check_blocks_entry_card_agenda_symbol_mismatch(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day, entry_card(
            symbol="000002",
            name="错配股份",
        ))
        write_evidence_reviews(day, *confirmed_evidence_set())
        write_json_block(day / "output" / "40_明日操作计划.md", {
            "daily_action_plans": [{
                "symbol": "000002",
                "name": "错配股份",
                "action": "买入观察",
                "trigger_condition": "回踩确认",
                "price_or_indicator_range": "10-11",
                "position_limit": "100股",
                "base_position_protection": "无",
                "invalidation": "跌破10",
                "forbidden_conditions": "禁止追高",
                "evidence_gap": "无",
                "priority": "P1",
                "risk_level": "medium",
                "status": "waiting",
                "source_lead_ids": ["L20260603-001"],
                "entry_card_id": "C20260603-001",
                **advice_logic(),
            }],
        })

        result = harness.pre_trade_check("2026-06-03", "000002", "买入", self.root, allow_legacy_markdown=True)
        gate = result["entry_card_evidence_gates"]["C20260603-001"]

        self.assertEqual("blocked", result["decision"])
        self.assertEqual("blocked", gate["status"])
        self.assertTrue(any(item["issue"] == "agenda_symbol_mismatch" for item in gate["issues"]))

    def test_pre_trade_check_blocks_draft_or_placeholder_buy_plan(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")
        write_discovery_and_entry_card(day)
        write_evidence_reviews(day, *confirmed_evidence_set())
        draft = harness.action_plan_draft(
            "2026-06-03",
            card_id="C20260603-001",
            root=self.root,
            write=True,
            allow_legacy_markdown=True,
        )

        result = harness.pre_trade_check("2026-06-03", "000001", "买入", self.root, allow_legacy_markdown=True)
        issues = harness.validate_day(day, self.root, db_path)

        self.assertEqual("inserted", draft["mode"])
        self.assertEqual("买入观察", draft["plan"]["action"])
        self.assertIn("execution_status_is_draft", draft["execution_issues"])
        self.assertEqual("blocked", result["decision"])
        self.assertIn("草稿/占位", result["reason"])
        self.assertTrue(any("buy action plan still draft" in issue for issue in issues))

        concrete = dict(draft["plan"])
        concrete.update({
            "trigger_condition": "回踩确认且放量站回分时均价线",
            "price_or_indicator_range": "10.00-10.80 或量比大于1.5且不追高",
            "position_limit": "不超过总资产2%，首笔100股",
            "invalidation": "跌破10.00或证据被证伪",
            "forbidden_conditions": "禁止追高，禁止二手信息刺激买入",
            "status": "waiting",
            "execution_status": "waiting",
        })
        write_json_block(day / "output" / "40_明日操作计划.md", {
            "daily_action_plans": [concrete],
        })
        plan_ready = harness.pre_trade_check("2026-06-03", "000001", "买入", self.root, allow_legacy_markdown=True)

        self.assertEqual("PLAN_READY_WAIT_TRIGGER", plan_ready["decision"])
        self.assertEqual([], harness.validate_day(day, self.root, db_path))

    def test_pre_trade_check_dashboard_blocks_violation_card(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day, entry_card(
            card_id="C20260603-VIOLATION",
            status="violation_review_only",
            position_budget="新增仓位0",
        ))
        ingest_legacy_fixture_into_db(self.root, db_path)

        client = TestClient(create_app(db_path, self.root))
        response = client.get("/api/pre-trade-check?date=2026-06-03&symbol=000001&action=买入")

        self.assertEqual(200, response.status_code)
        self.assertEqual("blocked", response.json()["decision"])
        self.assertEqual("C20260603-VIOLATION", response.json()["matched_entry_cards"][0]["card_id"])

        page = client.get("/pre-trade-check?date=2026-06-03&symbol=000001&action=买入")
        self.assertEqual(200, page.status_code)
        self.assertIn("blocked", page.text)
        self.assertIn("C20260603-VIOLATION", page.text)

    def test_pre_trade_check_dashboard_marks_approved_card_and_plan_ready(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day)
        write_evidence_reviews(day, *confirmed_evidence_set())
        write_json_block(day / "output" / "40_明日操作计划.md", {
            "daily_action_plans": [{
                "symbol": "000001",
                "name": "测试股份",
                "action": "买入观察",
                "trigger_condition": "回踩确认",
                "price_or_indicator_range": "10-11",
                "position_limit": "100股",
                "base_position_protection": "无",
                "invalidation": "跌破10",
                "forbidden_conditions": "禁止追高",
                "evidence_gap": "无",
                "priority": "P1",
                "risk_level": "medium",
                "status": "waiting",
                "source_lead_ids": ["L20260603-001"],
                "entry_card_id": "C20260603-001",
                **advice_logic(),
            }],
        })
        ingest_legacy_fixture_into_db(self.root, db_path)

        client = TestClient(create_app(db_path, self.root))
        response = client.get("/api/pre-trade-check?date=2026-06-03&symbol=000001&action=买入")

        self.assertEqual(200, response.status_code)
        self.assertEqual("PLAN_READY_WAIT_TRIGGER", response.json()["decision"])
        self.assertIn("live_trigger", response.json()["not_checked"])
        self.assertEqual("C20260603-001", response.json()["matched_entry_cards"][0]["card_id"])
        self.assertEqual("研究观察/等待补证据", response.json()["matched_action_plans"][0]["action"])
        self.assertEqual(0, response.json()["matched_action_plans"][0]["position_limit"])

    def test_research_agenda_prioritizes_trade_violation_then_loss_gap(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day, entry_card(
            card_id="C20260603-VIOLATION",
            status="violation_review_only",
            position_budget="新增仓位0",
        ))
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "研究队列测试",
            "account_snapshot": {"total_assets": 100000},
            "positions": [
                {
                    "symbol": "000001",
                    "name": "测试股份",
                    "quantity": 100,
                    "pnl_ratio": 2,
                    "holding_type": "高波动观察仓",
                },
                {
                    "symbol": "000002",
                    "name": "亏损股份",
                    "quantity": 100,
                    "pnl_ratio": -6,
                    "holding_type": "待验证亏损仓",
                },
            ],
            "trades": [{
                "trade_time": "10:30",
                "symbol": "000001",
                "name": "测试股份",
                "side": "买入",
                "price": 10,
                "quantity": 100,
                "trade_point_review": "未等建仓卡买入。",
                "reasonableness": "不合理",
                "review_detail": "该笔交易没有批准建仓卡。",
                "improvement": "次日禁止加仓，先补证据。",
                "signal_origin": "emotion_compensation",
                "pre_trade_plan_status": "no_card_violation",
                "secondary_source_influence": "xueqiu",
                "entry_card_id": "NONE",
                "violation_fix": "补线索和建仓卡前不再买入。",
            }],
        })

        agenda = harness.research_agenda("2026-06-03", self.root, limit=2, allow_legacy_markdown=True)

        self.assertEqual(2, len(agenda["agenda_items"]))
        self.assertEqual("trade_violation", agenda["agenda_items"][0]["source"])
        self.assertEqual("P0", agenda["agenda_items"][0]["priority"])
        self.assertEqual("000001", agenda["agenda_items"][0]["symbol"])
        self.assertEqual(["R20260603-001"], agenda["agenda_items"][0]["existing_task_ids"])
        self.assertEqual(["C20260603-VIOLATION"], agenda["agenda_items"][0]["existing_card_ids"])
        self.assertEqual("holding_gap", agenda["agenda_items"][1]["source"])
        self.assertEqual("P1", agenda["agenda_items"][1]["priority"])
        self.assertEqual("000002", agenda["agenda_items"][1]["symbol"])

    def test_research_agenda_adds_selection_observation_focus(self) -> None:
        harness.init_day("2026-06-03", self.root)
        write_selection_observation(self.root)

        agenda = harness.research_agenda("2026-06-03", self.root, limit=5, allow_legacy_markdown=True)
        packet = harness.research_packet("2026-06-03", symbol="002463", root=self.root, allow_legacy_markdown=True)

        self.assertEqual("002463", agenda["selection_mining_focus"][0]["symbol"])
        self.assertEqual("company_performance", agenda["selection_mining_focus"][0]["weakest_factor"])
        self.assertEqual("selection_observation_gap", agenda["agenda_items"][0]["source"])
        self.assertEqual("002463", packet["agenda_item"]["symbol"])
        self.assertEqual("selection_observation_gap", packet["agenda_item"]["source"])
        self.assertTrue(any("H1" in item["evidence"] for item in packet["evidence_checklist"]))
        h1_gap = next(item for item in packet["evidence_checklist"] if item["evidence"] == "H1硬触发未出现")
        self.assertEqual("公司公告", h1_gap["priority_routes"][0])
        self.assertTrue(any(item["evidence_id"] == h1_gap["evidence_id"] for item in packet["official_refresh_tasks"]))
        self.assertTrue(any(route["route"] == "research_system/selection_strategy.md" for route in packet["source_routes"]))

    def test_source_radar_reports_local_routes_without_trade_signal(self) -> None:
        write_selection_observation(self.root)
        go_root = self.root / "Go"
        write_go_source(go_root, "AIPC/ai_2026_2027_next_trigger_execution_matrix_2026-06-04.md")

        radar = harness.source_radar(self.root, go_root)

        self.assertEqual("route_gap", radar["radar_state"])
        self.assertTrue(radar["counts"]["fresh"] >= 2)
        self.assertTrue(radar["counts"]["missing"] >= 1)
        routes = {item["source_id"]: item for item in radar["routes"]}
        self.assertEqual("fresh", routes["a_stock_selection_observation"]["status"])
        self.assertEqual("fresh", routes["go_next_trigger_matrix"]["status"])
        self.assertIn("不生成买入", radar["rule"])

    def test_research_agenda_dashboard_api_and_page(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        write_selection_observation(self.root)
        write_discovery_and_entry_card(day, entry_card(
            card_id="C20260603-VIOLATION",
            status="violation_review_only",
            position_budget="新增仓位0",
        ))
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "研究队列看板测试",
            "account_snapshot": {"total_assets": 100000},
            "positions": [],
            "trades": [{
                "trade_time": "10:30",
                "symbol": "000001",
                "name": "测试股份",
                "side": "买入",
                "price": 10,
                "quantity": 100,
                "trade_point_review": "未等建仓卡买入。",
                "reasonableness": "不合理",
                "review_detail": "该笔交易没有批准建仓卡。",
                "improvement": "次日禁止加仓，先补证据。",
                "signal_origin": "emotion_compensation",
                "pre_trade_plan_status": "no_card_violation",
                "secondary_source_influence": "xueqiu",
                "entry_card_id": "NONE",
                "violation_fix": "补线索和建仓卡前不再买入。",
            }],
        })
        ingest_legacy_fixture_into_db(self.root, db_path)

        client = TestClient(create_app(db_path, self.root))
        response = client.get("/api/research-agenda?date=2026-06-03")

        self.assertEqual(200, response.status_code)
        self.assertEqual("trade_violation", response.json()["agenda_items"][0]["source"])
        self.assertEqual("C20260603-VIOLATION", response.json()["agenda_items"][0]["existing_card_ids"][0])
        self.assertEqual("002463", response.json()["selection_mining_focus"][0]["symbol"])
        self.assertIn("source_radar", response.json())
        self.assertIn("routes", response.json()["source_radar"])

        page = client.get("/discovery?date=2026-06-03")
        self.assertEqual(200, page.status_code)
        self.assertIn("今日主动研究队列", page.text)
        self.assertIn("trade_violation", page.text)
        self.assertIn("主动挖掘焦点", page.text)
        self.assertIn("沪电股份", page.text)
        self.assertIn("来源雷达", page.text)

    def test_research_packet_expands_agenda_into_evidence_standards(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day, entry_card(
            card_id="C20260603-VIOLATION",
            status="violation_review_only",
            position_budget="新增仓位0",
        ))
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "研究证据包测试",
            "account_snapshot": {"total_assets": 100000},
            "positions": [],
            "trades": [{
                "trade_time": "10:30",
                "symbol": "000001",
                "name": "测试股份",
                "side": "买入",
                "price": 10,
                "quantity": 100,
                "trade_point_review": "未等建仓卡买入。",
                "reasonableness": "不合理",
                "review_detail": "该笔交易没有批准建仓卡。",
                "improvement": "次日禁止加仓，先补证据。",
                "signal_origin": "emotion_compensation",
                "pre_trade_plan_status": "no_card_violation",
                "secondary_source_influence": "xueqiu",
                "entry_card_id": "NONE",
                "violation_fix": "补线索和建仓卡前不再买入。",
            }],
        })

        packet = harness.research_packet("2026-06-03", agenda_id="A20260603-001", root=self.root, allow_legacy_markdown=True)

        self.assertEqual("000001", packet["agenda_item"]["symbol"])
        self.assertEqual("trade_violation", packet["agenda_item"]["source"])
        financial = next(item for item in packet["evidence_checklist"] if "毛利" in item["evidence"])
        self.assertIn("经营现金流", financial["acceptance_standard"])
        self.assertTrue(any(route in {"公司公告", "定期报告"} for route in financial["priority_routes"]))
        trade_structure = next(item for item in packet["evidence_checklist"] if "买点" in item["evidence"])
        self.assertEqual("sqlite:daily_action_plans", trade_structure["priority_routes"][0])
        self.assertIn("未完成本研究包前禁止新增买入", packet["decision_rules"][-1])
        self.assertEqual("sqlite:entry_cards", packet["record_targets"][0]["file"])

    def test_research_packet_dashboard_api_and_page(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day, entry_card(
            card_id="C20260603-VIOLATION",
            status="violation_review_only",
            position_budget="新增仓位0",
        ))
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "研究证据包页面测试",
            "account_snapshot": {"total_assets": 100000},
            "positions": [],
            "trades": [{
                "trade_time": "10:30",
                "symbol": "000001",
                "name": "测试股份",
                "side": "买入",
                "price": 10,
                "quantity": 100,
                "trade_point_review": "未等建仓卡买入。",
                "reasonableness": "不合理",
                "review_detail": "该笔交易没有批准建仓卡。",
                "improvement": "次日禁止加仓，先补证据。",
                "signal_origin": "emotion_compensation",
                "pre_trade_plan_status": "no_card_violation",
                "secondary_source_influence": "xueqiu",
                "entry_card_id": "NONE",
                "violation_fix": "补线索和建仓卡前不再买入。",
            }],
        })
        ingest_legacy_fixture_into_db(self.root, db_path)

        client = TestClient(create_app(db_path, self.root))
        response = client.get("/api/research-packet?date=2026-06-03&agenda_id=A20260603-001")

        self.assertEqual(200, response.status_code)
        self.assertEqual("000001", response.json()["agenda_item"]["symbol"])
        self.assertTrue(response.json()["evidence_checklist"])

        page = client.get("/research-packet?date=2026-06-03&agenda_id=A20260603-001")
        self.assertEqual(200, page.status_code)
        self.assertIn("主动研究证据包", page.text)
        self.assertIn("证据清单", page.text)
        self.assertIn("官方刷新任务", page.text)

    def test_official_refresh_sheet_builds_write_back_evidence_stubs(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day, entry_card(
            card_id="C20260603-VIOLATION",
            status="violation_review_only",
            position_budget="新增仓位0",
        ))
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "官方刷新记录单测试",
            "account_snapshot": {"total_assets": 100000},
            "positions": [],
            "trades": [{
                "trade_time": "10:30",
                "symbol": "000001",
                "name": "测试股份",
                "side": "买入",
                "price": 10,
                "quantity": 100,
                "trade_point_review": "未等建仓卡买入。",
                "reasonableness": "不合理",
                "review_detail": "该笔交易没有批准建仓卡。",
                "improvement": "次日禁止加仓，先补证据。",
                "signal_origin": "emotion_compensation",
                "pre_trade_plan_status": "no_card_violation",
                "secondary_source_influence": "xueqiu",
                "entry_card_id": "NONE",
                "violation_fix": "补线索和建仓卡前不再买入。",
            }],
        })

        sheet = harness.official_refresh_sheet("2026-06-03", agenda_id="A20260603-001", root=self.root, allow_legacy_markdown=True)
        write_evidence_reviews(day, *sheet["evidence_results"])
        decision = harness.research_decision("2026-06-03", agenda_id="A20260603-001", root=self.root, allow_legacy_markdown=True)

        self.assertEqual("sqlite:evidence_reviews:2026-06-03:兴业 (requires init-db-day)", sheet["write_back_target"])
        self.assertEqual(2, len(sheet["evidence_results"]))
        first = sheet["evidence_results"][0]
        for field in harness.EVIDENCE_RESULT_REQUIRED_FIELDS:
            self.assertTrue(first.get(field), field)
        self.assertEqual("missing", first["status"])
        self.assertTrue(first["official_refresh_attempts"])
        first_attempt = first["official_refresh_attempts"][0]
        self.assertEqual("not_checked", first_attempt["route_status"])
        self.assertEqual("CNINFO", first_attempt["official_platform"])
        self.assertIn("000001", first_attempt["search_query"])
        self.assertIn("cninfo.com.cn", first_attempt["primary_url"])
        self.assertIn("路线限制", first_attempt["check_rule"])
        self.assertEqual("blocked", decision["official_refresh_gate"]["status"])

        ingest_legacy_fixture_into_db(self.root, db_path)
        client = TestClient(create_app(db_path, self.root))
        response = client.get("/api/official-refresh?date=2026-06-03&agenda_id=A20260603-001")
        self.assertEqual(200, response.status_code)
        self.assertEqual(2, len(response.json()["evidence_results"]))

        page = client.get("/official-refresh?date=2026-06-03&agenda_id=A20260603-001")
        self.assertEqual(200, page.status_code)
        self.assertIn("官方刷新记录单", page.text)
        self.assertIn("CNINFO", page.text)
        self.assertIn("路线限制", page.text)
        self.assertIn("写回草稿", page.text)
        self.assertIn("official_refresh_attempts", page.text)

    def test_record_evidence_result_writes_day_file_and_updates_decision(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day, entry_card(
            card_id="C20260603-VIOLATION",
            status="violation_review_only",
            position_budget="新增仓位0",
        ))
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "证据回填测试",
            "account_snapshot": {"total_assets": 100000},
            "positions": [],
            "trades": [{
                "trade_time": "10:30",
                "symbol": "000001",
                "name": "测试股份",
                "side": "买入",
                "price": 10,
                "quantity": 100,
                "trade_point_review": "未等建仓卡买入。",
                "reasonableness": "不合理",
                "review_detail": "该笔交易没有批准建仓卡。",
                "improvement": "次日禁止加仓，先补证据。",
                "signal_origin": "emotion_compensation",
                "pre_trade_plan_status": "no_card_violation",
                "secondary_source_influence": "xueqiu",
                "entry_card_id": "NONE",
                "violation_fix": "补线索和建仓卡前不再买入。",
            }],
        })

        result = harness.record_evidence_result(
            "2026-06-03",
            agenda_id="A20260603-001",
            evidence_id="E02",
            status="route_limited",
            attempt_route="公司公告",
            route_error="SSL EOF",
            root=self.root,
            allow_legacy_markdown=True,
        )
        data = harness.first_json_block(day / "output" / "04_证据核验记录.md")
        items = data["evidence_results"]
        first = items[0]

        self.assertEqual("inserted", result["mode"])
        self.assertEqual(1, len(items))
        self.assertEqual("000001", first["symbol"])
        self.assertEqual("route_limited", first["status"])
        self.assertIn("SSL EOF", first["route_error"])
        self.assertTrue(first["official_refresh_attempts"])
        self.assertEqual("route_limited", first["official_refresh_attempts"][0]["route_status"])
        self.assertEqual("blocked", result["decision"]["decision"])

        first_without_symbol = dict(first)
        first_without_symbol.pop("symbol")
        write_json_block(day / "output" / "04_证据核验记录.md", {
            "evidence_results": [first_without_symbol],
        })
        updated = harness.record_evidence_result(
            "2026-06-03",
            agenda_id="A20260603-001",
            evidence_id="E02",
            status="missing",
            attempt_route="公司公告",
            route_error="未找到可确认披露",
            root=self.root,
            allow_legacy_markdown=True,
        )
        data = harness.first_json_block(day / "output" / "04_证据核验记录.md")

        self.assertEqual("updated", updated["mode"])
        self.assertEqual(1, len(data["evidence_results"]))
        self.assertEqual("000001", data["evidence_results"][0]["symbol"])
        self.assertEqual("missing", data["evidence_results"][0]["status"])

    def test_v2_write_defaults_reject_markdown_fallback_without_db_day(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day)
        write_evidence_reviews(day, *confirmed_evidence_set())
        original_evidence = harness.first_json_block(day / "output" / "04_证据核验记录.md")

        with self.assertRaisesRegex(harness.HarnessError, "DB-first (read|write) requires an initialized DB day"):
            harness.record_evidence_result(
                "2026-06-03",
                agenda_id="A20260603-001",
                evidence_id="E02",
                status="missing",
                root=self.root,
            )
        with self.assertRaisesRegex(harness.HarnessError, "DB-first (read|write) requires an initialized DB day"):
            harness.entry_card_draft(
                "2026-06-03",
                agenda_id="A20260603-001",
                root=self.root,
                write=True,
            )
        with self.assertRaisesRegex(harness.HarnessError, "DB-first (read|write) requires an initialized DB day"):
            harness.action_plan_draft(
                "2026-06-03",
                card_id="C20260603-001",
                root=self.root,
                write=True,
            )
        with self.assertRaisesRegex(harness.HarnessError, "DB-first (read|write) requires an initialized DB day"):
            harness.market_context_draft(
                "2026-06-03",
                root=self.root,
                write=True,
            )

        self.assertEqual(original_evidence, harness.first_json_block(day / "output" / "04_证据核验记录.md"))
        self.assertEqual([], harness.first_json_block(day / "output" / "40_明日操作计划.md")["daily_action_plans"])

    def test_record_evidence_result_rejects_confirmed_without_source_detail(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day)

        with self.assertRaisesRegex(harness.HarnessError, "confirmed evidence requires source_title"):
            harness.record_evidence_result(
                "2026-06-03",
                agenda_id="A20260603-001",
                evidence_id="E01",
                status="confirmed",
                root=self.root,
                allow_legacy_markdown=True,
            )

    def test_research_decision_blocks_until_all_evidence_confirmed(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day, entry_card(
            card_id="C20260603-VIOLATION",
            status="violation_review_only",
            position_budget="新增仓位0",
        ))
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "研究结论判定测试",
            "account_snapshot": {"total_assets": 100000},
            "positions": [],
            "trades": [{
                "trade_time": "10:30",
                "symbol": "000001",
                "name": "测试股份",
                "side": "买入",
                "price": 10,
                "quantity": 100,
                "trade_point_review": "未等建仓卡买入。",
                "reasonableness": "不合理",
                "review_detail": "该笔交易没有批准建仓卡。",
                "improvement": "次日禁止加仓，先补证据。",
                "signal_origin": "emotion_compensation",
                "pre_trade_plan_status": "no_card_violation",
                "secondary_source_influence": "xueqiu",
                "entry_card_id": "NONE",
                "violation_fix": "补线索和建仓卡前不再买入。",
            }],
        })

        blocked = harness.research_decision("2026-06-03", agenda_id="A20260603-001", root=self.root, allow_legacy_markdown=True)
        ready = harness.research_decision(
            "2026-06-03",
            agenda_id="A20260603-001",
            root=self.root,
            evidence_results=confirmed_evidence_set(),
            allow_legacy_markdown=True,
        )
        rejected = harness.research_decision(
            "2026-06-03",
            agenda_id="A20260603-001",
            root=self.root,
            evidence_results=[
                {"evidence_id": "E02", "status": "contradicted"},
            ],
            allow_legacy_markdown=True,
        )

        self.assertEqual("blocked", blocked["decision"])
        self.assertEqual(5, blocked["counts"]["unsubmitted"])
        self.assertEqual("ready_for_card", ready["decision"])
        self.assertIn("不等于立即买入", ready["reason"])
        self.assertEqual("passed", ready["source_freshness_gate"]["status"])
        self.assertEqual("passed", ready["official_refresh_gate"]["status"])
        self.assertEqual("rejected", rejected["decision"])

    def test_research_decision_falls_back_to_symbol_evidence_when_agenda_alias_changes(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day)
        write_evidence_reviews(day, *[
            evidence_result(agenda_id="A20260603-STABLE-000001", evidence_id=f"E{index:02d}")
            for index in range(1, 6)
        ])

        evidence_rows = harness.day_evidence_results(
            "2026-06-03",
            agenda_id="A20260603-001",
            symbol="000001",
            root=self.root,
            allow_legacy_markdown=True,
        )
        decision = harness.research_decision(
            "2026-06-03",
            agenda_id="A20260603-001",
            root=self.root,
            allow_legacy_markdown=True,
        )

        self.assertEqual(5, len(evidence_rows))
        self.assertTrue(all(item["agenda_id"] == "A20260603-STABLE-000001" for item in evidence_rows))
        self.assertEqual("ready_for_card", decision["decision"])
        self.assertEqual(5, decision["counts"]["confirmed"])

    def test_research_decision_blocks_confirmed_without_official_refresh(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day, entry_card(
            card_id="C20260603-VIOLATION",
            status="violation_review_only",
            position_budget="新增仓位0",
        ))
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "官方刷新判定测试",
            "account_snapshot": {"total_assets": 100000},
            "positions": [],
            "trades": [{
                "trade_time": "10:30",
                "symbol": "000001",
                "name": "测试股份",
                "side": "买入",
                "price": 10,
                "quantity": 100,
                "trade_point_review": "未等建仓卡买入。",
                "reasonableness": "不合理",
                "review_detail": "该笔交易没有批准建仓卡。",
                "improvement": "次日禁止加仓，先补证据。",
                "signal_origin": "emotion_compensation",
                "pre_trade_plan_status": "no_card_violation",
                "secondary_source_influence": "xueqiu",
                "entry_card_id": "NONE",
                "violation_fix": "补线索和建仓卡前不再买入。",
            }],
        })
        evidence = confirmed_evidence_set()
        evidence[1] = evidence_result(
            evidence_id="E02",
            source_title="独立网页交叉验证",
            source_path_or_url="https://example.com/research/000001",
            key_finding="独立网页声称公司订单证据成立。",
        )

        decision = harness.research_decision(
            "2026-06-03",
            agenda_id="A20260603-001",
            root=self.root,
            evidence_results=evidence,
            allow_legacy_markdown=True,
        )

        self.assertEqual("blocked", decision["decision"])
        self.assertEqual("passed", decision["source_freshness_gate"]["status"])
        self.assertEqual("blocked", decision["official_refresh_gate"]["status"])
        issues = decision["official_refresh_gate"]["issues"]
        self.assertTrue(any(item["evidence_id"] == "E02" for item in issues))
        self.assertIn("官方/交易所刷新闸门未通过", decision["reason"])

    def test_entry_card_draft_writes_only_after_ready_decision_and_does_not_allow_trade(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        write_json_block(day / "output" / "02_信息线索收件箱.md", {
            "information_leads": [discovery_lead()],
        })
        write_json_block(day / "output" / "03_主动研究任务.md", {
            "research_tasks": [research_task()],
        })
        write_json_block(day / "output" / "35_建仓卡.md", {
            "entry_cards": [],
        })
        write_evidence_reviews(day, *confirmed_evidence_set())

        preview = harness.entry_card_draft(
            "2026-06-03",
            agenda_id="A20260603-001",
            root=self.root,
            allow_legacy_markdown=True,
        )
        self.assertEqual("preview", preview["mode"])
        self.assertEqual("approved_observation", preview["card"]["status"])
        self.assertEqual(["L20260603-001"], preview["card"]["source_lead_ids"])
        self.assertIn("pre-trade-check", preview["card"]["forbidden_conditions"])

        written = harness.entry_card_draft(
            "2026-06-03",
            agenda_id="A20260603-001",
            root=self.root,
            write=True,
            allow_legacy_markdown=True,
        )
        cards = harness.first_json_block(day / "output" / "35_建仓卡.md")["entry_cards"]
        self.assertEqual("inserted", written["mode"])
        self.assertEqual(1, len(cards))
        self.assertEqual("C20260603-001", cards[0]["card_id"])
        self.assertEqual("approved_observation", cards[0]["status"])

        pre_trade = harness.pre_trade_check("2026-06-03", "000001", "买入", root=self.root, allow_legacy_markdown=True)
        self.assertEqual("blocked", pre_trade["decision"])
        self.assertIn("没有当日买入观察计划", pre_trade["reason"])

    def test_entry_card_draft_downgrades_without_source_lead_or_ready_decision(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        write_json_block(day / "output" / "02_信息线索收件箱.md", {
            "information_leads": [],
        })
        write_json_block(day / "output" / "03_主动研究任务.md", {
            "research_tasks": [research_task()],
        })
        write_json_block(day / "output" / "35_建仓卡.md", {
            "entry_cards": [entry_card(
                card_id="C20260603-GAP",
                source_lead_ids=[],
                status="waiting_evidence",
                position_budget="0，等待补证据。",
            )],
        })
        write_evidence_reviews(day, *[
            evidence_result(evidence_id=f"E{index:02d}")
            for index in range(1, 7)
        ])

        no_lead = harness.entry_card_draft(
            "2026-06-03",
            agenda_id="A20260603-001",
            root=self.root,
            allow_legacy_markdown=True,
        )
        self.assertEqual("waiting_evidence", no_lead["card"]["status"])
        self.assertEqual([], no_lead["card"]["source_lead_ids"])
        self.assertIn("未找到可回溯", no_lead["card"]["g1_chain_position"])

        write_json_block(day / "output" / "04_证据核验记录.md", {
            "evidence_results": [],
        })
        blocked = harness.entry_card_draft(
            "2026-06-03",
            agenda_id="A20260603-001",
            root=self.root,
            allow_legacy_markdown=True,
        )
        self.assertEqual("waiting_evidence", blocked["card"]["status"])
        self.assertEqual("waiting_evidence", blocked["decision"]["decision"])

    def test_action_plan_draft_from_non_approved_card_waits_for_evidence(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day, entry_card(
            card_id="C20260603-WAIT",
            status="waiting_evidence",
            position_budget="0，等待补证据。",
        ))

        draft = harness.action_plan_draft(
            "2026-06-03",
            card_id="C20260603-WAIT",
            root=self.root,
            allow_legacy_markdown=True,
        )

        self.assertEqual("preview", draft["mode"])
        self.assertEqual("等待补证据", draft["plan"]["action"])
        self.assertEqual("", draft["plan"]["entry_card_id"])
        self.assertEqual([], draft["execution_issues"])

    def test_complete_action_plan_rejects_placeholders_and_allows_concrete_plan(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")
        write_discovery_and_entry_card(day)
        write_evidence_reviews(day, *confirmed_evidence_set())
        harness.action_plan_draft(
            "2026-06-03",
            card_id="C20260603-001",
            root=self.root,
            write=True,
            allow_legacy_markdown=True,
        )

        with self.assertRaisesRegex(harness.HarnessError, "trigger_condition still looks like"):
            harness.complete_action_plan(
                "2026-06-03",
                card_id="C20260603-001",
                trigger_condition="待填写：回踩确认",
                price_or_indicator_range="10.00-10.80",
                position_limit="不超过总资产2%，首笔100股",
                invalidation="跌破10.00",
                forbidden_conditions="禁止追高",
                root=self.root,
                allow_legacy_markdown=True,
            )

        result = harness.complete_action_plan(
            "2026-06-03",
            card_id="C20260603-001",
            trigger_condition="回踩确认且放量站回分时均价线",
            price_or_indicator_range="10.00-10.80 或量比大于1.5且不追高",
            position_limit="不超过总资产2%，首笔100股",
            invalidation="跌破10.00或证据被证伪",
            forbidden_conditions="禁止追高，禁止二手信息刺激买入",
            root=self.root,
            allow_legacy_markdown=True,
        )
        plan = harness.first_json_block(day / "output" / "40_明日操作计划.md")["daily_action_plans"][0]

        self.assertEqual("updated", result["mode"])
        self.assertEqual("PLAN_READY_WAIT_TRIGGER", result["pre_trade_check"]["decision"])
        self.assertEqual("waiting", plan["execution_status"])
        self.assertEqual("回踩确认且放量站回分时均价线", plan["trigger_condition"])
        self.assertEqual([], harness.validate_day(day, self.root, db_path))

    def test_complete_action_plan_rejects_non_approved_card(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day, entry_card(
            card_id="C20260603-WAIT",
            status="waiting_evidence",
            position_budget="0，等待补证据。",
        ))

        with self.assertRaisesRegex(harness.HarnessError, "Only approved_observation"):
            harness.complete_action_plan(
                "2026-06-03",
                card_id="C20260603-WAIT",
                trigger_condition="回踩确认",
                price_or_indicator_range="10.00-10.80",
                position_limit="100股",
                invalidation="跌破10.00",
                forbidden_conditions="禁止追高",
                root=self.root,
                allow_legacy_markdown=True,
            )

    def test_daily_readiness_blocks_until_evidence_is_closed(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day, entry_card(
            card_id="C20260603-WAIT",
            status="waiting_evidence",
            position_budget="0，等待补证据。",
        ))

        readiness = harness.daily_readiness(
            "2026-06-03",
            agenda_id="A20260603-001",
            root=self.root,
            allow_legacy_markdown=True,
        )

        self.assertEqual("waiting_evidence", readiness["final_state"])
        self.assertIn("证据缺失", readiness["current_blocker"])
        self.assertIn("official-refresh-sheet", readiness["next_command"])
        self.assertEqual("blocked", readiness["pre_trade_check"]["decision"])
        self.assertIn("不能", " ".join(readiness["forbidden_shortcuts"]))

    def test_daily_readiness_marks_static_plan_ready_but_trigger_unchecked(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day)
        write_evidence_reviews(day, *confirmed_evidence_set())
        harness.action_plan_draft(
            "2026-06-03",
            card_id="C20260603-001",
            root=self.root,
            write=True,
            allow_legacy_markdown=True,
        )
        harness.complete_action_plan(
            "2026-06-03",
            card_id="C20260603-001",
            trigger_condition="回踩确认且放量站回分时均价线",
            price_or_indicator_range="10.00-10.80 或量比大于1.5且不追高",
            position_limit="不超过总资产2%，首笔100股",
            invalidation="跌破10.00或证据被证伪",
            forbidden_conditions="禁止追高，禁止二手信息刺激买入",
            root=self.root,
            allow_legacy_markdown=True,
        )

        readiness = harness.daily_readiness(
            "2026-06-03",
            card_id="C20260603-001",
            root=self.root,
            allow_legacy_markdown=True,
        )

        self.assertEqual("plan_ready_wait_trigger", readiness["final_state"])
        self.assertEqual("PLAN_READY_WAIT_TRIGGER", readiness["pre_trade_check"]["decision"])
        self.assertIn("盘中触发", readiness["current_blocker"])
        self.assertFalse(readiness["trade_permission"]["granted"])
        self.assertEqual("forbidden", readiness["trade_permission"]["order_automation"])
        self.assertTrue(readiness["trade_permission"]["live_trigger_required"])
        self.assertIn("pre-trade-check", readiness["next_command"])

    def test_daily_readiness_reads_db_first_without_day_markdown(self) -> None:
        db_path = harness.init_db(self.root)
        concrete_plan = {
            "symbol": "000001",
            "name": "测试股份",
            "action": "买入观察",
            "trigger_condition": "回踩确认且放量站回分时均价线",
            "price_or_indicator_range": "10.00-10.80 或量比大于1.5且不追高",
            "position_limit": "不超过总资产2%，首笔100股",
            "base_position_protection": "不动用底仓；新增买入不影响既有风控线。",
            "invalidation": "跌破10.00或证据被证伪",
            "forbidden_conditions": "禁止追高，禁止二手信息刺激买入",
            "evidence_gap": "无",
            "priority": "P1",
            "risk_level": "medium",
            "status": "waiting",
            "execution_status": "waiting",
            "source_lead_ids": ["L20260603-001"],
            "entry_card_id": "C20260603-001",
            **advice_logic(),
        }
        harness.ingest_db_day_payload(
            "2026-06-03",
            {
                "daily_summary": "DB-only readiness",
                "account_snapshot": {"total_assets": 100000, "position_value": 1000},
                "positions": [{
                    "symbol": "000001",
                    "name": "测试股份",
                    "quantity": 100,
                    "available_quantity": 100,
                    "current_price": 10,
                    "market_value": 1000,
                    "holding_type": "db_first_position",
                }],
                "information_leads": {"information_leads": [discovery_lead()]},
                "research_tasks": {"research_tasks": [research_task()]},
                "entry_cards": {"entry_cards": [entry_card()]},
                "evidence_reviews": {"evidence_results": confirmed_evidence_set()},
                "action_plans": {"daily_action_plans": [concrete_plan]},
            },
            root=self.root,
            db_path=db_path,
            account_name="方正",
            source="db_only_readiness_test",
        )

        readiness = harness.daily_readiness(
            "2026-06-03",
            card_id="C20260603-001",
            root=self.root,
            account_name="方正",
            db_path=db_path,
        )
        pre_trade = harness.pre_trade_check(
            "2026-06-03",
            "000001",
            "买入",
            root=self.root,
            account_name="方正",
            db_path=db_path,
        )

        self.assertFalse((self.root / "股票" / "实盘" / "2026-06-03").exists())
        self.assertEqual("plan_ready_wait_trigger", readiness["final_state"])
        self.assertEqual("方正", readiness["input"]["account_name"])
        self.assertEqual("PLAN_READY_WAIT_TRIGGER", readiness["pre_trade_check"]["decision"])
        self.assertEqual("PLAN_READY_WAIT_TRIGGER", pre_trade["decision"])

    def test_record_evidence_result_writes_db_without_day_markdown(self) -> None:
        db_path = harness.init_db(self.root)
        harness.ingest_db_day_payload(
            "2026-06-03",
            {
                "daily_summary": "DB-only evidence write",
                "account_snapshot": {"total_assets": 100000, "position_value": 1000},
                "positions": [{
                    "symbol": "000001",
                    "name": "测试股份",
                    "quantity": 100,
                    "market_value": 1000,
                }],
                "information_leads": {"information_leads": [discovery_lead()]},
                "research_tasks": {"research_tasks": [research_task()]},
            },
            root=self.root,
            db_path=db_path,
            account_name="方正",
            source="db_only_evidence_write_test",
        )

        inserted = harness.record_evidence_result(
            "2026-06-03",
            evidence_id="E01",
            status="missing",
            agenda_id="A20260603-001",
            root=self.root,
            db_path=db_path,
            account_name="方正",
        )
        updated = harness.record_evidence_result(
            "2026-06-03",
            evidence_id="E01",
            status="route_limited",
            agenda_id="A20260603-001",
            root=self.root,
            db_path=db_path,
            account_name="方正",
            route_error="测试路线受限",
        )

        self.assertFalse((self.root / "股票" / "实盘" / "2026-06-03").exists())
        self.assertEqual("inserted", inserted["mode"])
        self.assertEqual("updated", updated["mode"])
        self.assertIn("sqlite:evidence_reviews", updated["write_back_target"])
        with sqlite3.connect(db_path) as conn:
            row = conn.execute(
                """
                SELECT status, note, COUNT(*) OVER () AS total
                FROM evidence_reviews
                WHERE trading_day = '2026-06-03' AND account_name = '方正'
                """
            ).fetchone()
        self.assertEqual(("route_limited", "route_error=测试路线受限", 1), row)

    def test_card_and_action_plan_write_db_without_day_markdown(self) -> None:
        db_path = harness.init_db(self.root)
        harness.ingest_db_day_payload(
            "2026-06-03",
            {
                "daily_summary": "DB-only card and plan write",
                "account_snapshot": {"total_assets": 100000, "position_value": 1000},
                "positions": [{
                    "symbol": "000001",
                    "name": "测试股份",
                    "quantity": 100,
                    "available_quantity": 100,
                    "current_price": 10,
                    "market_value": 1000,
                }],
                "information_leads": {"information_leads": [discovery_lead()]},
                "research_tasks": {"research_tasks": [research_task()]},
                "evidence_reviews": {"evidence_results": confirmed_evidence_set()},
            },
            root=self.root,
            db_path=db_path,
            account_name="方正",
            source="db_only_plan_write_test",
        )

        card = harness.entry_card_draft(
            "2026-06-03",
            agenda_id="A20260603-001",
            root=self.root,
            db_path=db_path,
            account_name="方正",
            write=True,
        )
        draft = harness.action_plan_draft(
            "2026-06-03",
            card_id=card["card"]["card_id"],
            root=self.root,
            db_path=db_path,
            account_name="方正",
            write=True,
        )
        completed = harness.complete_action_plan(
            "2026-06-03",
            card_id=card["card"]["card_id"],
            trigger_condition="回踩确认且放量站回分时均价线",
            price_or_indicator_range="10.00-10.80 或量比大于1.5且不追高",
            position_limit="不超过总资产2%，首笔100股",
            invalidation="跌破10.00或证据被证伪",
            forbidden_conditions="禁止追高，禁止二手信息刺激买入",
            root=self.root,
            db_path=db_path,
            account_name="方正",
        )

        self.assertFalse((self.root / "股票" / "实盘" / "2026-06-03").exists())
        self.assertEqual("inserted", card["mode"])
        self.assertIn("sqlite:entry_cards", card["write_back_target"])
        self.assertEqual("inserted", draft["mode"])
        self.assertIn("sqlite:daily_action_plans", draft["write_back_target"])
        self.assertEqual("updated", completed["mode"])
        self.assertEqual("PLAN_READY_WAIT_TRIGGER", completed["pre_trade_check"]["decision"])
        with sqlite3.connect(db_path) as conn:
            card_count = conn.execute(
                "SELECT COUNT(*) FROM entry_cards WHERE trading_day = '2026-06-03' AND account_name = '方正'"
            ).fetchone()[0]
            plan_row = conn.execute(
                """
                SELECT status, fields_json
                FROM daily_action_plans
                WHERE trading_day = '2026-06-03' AND account_name = '方正'
                """
            ).fetchone()
        self.assertEqual(1, card_count)
        self.assertEqual("waiting", plan_row[0])
        self.assertEqual("waiting", json.loads(plan_row[1])["execution_status"])

    def test_operations_dashboard_surfaces_readiness_and_web_actions(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day)
        write_evidence_reviews(day, *confirmed_evidence_set())
        ingest_legacy_fixture_into_db(self.root, db_path)

        client = TestClient(create_app(db_path, self.root))
        page = client.get("/operations?date=2026-06-03&agenda_id=A20260603-001&symbol=000001")
        self.assertEqual(200, page.status_code)
        self.assertIn("日常操作台", page.text)
        self.assertIn("总闸门结果", page.text)
        self.assertIn("证据写回", page.text)

        readiness_api = client.get("/api/daily-readiness?date=2026-06-03&agenda_id=A20260603-001&symbol=000001")
        self.assertEqual(200, readiness_api.status_code)
        self.assertIn("final_state", readiness_api.json())
        self.assertFalse(readiness_api.json()["trade_permission"]["granted"])
        self.assertEqual("forbidden", readiness_api.json()["trade_permission"]["order_automation"])

        market_api = client.get("/api/market-context?date=2026-06-03")
        self.assertEqual(200, market_api.status_code)
        self.assertEqual("preview", market_api.json()["mode"])
        self.assertIn("横向市场结论只能改变观察顺序", market_api.json()["market_context"]["rule"])

        draft_page = client.post("/operations/action-plan-draft", data={
            "date": "2026-06-03",
            "agenda_id": "A20260603-001",
            "symbol": "000001",
            "card_id": "C20260603-001",
            "action": "买入",
            "write": "on",
        })
        self.assertEqual(200, draft_page.status_code)
        self.assertIn("行动计划草稿", draft_page.text)
        self.assertIn("sqlite:daily_action_plans", draft_page.text)

        harness.ingest_db_day_payload(
            "2026-06-03",
            {
                "daily_summary": "DB-only operations write",
                "account_snapshot": {"total_assets": 100000, "position_value": 1000},
                "positions": [{
                    "symbol": "000001",
                    "name": "测试股份",
                    "quantity": 100,
                    "available_quantity": 100,
                    "current_price": 10,
                    "market_value": 1000,
                }],
                "information_leads": {"information_leads": [discovery_lead()]},
                "research_tasks": {"research_tasks": [research_task()]},
                "entry_cards": {"entry_cards": [entry_card()]},
                "evidence_reviews": {"evidence_results": confirmed_evidence_set()},
            },
            root=self.root,
            db_path=db_path,
            account_name="兴业",
            source="db_only_operations_write_test",
        )
        db_draft_page = client.post("/operations/action-plan-draft", data={
            "date": "2026-06-03",
            "account": "兴业",
            "agenda_id": "A20260603-001",
            "symbol": "000001",
            "card_id": "C20260603-001",
            "action": "买入",
            "write": "on",
        })
        self.assertEqual(200, db_draft_page.status_code)
        self.assertIn("write_back_target", db_draft_page.text)
        self.assertIn("sqlite:daily_action_plans", db_draft_page.text)
        with sqlite3.connect(db_path) as conn:
            plan_status = conn.execute(
                """
                SELECT status
                FROM daily_action_plans
                WHERE trading_day = '2026-06-03' AND account_name = '兴业'
                """
            ).fetchone()[0]
        self.assertEqual("draft_requires_manual_trigger", plan_status)

    def test_operations_dashboard_preserves_db_only_account_scope(self) -> None:
        db_path = harness.init_db(self.root)
        harness.ingest_db_day_payload(
            "2026-06-03",
            {
                "daily_summary": "DB-only web account scope",
                "account_snapshot": {"total_assets": 100000, "position_value": 1000},
                "positions": [{
                    "symbol": "000001",
                    "name": "测试股份",
                    "quantity": 100,
                    "available_quantity": 100,
                    "current_price": 10,
                    "market_value": 1000,
                }],
                "information_leads": {"information_leads": [discovery_lead()]},
                "research_tasks": {"research_tasks": [research_task()]},
                "evidence_reviews": {"evidence_results": confirmed_evidence_set()},
            },
            root=self.root,
            db_path=db_path,
            account_name="方正",
            source="db_only_web_account_scope_test",
        )

        client = TestClient(create_app(db_path, self.root))
        page = client.get("/operations?date=2026-06-03&account=方正&agenda_id=A20260603-001&symbol=000001")
        self.assertEqual(200, page.status_code)
        self.assertIn('name="account" value="方正"', page.text)

        readiness_api = client.get("/api/daily-readiness?date=2026-06-03&account=方正&agenda_id=A20260603-001&symbol=000001")
        self.assertEqual(200, readiness_api.status_code)
        self.assertEqual("方正", readiness_api.json()["input"]["account_name"])

        refresh_api = client.get("/api/official-refresh?date=2026-06-03&account=方正&agenda_id=A20260603-001")
        self.assertEqual(200, refresh_api.status_code)
        self.assertIn("sqlite:evidence_reviews:2026-06-03:方正", refresh_api.json()["write_back_target"])

        card_page = client.post("/operations/entry-card-draft", data={
            "date": "2026-06-03",
            "account": "方正",
            "agenda_id": "A20260603-001",
            "symbol": "000001",
            "action": "买入",
            "write": "on",
        })
        self.assertEqual(200, card_page.status_code)
        self.assertIn("sqlite:entry_cards:2026-06-03:方正", card_page.text)

        market_page = client.post("/operations/market-context", data={
            "date": "2026-06-03",
            "account": "方正",
            "agenda_id": "A20260603-001",
            "symbol": "000001",
            "action": "买入",
            "write": "on",
        })
        self.assertEqual(200, market_page.status_code)
        self.assertIn("sqlite:trading_days.market_context:2026-06-03:方正", market_page.text)
        self.assertFalse((self.root / "股票" / "实盘" / "2026-06-03").exists())
        with sqlite3.connect(db_path) as conn:
            card_accounts = conn.execute(
                "SELECT account_name, COUNT(*) FROM entry_cards GROUP BY account_name"
            ).fetchall()
            market_context = conn.execute(
                """
                SELECT market_context
                FROM trading_days
                WHERE trading_day = '2026-06-03' AND account_name = '方正'
                """
            ).fetchone()[0]
        self.assertEqual([("方正", 1)], card_accounts)
        self.assertEqual("方正", json.loads(market_context)["account_name"])

    def test_research_decision_blocks_confirmed_stale_local_source(self) -> None:
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day, entry_card(
            card_id="C20260603-VIOLATION",
            status="violation_review_only",
            position_budget="新增仓位0",
        ))
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "过期来源判定测试",
            "account_snapshot": {"total_assets": 100000},
            "positions": [],
            "trades": [{
                "trade_time": "10:30",
                "symbol": "000001",
                "name": "测试股份",
                "side": "买入",
                "price": 10,
                "quantity": 100,
                "trade_point_review": "未等建仓卡买入。",
                "reasonableness": "不合理",
                "review_detail": "该笔交易没有批准建仓卡。",
                "improvement": "次日禁止加仓，先补证据。",
                "signal_origin": "emotion_compensation",
                "pre_trade_plan_status": "no_card_violation",
                "secondary_source_influence": "xueqiu",
                "entry_card_id": "NONE",
                "violation_fix": "补线索和建仓卡前不再买入。",
            }],
        })
        go_root = self.root / "Go"
        stale_route = write_go_source(
            go_root,
            "AIPC/ai_2026_2027_next_trigger_execution_matrix_2026-06-04.md",
        )
        old_ts = datetime(2000, 1, 1, 12, 0, 0).timestamp()
        os.utime(stale_route, (old_ts, old_ts))
        evidence = confirmed_evidence_set()
        evidence[1] = evidence_result(
            evidence_id="E02",
            source_title="Go AI下一触发矩阵",
            source_path_or_url="AIPC/ai_2026_2027_next_trigger_execution_matrix_2026-06-04.md",
            key_finding="仅引用旧 Go 矩阵确认公司级证据。",
        )

        decision = harness.research_decision(
            "2026-06-03",
            agenda_id="A20260603-001",
            root=self.root,
            go_root=go_root,
            evidence_results=evidence,
            allow_legacy_markdown=True,
        )

        self.assertEqual("blocked", decision["decision"])
        self.assertEqual("blocked", decision["source_freshness_gate"]["status"])
        issues = decision["source_freshness_gate"]["issues"]
        self.assertTrue(any(item["source_id"] == "go_next_trigger_matrix" for item in issues))
        self.assertIn("来源细节或本地来源新鲜度未过闸", decision["reason"])

    def test_research_decision_dashboard_api_and_page(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day, entry_card(
            card_id="C20260603-VIOLATION",
            status="violation_review_only",
            position_budget="新增仓位0",
        ))
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "研究判定页面测试",
            "account_snapshot": {"total_assets": 100000},
            "positions": [],
            "trades": [{
                "trade_time": "10:30",
                "symbol": "000001",
                "name": "测试股份",
                "side": "买入",
                "price": 10,
                "quantity": 100,
                "trade_point_review": "未等建仓卡买入。",
                "reasonableness": "不合理",
                "review_detail": "该笔交易没有批准建仓卡。",
                "improvement": "次日禁止加仓，先补证据。",
                "signal_origin": "emotion_compensation",
                "pre_trade_plan_status": "no_card_violation",
                "secondary_source_influence": "xueqiu",
                "entry_card_id": "NONE",
                "violation_fix": "补线索和建仓卡前不再买入。",
            }],
        })
        ingest_legacy_fixture_into_db(self.root, db_path)

        client = TestClient(create_app(db_path, self.root))
        response = client.get(
            "/api/research-decision?date=2026-06-03&agenda_id=A20260603-001"
            "&confirmed=E01,E02,E03,E04,E05"
        )

        self.assertEqual(200, response.status_code)
        self.assertEqual("blocked", response.json()["decision"])
        self.assertEqual("blocked", response.json()["source_freshness_gate"]["status"])
        self.assertEqual("blocked", response.json()["official_refresh_gate"]["status"])

        page = client.get(
            "/research-decision?date=2026-06-03&agenda_id=A20260603-001"
            "&confirmed=E01,E02,E03,E04,E05"
        )
        self.assertEqual(200, page.status_code)
        self.assertIn("研究结论判定", page.text)
        self.assertIn("来源闸门", page.text)
        self.assertIn("官方刷新闸门", page.text)
        self.assertIn("missing_source_detail", page.text)

    def test_validate_day_rejects_t_action_without_trade_nodes(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")
        write_json_block(day / "output" / "40_明日操作计划.md", {
            "daily_action_plans": [{
                "symbol": "000001",
                "name": "测试股份",
                "action": "正T",
                "trigger_condition": "回踩后拉升",
                "price_or_indicator_range": "10-11",
                "position_limit": "100股",
                "base_position_protection": "保留底仓",
                "invalidation": "跌破10",
                "forbidden_conditions": "禁止追高",
                "evidence_gap": "无",
                "priority": "P1",
                "risk_level": "medium",
                "status": "waiting",
                **advice_logic(),
            }],
        })

        issues = harness.validate_day(day, self.root, db_path)

        self.assertTrue(any("trade_nodes must be a non-empty list for T actions" in issue for issue in issues))

    def test_validate_day_rejects_trade_without_review(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "缺逐笔复盘",
            "account_snapshot": {},
            "positions": [],
            "trades": [{
                "trade_time": "10:30",
                "symbol": "000001",
                "name": "测试股份",
                "side": "buy",
                "price": 10,
                "quantity": 100,
            }],
        })

        issues = harness.validate_day(day, self.root, db_path)

        self.assertTrue(any("missing required trade review field: trade_point_review" in issue for issue in issues))

    def test_validate_day_rejects_buy_trade_without_source_review(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "买入有复盘但缺来源审计",
            "account_snapshot": {},
            "positions": [],
            "trades": [{
                "trade_time": "10:30",
                "symbol": "000001",
                "name": "测试股份",
                "side": "买入",
                "price": 10,
                "quantity": 100,
                "trade_point_review": "追高买入",
                "reasonableness": "不合理",
                "review_detail": "没有说明是否来自建仓卡。",
                "improvement": "补充交易前来源审计。",
            }],
        })

        issues = harness.validate_day(day, self.root, db_path)

        self.assertTrue(any("missing required buy source field: signal_origin" in issue for issue in issues))

    def test_validate_day_accepts_buy_trade_marked_no_card_violation(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "无卡买入已标记违规",
            "account_snapshot": {},
            "positions": [],
            "trades": [{
                "trade_time": "10:30",
                "symbol": "000001",
                "name": "测试股份",
                "side": "买入",
                "price": 10,
                "quantity": 100,
                "trade_point_review": "未等建仓卡就买入。",
                "reasonableness": "不合理",
                "review_detail": "该笔交易来自盘中刺激，没有完成G0-G6。",
                "improvement": "以后新买入必须先写建仓卡。",
                "signal_origin": "secondary_platform",
                "pre_trade_plan_status": "no_card_violation",
                "secondary_source_influence": "xueqiu",
                "entry_card_id": "NONE",
                "violation_fix": "次日禁止加仓该票，先补信息线索和建仓卡。",
            }],
        })

        issues = harness.validate_day(day, self.root, db_path)

        self.assertEqual([], issues)

    def test_validate_day_rejects_position_without_sector_calibration(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "有持仓但未校准板块",
            "account_snapshot": {},
            "positions": [{
                "symbol": "000001",
                "name": "测试股份",
                "quantity": 100,
                "holding_type": "待校准",
            }],
            "trades": [],
        })

        issues = harness.validate_day(day, self.root, db_path)

        self.assertTrue(any("calibration for 000001 测试股份 missing" in issue for issue in issues))

    def test_validate_day_accepts_position_with_sector_calibration(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "持仓已校准",
            "account_snapshot": {},
            "positions": [{
                "symbol": "000001",
                "name": "测试股份",
                "quantity": 100,
                "holding_type": "测试板块",
            }],
            "trades": [],
        })
        write_json_block(day / "output" / "50_持仓板块校准.md", {
            "calibration_batch": "test",
            "source_day": "2026-06-03",
            "positions": [{
                "symbol": "000001",
                "name": "测试股份",
                "calibrated_sector": "测试板块",
                "strategy_bucket": "测试观察仓",
                "confidence": "medium",
                "evidence_route": "测试资料",
            }],
        })

        issues = harness.validate_day(day, self.root, db_path)

        self.assertEqual([], issues)

    def test_ingest_and_query_summary(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")

        write_json_block(day / "input" / "00_当日记录.md", {
            "market_context": "震荡",
            "emotion_state": "冷静",
            "daily_summary": "测试日",
            "review_status": "complete",
        })
        write_discovery_and_entry_card(day)
        write_evidence_reviews(day, evidence_result())
        write_json_block(day / "output" / "01_截图识别台账.md", {
            "batch_id": "B001",
            "screenshots": [{
                "screenshot_type": "持仓",
                "recognized_at": "2026-06-03 15:01",
                "symbols": ["000001"],
                "fields": {"total_assets": 100000},
                "confidence": 0.95,
                "unclear_fields": [],
            }],
        })
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "纪律正常",
            "account_snapshot": {
                "total_assets": 100000,
                "available_cash": 30000,
                "position_value": 70000,
                "daily_pnl": 1200,
                "total_pnl": 2000,
                "position_ratio": 70,
            },
            "positions": [{
                "symbol": "000001",
                "name": "平安银行",
                "quantity": 1000,
                "available_quantity": 1000,
                "cost_price": 10,
                "current_price": 11,
                "market_value": 11000,
                "pnl": 1000,
                "pnl_ratio": 10,
                "holding_type": "long",
            }],
            "trades": [{
                "trade_time": "10:30",
                "symbol": "000001",
                "name": "平安银行",
                "side": "buy",
                "price": 11,
                "quantity": 100,
                "amount": 1100,
                "fee": 1,
                "source_batch_id": "B001",
            }],
        })
        write_json_block(day / "output" / "20_做T策略.md", {
            "t_strategy_actions": [{
                "symbol": "000001",
                "name": "平安银行",
                "action": "正T",
                "trigger_condition": "放量冲高",
                "price_or_indicator_range": "11.2-11.5",
                "position_limit": "100股",
                "base_position_protection": "保留底仓",
                "invalidation": "跌破10.8",
                "forbidden_conditions": "缩量冲高",
                "evidence_gap": "",
                "execution_status": "waiting",
                **advice_logic(),
            }],
        })
        write_json_block(day / "output" / "30_短线机会.md", {
            "short_term_candidates": [{
                "symbol": "000002",
                "name": "测试股份",
                "auction_gain_pct": 2.5,
                "auction_amount": 20000000,
                "turnover_rate_pct": 3,
                "float_market_cap": 8000000000,
                "ma_alignment": "bullish",
                "is_st": False,
                "is_star_market": False,
                "is_new_stock": False,
                "selected_reason": "命中初始化规则",
                "reject_reason": "",
                "action_plan": "观察",
                **advice_logic(reason_category="标的逻辑"),
            }],
        })
        write_json_block(day / "output" / "40_明日操作计划.md", {
            "daily_action_plans": [{
                "symbol": "000001",
                "name": "平安银行",
                "action": "不操作",
                "trigger_condition": "未触发",
                "price_or_indicator_range": "",
                "position_limit": "0",
                "base_position_protection": "保留",
                "invalidation": "",
                "forbidden_conditions": "无量拉升",
                "evidence_gap": "",
                "priority": "P1",
                "risk_level": "low",
                "status": "waiting",
                **advice_logic(reason_category="交易制度"),
            }],
        })
        write_json_block(day / "output" / "99_漏洞审计.md", {
            "loopholes": [{
                "question": "Are we factually 100% confident in this strategy?",
                "loophole": "截图可能误读",
                "fix_or_guardrail": "低置信度不出动作",
                "status": "guarded",
                "severity": "medium",
            }],
        })

        counts = harness.ingest_day("2026-06-03", self.root, db_path)
        summary = harness.query_summary("2026-06-03", self.root, db_path)
        self.assertEqual(1, counts["information_leads"])
        self.assertEqual(1, counts["research_tasks"])
        self.assertEqual(1, counts["entry_cards"])
        self.assertEqual(1, counts["evidence_reviews"])
        self.assertEqual(1, counts["positions"])
        self.assertEqual("纪律正常", summary["trading_day"]["daily_summary"])
        self.assertEqual("L20260603-001", summary["information_leads"][0]["lead_id"])
        self.assertEqual("R20260603-001", summary["research_tasks"][0]["task_id"])
        self.assertEqual("C20260603-001", summary["entry_cards"][0]["card_id"])
        self.assertEqual("E01", summary["evidence_reviews"][0]["evidence_id"])
        self.assertEqual("000001", summary["positions"][0]["symbol"])

    def test_open_investment_account_profile(self) -> None:
        db_path = harness.init_db(self.root)
        account = harness.open_investment_account(
            "方正",
            root=self.root,
            db_path=db_path,
            strategy_profile="少交易，长期投资优质资产，高股息复利；另一半用于A股AI链优质标的。",
            target_allocation={
                "high_dividend_compounding": {"target_pct": 50},
                "ai_chain_quality": {"target_pct": 50},
            },
            risk_policy={
                "summary": "不自动下单；高热行情下先降风险，买入必须走建仓卡和pre-trade-check。",
            },
            source_note="测试开通方正持仓账户。",
        )

        self.assertEqual("方正", account["account_name"])
        self.assertEqual(50, account["target_allocation"]["high_dividend_compounding"]["target_pct"])
        accounts = harness.query_investment_accounts(self.root, db_path)
        self.assertEqual(["方正"], [item["account_name"] for item in accounts])

    def test_same_day_ingest_and_dashboard_are_account_scoped(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)

        def write_account_payload(account: str, symbol: str, name: str, total_assets: int) -> None:
            write_json_block(day / "input" / "00_当日记录.md", {
                "account_profile": account,
                "market_context": "账户隔离测试",
                "emotion_state": "冷静",
                "daily_summary": f"{account}测试日",
                "review_status": "complete",
            })
            write_json_block(day / "output" / "01_截图识别台账.md", {
                "batch_id": f"B-{account}",
                "screenshots": [],
            })
            write_discovery_and_entry_card(day)
            write_evidence_reviews(day, evidence_result())
            write_json_block(day / "output" / "10_操作复盘.md", {
                "review_summary": f"{account}纪律正常",
                "account_snapshot": {"total_assets": total_assets},
                "positions": [{
                    "symbol": symbol,
                    "name": name,
                    "quantity": 100,
                    "available_quantity": 100,
                    "cost_price": 10,
                    "current_price": 11,
                    "market_value": 1100,
                    "holding_type": "account_scope_test",
                }],
                "trades": [],
            })
            write_json_block(day / "output" / "20_做T策略.md", {"t_strategy_actions": []})
            write_json_block(day / "output" / "30_短线机会.md", {"short_term_candidates": []})
            write_json_block(day / "output" / "40_明日操作计划.md", {
                "daily_action_plans": [{
                    "symbol": symbol,
                    "name": name,
                    "action": "不操作",
                    "trigger_condition": "账户隔离测试",
                    "price_or_indicator_range": "",
                    "position_limit": "0",
                    "base_position_protection": "不动用底仓",
                    "invalidation": "不适用",
                    "forbidden_conditions": "禁止跨账户继承持仓",
                    "evidence_gap": "无",
                    "priority": "P1",
                    "risk_level": "low",
                    "status": "waiting",
                    **advice_logic(reason_category="组合管理"),
                }],
            })
            write_json_block(day / "output" / "99_漏洞审计.md", {"loopholes": []})

        write_account_payload("兴业", "000001", "兴业测试", 100000)
        xingye_counts = harness.ingest_day("2026-06-03", self.root, db_path)
        write_account_payload("方正", "000002", "方正测试", 200000)
        fangzheng_counts = harness.ingest_day("2026-06-03", self.root, db_path)

        self.assertEqual("兴业", xingye_counts["account_name"])
        self.assertEqual("方正", fangzheng_counts["account_name"])
        xingye = harness.query_summary("2026-06-03", self.root, db_path, account_name="兴业")
        fangzheng = harness.query_summary("2026-06-03", self.root, db_path, account_name="方正")
        self.assertEqual("000001", xingye["positions"][0]["symbol"])
        self.assertEqual("000002", fangzheng["positions"][0]["symbol"])
        self.assertEqual(100000, xingye["account_snapshot"]["total_assets"])
        self.assertEqual(200000, fangzheng["account_snapshot"]["total_assets"])

        with sqlite3.connect(db_path) as conn:
            rows = conn.execute(
                """
                SELECT account_name, COUNT(*)
                FROM trading_days
                WHERE trading_day = '2026-06-03'
                GROUP BY account_name
                ORDER BY account_name
                """
            ).fetchall()
        self.assertEqual([("兴业", 1), ("方正", 1)], rows)

        client = TestClient(create_app(db_path))
        default_summary = client.get("/api/summary?date=2026-06-03").json()
        fangzheng_summary = client.get("/api/summary?date=2026-06-03&account=方正").json()
        self.assertEqual("兴业", default_summary["selected_account"])
        self.assertEqual("000001", default_summary["positions"][0]["symbol"])
        self.assertEqual("方正", fangzheng_summary["selected_account"])
        self.assertEqual("000002", fangzheng_summary["positions"][0]["symbol"])
        fangzheng_page = client.get("/positions?date=2026-06-03&account=方正").text
        self.assertIn("value=\"方正\"", fangzheng_page)
        self.assertIn("2026-06-03 · 方正", fangzheng_page)
        self.assertIn("account=%E6%96%B9%E6%AD%A3", fangzheng_page)
        self.assertIn('/market?account=%E6%96%B9%E6%AD%A3"', fangzheng_page)
        self.assertNotIn('/market?date=2026-06-03', fangzheng_page)
        self.assertIn('name="date_mode" value="history"', fangzheng_page)
        for core_label in ("量化因子", "大盘情绪", "行业资金", "实盘信息", "操作复盘", "明日计划", "观察池"):
            self.assertIn(core_label, fangzheng_page)
        for noisy_label in ("AI工作台", "奇门", "订阅", "Admin", "回测", "LLM分析"):
            self.assertNotIn(noisy_label, fangzheng_page)

        fangzheng_fallback = client.get("/api/summary?date=2026-06-02&account=方正").json()
        self.assertEqual("方正", fangzheng_fallback["selected_account"])
        self.assertEqual("2026-06-03", fangzheng_fallback["selected_date"])
        self.assertTrue(fangzheng_fallback["date_fallback"])
        fallback_page = client.get("/positions?date=2026-06-02&account=方正").text
        self.assertIn("当前账户没有 2026-06-02 的实盘数据", fallback_page)
        self.assertIn("2026-06-03 · 方正", fallback_page)

    def test_index_exposes_current_watch_pool_and_right_side_tracking_pool(self) -> None:
        db_path = harness.init_db(self.root)
        harness.init_db_day("2026-06-04", self.root, db_path, account_name="兴业")
        with sqlite3.connect(db_path) as conn:
            conn.execute(
                """
                INSERT INTO watchlist_groups (group_name, sort_order, note, fields_json)
                VALUES ('当前标的观察池测试', 20, '首页当前观察池测试', '{}')
                """
            )
            current_group_id = conn.execute("SELECT id FROM watchlist_groups WHERE group_name = '当前标的观察池测试'").fetchone()[0]
            conn.execute(
                """
                INSERT INTO watchlist_items
                  (symbol, name, group_id, source, thesis, priority, industry_bucket, strategy_bucket,
                   watch_status, evidence_state, fields_json)
                VALUES (?, ?, ?, 'test', ?, 'A', 'AI PCB', 'current_target', 'watching', 'verified', ?)
                """,
                ("000001", "平安银行", current_group_id, "当前观察池测试标的。", harness.json_text({"bucket": "AI PCB"})),
            )
            conn.execute(
                """
                INSERT INTO watchlist_groups (group_name, sort_order, note, fields_json)
                VALUES ('右侧买点监督池', 10, '右侧测试', '{}')
                """
            )
            right_group_id = conn.execute("SELECT id FROM watchlist_groups WHERE group_name = '右侧买点监督池'").fetchone()[0]
            right_fields = {
                "bucket": "右侧测试",
                "watch_mode": "candidate_watch",
                "right_side_plan": {"support_level": 10.5, "breakout_level": 12.3, "watch_mode": "candidate_watch"},
            }
            conn.execute(
                """
                INSERT INTO watchlist_items
                  (symbol, name, group_id, source, thesis, priority, industry_bucket, strategy_bucket,
                   watch_status, evidence_state, fields_json)
                VALUES (?, ?, ?, 'right_side_supervision_watchpool', ?, 'B', '右侧测试', 'candidate_watch',
                        'watching', 'technical_watch', ?)
                """,
                ("000002", "万科A", right_group_id, "右侧测试标的。", harness.json_text(right_fields)),
            )
            right_item_id = conn.execute(
                "SELECT id FROM watchlist_items WHERE symbol = '000002' AND group_id = ?",
                (right_group_id,),
            ).fetchone()[0]
            conn.execute(
                """
                INSERT INTO monitor_rules
                  (target_day, account_name, source_day, source_kind, source_table, source_id,
                   symbol, name, action, priority, reason_category, status, rule_json)
                VALUES (?, '兴业', ?, 'right_side', 'watchlist_items', ?, ?, ?, '买入观察',
                        'B', '技术面', 'active', ?)
                """,
                (
                    "2026-06-05",
                    "2026-06-04",
                    right_item_id,
                    "000002",
                    "万科A",
                    harness.json_text({
                        "trigger_condition": "站上分时均价线并突破 12.30",
                        "price_or_indicator_range": "支撑 10.50；触发 12.30",
                        "logic_summary": "右侧测试跟踪，不自动下单。",
                        "right_side_plan": right_fields["right_side_plan"],
                    }),
                ),
            )
            conn.commit()

        client = TestClient(create_app(db_path, self.root))
        page = client.get("/?date=2026-06-04&account=兴业")

        self.assertEqual(200, page.status_code)
        self.assertIn("当前标的观察池", page.text)
        self.assertIn("右侧交易跟踪池", page.text)
        self.assertIn("平安银行", page.text)
        self.assertIn("万科A", page.text)
        self.assertIn("支撑 10.50；触发 12.30", page.text)
        self.assertIn("不自动下单", page.text)
        pools = dashboard_tracking_pools(db_path, date="2026-06-04", account_name="兴业")
        self.assertTrue(pools["current_watch_pool"]["items"][0]["operational_research_only"])
        self.assertEqual("研究观察", pools["current_watch_pool"]["items"][0]["state_label"])

    def test_dashboard_api_reads_sqlite(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")
        write_discovery_and_entry_card(day)
        write_evidence_reviews(day, evidence_result())
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "API test",
            "account_snapshot": {"total_assets": 1},
            "positions": [{
                "symbol": "000001",
                "name": "测试股份",
                "quantity": 100,
                "available_quantity": 100,
                "cost_price": 10,
                "current_price": 11,
            }],
            "trades": [],
        })
        write_json_block(day / "output" / "01_截图识别台账.md", {
            "batch_id": "B001",
            "screenshots": [{
                "screenshot_type": "持仓截图识别测试",
                "recognized_at": "2026-06-03 15:01",
                "symbols": ["000001"],
                "fields": {"total_assets": 1},
                "confidence": 0.95,
                "unclear_fields": [],
            }],
        })
        write_json_block(day / "output" / "40_明日操作计划.md", {
            "daily_action_plans": [{
                "symbol": "000001",
                "name": "测试股份",
                "action": "正T",
                "trigger_condition": "放量冲高",
                "price_or_indicator_range": "11.2-11.5",
                "position_limit": "100股",
                "base_position_protection": "保留底仓",
                "invalidation": "跌破10.8",
                "forbidden_conditions": "缩量冲高",
                "evidence_gap": "缺成交确认",
                "priority": "P1",
                "risk_level": "medium",
                "status": "waiting",
                **advice_logic(reason_category="资金面"),
            }],
        })
        harness.ingest_day("2026-06-03", self.root, db_path)
        harness.open_investment_account(
            "方正",
            root=self.root,
            db_path=db_path,
            strategy_profile="高股息复利与A股AI链双桶账户。",
            target_allocation={
                "high_dividend_compounding": {"target_pct": 50},
                "ai_chain_quality": {"target_pct": 50},
            },
            risk_policy={"summary": "新增买入必须通过本地交易闸门。"},
        )

        client = TestClient(create_app(db_path))
        response = client.get("/api/summary")
        self.assertEqual(200, response.status_code)
        self.assertEqual("2026-06-03", response.json()["latest_date"])
        self.assertNotIn("screenshot_facts", response.json())
        self.assertEqual("方正", response.json()["investment_accounts"][0]["account_name"])

        home_response = client.get("/")
        self.assertEqual(200, home_response.status_code)
        self.assertIn("方正", home_response.text)

        plans_response = client.get("/plans")
        self.assertEqual(200, plans_response.status_code)
        self.assertIn("/advice/plan/", plans_response.text)

        day_response = client.get("/days/2026-06-03")
        self.assertEqual(200, day_response.status_code)
        self.assertIn("账户与持仓", day_response.text)
        self.assertNotIn("截图识别", day_response.text)

        discovery_response = client.get("/discovery")
        self.assertEqual(200, discovery_response.status_code)
        self.assertIn("发现到交易闸门", discovery_response.text)
        self.assertIn("C20260603-001", discovery_response.text)
        self.assertIn("证据核验记录", discovery_response.text)

        discovery_api = client.get("/api/discovery")
        self.assertEqual(200, discovery_api.status_code)
        self.assertEqual("L20260603-001", discovery_api.json()["information_leads"][0]["lead_id"])
        self.assertEqual("R20260603-001", discovery_api.json()["research_tasks"][0]["task_id"])
        self.assertEqual("C20260603-001", discovery_api.json()["entry_cards"][0]["card_id"])
        self.assertEqual("E01", discovery_api.json()["evidence_reviews"][0]["evidence_id"])
        self.assertEqual(0, discovery_api.json()["discipline_metrics"]["selected_day"]["buy_trades"])

        detail_response = client.get("/advice/plan/1?level=beginner")
        self.assertEqual(200, detail_response.status_code)
        self.assertIn("模拟盘中数据", detail_response.text)
        self.assertIn("术语翻译", detail_response.text)

        detail_api = client.get("/api/advice/plan/1")
        self.assertEqual(200, detail_api.status_code)
        self.assertTrue(detail_api.json()["simulated_observations"])

        dated_response = client.get("/api/summary?date=2026-06-03")
        self.assertEqual(200, dated_response.status_code)
        self.assertEqual("2026-06-03", dated_response.json()["trading_day"]["trading_day"])

    def test_trade_instructions_block_buy_without_entry_card(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")
        write_json_block(day / "output" / "01_截图识别台账.md", {
            "batch_id": "B001",
            "screenshots": [],
        })
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "精准指令测试",
            "account_snapshot": {"total_assets": 100000},
            "positions": [],
            "trades": [],
        })
        write_json_block(day / "output" / "40_明日操作计划.md", {
            "daily_action_plans": [{
                "symbol": "000001",
                "name": "测试股份",
                "action": "买入观察",
                "trigger_condition": "回踩 10 日线后放量站回分时均线",
                "price_or_indicator_range": "10.20-10.50",
                "position_limit": "总资产 2%，首笔 100 股",
                "base_position_protection": "不动用底仓",
                "invalidation": "跌破 10.00 或证据被证伪",
                "forbidden_conditions": "禁止追高，禁止二手信息刺激买入",
                "evidence_gap": "",
                "priority": "P1",
                "risk_level": "medium",
                "status": "waiting",
                **advice_logic(reason_category="技术面"),
            }],
        })
        harness.ingest_day("2026-06-03", self.root, db_path)

        client = TestClient(create_app(db_path, self.root))
        response = client.get("/api/trade-instructions?date=2026-06-03")
        self.assertEqual(200, response.status_code)
        instruction = response.json()["instructions"][0]
        self.assertEqual("research_only_blocked", instruction["precision_state"])
        self.assertEqual("blocked", instruction["execution_permission"])
        self.assertFalse(instruction["trade_permission"])
        self.assertEqual(0, instruction["position_limit"])
        self.assertIn("研究模式阻断", instruction["command_text"])
        self.assertIn("交易许可=false", instruction["command_text"])
        self.assertIn("仓位许可=0", instruction["command_text"])
        self.assertNotIn("条件触发后执行", instruction["command_text"])
        self.assertNotIn("条件复核", instruction["command_text"])
        self.assertEqual("AStockExecutionTicketV1", instruction["execution_ticket"]["format_version"])
        self.assertEqual("blocked", instruction["execution_ticket"]["ticket_state"])
        self.assertFalse(instruction["execution_ticket"]["trade_permission"])
        self.assertEqual(0, instruction["execution_ticket"]["position_permission"])
        self.assertFalse(instruction["execution_ticket"]["can_execute_now"])
        self.assertTrue(instruction["execution_ticket"]["manual_only"])
        self.assertIn("板块调研校验", [row["label"] for row in instruction["execution_ticket"]["rows"]])
        self.assertIn("不执行交易", "；".join(instruction["execution_ticket"]["operator_steps"]))
        self.assertIn("不连接券商", instruction["execution_ticket"]["boundary"])
        self.assertEqual(1, response.json()["status_counts"]["research_only_blocked"])
        self.assertEqual(1, response.json()["quality_counts"]["blocked"])
        self.assertEqual("blocked", instruction["execution_quality"]["verdict"])
        self.assertEqual("研究模式阻断", instruction["execution_quality"]["label"])
        self.assertTrue(any(item["key"] == "trade_gate" for item in instruction["execution_quality"]["checks"]))
        self.assertIsNone(instruction["trade_gate"])

        with patch.object(harness, "pre_trade_check", return_value={
            "decision": "PLAN_READY_WAIT_TRIGGER",
            "trade_permission": False,
            "reason": "静态计划齐备，但不构成交易许可。",
            "next_steps": ["等待实时触发并独立核验风险。"],
        }) as pre_trade_check:
            plan_ready_response = client.get("/api/trade-instructions?date=2026-06-03")
        plan_ready_instruction = plan_ready_response.json()["instructions"][0]
        pre_trade_check.assert_not_called()
        self.assertIsNone(plan_ready_instruction["trade_gate"])
        self.assertEqual("research_only_blocked", plan_ready_instruction["precision_state"])
        self.assertNotEqual("executable_after_trigger", plan_ready_instruction["precision_state"])
        self.assertFalse(plan_ready_instruction["execution_ticket"]["can_execute_now"])

        preview = client.get("/api/trade-instructions/preview?date=2026-06-03&message=测试股份现在能不能买，给我买点止损和仓位&horizon=超短1-2天")
        self.assertEqual(200, preview.status_code)
        self.assertEqual("matched_instruction", preview.json()["source_state"])
        self.assertEqual("000001", preview.json()["resolved"]["symbol"])
        self.assertEqual("买入观察", preview.json()["requested"]["action"])
        self.assertEqual("超短1-2天", preview.json()["requested"]["horizon"])
        self.assertEqual("research_only_blocked", preview.json()["preview_instruction"]["precision_state"])
        self.assertEqual("blocked", preview.json()["preview_instruction"]["execution_permission"])
        self.assertEqual("blocked", preview.json()["preview_instruction"]["execution_ticket"]["ticket_state"])
        self.assertIn("交易许可=false", preview.json()["preview_instruction"]["execution_ticket"]["boundary"])
        self.assertIn("研究模式阻断", preview.json()["preview_instruction"]["command_text"])
        self.assertTrue(preview.json()["next_steps"])

        missing = client.get("/api/trade-instructions/preview?date=2026-06-03&symbol=000002&action=买入观察")
        self.assertEqual(200, missing.status_code)
        self.assertEqual("no_matching_instruction", missing.json()["source_state"])
        self.assertEqual("research_only_blocked", missing.json()["preview_instruction"]["precision_state"])
        self.assertIn("没有匹配到当天", missing.json()["preview_instruction"]["evidence_gap"])

        page = client.get("/trade-instructions?date=2026-06-03")
        self.assertEqual(200, page.status_code)
        self.assertIn("交易研究卡（执行已阻断）", page.text)
        self.assertIn("研究模式可执行", page.text)
        self.assertNotIn("精准交易指令", page.text)
        self.assertNotIn("条件化指令卡", page.text)
        self.assertNotIn("触发后可执行", page.text)
        self.assertIn("指令句", page.text)
        self.assertIn("人工执行单", page.text)
        self.assertIn("板块调研校验", page.text)
        self.assertIn("执行资格 · 研究模式阻断", page.text)
        self.assertIn("交易闸门", page.text)
        self.assertIn("交易许可=false", page.text)

        preview_page = client.get("/trade-instructions?date=2026-06-03&message=测试股份现在能不能买")
        self.assertEqual(200, preview_page.status_code)
        self.assertIn("即时指令预览", preview_page.text)
        self.assertIn("AI 问句", preview_page.text)
        self.assertIn("测试股份", preview_page.text)
        self.assertIn("预览指令 · blocked", preview_page.text)
        self.assertIn("人工执行单 · blocked", preview_page.text)

    def test_trade_instruction_payload_and_preview_fail_closed_in_research_mode(self) -> None:
        db_path = harness.init_db(self.root)
        harness.init_day("2026-06-03", self.root)
        harness.ingest_day("2026-06-03", self.root, db_path)

        fields = advice_logic(
            decision_points=[{"factor": "盘中节点", "action": "交易500股"}],
            execution_steps=["触发后交易500股"],
            trade_nodes=[{"action": "交易500股", "share_count": "500股"}],
        )
        plan_rows = [
            ("000101", "加仓测试", "加仓"),
            ("000102", "未知测试", "调仓"),
            ("000104", "止损测试", "止损"),
        ]
        with sqlite3.connect(db_path) as conn:
            conn.executemany(
                """
                INSERT INTO daily_action_plans
                  (trading_day, account_name, symbol, name, action, trigger_condition,
                   price_or_indicator_range, position_limit, base_position_protection,
                   invalidation, forbidden_conditions, evidence_gap, priority,
                   risk_level, status, fields_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        "2026-06-03",
                        harness.DEFAULT_ACCOUNT_NAME,
                        symbol,
                        name,
                        action,
                        "盘中条件确认",
                        "10.00-10.20",
                        "500股",
                        "保留底仓",
                        "条件失效",
                        "禁止追价",
                        "",
                        "P1",
                        "medium",
                        "waiting",
                        json.dumps(fields, ensure_ascii=False),
                    )
                    for symbol, name, action in plan_rows
                ],
            )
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
                    "2026-06-03",
                    harness.DEFAULT_ACCOUNT_NAME,
                    "000103",
                    "正T测试",
                    "正T",
                    "回踩后企稳",
                    "9.80-10.00",
                    "500股",
                    "保留底仓",
                    "跌破支撑",
                    "禁止追涨",
                    "",
                    "waiting",
                    "",
                    json.dumps(fields, ensure_ascii=False),
                ),
            )

        self.assertTrue(monitor.OPERATIONAL_RESEARCH_ONLY)
        client = TestClient(create_app(db_path, self.root))
        response = client.get("/api/trade-instructions?date=2026-06-03")
        self.assertEqual(200, response.status_code)
        instructions = {item["symbol"]: item for item in response.json()["instructions"]}

        for symbol in ("000101", "000102", "000103"):
            with self.subTest(symbol=symbol, surface="payload"):
                item = instructions[symbol]
                self.assertEqual("research_only_blocked", item["precision_state"])
                self.assertEqual("blocked", item["execution_permission"])
                self.assertFalse(item["trade_permission"])
                self.assertEqual(0, item["position_limit"])
                self.assertEqual([], item["decision_points"])
                self.assertEqual([], item["execution_steps"])
                self.assertEqual([], item["trade_nodes"])
                self.assertIn("交易许可=false", item["command_text"])
                self.assertIn("仓位许可=0", item["command_text"])
                self.assertNotIn("条件触发后执行", item["command_text"])
                self.assertNotIn("条件复核", item["command_text"])

        self.assertEqual(
            "risk_increasing_or_complex_buyback",
            instructions["000101"]["action_classification"],
        )
        self.assertEqual("unknown", instructions["000102"]["action_classification"])
        self.assertEqual(
            "risk_increasing_or_complex_buyback",
            instructions["000103"]["action_classification"],
        )

        defensive = instructions["000104"]
        self.assertEqual("risk_reducing", defensive["action_classification"])
        self.assertEqual("defensive_review_only", defensive["precision_state"])
        self.assertEqual("defensive_review_only", defensive["execution_permission"])
        self.assertFalse(defensive["trade_permission"])
        self.assertEqual(0, defensive["position_limit"])
        self.assertEqual([], defensive["decision_points"])
        self.assertEqual([], defensive["execution_steps"])
        self.assertEqual([], defensive["trade_nodes"])
        self.assertEqual("defensive_review_only", defensive["execution_ticket"]["ticket_state"])
        self.assertFalse(defensive["execution_ticket"]["trade_permission"])
        self.assertEqual(0, defensive["execution_ticket"]["position_permission"])
        self.assertIn("不提供具体股数执行许可", defensive["command_text"])
        self.assertNotIn("500股", json.dumps(defensive, ensure_ascii=False))
        self.assertNotIn("条件触发后执行", defensive["command_text"])
        self.assertNotIn("条件复核", defensive["command_text"])

        preview_cases = (
            ("000101", "加仓", "research_only_blocked", "blocked"),
            ("000102", "调仓", "research_only_blocked", "blocked"),
            ("000103", "正T", "research_only_blocked", "blocked"),
            ("000104", "止损", "defensive_review_only", "defensive_review_only"),
        )
        for symbol, action, state, permission in preview_cases:
            with self.subTest(symbol=symbol, surface="preview"):
                preview_response = client.get(
                    "/api/trade-instructions/preview",
                    params={"date": "2026-06-03", "symbol": symbol, "action": action},
                )
                self.assertEqual(200, preview_response.status_code)
                preview = preview_response.json()["preview_instruction"]
                self.assertEqual(state, preview["precision_state"])
                self.assertEqual(permission, preview["execution_permission"])
                self.assertFalse(preview["trade_permission"])
                self.assertEqual(0, preview["position_limit"])
                self.assertEqual([], preview["decision_points"])
                self.assertEqual([], preview["execution_steps"])
                self.assertEqual([], preview["trade_nodes"])
                self.assertNotIn("条件触发后执行", preview["command_text"])
                self.assertNotIn("条件复核", preview["command_text"])
                if symbol == "000104":
                    self.assertNotIn("500股", json.dumps(preview, ensure_ascii=False))

    def test_research_only_static_advice_surfaces_hide_operational_actions(self) -> None:
        db_path = harness.init_db(self.root)
        harness.init_day("2026-06-03", self.root)
        harness.ingest_day("2026-06-03", self.root, db_path)
        raw_fields = advice_logic(
            decision_points=[{"factor": "旧分支", "action": "按条件执行321股"}],
            execution_steps=["按条件执行321股"],
            trade_nodes=[{"action": "买入", "quantity": "321股"}],
            position_quantity=700,
            available_quantity=600,
            share_count=700,
            quantity_contract={"buy_quantity": 700, "sell_quantity": 600, "volume": 888},
            ten_thousand_share_note="保留1.5万股，价格10.50元，测试股份",
            thousand_share_note="回补2千股，风险2%，前2股东",
        )

        with sqlite3.connect(db_path) as conn:
            conn.executemany(
                """
                INSERT INTO daily_action_plans
                  (trading_day, account_name, symbol, name, action, trigger_condition,
                   price_or_indicator_range, position_limit, base_position_protection,
                   invalidation, forbidden_conditions, evidence_gap, priority,
                   risk_level, status, fields_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        "2026-06-03", harness.DEFAULT_ACCOUNT_NAME, "000201", "静态买入测试",
                        "买入观察", "研究条件确认", "10.00-10.20", "321股", "保留底仓",
                        "条件失效", "禁止追价", "", "P1", "medium", "waiting",
                        json.dumps(raw_fields, ensure_ascii=False),
                    ),
                    (
                        "2026-06-03", harness.DEFAULT_ACCOUNT_NAME, "000204", "静态防御测试",
                        "止损", "风险条件确认", "9.80-10.00", "432股", "保留底仓",
                        "风险解除", "禁止冲动", "", "P1", "high", "waiting",
                        json.dumps(raw_fields, ensure_ascii=False),
                    ),
                ],
            )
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
                    "2026-06-03", harness.DEFAULT_ACCOUNT_NAME, "000202", "静态T测试", "正T",
                    "研究条件确认", "8.00-8.20", "654股", "保留底仓", "条件失效",
                    "禁止追价", "", "waiting", "", json.dumps(raw_fields, ensure_ascii=False),
                ),
            )
            conn.execute(
                """
                INSERT INTO short_term_candidates
                  (trading_day, account_name, symbol, name, selected_reason, reject_reason,
                   action_plan, result, fields_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    "2026-06-03", harness.DEFAULT_ACCOUNT_NAME, "000203", "静态短线测试",
                    "仅用于测试", "", "买入观察；按条件执行987股", "",
                    json.dumps(raw_fields, ensure_ascii=False),
                ),
            )
            conn.execute(
                """
                INSERT INTO positions
                  (trading_day, account_name, symbol, name, quantity, available_quantity,
                   cost_price, current_price, market_value, pnl, pnl_ratio, holding_type, fields_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    "2026-06-03", harness.DEFAULT_ACCOUNT_NAME, "000201", "静态买入测试",
                    321, 321, 10.0, 10.1, 3242.1, 32.1, 1.0, "底仓",
                    json.dumps({"position_quantity": 700, "available_shares": 600}),
                ),
            )
            conn.execute(
                """
                INSERT INTO trades
                  (trading_day, account_name, trade_time, symbol, name, side, price,
                   quantity, amount, fee, source_batch_id, fields_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    "2026-06-03", harness.DEFAULT_ACCOUNT_NAME, "10:00", "000201",
                    "静态买入测试", "buy", 10.0, 321, 3210, 1.0, "B001",
                    json.dumps({"buy_quantity": 700, "sell_quantity": 600}),
                ),
            )

        client = TestClient(create_app(db_path, self.root))

        plans_response = client.get("/api/plans?date=2026-06-03")
        self.assertEqual(200, plans_response.status_code)
        plans = {item["symbol"]: item for item in plans_response.json()}
        buy_plan = plans["000201"]
        self.assertEqual("研究观察/等待补证据", buy_plan["action"])
        self.assertEqual("research_only_blocked", buy_plan["precision_state"])
        self.assertFalse(buy_plan["trade_permission"])
        self.assertEqual(0, buy_plan["position_limit"])
        self.assertEqual([], buy_plan["fields_json"]["decision_points"])
        self.assertEqual([], buy_plan["fields_json"]["execution_steps"])
        self.assertEqual([], buy_plan["fields_json"]["trade_nodes"])
        self.assertEqual(0, buy_plan["fields_json"]["position_quantity"])
        self.assertEqual(0, buy_plan["fields_json"]["available_quantity"])
        self.assertEqual(0, buy_plan["fields_json"]["share_count"])
        self.assertEqual(0, buy_plan["fields_json"]["quantity_contract"]["buy_quantity"])
        self.assertEqual(0, buy_plan["fields_json"]["quantity_contract"]["sell_quantity"])
        self.assertEqual(888, buy_plan["fields_json"]["quantity_contract"]["volume"])
        self.assertEqual(
            "保留数量已隐藏，价格10.50元，测试股份",
            buy_plan["fields_json"]["ten_thousand_share_note"],
        )
        self.assertEqual(
            "回补数量已隐藏，风险2%，前2股东",
            buy_plan["fields_json"]["thousand_share_note"],
        )
        self.assertIn("OPERATIONAL_RESEARCH_ONLY", buy_plan["operational_boundary"])
        self.assertNotIn("321股", json.dumps(buy_plan, ensure_ascii=False))
        defensive_plan = plans["000204"]
        self.assertEqual("防御风险复核", defensive_plan["action"])
        self.assertEqual("defensive_review_only", defensive_plan["execution_permission"])
        self.assertFalse(defensive_plan["trade_permission"])
        self.assertEqual(0, defensive_plan["position_limit"])

        plans_page = client.get("/plans?date=2026-06-03")
        self.assertEqual(200, plans_page.status_code)
        self.assertIn("OPERATIONAL_RESEARCH_ONLY", plans_page.text)
        self.assertIn("研究观察/等待补证据", plans_page.text)
        self.assertIn("防御风险复核", plans_page.text)
        self.assertNotIn("321股", plans_page.text)
        self.assertNotIn("按条件执行321股", plans_page.text)

        t_response = client.get("/api/t-actions?date=2026-06-03")
        self.assertEqual(200, t_response.status_code)
        t_action = t_response.json()[0]
        self.assertEqual("研究观察/等待补证据", t_action["action"])
        self.assertEqual("research_only_blocked", t_action["precision_state"])
        self.assertEqual(0, t_action["position_limit"])
        self.assertEqual([], t_action["fields_json"]["trade_nodes"])
        self.assertNotIn("正T", json.dumps(t_action, ensure_ascii=False))
        self.assertNotIn("654股", json.dumps(t_action, ensure_ascii=False))

        short_response = client.get("/api/short-term?date=2026-06-03")
        self.assertEqual(200, short_response.status_code)
        short_item = short_response.json()[0]
        self.assertEqual("研究观察/等待补证据", short_item["action_plan"])
        self.assertFalse(short_item["trade_permission"])
        self.assertEqual([], short_item["fields_json"]["execution_steps"])
        self.assertNotIn("按条件执行987股", json.dumps(short_item, ensure_ascii=False))
        short_page = client.get("/short-term?date=2026-06-03")
        self.assertEqual(200, short_page.status_code)
        self.assertIn("OPERATIONAL_RESEARCH_ONLY", short_page.text)
        self.assertIn("研究观察/等待补证据", short_page.text)
        self.assertNotIn("按条件执行987股", short_page.text)

        detail_url = f"/api/advice/plan/{buy_plan['id']}"
        detail_response = client.get(detail_url)
        self.assertEqual(200, detail_response.status_code)
        detail = detail_response.json()
        self.assertEqual("研究观察/等待补证据", detail["item"]["action"])
        self.assertEqual(0, detail["item"]["position_limit"])
        self.assertEqual([], detail["fields"]["decision_points"])
        self.assertEqual([], detail["fields"]["execution_steps"])
        self.assertEqual([], detail["fields"]["trade_nodes"])
        self.assertEqual(0, detail["position"]["quantity"])
        self.assertEqual(0, detail["position"]["available_quantity"])
        self.assertEqual("研究模式隐藏", detail["position_snapshot"]["quantity"])
        self.assertEqual("研究模式隐藏", detail["position_snapshot"]["available_quantity"])
        self.assertEqual(0, detail["position"]["fields_json"]["position_quantity"])
        self.assertEqual(0, detail["position"]["fields_json"]["available_shares"])
        self.assertEqual(0, detail["trades"][0]["quantity"])
        self.assertEqual(0, detail["trades"][0]["fields_json"]["buy_quantity"])
        self.assertEqual(0, detail["trades"][0]["fields_json"]["sell_quantity"])
        self.assertEqual("研究观察模式", detail["simulated_observations"][0]["stage"])
        self.assertIn("交易许可=false", detail["simulated_observations"][0]["data"])
        self.assertIn("OPERATIONAL_RESEARCH_ONLY", detail["operational_boundary"])
        self.assertNotIn("321股", json.dumps(detail, ensure_ascii=False))
        self.assertNotIn("按条件执行", json.dumps(detail, ensure_ascii=False))

        detail_page = client.get(f"/advice/plan/{buy_plan['id']}")
        self.assertEqual(200, detail_page.status_code)
        self.assertIn("OPERATIONAL_RESEARCH_ONLY", detail_page.text)
        self.assertIn("研究观察/等待补证据", detail_page.text)
        self.assertIn("交易许可=false", detail_page.text)
        self.assertNotIn("321股", detail_page.text)
        self.assertNotIn("按条件执行", detail_page.text)

        with sqlite3.connect(db_path) as conn:
            stored_action = conn.execute(
                "SELECT action FROM daily_action_plans WHERE symbol = '000201'"
            ).fetchone()[0]
            stored_position_limit = conn.execute(
                "SELECT position_limit FROM daily_action_plans WHERE symbol = '000201'"
            ).fetchone()[0]
        self.assertEqual("买入观察", stored_action)
        self.assertEqual("321股", stored_position_limit)

    def test_research_only_index_mode_and_discovery_hide_stale_position_actions(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day, entry_card(
            position_budget="不超过总资产2%，首笔700股",
            g6_portfolio_risk="通过：不超过总资产2%。",
        ))
        harness.ingest_day("2026-06-03", self.root, db_path)
        client = TestClient(create_app(db_path, self.root))

        discovery_api = client.get("/api/discovery?date=2026-06-03")
        self.assertEqual(200, discovery_api.status_code)
        discovery_payload = discovery_api.json()
        self.assertTrue(discovery_payload["operational_research_only"])
        self.assertIn("OPERATIONAL_RESEARCH_ONLY", discovery_payload["operational_boundary"])
        card = discovery_payload["entry_cards"][0]
        self.assertEqual(0, card["position_budget"])
        self.assertEqual(0, card["position_limit"])
        self.assertFalse(card["trade_permission"])
        self.assertEqual(0, card["position_permission"])
        self.assertIn("research_only_blocked", card["status"])
        self.assertIn("OPERATIONAL_RESEARCH_ONLY", card["operational_boundary"])
        self.assertEqual(0, card["fields_json"]["position_budget"])
        self.assertEqual(0, card["fields_json"]["position_limit"])
        self.assertFalse(card["fields_json"]["trade_permission"])
        self.assertNotIn("不超过总资产2%", json.dumps(card, ensure_ascii=False))
        self.assertNotIn("700股", json.dumps(card, ensure_ascii=False))

        discovery_page = client.get("/discovery?date=2026-06-03")
        self.assertEqual(200, discovery_page.status_code)
        self.assertIn("OPERATIONAL_RESEARCH_ONLY", discovery_page.text)
        self.assertIn("交易许可=false", discovery_page.text)
        self.assertIn("仓位许可=0", discovery_page.text)
        self.assertNotIn("不超过总资产2%", discovery_page.text)
        self.assertNotIn("700股", discovery_page.text)

        index_page = client.get("/?date=2026-06-03")
        self.assertEqual(200, index_page.status_code)
        self.assertIn("OPERATIONAL_RESEARCH_ONLY", index_page.text)
        self.assertIn("先同步当日账户/成交并完成风险闸门", index_page.text)
        self.assertIn("不输出总仓位动作", index_page.text)
        self.assertNotIn("仓位压到 60%-65%", index_page.text)

        mode_page = client.get("/mode?date=2026-06-03")
        self.assertEqual(200, mode_page.status_code)
        self.assertIn("OPERATIONAL_RESEARCH_ONLY", mode_page.text)
        self.assertIn("先同步当日账户/成交", mode_page.text)
        self.assertIn("交易许可=false", mode_page.text)
        self.assertIn("仓位许可=0", mode_page.text)
        self.assertNotIn("81.4%", mode_page.text)
        self.assertNotIn("60%-65%", mode_page.text)
        self.assertNotIn("收缩持仓", mode_page.text)

        with sqlite3.connect(db_path) as conn:
            stored = conn.execute(
                "SELECT position_budget, status FROM entry_cards WHERE card_id = 'C20260603-001'"
            ).fetchone()
        self.assertEqual("不超过总资产2%，首笔700股", stored[0])
        self.assertEqual("approved_observation", stored[1])

    def test_aiwuchuan_parity_routes_trade_intent(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        harness.ingest_day("2026-06-03", self.root, db_path)

        client = TestClient(create_app(db_path, self.root))
        api_root = client.get("/api")
        self.assertEqual(200, api_root.status_code)
        self.assertIn("qimen", api_root.json()["modules"])
        self.assertIn("watchlist", api_root.json()["modules"])
        self.assertNotIn("account_billing_admin", api_root.json()["modules"])
        self.assertIn("account_billing_admin", api_root.json()["disabled_modules"])
        self.assertEqual(9, api_root.json()["compatibility"]["workflow_contracts"]["core_total"])
        self.assertEqual(1, api_root.json()["compatibility"]["workflow_contracts"]["disabled_placeholder"])
        self.assertEqual("/api/aiwuchuan-roadmap", api_root.json()["entrypoints"]["aiwuchuan_roadmap"])
        self.assertEqual(0, api_root.json()["compatibility"]["roadmap"]["p0"])
        self.assertGreaterEqual(api_root.json()["compatibility"]["roadmap"]["p1"], 1)
        self.assertIn("pre-trade-check", api_root.json()["boundary"])

        response = client.get("/api/aiwuchuan-parity?date=2026-06-03&q=测试股份能不能买")
        self.assertEqual(200, response.status_code)
        self.assertEqual("trade_gate", response.json()["intent"]["intent"])
        gap_queue = response.json()["gap_queue"]
        self.assertEqual("routes_covered_with_core_data_gaps", gap_queue["summary"]["state"])
        self.assertEqual(0, gap_queue["summary"]["p0"])
        self.assertGreaterEqual(gap_queue["summary"]["p1"], 1)
        self.assertIn("data_fidelity", gap_queue["summary"]["kind_counts"])
        self.assertEqual(17, gap_queue["summary"]["disabled_contracts"])
        self.assertTrue(gap_queue["next_items"])
        self.assertIn("readable_title", gap_queue["next_items"][0])
        self.assertIn("readable_gap", gap_queue["next_items"][0])
        self.assertIn("pre-trade-check", gap_queue["boundary"])
        roadmap = client.get("/api/aiwuchuan-roadmap?date=2026-06-03&q=测试股份能不能买")
        self.assertEqual(200, roadmap.status_code)
        self.assertEqual(gap_queue["summary"], roadmap.json()["summary"])
        self.assertEqual(gap_queue["next_items"][0]["id"], roadmap.json()["next_items"][0]["id"])
        self.assertIn("ai_matrix", [item["key"] for item in response.json()["features"]])
        self.assertIn("balance", response.json()["ai_matrix"])
        self.assertEqual("personal_investment_assistant", response.json()["personal_scope"]["mode"])
        self.assertIn("ai_matrix", response.json()["personal_scope"]["core_feature_keys"])
        self.assertIn("account_billing_admin", response.json()["personal_scope"]["disabled_feature_keys"])
        self.assertEqual(1, response.json()["personal_scope"]["disabled_placeholder_count"])
        self.assertEqual(22, response.json()["route_coverage"]["summary"]["page_total"])
        self.assertEqual(97, response.json()["route_coverage"]["summary"]["api_total"])
        self.assertEqual(0, response.json()["route_coverage"]["summary"]["page_missing"])
        self.assertEqual(0, response.json()["route_coverage"]["summary"]["api_missing"])
        self.assertIn("/ai-matrix", [item["path"] for item in response.json()["route_coverage"]["page_routes"]])
        self.assertIn("/tdx-kline", [item["path"] for item in response.json()["route_coverage"]["api_calls"]])
        self.assertIn("https://aiwuchuan.com/", response.json()["route_coverage"]["source"]["homepage"])
        self.assertIn("路由覆盖只证明入口", response.json()["route_coverage"]["boundary"])
        for item in response.json()["route_coverage"]["page_routes"]:
            self.assertTrue(item["covered"], item["path"])
            page_route = client.get(f"{item['local_match']}?date=2026-06-03")
            self.assertEqual(200, page_route.status_code, item["local_match"])
        contracts = response.json()["response_contracts"]
        self.assertEqual(105, contracts["summary"]["total"])
        self.assertGreaterEqual(contracts["summary"]["strictly_compatible"], 19)
        self.assertEqual(1, contracts["summary"]["module_counts"]["system"])
        self.assertIn("ai_matrix", contracts["summary"]["module_counts"])
        self.assertIn("watchlist", contracts["summary"]["module_counts"])
        self.assertEqual(19, contracts["summary"]["module_counts"]["qimen"])
        self.assertEqual(9, contracts["summary"]["module_counts"]["backtest"])
        self.assertEqual(9, contracts["summary"]["module_counts"]["ai_matrix"])
        self.assertEqual(11, contracts["summary"]["module_counts"]["quote"])
        self.assertEqual(8, contracts["summary"]["module_counts"]["watchlist"])
        self.assertEqual(5, contracts["summary"]["module_counts"]["subscription"])
        self.assertEqual(3, contracts["summary"]["module_counts"]["auth"])
        self.assertEqual(9, contracts["summary"]["module_counts"]["admin_users"])
        self.assertEqual(17, contracts["summary"]["status_counts"]["disabled_placeholder"])
        contract_paths = [item["path"] for item in contracts["contracts"]]
        normalize_contract = lambda value: re.sub(r"\{[^}]+\}", "{}", value.rstrip("/") or "/")
        contract_path_set = {normalize_contract(path) for path in contract_paths}
        api_path_set = {normalize_contract(item["path"]) for item in response.json()["route_coverage"]["api_calls"]}
        self.assertEqual(set(), api_path_set - contract_path_set)
        self.assertIn("/api", contract_paths)
        self.assertIn("/field-registry", contract_paths)
        self.assertIn("/ai-matrix/task/{}", contract_paths)
        self.assertIn("/ai-matrix/stream/{}", contract_paths)
        self.assertIn("/ai-matrix/history/{}", contract_paths)
        self.assertIn("/ai-matrix/history/{}/debug", contract_paths)
        self.assertIn("/ai-matrix/history/{}/debug/blocks", contract_paths)
        self.assertIn("/ai-matrix/subscription-payments", contract_paths)
        self.assertIn("/ai-matrix/admin/subscription-payments/export", contract_paths)
        self.assertIn("/ai-matrix/admin/subscription-payments/{}/processed", contract_paths)
        self.assertIn("/ai-matrix/admin/subscription-payments/{}", contract_paths)
        self.assertIn("/admin/users", contract_paths)
        self.assertIn("/admin/users/{}", contract_paths)
        self.assertIn("/admin/users/{}/reset-session", contract_paths)
        self.assertIn("/admin/users/{}/reset-password", contract_paths)
        self.assertIn("/admin/users/{}/set-permanent", contract_paths)
        self.assertIn("/admin/users/logs", contract_paths)
        self.assertIn("/admin/users/ai-matrix-history", contract_paths)
        self.assertIn("/admin/users/{}/ai-matrix-history", contract_paths)
        self.assertIn("/admin/users/{}/ai-matrix-history/{}", contract_paths)
        for qimen_path in (
            "/qimen/calculate",
            "/qimen/history",
            "/qimen/history/{}",
            "/qimen/jobs",
            "/qimen/jobs/{}",
            "/qimen/billing",
            "/qimen/redeem",
            "/qimen/admin/stats",
            "/qimen/admin/billing",
            "/qimen/admin/jobs",
            "/qimen/admin/jobs/{}/retry",
            "/qimen/admin/jobs/{}/cancel",
            "/qimen/admin/history/{}",
            "/qimen/admin/logs",
            "/qimen/admin/redeem-codes",
            "/qimen/admin/redeem-codes/export",
            "/qimen/admin/redeem-codes/{}/void",
            "/qimen/admin/users/{}/wallet-adjust",
        ):
            self.assertIn(qimen_path, contract_paths)
        self.assertIn("/watchlist/", contract_paths)
        self.assertIn("/backtest", contract_paths)
        self.assertIn("/backtest/queue-status", contract_paths)
        self.assertIn("/sector-panorama", contract_paths)
        self.assertIn("/sector-live-stream", contract_paths)
        self.assertIn("/screen-stocks/live-stream", contract_paths)
        self.assertIn("/theme-heat/realtime-quotes", contract_paths)
        self.assertIn("/api/market-home/live-stream", contract_paths)
        self.assertIn("/api/market-home/quote-depth-sample", contract_paths)
        self.assertIn("/watchlist/groups", contract_paths)
        self.assertIn("/watchlist/live-stream", contract_paths)
        self.assertIn("/watchlist/quote-depth", contract_paths)
        self.assertIn("/stock-snapshot", contract_paths)
        self.assertIn("/quote-depth", contract_paths)
        self.assertIn("/stock-chart/live-stream", contract_paths)
        self.assertIn("/API/StockHistoryDay", contract_paths)
        self.assertIn("/API/KLine2", contract_paths)
        self.assertIn("/API/KLine3", contract_paths)
        self.assertIn("/API/Stock", contract_paths)
        self.assertIn("/API/StockMinuteData", contract_paths)
        self.assertIn("/login", contract_paths)
        field_contract = [item for item in contracts["contracts"] if item["path"] == "/field-registry"][0]
        self.assertIn("quant_factors.fields", field_contract["helper_expectation"])
        task_contract = [item for item in contracts["contracts"] if item["path"] == "/ai-matrix/task/{}"][0]
        self.assertIn("frontend_flow", task_contract["expected_response"])
        history_contract = [item for item in contracts["contracts"] if item["path"] == "/ai-matrix/history/{}"][0]
        self.assertIn("billing_info", history_contract["expected_response"])
        self.assertIn("前端能按外站 helper 读取", contracts["boundary"])
        workflow_contracts = response.json()["workflow_contracts"]
        self.assertEqual(10, workflow_contracts["summary"]["total"])
        self.assertEqual(9, workflow_contracts["summary"]["core_total"])
        self.assertEqual(8, workflow_contracts["summary"]["implemented_guarded"])
        self.assertEqual(1, workflow_contracts["summary"]["isolated_reference"])
        self.assertEqual(1, workflow_contracts["summary"]["disabled_placeholder"])
        workflow_keys = {item["key"] for item in workflow_contracts["contracts"]}
        self.assertIn("market_home", workflow_keys)
        self.assertIn("strategy_backtest", workflow_keys)
        self.assertIn("account_billing_admin", workflow_keys)
        account_workflow = [item for item in workflow_contracts["contracts"] if item["key"] == "account_billing_admin"][0]
        self.assertEqual("disabled_placeholder", account_workflow["workflow_status"])
        self.assertFalse(account_workflow["core_in_personal_scope"])
        self.assertIn("个人版不需要复制", account_workflow["remaining_gap"])
        qimen_workflow = [item for item in workflow_contracts["contracts"] if item["key"] == "qimen"][0]
        self.assertEqual("isolated_reference", qimen_workflow["workflow_status"])
        self.assertIn("不得影响 A_Stock 交易许可", qimen_workflow["guardrail"])
        ai_feature = [item for item in response.json()["features"] if item["key"] == "ai_matrix"][0]
        self.assertIn("策略模板", ai_feature["capability"])
        self.assertIn("热门问句", ai_feature["capability"])
        self.assertIn("即时交易指令预览", ai_feature["capability"])
        self.assertIn("任务事件流重放", ai_feature["capability"])
        self.assertIn("/api/trade-instructions/preview", ai_feature["source_api_hints"])
        self.assertIn("/api/ai-matrix/stream/{task_id}", ai_feature["source_api_hints"])
        self.assertIn("/api/ai-matrix/search-packet", ai_feature["source_api_hints"])
        self.assertIn("/api/ai-matrix/search-exec", ai_feature["source_api_hints"])
        self.assertIn("/api/ai-matrix/task/{task_id}/events", ai_feature["source_api_hints"])
        self.assertIn("prompt templates", ai_feature["local_equivalent"])
        self.assertIn("实时搜索证据包", ai_feature["local_equivalent"])
        self.assertIn("联网来源可达性检查", ai_feature["local_equivalent"])
        self.assertIn("任务事件流重放", ai_feature["local_equivalent"])
        self.assertIn("真实 LLM token", ai_feature["gap"])
        self.assertIn("official-refresh/research-packet", ai_feature["gap"])
        account_feature = [item for item in response.json()["features"] if item["key"] == "account_billing_admin"][0]
        self.assertEqual("disabled_placeholder", account_feature["local_status"])
        self.assertIn("灰置占位", account_feature["capability"])
        self.assertIn("个人版暂不启用", account_feature["local_equivalent"])
        self.assertIn("不计入投资辅助核心目标", account_feature["gap"])
        market_feature = [item for item in response.json()["features"] if item["key"] == "market_home"][0]
        self.assertIn("主升浪确认项", market_feature["capability"])
        self.assertIn("首页总控", market_feature["capability"])
        self.assertIn("行情表筛选排序", market_feature["capability"])
        self.assertIn("/api/market-home", market_feature["source_api_hints"])
        self.assertIn("/api/market-home/live-universe-audit", market_feature["source_api_hints"])
        self.assertIn("/api/market-home/quote-depth-sample", market_feature["source_api_hints"])
        self.assertIn("/api/market-home/live-stream", market_feature["source_api_hints"])
        self.assertIn("/api/realtime-quote-consensus", market_feature["source_api_hints"])
        self.assertIn("独立行情共识", market_feature["capability"])
        self.assertIn("市场盘口/报价深度抽样", market_feature["capability"])
        self.assertIn("全市场实时截面审计", market_feature["capability"])
        self.assertIn("页面轮询观察", market_feature["capability"])
        self.assertIn("EventSource 推送观察", market_feature["capability"])
        self.assertIn("涨跌停板分布对比", market_feature["capability"])
        self.assertIn("limit-move-distribution", market_feature["local_equivalent"])
        self.assertIn("Eastmoney 全市场截面", market_feature["local_equivalent"])
        self.assertIn("市场盘口/报价深度抽样", market_feature["local_equivalent"])
        self.assertIn("市场页内可读审计结论", market_feature["local_equivalent"])
        self.assertIn("页面轮询观察", market_feature["local_equivalent"])
        self.assertIn("EventSource 推送观察", market_feature["local_equivalent"])
        self.assertIn("已新增手动触发的全市场实时截面审计入口", market_feature["gap"])
        self.assertIn("市场盘口/报价深度抽样", market_feature["gap"])
        self.assertIn("可手动开启的页面轮询观察", market_feature["gap"])
        self.assertIn("本地 EventSource 推送观察", market_feature["gap"])
        self.assertIn("不生成交易许可边界", market_feature["gap"])
        self.assertNotIn("route_limited/weak/missing", market_feature["gap"])
        self.assertIn("market-regime", market_feature["local_equivalent"])
        self.assertIn("美股次日映射", market_feature["local_equivalent"])
        quote_feature = [item for item in response.json()["features"] if item["key"] == "quote_dashboard"][0]
        self.assertIn("分时1分钟K", quote_feature["capability"])
        self.assertIn("独立行情共识", quote_feature["capability"])
        self.assertIn("真实K线审计", quote_feature["capability"])
        self.assertIn("个股 EventSource 推送观察", quote_feature["capability"])
        self.assertIn("盘口/报价深度观察", quote_feature["capability"])
        self.assertIn("/api/realtime-quote-consensus", quote_feature["source_api_hints"])
        self.assertIn("/api/stock-chart/live-kline-audit", quote_feature["source_api_hints"])
        self.assertIn("/api/stock-chart/live-stream", quote_feature["source_api_hints"])
        self.assertIn("/api/quote-depth", quote_feature["source_api_hints"])
        self.assertIn("/stock-snapshot?include_minute=true", quote_feature["source_api_hints"])
        self.assertIn("/API/KLine2", quote_feature["source_api_hints"])
        self.assertIn("/API/StockMinuteData", quote_feature["source_api_hints"])
        self.assertIn("两路独立报价共识", quote_feature["local_equivalent"])
        self.assertIn("真实K线手动审计", quote_feature["local_equivalent"])
        self.assertIn("stock-chart live-stream", quote_feature["local_equivalent"])
        self.assertIn("盘口/报价深度观察", quote_feature["local_equivalent"])
        self.assertIn("买卖盘近似", quote_feature["local_equivalent"])
        self.assertIn("行情数据健康面板", quote_feature["capability"])
        self.assertIn("行情数据健康面板", quote_feature["local_equivalent"])
        self.assertIn("个股 EventSource 推送观察", quote_feature["local_equivalent"])
        self.assertIn("行情数据健康面板", quote_feature["gap"])
        self.assertIn("盘口/报价深度观察", quote_feature["gap"])
        self.assertIn("个股 EventSource 推送观察", quote_feature["gap"])
        sectors_feature = [item for item in response.json()["features"] if item["key"] == "sectors"][0]
        self.assertIn("排序字段", sectors_feature["capability"])
        self.assertIn("快捷筛选", sectors_feature["capability"])
        self.assertIn("全市场行业成分审计", sectors_feature["capability"])
        self.assertIn("行业成分健康面板", sectors_feature["capability"])
        self.assertIn("行业 EventSource 推送观察", sectors_feature["capability"])
        self.assertIn("行业下一步行动卡", sectors_feature["capability"])
        self.assertIn("/api/sector-live-components", sectors_feature["source_api_hints"])
        self.assertIn("/api/sector-live-stream", sectors_feature["source_api_hints"])
        self.assertIn("跳转 screener", sectors_feature["local_equivalent"])
        self.assertIn("Eastmoney 全市场截面", sectors_feature["local_equivalent"])
        self.assertIn("行业成分健康面板", sectors_feature["local_equivalent"])
        self.assertIn("sector-live-stream", sectors_feature["local_equivalent"])
        self.assertIn("行业成分健康面板", sectors_feature["gap"])
        self.assertIn("本地 EventSource 推送观察", sectors_feature["gap"])
        strategy_feature = [item for item in response.json()["features"] if item["key"] == "strategy_backtest"][0]
        self.assertIn("策略 DSL", strategy_feature["capability"])
        self.assertIn("/api/backtest/dsl", strategy_feature["source_api_hints"])
        self.assertIn("白名单策略 DSL", strategy_feature["local_equivalent"])
        self.assertIn("可解释评分", strategy_feature["capability"])
        self.assertIn("夏普拆解评分", strategy_feature["local_equivalent"])
        self.assertNotIn("复杂策略 DSL", strategy_feature["gap"])
        strategy_workflow = [item for item in workflow_contracts["contracts"] if item["key"] == "strategy_backtest"][0]
        self.assertIn("/api/backtest/dsl", strategy_workflow["local_evidence"])
        self.assertIn("白名单策略 DSL", strategy_workflow["remaining_gap"])
        market_workflow = [item for item in workflow_contracts["contracts"] if item["key"] == "market_home"][0]
        self.assertIn("/api/market-home/live-universe-audit", market_workflow["local_evidence"])
        self.assertIn("/api/market-home/quote-depth-sample", market_workflow["local_evidence"])
        self.assertIn("/api/market-home/live-stream", market_workflow["local_evidence"])
        self.assertIn("/api/realtime-quote-consensus", market_workflow["local_evidence"])
        self.assertIn("/market?auto_refresh=true", market_workflow["local_evidence"])
        self.assertIn("/market?stream=true", market_workflow["local_evidence"])
        self.assertIn("页面轮询观察", market_workflow["required_workflows"])
        self.assertIn("市场盘口/报价深度抽样", market_workflow["required_workflows"])
        self.assertIn("EventSource 推送观察", market_workflow["required_workflows"])
        self.assertIn("市场页内可读审计面板", market_workflow["remaining_gap"])
        self.assertIn("市场盘口/报价深度抽样", market_workflow["remaining_gap"])
        self.assertIn("页面轮询观察", market_workflow["remaining_gap"])
        self.assertIn("EventSource 推送观察", market_workflow["remaining_gap"])
        self.assertNotIn("route_limited/weak/missing", market_workflow["remaining_gap"])
        quote_workflow = [item for item in workflow_contracts["contracts"] if item["key"] == "quote_dashboard"][0]
        self.assertIn("/api/realtime-quote-consensus", quote_workflow["local_evidence"])
        self.assertIn("/api/stock-chart/live-kline-audit", quote_workflow["local_evidence"])
        self.assertIn("/api/stock-chart/live-stream", quote_workflow["local_evidence"])
        self.assertIn("/api/quote-depth", quote_workflow["local_evidence"])
        self.assertIn("/API/KLine2", quote_workflow["local_evidence"])
        self.assertIn("/API/StockMinuteData", quote_workflow["local_evidence"])
        self.assertIn("盘口/报价深度观察", quote_workflow["required_workflows"])
        self.assertIn("盘口/报价深度观察", quote_workflow["remaining_gap"])
        self.assertIn("个股 EventSource 推送观察", quote_workflow["required_workflows"])
        self.assertIn("行情数据健康面板", quote_workflow["remaining_gap"])
        self.assertIn("个股 EventSource 推送观察", quote_workflow["remaining_gap"])
        sectors_workflow = [item for item in workflow_contracts["contracts"] if item["key"] == "sectors"][0]
        self.assertIn("/api/sector-live-components", sectors_workflow["local_evidence"])
        self.assertIn("/api/sector-live-stream", sectors_workflow["local_evidence"])
        self.assertIn("/sectors?stream=true", sectors_workflow["local_evidence"])
        self.assertIn("行业 EventSource 推送观察", sectors_workflow["required_workflows"])
        self.assertIn("行业下一步行动卡", sectors_workflow["required_workflows"])
        self.assertIn("行业成分健康面板", sectors_workflow["remaining_gap"])
        self.assertIn("EventSource 推送观察", sectors_workflow["remaining_gap"])
        watchlist_feature = [item for item in response.json()["features"] if item["key"] == "watchlist"][0]
        self.assertIn("/api/watchlist/realtime-quote-consensus", watchlist_feature["source_api_hints"])
        self.assertIn("/api/watchlist/quote-depth", watchlist_feature["source_api_hints"])
        self.assertIn("/api/watchlist/live-stream", watchlist_feature["source_api_hints"])
        self.assertIn("自选分组批量行情共识", watchlist_feature["local_equivalent"])
        self.assertIn("自选盘口/报价深度观察", watchlist_feature["capability"])
        self.assertIn("自选盘口/报价深度观察", watchlist_feature["local_equivalent"])
        self.assertIn("自选观察队列健康面板", watchlist_feature["local_equivalent"])
        self.assertIn("自选下一步行动卡", watchlist_feature["capability"])
        self.assertIn("自选下一步行动卡", watchlist_feature["local_equivalent"])
        self.assertIn("自选轮询观察", watchlist_feature["capability"])
        self.assertIn("自选轮询观察", watchlist_feature["local_equivalent"])
        self.assertIn("自选 EventSource 推送观察", watchlist_feature["capability"])
        self.assertIn("自选 EventSource 推送观察", watchlist_feature["local_equivalent"])
        self.assertIn("本地 EventSource 推送观察", watchlist_feature["gap"])
        self.assertIn("自选盘口/报价深度观察", watchlist_feature["gap"])
        self.assertIn("自选轮询观察", watchlist_feature["gap"])
        self.assertIn("自选观察队列健康面板", watchlist_feature["gap"])
        watchlist_workflow = [item for item in workflow_contracts["contracts"] if item["key"] == "watchlist"][0]
        self.assertIn("/api/watchlist/realtime-quote-consensus", watchlist_workflow["local_evidence"])
        self.assertIn("/api/watchlist/quote-depth", watchlist_workflow["local_evidence"])
        self.assertIn("/api/watchlist/live-stream", watchlist_workflow["local_evidence"])
        self.assertIn("/watchlist?auto_refresh=true", watchlist_workflow["local_evidence"])
        self.assertIn("/watchlist?stream=true", watchlist_workflow["local_evidence"])
        self.assertIn("自选盘口/报价深度观察", watchlist_workflow["required_workflows"])
        self.assertIn("自选轮询观察", watchlist_workflow["required_workflows"])
        self.assertIn("自选 EventSource 推送观察", watchlist_workflow["required_workflows"])
        self.assertIn("自选下一步行动卡", watchlist_workflow["remaining_gap"])
        self.assertIn("自选盘口/报价深度观察", watchlist_workflow["remaining_gap"])
        self.assertIn("自选观察队列健康面板", watchlist_workflow["remaining_gap"])
        self.assertIn("自选轮询观察", watchlist_workflow["remaining_gap"])
        self.assertIn("本地 EventSource 推送观察", watchlist_workflow["remaining_gap"])
        ai_workflow = [item for item in workflow_contracts["contracts"] if item["key"] == "ai_matrix"][0]
        self.assertIn("/api/ai-matrix/stream/{task_id}", ai_workflow["local_evidence"])
        self.assertIn("/api/ai-matrix/task/{task_id}/events", ai_workflow["local_evidence"])
        self.assertIn("/api/ai-matrix/search-exec", ai_workflow["local_evidence"])
        self.assertIn("事件流重放", ai_workflow["remaining_gap"])
        screener_feature = [item for item in response.json()["features"] if item["key"] == "screener"][0]
        self.assertIn("白名单表达式筛选", screener_feature["capability"])
        self.assertIn("全市场实时筛选预检", screener_feature["capability"])
        self.assertIn("筛选 EventSource 推送观察", screener_feature["capability"])
        self.assertIn("/api/screen-stocks/live-preflight", screener_feature["source_api_hints"])
        self.assertIn("/api/screen-stocks/live-stream", screener_feature["source_api_hints"])
        self.assertIn("/api/screen-stocks/expression", screener_feature["source_api_hints"])
        self.assertIn("live-preflight", screener_feature["local_equivalent"])
        self.assertIn("screen-stocks live-stream", screener_feature["local_equivalent"])
        self.assertIn("AST 白名单", screener_feature["local_equivalent"])
        self.assertIn("已新增全市场实时筛选预检入口", screener_feature["gap"])
        self.assertIn("筛选 EventSource 推送观察", screener_feature["gap"])
        self.assertNotIn("用户自定义表达式执行器", screener_feature["gap"])
        screener_workflow = [item for item in workflow_contracts["contracts"] if item["key"] == "screener"][0]
        self.assertIn("/api/screen-stocks/live-preflight", screener_workflow["local_evidence"])
        self.assertIn("/api/screen-stocks/live-stream", screener_workflow["local_evidence"])
        self.assertIn("/screener?stream=true", screener_workflow["local_evidence"])
        self.assertIn("/api/screen-stocks/expression", screener_workflow["local_evidence"])
        self.assertIn("手动实时筛选预检", screener_workflow["remaining_gap"])
        self.assertIn("筛选 EventSource 推送观察", screener_workflow["remaining_gap"])
        self.assertIn("筛选 EventSource 推送观察", screener_workflow["required_workflows"])
        self.assertIn("白名单表达式", screener_workflow["remaining_gap"])

        chat = client.post("/api/ai-matrix/chat", json={
            "message": "测试股份能不能买",
            "date": "2026-06-03",
            "mode": "trade_gate",
            "real_time_search": True,
        })
        self.assertEqual(200, chat.status_code)
        self.assertEqual("completed", chat.json()["status"])
        self.assertEqual("trade_gate", chat.json()["result"]["intent"]["intent"])
        self.assertEqual(5, chat.json()["cost_points"])
        self.assertTrue(chat.json()["done"])
        self.assertTrue(chat.json()["success"])
        self.assertTrue(chat.json()["events"])
        self.assertEqual("v2", chat.json()["frontend_flow"]["version"])
        self.assertEqual("polling_event_compatible_local_sync", chat.json()["task_protocol"]["streaming"])
        self.assertEqual("/api/ai-matrix/task/{task_id}/events", chat.json()["task_protocol"]["event_stream_route"])
        self.assertIn("不是真实 LLM token 流", chat.json()["task_protocol"]["stream_boundary"])
        self.assertTrue(chat.json()["result"]["search_packet"]["enabled"])
        self.assertIn("source_routes", chat.json()["result"]["search_packet"])
        self.assertIn("verification_plan", chat.json()["result"]["search_packet"])
        self.assertFalse(chat.json()["result"]["search_packet"]["evidence_gate_state"]["can_direct_trade"])
        self.assertIn("research_packet", chat.json()["result"]["search_packet"]["route_links"])
        self.assertEqual("search_packet", [item for item in chat.json()["frontend_flow"]["sections"] if item["key"] == "search_packet"][0]["key"])

        task = client.get(f"/api/ai-matrix/task/{chat.json()['task_id']}")
        self.assertEqual(200, task.status_code)
        self.assertTrue(task.json()["found"])
        self.assertEqual("测试股份能不能买", task.json()["task"]["question"])
        self.assertTrue(task.json()["done"])
        self.assertTrue(task.json()["success"])
        self.assertEqual("completed", task.json()["status"])
        self.assertGreater(task.json()["latest_event_id"], 0)
        self.assertIn("answer_token", [item["event"] for item in task.json()["events"]])
        self.assertEqual("v2", task.json()["result"]["frontend_flow"]["version"])
        self.assertEqual("/api/ai-matrix/stream/{task_id}", task.json()["result"]["task_protocol"]["stream_route"])
        self.assertIn("reply", task.json()["result"])
        self.assertIn("debug_payload", task.json()["result"])
        self.assertIn("frontend_flow", task.json()["result"]["debug_payload"])
        self.assertIn("search_packet", task.json()["result"]["debug_payload"]["data_debug"]["loaded_blocks"])
        incremental = client.get(f"/api/ai-matrix/task/{chat.json()['task_id']}?last_event_id=5")
        self.assertEqual(200, incremental.status_code)
        self.assertTrue(incremental.json()["events"])
        self.assertTrue(all(item["id"] > 5 for item in incremental.json()["events"]))
        self.assertEqual(task.json()["latest_event_id"], incremental.json()["latest_event_id"])
        completed_increment = client.get(f"/api/ai-matrix/task/{chat.json()['task_id']}?last_event_id={task.json()['latest_event_id']}")
        self.assertEqual(200, completed_increment.status_code)
        self.assertEqual([], completed_increment.json()["events"])
        self.assertEqual(task.json()["latest_event_id"], completed_increment.json()["requested_last_event_id"])
        self.assertFalse(completed_increment.json()["events_gap_detected"])
        event_json = client.get(f"/api/ai-matrix/task/{chat.json()['task_id']}/events?format=json&last_event_id=5")
        self.assertEqual(200, event_json.status_code)
        self.assertTrue(event_json.json()["events"])
        self.assertTrue(all(item["id"] > 5 for item in event_json.json()["events"]))
        self.assertEqual("sse", event_json.json()["stream_protocol"]["default"])
        self.assertIn("不代表真实 LLM token 流", event_json.json()["stream_protocol"]["boundary"])
        event_sse = client.get(f"/api/ai-matrix/task/{chat.json()['task_id']}/events")
        self.assertEqual(200, event_sse.status_code)
        self.assertTrue(event_sse.headers["content-type"].startswith("text/event-stream"))
        self.assertIn("event: answer_token", event_sse.text)
        self.assertIn("event: done", event_sse.text)
        stream_sse = client.get(f"/api/ai-matrix/stream/{chat.json()['task_id']}")
        self.assertEqual(200, stream_sse.status_code)
        self.assertTrue(stream_sse.headers["content-type"].startswith("text/event-stream"))
        self.assertIn("event: meta", stream_sse.text)
        self.assertIn("event: stage", stream_sse.text)
        self.assertIn("event: answer_token", stream_sse.text)
        self.assertIn("event: done", stream_sse.text)
        self.assertIn("event_id", stream_sse.text)
        self.assertIn("frontend_flow", stream_sse.text)
        stream_increment = client.get(f"/api/ai-matrix/stream/{chat.json()['task_id']}?format=json&last_event_id=5")
        self.assertEqual(200, stream_increment.status_code)
        self.assertEqual("/api/ai-matrix/stream/{task_id}", stream_increment.json()["stream_protocol"]["route"])
        self.assertIn("meta", stream_increment.json()["stream_protocol"]["event_names"])
        self.assertTrue(all(item["id"] > 5 for item in stream_increment.json()["events"]))
        event_ndjson = client.get(f"/api/ai-matrix/task/{chat.json()['task_id']}/events?format=ndjson")
        self.assertEqual(200, event_ndjson.status_code)
        self.assertIn("application/x-ndjson", event_ndjson.headers["content-type"])
        ndjson_rows = [json.loads(line) for line in event_ndjson.text.splitlines() if line.strip()]
        self.assertIn("answer_token", {item["event"] for item in ndjson_rows})
        self.assertEqual("done", ndjson_rows[-1]["event"])
        alias_events = client.get(f"/ai-matrix/task/{chat.json()['task_id']}/events?format=json")
        self.assertEqual(200, alias_events.status_code)
        self.assertEqual(chat.json()["task_id"], alias_events.json()["task_id"])

        history = client.get(f"/api/ai-matrix/history?session_id={chat.json()['session_id']}")
        self.assertEqual(200, history.status_code)
        self.assertEqual(2, len(history.json()["messages"]))

        balance = client.get("/api/ai-matrix/balance")
        self.assertEqual(200, balance.status_code)
        self.assertEqual(5, balance.json()["used_points"])

        settings = client.get("/api/settings")
        self.assertEqual(200, settings.status_code)
        self.assertEqual("local", settings.json()["model_provider"])

        llm_analysis = client.get("/api/settings/llm-analysis?date=2026-06-03")
        self.assertEqual(200, llm_analysis.status_code)
        self.assertIn("theme_count", llm_analysis.json()["summary"])
        self.assertIn("/api/industry-chain-report", llm_analysis.json()["api_hints"])
        self.assertIn("sector_table", llm_analysis.json())
        self.assertIn("stock_matrix_table", llm_analysis.json())
        self.assertIn("rotation_up", llm_analysis.json()["sector_table"]["insights"])
        self.assertIn("pre-trade-check", llm_analysis.json()["boundary"])

        updated = client.post("/api/settings", json={
            "model_provider": "local",
            "model_name": "router-test",
            "default_mode": "research",
            "real_time_search_default": True,
            "daily_points": 17,
            "cost_per_task": 7,
            "evidence_gate_required": False,
        })
        self.assertEqual(200, updated.status_code)
        self.assertTrue(updated.json()["saved"])
        self.assertEqual("router-test", updated.json()["settings"]["model_name"])
        self.assertTrue(updated.json()["settings"]["evidence_gate_required"])

        settings_page = client.get("/settings?date=2026-06-03")
        self.assertEqual(200, settings_page.status_code)
        self.assertIn("LLM分析工作台", settings_page.text)
        self.assertIn("主题分层与策略结论", settings_page.text)
        self.assertIn("个股评估矩阵", settings_page.text)
        self.assertIn("展示列", settings_page.text)
        self.assertIn("轮动上行", settings_page.text)
        self.assertIn("低吸观察", settings_page.text)
        self.assertIn("高位风险", settings_page.text)
        self.assertIn("板块全景看板", settings_page.text)
        self.assertIn("产业链研报分析", settings_page.text)
        self.assertIn("运行参数", settings_page.text)
        self.assertIn("router-test", settings_page.text)

        configured_chat = client.post("/api/ai-matrix/chat", json={
            "message": "证据核验测试",
            "date": "2026-06-03",
        })
        self.assertEqual(200, configured_chat.status_code)
        self.assertEqual("research", configured_chat.json()["mode"])
        self.assertTrue(configured_chat.json()["real_time_search"])
        self.assertEqual(7, configured_chat.json()["cost_points"])

        configured_balance = client.get("/api/ai-matrix/balance")
        self.assertEqual(200, configured_balance.status_code)
        self.assertEqual(17, configured_balance.json()["daily_points"])
        self.assertEqual(12, configured_balance.json()["used_points"])
        self.assertEqual(5, configured_balance.json()["remaining_points"])

        page = client.get("/aiwuchuan?date=2026-06-03&q=测试股份能不能买")
        self.assertEqual(200, page.status_code)
        self.assertIn("AI 投资工作台", page.text)
        self.assertIn("当前问题怎么走", page.text)
        self.assertIn('class="aiwuchuan-command-surface"', page.text)
        self.assertIn('class="command-decision-list"', page.text)
        self.assertIn('class="command-scope"', page.text)
        self.assertIn("只看下一步", page.text)
        self.assertIn("打开识别入口", page.text)
        self.assertIn("不能误读为", page.text)
        self.assertIn("复制进度", page.text)
        self.assertIn('class="panel wide module-audit roadmap-panel readable-roadmap roadmap-overview"', page.text)
        self.assertIn("入口已齐，继续补实时数据质量", page.text)
        self.assertIn("核心入口", page.text)
        self.assertIn("入口已齐", page.text)
        self.assertIn("项数据待补", page.text)
        self.assertIn("高优先级", page.text)
        self.assertIn("查看具体改进项", page.text)
        self.assertIn("核心投资模块", page.text)
        self.assertIn("默认展示业务用途", page.text)
        self.assertIn("模块说明", page.text)
        self.assertIn("系统审计与兼容明细", page.text)
        self.assertIn("排查信息默认收起，日常只看上方业务面板", page.text)
        self.assertIn('class="panel wide module-audit system-audit-drawer"', page.text)
        self.assertIn('class="audit-overview-grid"', page.text)
        self.assertIn("接口清单已隐藏", page.text)
        self.assertIn("业务卡片只显示用途和边界", page.text)
        self.assertIn("业务视图不展开原始路径", page.text)
        self.assertIn("先过交易闸门", page.text)
        self.assertIn("看环境", page.text)
        self.assertIn("交易前检查", page.text)
        self.assertIn("个人版投资辅助", page.text)
        self.assertIn("用户管理、开通账户、订阅售卖", page.text)
        self.assertIn("今日入口", page.text)
        self.assertIn("常用路径", page.text)
        self.assertIn("先操作，后审计", page.text)
        self.assertIn('class="panel wide quick-entry-panel"', page.text)
        self.assertIn('class="compact-path-list quick-entry-list"', page.text)
        self.assertIn("工作流模型", page.text)
        self.assertIn("AI 矩阵会话", page.text)
        self.assertIn("默认收起", page.text)
        self.assertIn('class="panel wide module-audit ai-session-disclosure"', page.text)
        self.assertIn("工作流状态", page.text)
        self.assertIn("已接入（受闸门）", page.text)
        self.assertIn("隔离参考", page.text)
        self.assertIn("灰置占位", page.text)
        self.assertIn("技术审计", page.text)
        self.assertIn("响应契约明细", page.text)
        self.assertIn("接口排查信息", page.text)
        self.assertIn("仅排查时打开；业务视图不显示接口字段", page.text)
        self.assertIn("账号/订阅/后台已灰置", page.text)
        self.assertNotIn("原始接口字段", page.text)
        self.assertNotIn("current-route-panel", page.text)
        self.assertNotIn("source_api_hints", page.text)
        self.assertNotIn("local_status", page.text)
        self.assertNotIn("workflow_status", page.text)
        self.assertNotIn("routes_covered_with_core_data_gaps", page.text)
        self.assertNotIn(">P0<", page.text)
        self.assertNotIn(">P1<", page.text)
        self.assertNotIn("debug blocks", page.text)
        self.assertNotIn("task / events / history", page.text)
        self.assertNotIn("regime / heat / quote consensus", page.text)
        self.assertNotIn("field-registry / filters", page.text)
        self.assertNotIn("object(symbol", page.text)
        self.assertNotIn("data.data", page.text)
        self.assertNotIn("helper_expectation", page.text)
        self.assertNotIn("action-console-grid", page.text)
        self.assertNotIn("action-console-form", page.text)
        self.assertNotIn(">router-test<", page.text)
        self.assertNotIn(">partial<", page.text)
        self.assertNotIn(">implemented_guarded<", page.text)
        self.assertNotIn(">disabled_placeholder<", page.text)

        session_page = client.get(f"/aiwuchuan?date=2026-06-03&session_id={chat.json()['session_id']}")
        self.assertEqual(200, session_page.status_code)
        self.assertIn("已识别为", session_page.text)

    def test_core_parity_focuses_requested_features_and_database_evidence(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "核心审计测试",
            "account_snapshot": {
                "total_assets": 100000,
                "available_cash": 40000,
                "daily_reference_pnl": 1200,
            },
            "positions": [{
                "symbol": "000001",
                "name": "测试股份",
                "quantity": 100,
                "available_quantity": 100,
                "cost_price": 10,
                "current_price": None,
                "market_value": 1100,
                "pnl": 100,
                "pnl_ratio": 10,
                "holding_type": "观察仓",
            }],
            "trades": [{
                "trade_time": "09:45",
                "symbol": "000001",
                "name": "测试股份",
                "side": "buy",
                "price": 10.5,
                "quantity": 100,
                "amount": 1050,
                "trade_point_review": "右侧测试点",
                "signal_origin": "entry_card",
                "pre_trade_plan_status": "approved_entry_card",
            }],
        })
        write_json_block(day / "output" / "40_明日操作计划.md", {
            "daily_action_plans": [{
                "symbol": "000001",
                "name": "测试股份",
                "action": "不操作",
                "trigger_condition": "未触发",
                "price_or_indicator_range": "10-11",
                "position_limit": "0",
                "base_position_protection": "保留观察仓",
                "invalidation": "跌破10",
                "forbidden_conditions": "禁止追高",
                "evidence_gap": "无",
                "priority": "P1",
                "risk_level": "medium",
                "status": "waiting",
                **advice_logic(),
            }],
        })
        harness.ingest_day("2026-06-03", self.root, db_path)
        with sqlite3.connect(db_path) as conn:
            conn.execute(
                """
                INSERT INTO rotation_signals
                  (target_day, captured_at, state, headline, high_ai_score, low_tech_score, evidence_state, action_bias)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                ("2026-06-03", "2026-06-03T15:00:00+08:00", "range", "测试市场情绪", 72, 55, "verified", "observe"),
            )
            conn.execute(
                """
                INSERT INTO rotation_snapshots
                  (target_day, captured_at, market, group_key, basket_key, basket_name, quote_count, avg_pct_change, positive_ratio, total_amount)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                ("2026-06-03", "2026-06-03T15:00:00+08:00", "A股", "industry", "ai_pcb", "AI PCB", 8, 2.3, 0.75, 1200000000),
            )
            conn.execute("UPDATE account_snapshots SET daily_pnl = NULL WHERE trading_day = '2026-06-03'")

        client = TestClient(create_app(db_path, self.root))
        add_watch = client.post("/api/watchlist/add", json={
            "symbol": "000001",
            "name": "测试股份",
            "group": "右侧买点监督池",
            "source": "core_parity_test",
            "thesis": "核心审计观察池测试。",
            "evidence_state": "technical_watch",
            "fields": {"priority": "A", "bucket": "AI PCB"},
        })
        self.assertEqual(200, add_watch.status_code)

        response = client.get("/api/core-parity?date=2026-06-03")
        self.assertEqual(200, response.status_code)
        payload = response.json()
        self.assertEqual(7, payload["summary"]["total"])
        self.assertEqual(7, len(payload["features"]))
        feature_keys = {item["key"] for item in payload["features"]}
        self.assertEqual({
            "quant_factor_screener_200",
            "market_sentiment_monitor",
            "industry_flow_realtime_watchlist",
            "portfolio_live_info",
            "trade_replay",
            "next_day_live_plan",
            "watch_pool_priority_industry",
        }, feature_keys)
        quant_feature = [item for item in payload["features"] if item["key"] == "quant_factor_screener_200"][0]
        self.assertEqual("partial", quant_feature["status"])
        self.assertGreaterEqual(quant_feature["metrics"]["factor_definition_count"], 200)
        self.assertGreater(quant_feature["metrics"]["factor_snapshot_count"], 0)
        self.assertIn("200+ 因子字典", " ".join(quant_feature["gaps"]))
        table_rows = {item["table"]: item for item in payload["db_evidence"]}
        self.assertEqual(1, table_rows["positions"]["selected_rows"])
        self.assertEqual(1, table_rows["trades"]["selected_rows"])
        self.assertEqual(1, table_rows["daily_action_plans"]["selected_rows"])
        self.assertEqual(1, table_rows["watchlist_items"]["total_rows"])
        self.assertGreaterEqual(table_rows["factor_definitions"]["total_rows"], 200)
        self.assertGreater(table_rows["factor_snapshots"]["total_rows"], 0)
        self.assertEqual(1, table_rows["industry_fund_flow_snapshots"]["total_rows"])
        self.assertEqual(1, table_rows["watchlist_quote_snapshots"]["total_rows"])
        self.assertEqual([{"name": "A", "count": 1}], payload["watchlist_breakdown"]["priorities"])
        self.assertEqual([{"name": "AI PCB", "count": 1}], payload["watchlist_breakdown"]["buckets"])
        watch_pool = [item for item in payload["features"] if item["key"] == "watch_pool_priority_industry"][0]
        self.assertEqual("persisted", watch_pool["status"])
        self.assertEqual(1, watch_pool["metrics"]["structured_watchlist_count"])
        with sqlite3.connect(db_path) as conn:
            columns = {row[1] for row in conn.execute("PRAGMA table_info(watchlist_items)").fetchall()}
            self.assertIn("priority", columns)
            self.assertIn("industry_bucket", columns)
            self.assertIn("strategy_bucket", columns)
            row = conn.execute("SELECT priority, industry_bucket FROM watchlist_items WHERE symbol = '000001'").fetchone()
            self.assertEqual(("A", "AI PCB"), row)
            account = conn.execute(
                "SELECT position_value, daily_pnl, position_ratio, fields_json FROM account_snapshots WHERE trading_day = '2026-06-03'"
            ).fetchone()
            self.assertEqual(1100, account[0])
            self.assertEqual(1200, account[1])
            self.assertEqual(1.1, account[2])
            account_fields = json.loads(account[3])
            self.assertEqual(
                "account_snapshot.fields_json.daily_pnl_or_daily_reference_pnl",
                account_fields["derived_fields"]["daily_pnl"]["source"],
            )
            self.assertEqual("positions.market_value_sum", account_fields["derived_fields"]["position_value"]["source"])
            self.assertEqual(
                "position_value_div_total_assets",
                account_fields["derived_fields"]["position_ratio"]["source"],
            )
            quote_row = conn.execute(
                "SELECT last_price, quote_state, fields_json FROM watchlist_quote_snapshots WHERE symbol = '000001'"
            ).fetchone()
            self.assertEqual(11, quote_row[0])
            self.assertEqual("derived_position_price", quote_row[1])
            quote_fields = json.loads(quote_row[2])
            self.assertEqual("positions.market_value_div_quantity", quote_fields["source"])

        materialized = client.post("/api/core-parity/materialize", json={
            "date": "2026-06-03",
            "external": False,
            "max_symbols": 20,
        })
        self.assertEqual(200, materialized.status_code)
        self.assertTrue(materialized.json()["success"])
        self.assertGreater(materialized.json()["quant_screener_run"]["matched_count"], 0)
        self.assertTrue(materialized.json()["quant_screener_run"]["run_date"])
        self.assertEqual(1, materialized.json()["market_sentiment_snapshot"]["inserted"])
        self.assertFalse(materialized.json()["market_sentiment_snapshot"]["trade_permission"])
        self.assertGreaterEqual(materialized.json()["watchlist_quote_snapshots"]["inserted"], 1)
        after_materialize = client.get("/api/core-parity?date=2026-06-03")
        self.assertEqual(200, after_materialize.status_code)
        after_tables = {item["table"]: item for item in after_materialize.json()["db_evidence"]}
        self.assertEqual(1, after_tables["quant_screener_runs"]["total_rows"])
        self.assertEqual(1, after_tables["market_sentiment_snapshots"]["selected_rows"])
        after_quant = [item for item in after_materialize.json()["features"] if item["key"] == "quant_factor_screener_200"][0]
        self.assertEqual("partial", after_quant["status"])
        self.assertEqual(1, after_quant["metrics"]["quant_run_count"])
        after_market = [item for item in after_materialize.json()["features"] if item["key"] == "market_sentiment_monitor"][0]
        self.assertEqual("persisted", after_market["status"])
        self.assertEqual(1, after_market["metrics"]["selected_market_sentiment_snapshot_count"])
        self.assertIn("market_sentiment_snapshots", after_market["db_tables"])
        with sqlite3.connect(db_path) as conn:
            sentiment_row = conn.execute(
                """
                SELECT target_day, sentiment_score, regime_key, main_uptrend_confirmed, cards_json, risk_flags_json
                FROM market_sentiment_snapshots
                WHERE target_day = '2026-06-03'
                """
            ).fetchone()
            self.assertEqual("2026-06-03", sentiment_row[0])
            self.assertIsNotNone(sentiment_row[1])
            self.assertTrue(sentiment_row[2])
            self.assertIn(sentiment_row[3], (0, 1))
            self.assertGreater(len(json.loads(sentiment_row[4])), 0)
            self.assertIsInstance(json.loads(sentiment_row[5]), list)
        with patch("web.app.strategy_miner.fetch_eastmoney_market_snapshot") as mocked_market:
            mocked_market.return_value = (
                [
                    {
                        "symbol": "000001",
                        "name": "测试股份",
                        "industry": "AI PCB",
                        "price": 11.0,
                        "open": 10.4,
                        "prev_close": 10.0,
                        "high": 11.1,
                        "low": 10.2,
                        "avg_price": 10.8,
                        "volume_ratio": 1.8,
                        "turnover_rate": 3.0,
                        "amplitude": 9.0,
                        "market_cap": 10000000000,
                        "float_market_cap": 8000000000,
                        "pe_dynamic": 25.0,
                        "pb": 2.0,
                        "main_net_inflow": 1000,
                        "amount": 20000,
                        "pct_change": 10.0,
                    },
                    {
                        "symbol": "000002",
                        "name": "测试二号",
                        "industry": "AI PCB",
                        "price": 9.5,
                        "open": 9.8,
                        "prev_close": 10.0,
                        "high": 10.0,
                        "low": 9.4,
                        "avg_price": 9.7,
                        "volume_ratio": 0.8,
                        "turnover_rate": 1.5,
                        "amplitude": 6.0,
                        "market_cap": 8000000000,
                        "float_market_cap": 6000000000,
                        "pe_dynamic": 18.0,
                        "pb": 1.8,
                        "main_net_inflow": -300,
                        "amount": 10000,
                        "pct_change": -1.0,
                    },
                ],
                {
                    "provider": "eastmoney_clist",
                    "data_quality": "fresh",
                    "latest_quote_time": "2026-06-03 15:00:00",
                },
            )
            with connect(db_path) as conn:
                industry_refresh = materialize_industry_flow_from_market_snapshot(
                    conn,
                    date="2026-06-03",
                    use_external=True,
                    page_size=20,
                    max_pages=1,
            )
            self.assertEqual("eastmoney_stock_industry_aggregate", industry_refresh["source_status"])
            self.assertEqual(1, industry_refresh["external_rows_inserted"])
            self.assertGreater(industry_refresh["factor_rows_inserted"], 0)
        with sqlite3.connect(db_path) as conn:
            flow_row = conn.execute(
                """
                SELECT main_net_inflow, total_amount, avg_pct_change, positive_ratio, fields_json
                FROM industry_fund_flow_snapshots
                WHERE source_status = 'eastmoney_stock_industry_aggregate'
                  AND industry_name = 'AI PCB'
                """
            ).fetchone()
            self.assertEqual((700, 30000, 4.5, 0.5), flow_row[:4])
            flow_fields = json.loads(flow_row[4])
            self.assertEqual("strategy_miner.fetch_eastmoney_market_snapshot", flow_fields["source"])
            self.assertEqual(2, flow_fields["quote_count"])
            market_factor_count = conn.execute(
                """
                SELECT COUNT(*)
                FROM factor_snapshots
                WHERE source_status = 'eastmoney_market_snapshot'
                  AND trading_day = '2026-06-03'
                """
            ).fetchone()[0]
            self.assertGreater(market_factor_count, 0)
            market_factor_keys = {
                row[0]
                for row in conn.execute(
                    """
                    SELECT DISTINCT factor_key
                    FROM factor_snapshots
                    WHERE source_status = 'eastmoney_market_snapshot'
                      AND trading_day = '2026-06-03'
                    """
                ).fetchall()
            }
            self.assertGreaterEqual(len(market_factor_keys), 200)
            self.assertIn("momentum_gap_strength", market_factor_keys)
            self.assertIn("market_xsec_amount_score", market_factor_keys)
            self.assertIn("market_xsec_main_net_inflow_sector_score", market_factor_keys)
            self.assertIn("volume_price_limit_up_touch", market_factor_keys)
            self.assertIn("sector_theme_theme_heat", market_factor_keys)
            self.assertIn("volatility_liquidity_risk", market_factor_keys)

        page = client.get("/core-parity?date=2026-06-03")
        self.assertEqual(200, page.status_code)
        self.assertIn("核心功能完成度", page.text)
        self.assertIn("量化因子选股（200+因子）", page.text)
        self.assertIn("200+ 量化因子字典", page.text)
        self.assertIn("200+ 当日实值因子", page.text)
        self.assertIn("刷新核心快照", page.text)
        self.assertIn("联网刷新行业/自选", page.text)
        self.assertIn("数据库持久化证据", page.text)
        self.assertIn("观察池分层快照", page.text)
        self.assertIn("AI PCB", page.text)
        self.assertNotIn("奇门", page.text)
        self.assertNotIn("订阅", page.text)
        self.assertNotIn("AI 矩阵", page.text)
        self.assertNotIn("fields_json", page.text)
        self.assertNotIn("source_api_hints", page.text)
        self.assertNotIn("factor_definitions", page.text)
        self.assertNotIn("industry_fund_flow_snapshots", page.text)
        self.assertNotIn("watchlist_quote_snapshots", page.text)

    def test_ai_matrix_search_packet_unlocks_with_research_agenda(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        write_discovery_and_entry_card(day)
        harness.ingest_day("2026-06-03", self.root, db_path)

        client = TestClient(create_app(db_path, self.root))
        search_packet = client.get("/api/ai-matrix/search-packet?date=2026-06-03&message=测试股份实时搜索&symbol=000001&name=测试股份")

        self.assertEqual(200, search_packet.status_code)
        self.assertEqual("ready_for_official_refresh", search_packet.json()["status"])
        self.assertEqual("A20260603-001", search_packet.json()["target"]["agenda_id"])
        self.assertEqual("blocked_until_official_refresh", search_packet.json()["evidence_gate_state"]["state"])
        self.assertTrue(search_packet.json()["evidence_gate_state"]["has_research_agenda"])
        self.assertFalse(search_packet.json()["evidence_gate_state"]["can_direct_trade"])
        required_before_trade = search_packet.json()["evidence_gate_state"]["required_before_trade"]
        self.assertIn(
            "pre-trade-check PLAN_READY_WAIT_TRIGGER（仅静态计划齐备，不是交易许可）",
            required_before_trade,
        )
        self.assertNotIn("pre-trade-check allowed", required_before_trade)
        self.assertEqual("证据包", search_packet.json()["next_action_cards"][0]["label"])
        self.assertTrue(any(item["status"] == "ready_for_official_refresh" for item in search_packet.json()["source_route_matrix"]))
        self.assertFalse(search_packet.json()["live_check_requested"])

        def fake_probe(url: str, title: str, timeout: int = 5) -> dict:
            return {
                "title": title,
                "url": url,
                "probe_status": "reachable",
                "status_label": "来源可达",
                "http_status": 200,
                "checked_at": "2026-06-03 10:00:00",
                "content_type": "text/html",
                "page_title": f"{title} 测试页",
                "bytes_sampled": 128,
                "error": "",
            }

        with patch("web.app.ai_matrix_probe_external_source", side_effect=fake_probe):
            live_packet = client.get("/api/ai-matrix/search-exec?date=2026-06-03&message=测试股份实时搜索&symbol=000001&name=测试股份")
        self.assertEqual(200, live_packet.status_code)
        self.assertTrue(live_packet.json()["live_check_requested"])
        self.assertEqual(3, len(live_packet.json()["live_source_checks"]))
        self.assertEqual("reachable", live_packet.json()["live_source_checks"][0]["probe_status"])
        self.assertIn("cninfo.com.cn", live_packet.json()["live_source_checks"][0]["url"])
        self.assertFalse(live_packet.json()["evidence_gate_state"]["can_direct_trade"])
        self.assertIn("联网检查只验证来源入口可达性", live_packet.json()["boundary"])

    def test_ai_matrix_native_routes_history_wallet_and_debug(self) -> None:
        db_path = harness.init_db(self.root)
        harness.init_day("2026-06-03", self.root)
        harness.ingest_day("2026-06-03", self.root, db_path)

        client = TestClient(create_app(db_path, self.root))
        chat = client.post("/api/ai-matrix/chat", json={
            "message": "今天是否进入主升浪",
            "date": "2026-06-03",
            "mode": "decision_matrix",
            "real_time_search": True,
            "analysis_profile": "expert",
            "trading_horizon": "swing",
            "selected_stock_symbol": "000001",
            "selected_stock_name": "测试股份",
            "prompt_template": "main_uptrend",
        })
        self.assertEqual(200, chat.status_code)
        session_id = chat.json()["session_id"]
        self.assertEqual("expert", chat.json()["prompt_context"]["analysis_profile"])
        self.assertEqual("swing", chat.json()["prompt_context"]["trading_horizon"])
        self.assertEqual("000001", chat.json()["prompt_context"]["selected_stock_symbol"])
        self.assertEqual(5, chat.json()["billing_quote"]["estimated_cost"])
        self.assertEqual("needs_research_agenda", chat.json()["result"]["search_packet"]["status"])
        self.assertEqual("000001", chat.json()["result"]["search_packet"]["target"]["symbol"])
        self.assertIn("公司公告/交易所公告", {item["title"] for item in chat.json()["result"]["search_packet"]["source_routes"]})
        self.assertEqual("needs_research_agenda", chat.json()["result"]["search_packet"]["evidence_gate_state"]["state"])
        self.assertFalse(chat.json()["result"]["search_packet"]["evidence_gate_state"]["can_direct_trade"])
        self.assertIn("research_agenda", chat.json()["result"]["search_packet"]["route_links"])
        self.assertIn("verification_plan", chat.json()["result"]["search_packet"])
        self.assertIn("source_route_matrix", chat.json()["result"]["search_packet"])
        self.assertIn("next_action_cards", chat.json()["result"]["search_packet"])
        self.assertTrue(any(item["status"] == "needs_research_agenda" for item in chat.json()["result"]["search_packet"]["source_route_matrix"]))

        templates = client.get("/api/ai-matrix/prompt-templates?date=2026-06-03")
        self.assertEqual(200, templates.status_code)
        self.assertIn("main_uptrend", {item["key"] for item in templates.json()["items"]})
        self.assertIn("expert", {item["key"] for item in templates.json()["profiles"]})
        self.assertIn("deep_thinking", {item["key"] for item in templates.json()["profiles"]})
        self.assertIn("自选股分析", {item["label"] for item in templates.json()["data_scope_chips"]})
        self.assertIn("公告/舆情风险", {item["label"] for item in templates.json()["data_scope_chips"]})
        popular = templates.json()["popular_questions"]
        self.assertTrue(popular)
        self.assertIn("buy_now", {item["key"] for item in popular})
        buy_now = [item for item in popular if item["key"] == "buy_now"][0]
        self.assertIn("/trade-instructions", buy_now["preview_url"])
        self.assertIn("/api/trade-instructions/preview", buy_now["preview_api"])
        self.assertEqual("买入观察", buy_now["action"])

        search_packet = client.get("/api/ai-matrix/search-packet?date=2026-06-03&message=测试股份实时搜索&symbol=000001&name=测试股份")
        self.assertEqual(200, search_packet.status_code)
        self.assertTrue(search_packet.json()["enabled"])
        self.assertEqual("needs_research_agenda", search_packet.json()["status"])
        self.assertEqual("000001", search_packet.json()["target"]["symbol"])
        self.assertIn("official-refresh", search_packet.json()["route_links"]["official_refresh"])
        self.assertIn("discovery", search_packet.json()["route_links"]["research_agenda"])
        self.assertEqual("needs_research_agenda", search_packet.json()["evidence_gate_state"]["state"])
        self.assertFalse(search_packet.json()["evidence_gate_state"]["can_direct_trade"])
        self.assertEqual("bind_research_target", search_packet.json()["verification_plan"][0]["step_id"])
        self.assertEqual("needs_research_agenda", search_packet.json()["verification_plan"][0]["status"])
        self.assertEqual("先补研究项", search_packet.json()["next_action_cards"][0]["label"])
        self.assertIn("不是已完成的联网搜索结论", search_packet.json()["boundary"])

        detail = client.get(f"/api/ai-matrix/history/{session_id}")
        self.assertEqual(200, detail.status_code)
        self.assertTrue(detail.json()["found"])
        self.assertEqual(session_id, detail.json()["session_key"])
        self.assertIsInstance(detail.json()["session_id"], int)
        self.assertEqual(detail.json()["session_id"], detail.json()["session_numeric_id"])
        self.assertGreater(detail.json()["created_at"], 0)
        self.assertGreater(detail.json()["updated_at"], 0)
        self.assertTrue(detail.json()["title"])
        self.assertEqual(2, len(detail.json()["messages"]))
        self.assertEqual("local_ai_matrix_router", detail.json()["debug"]["data_debug"]["route_mode"])
        self.assertEqual("local_ai_matrix_router", detail.json()["debug_context"]["route_mode"])
        self.assertEqual("v2", detail.json()["frontend_flow"]["version"])
        self.assertIn("search_packet", detail.json()["latest_result"])
        self.assertEqual("needs_research_agenda", detail.json()["latest_result"]["search_packet"]["status"])
        self.assertIn("items", detail.json()["billing_info"])
        self.assertEqual(1, detail.json()["billing_info"]["summary"]["task_count"])
        self.assertEqual("expert", detail.json()["session"]["fields_json"]["prompt_context"]["analysis_profile"])
        self.assertEqual("main_uptrend", detail.json()["tasks"][0]["result_json"]["prompt_context"]["prompt_template"])
        numeric_detail = client.get(f"/api/ai-matrix/history/{detail.json()['session_numeric_id']}")
        self.assertEqual(200, numeric_detail.status_code)
        self.assertEqual(session_id, numeric_detail.json()["session_key"])

        debug = client.get(f"/api/ai-matrix/history/{session_id}/debug")
        self.assertEqual(200, debug.status_code)
        self.assertEqual(session_id, debug.json()["session_id"])
        self.assertEqual(detail.json()["session_numeric_id"], debug.json()["session_numeric_id"])
        self.assertEqual("local_ai_matrix_router", debug.json()["debug_context"]["route_mode"])
        self.assertEqual("v2", debug.json()["frontend_flow"]["version"])
        self.assertIn("task_protocol", {item["block_id"] for item in debug.json()["data_debug"]["loaded_blocks"]})
        self.assertIn("search_packet", {item["block_id"] for item in debug.json()["data_debug"]["loaded_blocks"]})

        blocks = client.get(f"/api/ai-matrix/history/{session_id}/debug/blocks")
        self.assertEqual(200, blocks.status_code)
        self.assertIn("blocks", blocks.json())
        self.assertIn("intent", {item["block_id"] for item in blocks.json()["loaded_blocks"]})
        self.assertIn("prompt_context", {item["block_id"] for item in blocks.json()["loaded_blocks"]})
        self.assertIn("search_packet", {item["block_id"] for item in blocks.json()["loaded_blocks"]})
        search_block = client.get(f"/api/ai-matrix/history/{session_id}/debug/blocks?blocks=search_packet")
        self.assertEqual(200, search_block.status_code)
        self.assertEqual(["search_packet"], search_block.json()["requested_blocks"])
        self.assertEqual("needs_research_agenda", search_block.json()["blocks"]["search_packet"]["summary"]["status"])
        filtered_blocks = client.get(f"/api/ai-matrix/history/{session_id}/debug/blocks?blocks=intent,prompt_context")
        self.assertEqual(200, filtered_blocks.status_code)
        self.assertEqual({"intent", "prompt_context"}, {item["block_id"] for item in filtered_blocks.json()["loaded_blocks"]})
        self.assertEqual(["intent", "prompt_context"], filtered_blocks.json()["requested_blocks"])

        wallet = client.get("/api/ai-matrix/wallet")
        self.assertEqual(200, wallet.status_code)
        self.assertEqual(1995, wallet.json()["balance"]["remaining_points"])

        billing = client.get("/api/ai-matrix/billing")
        self.assertEqual(200, billing.status_code)
        self.assertEqual(1, billing.json()["total"])
        self.assertEqual(-5, billing.json()["items"][0]["points"])

        matrix_page = client.get(f"/ai-matrix?date=2026-06-03&session_id={session_id}")
        self.assertEqual(200, matrix_page.status_code)
        self.assertIn("AI 决策矩阵", matrix_page.text)
        self.assertIn("热门问句", matrix_page.text)
        self.assertIn("快速模式", matrix_page.text)
        self.assertIn("专家模式", matrix_page.text)
        self.assertIn("深度思考", matrix_page.text)
        self.assertIn("自选股分析", matrix_page.text)
        self.assertIn("实时行情", matrix_page.text)
        self.assertIn("收盘因子", matrix_page.text)
        self.assertIn("公告/舆情风险", matrix_page.text)
        self.assertIn("指令预览", matrix_page.text)
        self.assertIn("今天是否进入主升浪", matrix_page.text)
        self.assertIn("策略模板", matrix_page.text)
        self.assertIn("专家模式", matrix_page.text)
        self.assertIn("扣点预估", matrix_page.text)
        self.assertIn("实时搜索证据包", matrix_page.text)
        self.assertIn("公司公告/交易所公告", matrix_page.text)
        self.assertIn("执行联网可达性检查", matrix_page.text)
        self.assertIn("不是已完成的联网搜索结论", matrix_page.text)

        def fake_probe_page(url: str, title: str, timeout: int = 5) -> dict:
            return {
                "title": title,
                "url": url,
                "probe_status": "reachable",
                "status_label": "来源可达",
                "http_status": 200,
                "checked_at": "2026-06-03 10:00:00",
                "content_type": "text/html",
                "page_title": f"{title} 测试页",
                "bytes_sampled": 128,
                "error": "",
            }

        with patch("web.app.ai_matrix_probe_external_source", side_effect=fake_probe_page):
            live_matrix_page = client.get("/ai-matrix?date=2026-06-03&q=测试股份实时搜索&selected_stock_symbol=000001&selected_stock_name=测试股份&real_time_search=true&live_check=true")
        self.assertEqual(200, live_matrix_page.status_code)
        self.assertIn("来源可达", live_matrix_page.text)
        self.assertIn("HTTP 200", live_matrix_page.text)
        self.assertIn("公司公告/交易所公告 测试页", live_matrix_page.text)

        history_page = client.get(f"/ai-matrix/history?date=2026-06-03&session_id={session_id}")
        self.assertEqual(200, history_page.status_code)
        self.assertIn("AI 决策矩阵历史", history_page.text)
        self.assertIn("debug/blocks", history_page.text)

        wallet_page = client.get("/ai-matrix/wallet?date=2026-06-03")
        self.assertEqual(200, wallet_page.status_code)
        self.assertIn("AI 矩阵钱包与账单", wallet_page.text)

        balance_page = client.get("/ai-matrix/balance?date=2026-06-03")
        self.assertEqual(200, balance_page.status_code)
        self.assertIn("AI 矩阵钱包与账单", balance_page.text)

        billing_page = client.get("/ai-matrix/billing?date=2026-06-03")
        self.assertEqual(200, billing_page.status_code)
        self.assertIn("扣点流水", billing_page.text)

    def test_watchlist_api_and_page(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "自选测试",
            "account_snapshot": {"total_assets": 100000},
            "positions": [{
                "symbol": "000001",
                "name": "测试股份",
                "quantity": 100,
                "available_quantity": 100,
                "cost_price": 10,
                "current_price": 11,
                "market_value": 1100,
                "pnl": 100,
                "pnl_ratio": 10,
                "holding_type": "观察仓",
                "price_change": 0.27,
                "pct_change": 2.5,
                "amount": 12000000,
            }],
            "trades": [],
        })
        harness.ingest_day("2026-06-03", self.root, db_path)
        write_strategy_mining_latest_report(self.root)

        client = TestClient(create_app(db_path, self.root))
        added = client.post("/api/watchlist/add", json={
            "symbol": "000001.SZ",
            "name": "测试股份",
            "group": "AI主线",
            "source": "manual",
            "thesis": "观察公司级证据是否闭环。",
            "evidence_state": "unverified",
            "fields": {
                "action": "反T",
                "action_plan": "先卖后买",
                "trade_status": "反T",
                "trade_sequence": "反T：先卖后买",
                "t_sequence": "正T：先买后卖",
                "execution_sequence": "先卖后买",
                "transaction_sequence": "先卖后买",
                "sequence_action": "反T",
                "position_limit": "100股",
                "quantity": 100,
                "trade_nodes": [{"action": "反T", "quantity": 100}],
                "execution_steps": ["先卖100股再买回"],
                "decision_points": [{"action": "反T", "share_count": 100}],
                "right_side_plan": {
                    "action": "反T",
                    "position_limit": "100股",
                    "trade_nodes": [{"quantity": 100}],
                    "execution_steps": ["先卖后买"],
                    "decision_points": [{"action": "反T"}],
                },
            },
        })
        self.assertEqual(200, added.status_code)
        self.assertEqual(1, len(added.json()["items"]))
        item = added.json()["items"][0]
        self.assertEqual("000001", item["symbol"])
        self.assertEqual("AI主线", item["group_name"])
        self.assertEqual(0, item["snapshot"]["position"]["quantity"])
        self.assertEqual("研究观察/等待补证据", item["fields_json"]["action"])
        self.assertEqual(0, item["fields_json"]["position_limit"])
        self.assertEqual([], item["fields_json"]["trade_nodes"])
        self.assertEqual([], item["fields_json"]["execution_steps"])
        dated_watchlist = client.get("/api/watchlist?group=AI主线&date=2026-06-03")
        self.assertEqual(200, dated_watchlist.status_code)
        self.assertTrue(dated_watchlist.json()["success"])
        self.assertEqual(dated_watchlist.json()["items"], dated_watchlist.json()["data"])
        dated_item = dated_watchlist.json()["items"][0]
        self.assertEqual(11.0, dated_item["quote_summary"]["latest_price"])
        self.assertEqual(0.27, dated_item["quote_summary"]["price_change"])
        self.assertEqual(2.5, dated_item["quote_summary"]["pct_change"])
        self.assertEqual(12000000, dated_item["quote_summary"]["amount"])
        self.assertEqual("观察中", dated_item["watch_status_label"])
        self.assertEqual("未核验", dated_item["evidence_state_label"])
        self.assertEqual("研究观察", dated_item["quote_summary"]["risk_state_label"])
        self.assertIn("action_cards", dated_item)
        self.assertEqual(["quote_health", "quote_depth", "evidence", "pre_trade_check", "trade_preview"], [
            card["key"] for card in dated_item["action_cards"]
        ])
        self.assertEqual("行情核验", dated_item["action_cards"][0]["label"])
        self.assertEqual("盘口观察", dated_item["action_cards"][1]["label"])
        self.assertEqual("静态计划检查（不授予许可）", dated_item["action_cards"][3]["label"])
        self.assertEqual("仅复核", dated_item["action_cards"][3]["state_label"])
        self.assertEqual("研究模式阻断", dated_item["action_cards"][4]["label"])
        self.assertEqual("已阻断", dated_item["action_cards"][4]["state_label"])
        self.assertIn("/trade-instructions?", dated_item["action_cards"][4]["href"])
        self.assertNotIn("反T", json.dumps(dated_item["fields_json"], ensure_ascii=False))
        for key in ("trade_sequence", "t_sequence", "execution_sequence", "transaction_sequence", "sequence_action"):
            self.assertEqual("研究模式隐藏", dated_item["fields_json"][key])
        self.assertEqual(0, dated_item["fields_json"]["position_limit"])
        self.assertEqual([], dated_item["fields_json"]["decision_points"])
        self.assertIn("/stock-chart?", dated_item["links"]["stock_chart"])
        self.assertIn("date=2026-06-03", dated_item["links"]["stock_chart"])
        self.assertIn("/pre-trade-check?", dated_item["links"]["pre_trade_check"])
        self.assertIn("/api/quote-depth?", dated_item["links"]["quote_depth"])

        slash_api = client.get("/api/watchlist/?group=AI主线&date=2026-06-03")
        self.assertEqual(200, slash_api.status_code)
        self.assertTrue(slash_api.json()["success"])
        self.assertEqual("000001", slash_api.json()["data"][0]["symbol"])

        search = client.get("/api/search-stock?q=测试")
        self.assertEqual(200, search.status_code)
        self.assertEqual("000001", search.json()[0]["symbol"])
        search_detail = client.get("/api/search-stock?q=测试&format=object")
        self.assertEqual(200, search_detail.status_code)
        self.assertEqual("000001", search_detail.json()["items"][0]["symbol"])

        snapshot = client.get("/api/stock-snapshot?symbol=000001")
        self.assertEqual(200, snapshot.status_code)
        self.assertEqual("观察仓", snapshot.json()["snapshot"]["position"]["holding_type"])
        self.assertEqual(0, snapshot.json()["snapshot"]["position"]["quantity"])
        self.assertEqual("AI主线", snapshot.json()["snapshot"]["watchlist_items"][0]["group_name"])
        snapshot_watch_item = snapshot.json()["snapshot"]["watchlist_items"][0]
        self.assertNotIn("反T", json.dumps(snapshot_watch_item["fields_json"], ensure_ascii=False))
        for key in ("trade_sequence", "t_sequence", "execution_sequence", "transaction_sequence", "sequence_action"):
            self.assertEqual("研究模式隐藏", snapshot_watch_item["fields_json"][key])
        self.assertEqual(0, snapshot_watch_item["fields_json"]["position_limit"])
        self.assertEqual([], snapshot_watch_item["fields_json"]["trade_nodes"])
        self.assertEqual([], snapshot_watch_item["fields_json"]["execution_steps"])
        self.assertEqual([], snapshot_watch_item["fields_json"]["decision_points"])

        moved = client.post("/api/watchlist/set-group", json={
            "symbol": "000001",
            "group": "待补证据",
        })
        self.assertEqual(200, moved.status_code)
        self.assertEqual("待补证据", moved.json()["items"][0]["group_name"])

        page = client.get("/watchlist?group=待补证据&date=2026-06-03")
        self.assertEqual(200, page.status_code)
        self.assertIn("自选是观察队列", page.text)
        self.assertIn("测试股份", page.text)
        self.assertIn("最新价", page.text)
        self.assertIn("涨跌额", page.text)
        self.assertIn("涨跌幅", page.text)
        self.assertIn("成交额", page.text)
        self.assertIn("行情共识", page.text)
        self.assertIn("未刷新", page.text)
        self.assertIn("盘口观察", page.text)
        self.assertIn("自选盘口/报价深度观察", page.text)
        self.assertIn("批量盘口 API", page.text)
        self.assertIn("尚未刷新自选盘口/报价深度", page.text)
        self.assertNotIn("买卖价差", page.text)
        self.assertNotIn("查看单票盘口", page.text)
        self.assertIn("自选轮询观察", page.text)
        self.assertIn("默认关闭，需手动开启", page.text)
        self.assertIn("开启轮询", page.text)
        self.assertIn("自选推送观察", page.text)
        self.assertIn("开启本地推送", page.text)
        self.assertIn("开启含独立报价", page.text)
        self.assertIn("推送 API", page.text)
        self.assertIn("EventSource 兼容层", page.text)
        self.assertIn('data-watchlist-live-stream="disabled"', page.text)
        self.assertIn("/api/watchlist/live-stream", page.text)
        self.assertIn("自选不是买入清单", page.text)
        self.assertIn("不是逐笔盘口推送", page.text)
        self.assertIn('data-watchlist-auto-refresh="disabled"', page.text)
        self.assertIn("自选观察队列健康", page.text)
        self.assertIn("尚未刷新自选队列行情共识", page.text)
        self.assertIn("不生成交易许可", page.text)
        self.assertIn("观察中 · 未核验", page.text)
        self.assertIn("风险：研究观察", page.text)
        self.assertNotIn("validated / weak / missing / mismatch", page.text)
        self.assertIn("12000000", page.text)
        self.assertIn("自选下一步", page.text)
        self.assertIn("行动卡只导向核验，不生成买入许可", page.text)
        self.assertIn("行情核验", page.text)
        self.assertIn("看行情健康", page.text)
        self.assertIn("看盘口深度", page.text)
        self.assertIn("证据状态", page.text)
        self.assertIn("研究观察/等待补证据", page.text)
        self.assertIn("复核研究闸门", page.text)
        self.assertIn("查看研究边界", page.text)
        self.assertNotIn("条件化指令", page.text)
        self.assertNotIn("生成预览", page.text)
        self.assertIn("查看图表", page.text)
        self.assertIn("补证据/建仓卡", page.text)
        self.assertIn("精准指令", page.text)
        self.assertIn("只可进入观察和门禁检查", page.text)
        self.assertNotIn("自选日线", page.text)
        self.assertNotIn("刷新图表", page.text)
        self.assertIn("/watchlist/set-group", page.text)
        self.assertIn("/watchlist/remove", page.text)
        self.assertNotIn("snapshot_approx", page.text)
        self.assertIn("新建分组", page.text)
        self.assertIn("删除分组后，原分组内标的转入未分组", page.text)
        self.assertIn("候选加入观察", page.text)
        self.assertIn("华天科技", page.text)
        self.assertIn("加入观察", page.text)
        self.assertIn("直接买入资格：否", page.text)

        suggestions = client.get("/api/watchlist/suggestions?limit=3")
        self.assertEqual(200, suggestions.status_code)
        self.assertTrue(suggestions.json()["success"])
        self.assertEqual(1, suggestions.json()["suggestion_count"])
        self.assertEqual("002185", suggestions.json()["items"][0]["symbol"])
        self.assertEqual("策略挖掘候选", suggestions.json()["items"][0]["add_payload"]["group"])
        self.assertFalse(suggestions.json()["items"][0]["direct_order_eligible"])
        self.assertIn("自选只是研究队列", suggestions.json()["boundary"])

        suggested_added = client.post("/api/watchlist/add", json=suggestions.json()["items"][0]["add_payload"])
        self.assertEqual(200, suggested_added.status_code)
        self.assertTrue(suggested_added.json()["success"])
        self.assertEqual("策略挖掘候选", suggested_added.json()["items"][0]["group_name"])
        self.assertEqual("strategy_mining_latest", suggested_added.json()["items"][0]["source"])
        self.assertFalse(suggested_added.json()["items"][0]["fields_json"]["direct_order_eligible"])

        suggestions_after_add = client.get("/api/watchlist/suggestions?limit=3")
        self.assertEqual(200, suggestions_after_add.status_code)
        self.assertEqual(0, suggestions_after_add.json()["suggestion_count"])
        self.assertEqual(1, suggestions_after_add.json()["existing_count"])

        independent_quotes = {
            "sina_quote": {"000001": {"price": 11.04, "prev_close": 10.0, "quote_time": "2026-06-03 15:00:05"}},
            "tencent_quote": {"000001": {"price": 11.06, "prev_close": 10.0, "quote_time": "2026-06-03 15:00:08"}},
        }
        independent_status = {"providers": [], "provider_count": 2, "errors": []}
        with patch("tools.a_stock_strategy_miner.fetch_independent_quotes", return_value=(independent_quotes, independent_status)):
            batch_consensus = client.get("/api/watchlist/realtime-quote-consensus?group=待补证据&date=2026-06-03")
        self.assertEqual(200, batch_consensus.status_code)
        self.assertTrue(batch_consensus.json()["success"])
        self.assertEqual(["000001"], batch_consensus.json()["requested_symbols"])
        self.assertEqual(batch_consensus.json()["items"], batch_consensus.json()["data"])
        self.assertEqual(1, batch_consensus.json()["summary"]["validated"])
        self.assertEqual("validated_for_observation", batch_consensus.json()["summary"]["batch_state"])
        self.assertEqual("观察数据较干净", batch_consensus.json()["readable_summary"]["state_label"])
        self.assertIn("自选队列", batch_consensus.json()["readable_summary"]["conclusion"])
        self.assertEqual("不生成交易许可", batch_consensus.json()["readable_summary"]["trade_permission_label"])
        self.assertEqual("已验证", batch_consensus.json()["items"][0]["status_label"])
        self.assertEqual("待补证据", batch_consensus.json()["items"][0]["group_name"])
        self.assertFalse(batch_consensus.json()["items"][0]["trade_permission"])
        self.assertFalse(batch_consensus.json()["can_execute"])
        self.assertIn("不是交易许可", batch_consensus.json()["boundary"])

        depth_batch = client.get("/api/watchlist/quote-depth?group=待补证据&date=2026-06-03")
        self.assertEqual(200, depth_batch.status_code)
        self.assertTrue(depth_batch.json()["success"])
        self.assertEqual(["000001"], depth_batch.json()["requested_symbols"])
        self.assertEqual(depth_batch.json()["items"], depth_batch.json()["data"])
        self.assertEqual(1, depth_batch.json()["summary"]["checked_symbols"])
        self.assertEqual(1, depth_batch.json()["summary"]["compatible_depth"])
        self.assertEqual("compatible_for_observation", depth_batch.json()["summary"]["batch_state"])
        self.assertEqual("兼容近似", depth_batch.json()["readable_summary"]["state_label"])
        self.assertEqual("不生成交易许可", depth_batch.json()["readable_summary"]["trade_permission_label"])
        self.assertEqual("兼容近似", depth_batch.json()["items"][0]["depth_state_label"])
        self.assertEqual("待补证据", depth_batch.json()["items"][0]["group_name"])
        self.assertFalse(depth_batch.json()["items"][0]["trade_permission"])
        self.assertFalse(depth_batch.json()["can_execute"])
        self.assertIn("不是逐笔成交", depth_batch.json()["items"][0]["boundary"])
        self.assertIn("不是交易许可", depth_batch.json()["boundary"])

        live_json = client.get(
            "/api/watchlist/live-stream?group=待补证据&date=2026-06-03"
            "&format=json&external=false&max_symbols=5"
        )
        self.assertEqual(200, live_json.status_code)
        self.assertTrue(live_json.json()["success"])
        self.assertEqual("completed", live_json.json()["status"])
        self.assertEqual(["meta", "snapshot", "quote_consensus", "action_cards"], [
            item["event"] for item in live_json.json()["events"]
        ])
        self.assertEqual(["meta", "snapshot", "quote_consensus", "action_cards", "done"], live_json.json()["stream_protocol"]["event_names"])
        self.assertEqual("待补证据", live_json.json()["result"]["snapshot"]["group_label"])
        self.assertEqual(1, live_json.json()["result"]["snapshot"]["queue_total"])
        self.assertEqual(5, live_json.json()["result"]["action_cards"]["card_count"])
        self.assertFalse(live_json.json()["result"]["trade_permission"])
        self.assertFalse(live_json.json()["result"]["can_execute"])
        self.assertIn("pre-trade-check", live_json.json()["boundary"])

        live_incremental = client.get(
            "/api/watchlist/live-stream?group=待补证据&date=2026-06-03"
            "&format=json&external=false&last_event_id=2"
        )
        self.assertEqual(["quote_consensus", "action_cards"], [
            item["event"] for item in live_incremental.json()["events"]
        ])

        live_sse = client.get(
            "/api/watchlist/live-stream?group=待补证据&date=2026-06-03"
            "&external=false&max_symbols=5"
        )
        self.assertEqual(200, live_sse.status_code)
        self.assertIn("text/event-stream", live_sse.headers["content-type"])
        self.assertIn("event: snapshot", live_sse.text)
        self.assertIn("event: action_cards", live_sse.text)
        self.assertIn("event: done", live_sse.text)
        self.assertIn("不生成交易许可", live_sse.text)

        with patch("tools.a_stock_strategy_miner.fetch_independent_quotes", return_value=(independent_quotes, independent_status)):
            consensus_page = client.get("/watchlist?group=待补证据&date=2026-06-03&quote_consensus=true")
        self.assertEqual(200, consensus_page.status_code)
        self.assertIn("自选观察队列健康", consensus_page.text)
        self.assertIn("观察数据较干净", consensus_page.text)
        self.assertIn("自选队列行情源较干净", consensus_page.text)
        self.assertIn("已验证", consensus_page.text)
        self.assertIn("共识价", consensus_page.text)
        self.assertIn("批量共识 API", consensus_page.text)
        self.assertIn("不是交易许可", consensus_page.text)

        polling_page = client.get(
            "/watchlist?group=待补证据&date=2026-06-03&auto_refresh=true"
            "&refresh_seconds=45&quote_external=false"
        )
        self.assertEqual(200, polling_page.status_code)
        self.assertIn("自选轮询观察", polling_page.text)
        self.assertIn("轮询开启", polling_page.text)
        self.assertIn("自选行情共识 + 观察队列健康", polling_page.text)
        self.assertIn("45 秒", polling_page.text)
        self.assertIn("关闭轮询", polling_page.text)
        self.assertIn("买卖动作仍必须经过建仓卡和 pre-trade-check", polling_page.text)
        self.assertIn('data-watchlist-auto-refresh="enabled"', polling_page.text)
        self.assertIn('data-refresh-seconds="45"', polling_page.text)
        self.assertIn("不是逐笔盘口推送", polling_page.text)

        stream_page = client.get(
            "/watchlist?group=待补证据&date=2026-06-03&stream=true"
            "&stream_external=false&stream_max_symbols=5"
        )
        self.assertEqual(200, stream_page.status_code)
        self.assertIn("自选推送观察", stream_page.text)
        self.assertIn("推送完成", stream_page.text)
        self.assertIn("服务端预载", stream_page.text)
        self.assertIn("行动卡", stream_page.text)
        self.assertIn("关闭推送", stream_page.text)
        self.assertIn('data-watchlist-live-stream="enabled"', stream_page.text)
        self.assertIn("watchlist/live-stream", stream_page.text)
        self.assertIn("自选摘要 + 行情共识 + 行动卡", stream_page.text)
        self.assertIn("不是逐笔盘口推送", stream_page.text)

        slash_page = client.get("/watchlist/?group=待补证据&date=2026-06-03")
        self.assertEqual(200, slash_page.status_code)
        self.assertIn("自选是观察队列", slash_page.text)
        self.assertIn("测试股份", slash_page.text)

        created_group = client.post("/api/watchlist/groups", json={"group": "临时观察"})
        self.assertEqual(200, created_group.status_code)
        self.assertIn("临时观察", [group["group_name"] for group in created_group.json()["groups"]])

        moved_form = client.post("/watchlist/set-group", data={
            "date": "2026-06-03",
            "symbol": "000001",
            "group": "临时观察",
        }, follow_redirects=False)
        self.assertEqual(303, moved_form.status_code)
        self.assertIn("group=", moved_form.headers["location"])

        removed_group = client.post("/api/watchlist/groups/remove", json={"group": "临时观察"})
        self.assertEqual(200, removed_group.status_code)
        ungrouped = client.get("/api/watchlist?group=__none__&date=2026-06-03")
        self.assertEqual(200, ungrouped.status_code)
        self.assertEqual(1, len(ungrouped.json()["items"]))
        self.assertEqual("未分组", ungrouped.json()["items"][0]["group_name"])
        self.assertEqual("000001", ungrouped.json()["items"][0]["symbol"])

        external_group = client.post("/api/watchlist/groups", json={"name": "外站兼容"})
        self.assertEqual(200, external_group.status_code)
        self.assertTrue(external_group.json()["success"])
        self.assertEqual(external_group.json()["groups"], external_group.json()["data"])
        external_group_id = [
            group["id"] for group in external_group.json()["groups"] if group["group_name"] == "外站兼容"
        ][0]
        ungrouped_group_id = [
            group["id"] for group in external_group.json()["groups"] if group["group_name"] == "未分组"
        ][0]
        external_added = client.post("/api/watchlist/add", json={
            "code": "000002",
            "name": "外站股份",
            "group_id": external_group_id,
        })
        self.assertEqual(200, external_added.status_code)
        self.assertTrue(external_added.json()["success"])
        self.assertEqual("000002", external_added.json()["data"][0]["symbol"])
        self.assertEqual("外站兼容", external_added.json()["data"][0]["group_name"])
        external_moved = client.post("/api/watchlist/set-group", json={
            "code": "000002",
            "group_id": ungrouped_group_id,
        })
        self.assertEqual(200, external_moved.status_code)
        self.assertTrue(external_moved.json()["success"])
        self.assertEqual("未分组", external_moved.json()["data"][0]["group_name"])
        external_removed = client.post("/api/watchlist/remove", json={"code": "000002"})
        self.assertEqual(200, external_removed.status_code)
        self.assertTrue(external_removed.json()["success"])
        removed_external_group = client.post("/api/watchlist/groups/remove", json={"id": external_group_id})
        self.assertEqual(200, removed_external_group.status_code)
        self.assertTrue(removed_external_group.json()["success"])
        self.assertNotIn("外站兼容", [group["group_name"] for group in removed_external_group.json()["groups"]])

        ungrouped_page = client.get("/watchlist?group=__none__&date=2026-06-03")
        self.assertEqual(200, ungrouped_page.status_code)
        self.assertIn("当前筛选", ungrouped_page.text)
        self.assertIn("未分组", ungrouped_page.text)

        added_group_form = client.post("/watchlist/groups/add", data={
            "date": "2026-06-03",
            "group": "页面分组",
        }, follow_redirects=False)
        self.assertEqual(303, added_group_form.status_code)
        self.assertIn("group=", added_group_form.headers["location"])

        removed_group_form = client.post("/watchlist/groups/remove", data={
            "date": "2026-06-03",
            "group": "页面分组",
        }, follow_redirects=False)
        self.assertEqual(303, removed_group_form.status_code)
        self.assertIn("group=", removed_group_form.headers["location"])

        removed_form = client.post("/watchlist/remove", data={
            "date": "2026-06-03",
            "symbol": "000001",
            "group": "__none__",
        }, follow_redirects=False)
        self.assertEqual(303, removed_form.status_code)
        self.assertIn("/watchlist", removed_form.headers["location"])
        empty = client.get("/api/watchlist?group=__none__")
        self.assertEqual([], empty.json()["items"])

    def test_qimen_local_module_is_isolated(self) -> None:
        db_path = harness.init_db(self.root)
        harness.init_day("2026-06-03", self.root)
        harness.ingest_day("2026-06-03", self.root, db_path)

        client = TestClient(create_app(db_path, self.root))
        parity = client.get("/api/aiwuchuan-parity?date=2026-06-03&q=奇门起局")
        self.assertEqual(200, parity.status_code)
        qimen_feature = [item for item in parity.json()["features"] if item["key"] == "qimen"][0]
        self.assertEqual("partial", qimen_feature["local_status"])
        self.assertIn("/qimen", qimen_feature["local_entry"])
        self.assertEqual("qimen", parity.json()["intent"]["intent"])

        balance = client.get("/qimen/balance")
        self.assertEqual(200, balance.status_code)
        self.assertEqual(300, balance.json()["balance_points"])
        for field in ("id", "frozen_points", "total_recharge_points", "total_spent_points", "wallet_status", "created_at", "updated_at"):
            self.assertIn(field, balance.json())

        calc = client.post("/qimen/calculate", json={
            "question_type": "金融",
            "question_goal": "现在买入是否合适",
            "question_summary": "测试股份只能作为观察，不得直接买入",
            "current_stage": "在考虑阶段",
            "location": {"country": "中国", "city": "上海", "timezone": "Asia/Shanghai"},
        })
        self.assertEqual(200, calc.status_code)
        self.assertIn("session_id", calc.json())
        self.assertIn("result_id", calc.json())
        self.assertIn("result", calc.json())
        self.assertEqual("qimen_isolated_from_trade_gate", calc.json()["result"]["boundary"])
        self.assertEqual(9, len(calc.json()["result"]["chart"]["palaces"]))
        self.assertIn("pre-trade-check", calc.json()["result"]["markdown_result"])

        history = client.get("/qimen/history")
        self.assertEqual(200, history.status_code)
        self.assertEqual(1, history.json()["total"])
        self.assertEqual(1, history.json()["page"])
        self.assertEqual(20, history.json()["page_size"])
        self.assertEqual(1, len(history.json()["items"]))
        api_history = client.get("/api/qimen/history")
        self.assertEqual(200, api_history.status_code)
        self.assertEqual(1, api_history.json()["total"])

        detail = client.get(f"/qimen/history/{calc.json()['session_id']}")
        self.assertEqual(200, detail.status_code)
        self.assertTrue(detail.json()["found"])
        self.assertEqual("金融", detail.json()["session"]["question_type"])
        for field in ("session", "result_id", "job", "billing", "wallet", "result"):
            self.assertIn(field, detail.json())
        api_detail = client.get(f"/api/qimen/history/{calc.json()['session_id']}")
        self.assertEqual(200, api_detail.status_code)
        admin_detail = client.get(f"/api/qimen/admin/history/{calc.json()['session_id']}")
        self.assertEqual(200, admin_detail.status_code)
        admin_detail_alias = client.get(f"/qimen/admin/history/{calc.json()['session_id']}")
        self.assertEqual(200, admin_detail_alias.status_code)

        job = client.post("/qimen/jobs", json={
            "question_type": "事业",
            "question_goal": "要不要继续推进",
            "question_summary": "验证本地任务列表",
            "mode": "EXPERT",
            "charge_plan": "deep",
        })
        self.assertEqual(200, job.status_code)
        self.assertEqual("success", job.json()["status"])
        self.assertEqual(30, job.json()["charge_points"])
        for field in ("job_id", "session_id", "balance_points", "message", "ahead_count", "queue_position"):
            self.assertIn(field, job.json())

        job_detail = client.get(f"/qimen/jobs/{job.json()['job_id']}")
        self.assertEqual(200, job_detail.status_code)
        self.assertEqual("EXPERT", job_detail.json()["mode"])
        for field in (
            "job_id", "session_id", "status", "llm_provider", "llm_model", "run_mode",
            "charge_plan", "charge_points", "frozen_points", "retry_count",
            "progress_text", "celery_task_id", "result_id", "detail_url",
            "error_code", "error_message", "started_at", "finished_at", "created_at",
            "can_retry", "can_cancel", "ahead_count", "queue_position",
        ):
            self.assertIn(field, job_detail.json())

        jobs = client.get("/api/qimen/jobs")
        self.assertEqual(200, jobs.status_code)
        self.assertEqual(1, jobs.json()["total"])
        self.assertEqual(1, jobs.json()["page"])
        self.assertEqual(20, jobs.json()["page_size"])
        self.assertEqual(job.json()["job_id"], jobs.json()["items"][0]["job_id"])

        billing = client.get("/qimen/billing")
        self.assertEqual(200, billing.status_code)
        self.assertEqual(2, billing.json()["total"])
        self.assertEqual(1, billing.json()["page"])
        self.assertEqual(20, billing.json()["page_size"])
        self.assertEqual(2, len(billing.json()["items"]))

        after_spend = client.get("/qimen/balance")
        self.assertEqual(200, after_spend.status_code)
        self.assertEqual(269, after_spend.json()["balance_points"])

        redeem = client.post("/api/qimen/redeem", json={"code": "QM-LOCAL-TEST"})
        self.assertEqual(200, redeem.status_code)
        self.assertEqual(50, redeem.json()["points"])
        self.assertEqual("QM-LOCAL-TEST", redeem.json()["code"])
        self.assertIn("remark", redeem.json())
        self.assertEqual(319, redeem.json()["wallet"]["balance_points"])

        page = client.get(f"/qimen?date=2026-06-03&session={calc.json()['session_id']}")
        self.assertEqual(200, page.status_code)
        self.assertIn("本地奇门起局", page.text)
        self.assertIn("qimen_isolated_from_trade_gate", page.text)

        jobs_page = client.get("/qimen/jobs?date=2026-06-03")
        self.assertEqual(200, jobs_page.status_code)
        self.assertIn("奇门任务", jobs_page.text)

        wallet_page = client.get("/qimen/wallet?date=2026-06-03")
        self.assertEqual(200, wallet_page.status_code)
        self.assertIn("奇门钱包与流水", wallet_page.text)

    def test_qimen_admin_surfaces_and_redeem_codes(self) -> None:
        db_path = harness.init_db(self.root)
        harness.init_day("2026-06-03", self.root)
        harness.ingest_day("2026-06-03", self.root, db_path)

        client = TestClient(create_app(db_path, self.root))
        stats = client.get("/qimen/admin/stats")
        self.assertEqual(200, stats.status_code)
        self.assertEqual(300, stats.json()["wallet"]["balance_points"])
        for field in ("wallet", "jobs", "redeem_codes", "billing_last_7d", "charts", "generated_at"):
            self.assertIn(field, stats.json())
        for field in ("days", "job_trend", "redeem_trend", "billing_trend"):
            self.assertIn(field, stats.json()["charts"])

        generated = client.post("/qimen/admin/redeem-codes", json={
            "count": 2,
            "points": 70,
            "prefix": "QM",
            "remark": "测试批次",
        })
        self.assertEqual(200, generated.status_code)
        self.assertEqual(2, len(generated.json()["items"]))
        self.assertIn("batch_no", generated.json())
        batch_no = generated.json()["batch_no"]
        first_code = generated.json()["items"][0]["code"]
        second_id = generated.json()["items"][1]["id"]

        codes = client.get(f"/qimen/admin/redeem-codes?batch_no={batch_no}")
        self.assertEqual(200, codes.status_code)
        self.assertEqual(2, codes.json()["total"])
        self.assertEqual(2, codes.json()["batches"][0]["unused_count"])
        self.assertEqual(1, codes.json()["page"])
        self.assertEqual(20, codes.json()["page_size"])
        self.assertTrue(codes.json()["items"][0]["can_void"])

        exported = client.get(f"/qimen/admin/redeem-codes/export?batch_no={batch_no}")
        self.assertEqual(200, exported.status_code)
        self.assertEqual("qimen_redeem_codes.csv", exported.json()["filename"])
        self.assertEqual(2, exported.json()["count"])
        self.assertIn(first_code, exported.json()["content"])

        redeemed = client.post("/api/qimen/redeem", json={"code": first_code})
        self.assertEqual(200, redeemed.status_code)
        self.assertEqual(70, redeemed.json()["points"])
        self.assertEqual(370, redeemed.json()["wallet"]["balance_points"])

        voided = client.post(f"/qimen/admin/redeem-codes/{second_id}/void", json={"reason": "测试作废"})
        self.assertEqual(200, voided.status_code)
        self.assertEqual("void", voided.json()["item"]["status"])
        self.assertFalse(voided.json()["item"]["can_void"])

        job = client.post("/api/qimen/jobs", json={
            "question_type": "事业",
            "question_goal": "验证后台任务",
            "question_summary": "只检查本地任务面板",
            "mode": "SAFE",
        })
        self.assertEqual(200, job.status_code)

        admin_jobs = client.get("/qimen/admin/jobs")
        self.assertEqual(200, admin_jobs.status_code)
        self.assertEqual(1, admin_jobs.json()["total"])
        self.assertEqual("local-user", admin_jobs.json()["items"][0]["username"])
        for field in ("llm_provider", "llm_model", "retry_count", "can_retry", "can_cancel", "error_code"):
            self.assertIn(field, admin_jobs.json()["items"][0])
        admin_history = client.get(f"/qimen/admin/history/{job.json()['session_id']}")
        self.assertEqual(200, admin_history.status_code)
        self.assertTrue(admin_history.json()["found"])
        for field in ("session", "result_id", "job", "billing", "wallet", "result"):
            self.assertIn(field, admin_history.json())

        adjusted = client.post("/qimen/admin/users/1/wallet-adjust", json={
            "points": 5,
            "remark": "测试调整",
        })
        self.assertEqual(200, adjusted.status_code)
        self.assertEqual(365, adjusted.json()["wallet"]["balance_points"])
        for field in ("id", "frozen_points", "total_recharge_points", "total_spent_points", "wallet_status", "created_at", "updated_at"):
            self.assertIn(field, adjusted.json()["wallet"])

        retried = client.post(f"/qimen/admin/jobs/{job.json()['job_id']}/retry")
        self.assertEqual(200, retried.status_code)
        self.assertEqual(job.json()["job_id"], retried.json()["source_job_id"])
        for field in ("job_id", "session_id", "status", "charge_points", "balance_points", "message"):
            self.assertIn(field, retried.json())
        cancelled = client.post(f"/qimen/admin/jobs/{job.json()['job_id']}/cancel", json={"reason": "测试取消"})
        self.assertEqual(200, cancelled.status_code)
        self.assertEqual("cancelled", cancelled.json()["status"])
        self.assertEqual(job.json()["session_id"], cancelled.json()["session_id"])
        self.assertIn("refunded_points", cancelled.json())

        admin_billing = client.get("/qimen/admin/billing")
        self.assertEqual(200, admin_billing.status_code)
        self.assertGreaterEqual(admin_billing.json()["total"], 3)
        self.assertEqual("local-user", admin_billing.json()["items"][0]["username"])
        self.assertEqual(1, admin_billing.json()["page"])
        self.assertEqual(20, admin_billing.json()["page_size"])

        admin_logs = client.get("/qimen/admin/logs")
        self.assertEqual(200, admin_logs.status_code)
        self.assertGreaterEqual(admin_logs.json()["total"], 3)
        self.assertIn("qimen_redeem_generate", {item["action"] for item in admin_logs.json()["items"]})
        self.assertIn("actions", admin_logs.json())

        delete_job = client.post("/api/qimen/jobs", json={
            "question_type": "事业",
            "question_goal": "验证后台删除",
            "question_summary": "只用于临时库删除契约",
            "mode": "SAFE",
        })
        self.assertEqual(200, delete_job.status_code)
        deleted = client.request("DELETE", f"/qimen/admin/history/{delete_job.json()['session_id']}", json={"reason": "测试删除"})
        self.assertEqual(200, deleted.status_code)
        self.assertEqual(delete_job.json()["session_id"], deleted.json()["session_id"])
        self.assertEqual(1, deleted.json()["target_user_id"])
        self.assertEqual(1, deleted.json()["sessions_deleted"])
        self.assertEqual(1, deleted.json()["jobs_deleted"])
        self.assertEqual(1, deleted.json()["results_deleted"])

        billing_page = client.get(f"/admin/qimen/billing?date=2026-06-03&batch_no={batch_no}")
        self.assertEqual(200, billing_page.status_code)
        self.assertIn("奇门账单与兑换码", billing_page.text)
        self.assertIn(first_code, billing_page.text)

        jobs_page = client.get("/admin/qimen/jobs?date=2026-06-03")
        self.assertEqual(200, jobs_page.status_code)
        self.assertIn("奇门任务监控", jobs_page.text)
        self.assertIn("验证后台任务", jobs_page.text)

        logs_page = client.get("/admin/qimen/logs?date=2026-06-03")
        self.assertEqual(200, logs_page.status_code)
        self.assertIn("奇门操作日志", logs_page.text)
        self.assertIn("qimen_redeem_generate", logs_page.text)

    def test_local_subscription_and_admin_surfaces(self) -> None:
        db_path = harness.init_db(self.root)
        harness.init_day("2026-06-03", self.root)
        harness.ingest_day("2026-06-03", self.root, db_path)

        client = TestClient(create_app(db_path, self.root))
        login = client.post("/api/login", json={"username": "local-user"})
        self.assertEqual(200, login.status_code)
        self.assertTrue(login.json()["success"])
        self.assertEqual("local_single_user", login.json()["auth_mode"])
        self.assertTrue(login.json()["valid"])

        verify = client.get("/api/verify-token")
        self.assertEqual(200, verify.status_code)
        self.assertTrue(verify.json()["valid"])
        self.assertEqual("local-user", verify.json()["username"])

        chat = client.post("/api/ai-matrix/chat", json={
            "message": "订阅审计测试能不能买",
            "date": "2026-06-03",
        })
        self.assertEqual(200, chat.status_code)

        summary = client.get("/api/account/summary")
        self.assertEqual(200, summary.status_code)
        self.assertEqual("local-user", summary.json()["user"]["username"])
        self.assertEqual(10, len(summary.json()["products"]))

        order = client.post("/api/ai-matrix/subscription-payments", json={
            "order_no": "LOCAL-ORDER-1",
            "contact": "test@example.com",
            "payment_order_tail": "1234",
            "product_id": "points-100",
            "quantity": 1,
            "payment_channel": "local",
            "delivery_method": "account_auto",
        })
        self.assertEqual(200, order.status_code)
        self.assertGreater(order.json()["id"], 0)
        self.assertEqual("LOCAL-ORDER-1", order.json()["order_no"])
        self.assertEqual("pending", order.json()["status"])
        self.assertTrue(order.json()["created_at"])
        self.assertTrue(order.json()["updated_at"])

        payments = client.get("/api/ai-matrix/admin/subscription-payments")
        self.assertEqual(200, payments.status_code)
        self.assertIsInstance(payments.json()["items"], list)
        self.assertEqual(1, payments.json()["total"])
        self.assertEqual(1, payments.json()["page"])
        self.assertEqual(20, payments.json()["page_size"])
        self.assertEqual(1, payments.json()["summary"]["total_count"])
        self.assertEqual(1, payments.json()["summary"]["pending_count"])
        self.assertEqual(0, payments.json()["summary"]["processed_count"])
        self.assertEqual(10.0, payments.json()["summary"]["total_amount"])

        processed = client.post(
            f"/api/ai-matrix/admin/subscription-payments/{order.json()['id']}/processed",
            json={"adminNote": "本地已核对"},
        )
        self.assertEqual(200, processed.status_code)
        self.assertEqual("processed", processed.json()["item"]["status"])
        self.assertEqual("本地已核对", processed.json()["item"]["admin_note"])

        processed_status = client.get(
            "/api/ai-matrix/subscription-payments/status"
            "?order_no=LOCAL-ORDER-1&payment_order_tail=1234"
        )
        self.assertEqual(200, processed_status.status_code)
        self.assertTrue(processed_status.json()["found"])
        self.assertEqual("processed", processed_status.json()["status"])
        self.assertEqual("已处理", processed_status.json()["status_label"])

        wrong_tail_status = client.get(
            "/api/ai-matrix/subscription-payments/status"
            "?order_no=LOCAL-ORDER-1&payment_order_tail=9999"
        )
        self.assertEqual(200, wrong_tail_status.status_code)
        self.assertFalse(wrong_tail_status.json()["found"])
        self.assertEqual("tail_mismatch", wrong_tail_status.json()["status"])

        exported = client.get("/api/ai-matrix/admin/subscription-payments/export")
        self.assertEqual(200, exported.status_code)
        self.assertEqual("subscription_recharge.csv", exported.json()["filename"])
        self.assertEqual(1, exported.json()["count"])
        self.assertIn("LOCAL-ORDER-1", exported.json()["content"])

        users = client.get("/api/admin/users")
        self.assertEqual(200, users.status_code)
        self.assertEqual(1, users.json()["total"])
        self.assertEqual(1, users.json()["page"])
        self.assertEqual(20, users.json()["page_size"])
        self.assertIsInstance(users.json()["items"], list)
        self.assertEqual(1, users.json()["items"][0]["ai_history_session_count"])

        updated_alias = client.patch("/admin/users/1", json={
            "display_name": "本地管理员",
            "is_active": True,
        })
        self.assertEqual(200, updated_alias.status_code)
        self.assertEqual("本地管理员", updated_alias.json()["item"]["display_name"])

        reset_alias = client.post("/admin/users/1/reset-session")
        self.assertEqual(200, reset_alias.status_code)
        self.assertEqual(1, reset_alias.json()["item"]["id"])
        self.assertIn("boundary", reset_alias.json())

        password_alias = client.post("/admin/users/1/reset-password", json={"password": "local-only"})
        self.assertEqual(200, password_alias.status_code)
        self.assertEqual(1, password_alias.json()["item"]["id"])
        self.assertIn("boundary", password_alias.json())

        permanent_alias = client.post("/admin/users/1/set-permanent")
        self.assertEqual(200, permanent_alias.status_code)
        self.assertTrue(permanent_alias.json()["item"]["is_permanent"])

        logs_alias = client.get("/admin/users/logs")
        self.assertEqual(200, logs_alias.status_code)
        self.assertIsInstance(logs_alias.json()["items"], list)
        self.assertEqual(1, logs_alias.json()["page"])
        self.assertEqual(20, logs_alias.json()["page_size"])
        self.assertGreaterEqual(logs_alias.json()["total"], 1)

        overview = client.get("/api/admin/users/ai-matrix-history")
        self.assertEqual(200, overview.status_code)
        self.assertIsInstance(overview.json()["items"], list)
        self.assertEqual(1, overview.json()["summary"]["total_sessions"])
        self.assertIn("total_users", overview.json()["summary"])
        self.assertIn("users_with_history", overview.json()["summary"])
        self.assertIn("total_messages", overview.json()["summary"])

        overview_alias = client.get("/admin/users/ai-matrix-history")
        self.assertEqual(200, overview_alias.status_code)
        self.assertEqual(1, overview_alias.json()["summary"]["total_sessions"])

        sessions = client.get("/api/admin/users/1/ai-matrix-history")
        self.assertEqual(200, sessions.status_code)
        self.assertEqual(1, sessions.json()["total"])
        self.assertIsInstance(sessions.json()["items"], list)
        self.assertIn("user", sessions.json())

        sessions_alias = client.get("/admin/users/1/ai-matrix-history")
        self.assertEqual(200, sessions_alias.status_code)
        self.assertEqual(1, sessions_alias.json()["total"])

        detail = client.get(f"/api/admin/users/1/ai-matrix-history/{chat.json()['session_id']}")
        self.assertEqual(200, detail.status_code)
        self.assertIn("item", detail.json())
        self.assertIn("user", detail.json())
        self.assertEqual(2, len(detail.json()["item"]["messages"]))

        detail_alias = client.get(f"/admin/users/1/ai-matrix-history/{chat.json()['session_id']}")
        self.assertEqual(200, detail_alias.status_code)
        self.assertEqual(2, len(detail_alias.json()["item"]["messages"]))

        page = client.get("/subscription-account-points?date=2026-06-03")
        self.assertEqual(200, page.status_code)
        self.assertIn("订阅账号与点数", page.text)
        self.assertIn("钱包点数充值 100 点", page.text)
        self.assertIn("全部商品", page.text)
        self.assertIn("确认购买", page.text)
        self.assertIn("支付宝模拟码", page.text)
        self.assertIn("支付渠道", page.text)
        self.assertIn("微信支付", page.text)
        self.assertIn("订单状态查询", page.text)
        self.assertIn("我已完成支付，提交核对", page.text)

        points_page = client.get("/subscription-account-points?date=2026-06-03&category=points&product_id=points-500&quantity=2&payment_channel=wechat")
        self.assertEqual(200, points_page.status_code)
        self.assertIn("钱包点数充值 500 点", points_page.text)
        self.assertIn("¥100.00", points_page.text)
        self.assertIn("微信支付模拟码", points_page.text)

        posted_order = client.post("/subscription-account-points/order", data={
            "date": "2026-06-03",
            "product_id": "points-500",
            "quantity": "2",
            "contact": "page@example.com",
            "payment_order_tail": "5678",
            "payment_channel": "alipay",
            "delivery_method": "account_auto",
        }, follow_redirects=False)
        self.assertEqual(303, posted_order.status_code)
        self.assertIn("saved=true", posted_order.headers["location"])
        self.assertIn("lookup_order_no=", posted_order.headers["location"])
        self.assertIn("lookup_tail=5678", posted_order.headers["location"])

        filtered_payments = client.get("/api/ai-matrix/admin/subscription-payments?status=pending&category=points&keyword=page")
        self.assertEqual(200, filtered_payments.status_code)
        self.assertEqual(1, filtered_payments.json()["total"])
        self.assertEqual("page@example.com", filtered_payments.json()["items"][0]["contact"])
        page_order_no = filtered_payments.json()["items"][0]["order_no"]

        page_order_status = client.get(
            f"/api/ai-matrix/subscription-payments/status?order_no={page_order_no}&payment_order_tail=5678"
        )
        self.assertEqual(200, page_order_status.status_code)
        self.assertTrue(page_order_status.json()["found"])
        self.assertEqual("pending", page_order_status.json()["status"])
        self.assertEqual("待核对", page_order_status.json()["status_label"])

        status_page = client.get(
            f"/subscription-account-points?date=2026-06-03&lookup_order_no={page_order_no}&lookup_tail=5678"
        )
        self.assertEqual(200, status_page.status_code)
        self.assertIn("订单状态查询", status_page.text)
        self.assertIn("待核对", status_page.text)
        self.assertIn("等待管理员在订阅核对后台确认", status_page.text)

        filtered_export = client.get("/api/ai-matrix/admin/subscription-payments/export?status=pending&category=points&keyword=page")
        self.assertEqual(200, filtered_export.status_code)
        self.assertEqual(1, filtered_export.json()["count"])
        self.assertIn("page@example.com", filtered_export.json()["content"])

        delete_order = client.post("/api/ai-matrix/subscription-payments", json={
            "order_no": "LOCAL-ORDER-DELETE",
            "contact": "delete@example.com",
            "payment_order_tail": "1111",
            "product_id": "points-100",
            "quantity": 1,
            "payment_channel": "local",
            "delivery_method": "account_auto",
        })
        self.assertEqual(200, delete_order.status_code)
        deleted_api = client.delete(f"/api/ai-matrix/admin/subscription-payments/{delete_order.json()['id']}")
        self.assertEqual(200, deleted_api.status_code)
        self.assertEqual(delete_order.json()["id"], deleted_api.json()["record_id"])
        deleted_lookup = client.get("/api/ai-matrix/admin/subscription-payments?keyword=LOCAL-ORDER-DELETE")
        self.assertEqual(0, deleted_lookup.json()["total"])

        admin_page = client.get("/admin/users?date=2026-06-03")
        self.assertEqual(200, admin_page.status_code)
        self.assertIn("本地用户管理", admin_page.text)
        self.assertIn("创建账号", admin_page.text)
        self.assertIn("编辑账号", admin_page.text)
        self.assertIn("重置密码", admin_page.text)
        self.assertIn("设置永久有效", admin_page.text)
        self.assertIn("重置会话", admin_page.text)
        self.assertIn("奇门加点", admin_page.text)
        self.assertIn("设备限制", admin_page.text)
        self.assertIn("到期时间", admin_page.text)

        created_form = client.post("/admin/users/create-form", data={
            "redirect": "/admin/users?date=2026-06-03",
            "username": "page-admin",
            "display_name": "页面管理员",
            "is_active": "true",
            "is_admin": "true",
            "is_permanent": "false",
            "expires_at": "2026-07-01 00:00:00",
            "device_limit": "2",
        }, follow_redirects=False)
        self.assertEqual(303, created_form.status_code)
        self.assertIn("saved_user=true", created_form.headers["location"])

        page_user = client.get("/api/admin/users?q=page-admin")
        self.assertEqual(200, page_user.status_code)
        self.assertEqual(1, page_user.json()["total"])
        page_user_id = page_user.json()["items"][0]["id"]
        self.assertTrue(page_user.json()["items"][0]["is_admin"])
        self.assertEqual(2, page_user.json()["items"][0]["device_limit"])

        updated_form = client.post(f"/admin/users/{page_user_id}/update-form", data={
            "redirect": "/admin/users?date=2026-06-03",
            "display_name": "页面管理员更新",
            "is_active": "false",
            "is_admin": "false",
            "is_permanent": "false",
            "expires_at": "2026-08-01 00:00:00",
            "device_limit": "3",
        }, follow_redirects=False)
        self.assertEqual(303, updated_form.status_code)
        self.assertIn(f"updated_user={page_user_id}", updated_form.headers["location"])
        page_user_updated = client.get("/api/admin/users?q=page-admin")
        self.assertFalse(page_user_updated.json()["items"][0]["is_active"])
        self.assertFalse(page_user_updated.json()["items"][0]["is_admin"])
        self.assertEqual("页面管理员更新", page_user_updated.json()["items"][0]["display_name"])
        self.assertEqual(3, page_user_updated.json()["items"][0]["device_limit"])

        reset_password_form = client.post(f"/admin/users/{page_user_id}/reset-password-form", data={
            "redirect": "/admin/users?date=2026-06-03",
            "note": "页面重置密码",
        }, follow_redirects=False)
        self.assertEqual(303, reset_password_form.status_code)
        self.assertIn(f"reset_password={page_user_id}", reset_password_form.headers["location"])

        session_form = client.post(f"/admin/users/{page_user_id}/reset-session-form", data={
            "redirect": "/admin/users?date=2026-06-03",
        }, follow_redirects=False)
        self.assertEqual(303, session_form.status_code)
        self.assertIn(f"reset_session={page_user_id}", session_form.headers["location"])

        permanent_form = client.post(f"/admin/users/{page_user_id}/set-permanent-form", data={
            "redirect": "/admin/users?date=2026-06-03",
        }, follow_redirects=False)
        self.assertEqual(303, permanent_form.status_code)
        self.assertIn(f"set_permanent={page_user_id}", permanent_form.headers["location"])
        page_user_permanent = client.get("/api/admin/users?q=page-admin")
        self.assertTrue(page_user_permanent.json()["items"][0]["is_permanent"])

        qimen_before = client.get("/api/qimen/balance")
        qimen_adjust_form = client.post(f"/admin/users/{page_user_id}/qimen-wallet-adjust-form", data={
            "redirect": "/admin/users?date=2026-06-03",
            "points": "6",
            "remark": "页面奇门加点",
        }, follow_redirects=False)
        self.assertEqual(303, qimen_adjust_form.status_code)
        self.assertIn(f"wallet_adjust={page_user_id}", qimen_adjust_form.headers["location"])
        qimen_after = client.get("/api/qimen/balance")
        self.assertEqual(qimen_before.json()["balance_points"] + 6, qimen_after.json()["balance_points"])

        admin_page_after_forms = client.get("/admin/users?date=2026-06-03&q=page-admin")
        self.assertEqual(200, admin_page_after_forms.status_code)
        self.assertIn("页面管理员更新", admin_page_after_forms.text)
        self.assertIn("设备 3", admin_page_after_forms.text)

        history_page = client.get(f"/admin/ai-matrix/history?date=2026-06-03&session_id={chat.json()['session_id']}")
        self.assertEqual(200, history_page.status_code)
        self.assertIn("AI 决策矩阵历史审计", history_page.text)
        self.assertIn("历史管理", history_page.text)
        self.assertIn("搜索用户名", history_page.text)
        self.assertIn("仅看有历史", history_page.text)
        self.assertIn("查看正文", history_page.text)
        self.assertIn("清空历史", history_page.text)
        self.assertIn("pre-trade-check", history_page.text)
        self.assertIn("订阅审计测试能不能买", history_page.text)

        filtered_history_page = client.get("/admin/ai-matrix/history?date=2026-06-03&q=local-user&only_with_history=1")
        self.assertEqual(200, filtered_history_page.status_code)
        self.assertIn("local-user", filtered_history_page.text)
        self.assertIn("仅看有历史", filtered_history_page.text)

        payments_page = client.get("/admin/subscription-payments?date=2026-06-03")
        self.assertEqual(200, payments_page.status_code)
        self.assertIn("订阅与充值核对", payments_page.text)
        self.assertIn("状态筛选", payments_page.text)
        self.assertIn("类型筛选", payments_page.text)
        self.assertIn("删除", payments_page.text)
        self.assertIn("LOCAL-ORDER-1", payments_page.text)
        self.assertIn("page@example.com", payments_page.text)

        filtered_page = client.get("/admin/subscription-payments?date=2026-06-03&status=pending&category=points&keyword=page")
        self.assertEqual(200, filtered_page.status_code)
        self.assertIn("page@example.com", filtered_page.text)
        self.assertNotIn("LOCAL-ORDER-1", filtered_page.text)

        deleted_form = client.post(
            f"/admin/subscription-payments/{filtered_payments.json()['items'][0]['id']}/delete",
            data={"date": "2026-06-03", "status": "pending", "category": "points", "keyword": "page"},
            follow_redirects=False,
        )
        self.assertEqual(303, deleted_form.status_code)
        self.assertIn("status=pending", deleted_form.headers["location"])
        after_delete = client.get("/api/ai-matrix/admin/subscription-payments?keyword=page")
        self.assertEqual(0, after_delete.json()["total"])

        created_alias = client.post("/admin/users", json={
            "username": "alias-user",
            "display_name": "别名用户",
        })
        self.assertEqual(200, created_alias.status_code)
        self.assertIn("item", created_alias.json())
        self.assertEqual("alias-user", created_alias.json()["item"]["username"])

        cleared_alias = client.delete("/admin/users/1/ai-matrix-history")
        self.assertEqual(200, cleared_alias.status_code)
        self.assertEqual(1, cleared_alias.json()["deleted"]["sessions"])
        self.assertEqual(2, cleared_alias.json()["deleted"]["messages"])

        second_chat = client.post("/api/ai-matrix/chat", json={
            "message": "清空历史表单测试",
            "date": "2026-06-03",
        })
        self.assertEqual(200, second_chat.status_code)
        clear_form = client.post("/admin/ai-matrix/history/1/clear-form", data={
            "redirect": "/admin/ai-matrix/history?date=2026-06-03",
        }, follow_redirects=False)
        self.assertEqual(303, clear_form.status_code)
        self.assertIn("cleared_history=1", clear_form.headers["location"])
        after_clear_form = client.get("/api/admin/users/1/ai-matrix-history")
        self.assertEqual(0, after_clear_form.json()["total"])

        login_page = client.get("/login?date=2026-06-03")
        self.assertEqual(200, login_page.status_code)
        self.assertIn("本地登录", login_page.text)
        self.assertIn("local_single_user", login_page.text)

        posted_login = client.post("/login", data={
            "date": "2026-06-03",
            "username": "local-user",
            "display_name": "本地用户",
        }, follow_redirects=False)
        self.assertEqual(303, posted_login.status_code)
        self.assertIn("/verify-token", posted_login.headers["location"])

        verify_page = client.get("/verify-token?date=2026-06-03&saved=true")
        self.assertEqual(200, verify_page.status_code)
        self.assertIn("登录状态验证", verify_page.text)
        self.assertIn("登录信息已记录", verify_page.text)

        logout_api = client.post("/api/logout")
        self.assertEqual(200, logout_api.status_code)
        self.assertTrue(logout_api.json()["success"])

        logout_page = client.get("/logout?date=2026-06-03")
        self.assertEqual(200, logout_page.status_code)
        self.assertIn("本地退出", logout_page.text)

        home_page = client.get("/home?date=2026-06-03")
        self.assertEqual(200, home_page.status_code)
        self.assertIn("行情", home_page.text)

    def test_market_snapshot_api_and_page(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "行情测试",
            "account_snapshot": {
                "total_assets": 100000,
                "position_value": 1100,
                "daily_pnl": 120,
                "position_ratio": 11,
                "daily_pnl_ratio": 1.2,
            },
            "positions": [
                {
                    "symbol": "000001",
                    "name": "测试股份",
                    "quantity": 100,
                    "available_quantity": 100,
                    "cost_price": 10,
                    "current_price": 11,
                    "market_value": 1100,
                    "pnl": 100,
                    "pnl_ratio": 10,
                    "holding_type": "观察仓",
                    "pct_change": 2.5,
                },
                {
                    "symbol": "000002",
                    "name": "涨停测试",
                    "quantity": 100,
                    "available_quantity": 100,
                    "cost_price": 10,
                    "current_price": 11,
                    "market_value": 1100,
                    "pnl": 100,
                    "pnl_ratio": 10,
                    "holding_type": "观察仓",
                    "pct_change": 10,
                },
                {
                    "symbol": "000003",
                    "name": "跌停测试",
                    "quantity": 100,
                    "available_quantity": 100,
                    "cost_price": 10,
                    "current_price": 9,
                    "market_value": 900,
                    "pnl": -100,
                    "pnl_ratio": -10,
                    "holding_type": "观察仓",
                    "pct_change": -10,
                },
            ],
            "trades": [],
        })
        write_json_block(day / "output" / "40_明日操作计划.md", {
            "daily_action_plans": [{
                "symbol": "000001",
                "name": "测试股份",
                "action": "不操作",
                "trigger_condition": "等待证据闭环",
                "price_or_indicator_range": "10-11",
                "position_limit": "0",
                "base_position_protection": "保留",
                "invalidation": "证据证伪",
                "forbidden_conditions": "禁止追高",
                "evidence_gap": "",
                "priority": "P1",
                "risk_level": "low",
                "status": "waiting",
                **advice_logic(reason_category="证据不足"),
            }],
        })
        harness.ingest_day("2026-06-03", self.root, db_path)
        with harness.connect(db_path) as conn:
            for offset in range(15):
                trade_day = (datetime(2026, 5, 15) + timedelta(days=offset)).strftime("%Y-%m-%d")
                close = 10 + offset * 0.1
                conn.execute(
                    """
                    INSERT OR IGNORE INTO trading_days
                      (trading_day, market_context, emotion_state, daily_summary, review_status)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (trade_day, "range fixture", "neutral", "range fixture", "complete"),
                )
                conn.execute(
                    """
                    INSERT INTO positions
                      (trading_day, symbol, name, quantity, available_quantity, cost_price,
                       current_price, market_value, pnl, pnl_ratio, holding_type, fields_json)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        trade_day,
                        "000001",
                        "测试股份",
                        100,
                        100,
                        10,
                        close,
                        close * 100,
                        (close - 10) * 100,
                        (close / 10 - 1) * 100,
                        "观察仓",
                        json.dumps({"source": "range_fixture"}, ensure_ascii=False),
                    ),
                )

        write_strategy_mining_latest_report(self.root)
        client = TestClient(create_app(db_path, self.root))
        quotes = client.get("/api/daily-quotes?date=2026-06-03")
        self.assertEqual(200, quotes.status_code)
        self.assertEqual("000001", quotes.json()["quotes"][0]["symbol"])
        self.assertEqual(11.0, quotes.json()["quotes"][0]["last_price"])

        quote = client.get("/api/quote?date=2026-06-03&symbol=000001")
        self.assertEqual(200, quote.status_code)
        self.assertEqual("测试股份", quote.json()["quote"]["name"])
        self.assertEqual("观察仓", quote.json()["snapshot"]["position"]["holding_type"])

        quote_compat = client.get("/quote?date=2026-06-03&code=000001")
        self.assertEqual(200, quote_compat.status_code)
        self.assertEqual("000001", quote_compat.json()["code"])
        self.assertEqual(11.0, quote_compat.json()["price"])
        self.assertIn("bid", quote_compat.json()["bid_ask"])
        self.assertEqual(5, len(quote_compat.json()["bid_ask"]["bid"]))
        self.assertIn("兼容展示", quote_compat.json()["bid_ask"]["boundary"])

        index_changes = client.get("/api/index-changes?date=2026-06-03")
        self.assertEqual(200, index_changes.status_code)
        self.assertEqual("组合快照", index_changes.json()[0]["name"])
        index_changes_detail = client.get("/api/index-changes?date=2026-06-03&format=object")
        self.assertEqual(200, index_changes_detail.status_code)
        self.assertEqual("组合快照", index_changes_detail.json()["items"][0]["name"])

        regime = client.get("/api/market-regime?date=2026-06-03")
        self.assertEqual(200, regime.status_code)
        self.assertIn("score", regime.json())
        self.assertIn(regime.json()["regime"]["key"], {"main_uptrend_confirmed", "bull_watch", "bear_defense", "range"})
        self.assertIn("confirmations", regime.json()["main_uptrend"])
        self.assertIn("市场状态雷达", regime.json()["boundary"])

        limit_distribution = client.get("/api/limit-move-distribution?date=2026-06-03")
        self.assertEqual(200, limit_distribution.status_code)
        self.assertEqual(1, limit_distribution.json()["limit_up_count"])
        self.assertEqual(1, limit_distribution.json()["limit_down_count"])
        self.assertEqual(3, limit_distribution.json()["sample_count"])
        self.assertIn("涨跌停板分布", limit_distribution.json()["boundary"])

        market_home = client.get(
            "/api/market-home?date=2026-06-03&q=测试&quote_sort=pct_change&quote_order=desc&quote_page_size=2&theme_sort=pct_change"
        )
        self.assertEqual(200, market_home.status_code)
        self.assertIn("quote_table", market_home.json())
        self.assertIn("theme_table", market_home.json())
        self.assertIn("sentiment_cards", market_home.json())
        self.assertIn("main_uptrend_stages", market_home.json())
        self.assertIn("risk_flags", market_home.json())
        self.assertIn("next_day_mapping", market_home.json())
        self.assertIn("strategy_mining", market_home.json())
        self.assertIn("quote_depth_sample", market_home.json())
        self.assertEqual(2, market_home.json()["quote_table"]["page_size"])
        self.assertTrue(any(item["key"] == "main_uptrend" for item in market_home.json()["sentiment_cards"]))
        self.assertTrue(any(item["key"] == "stage_5_trade_gate" for item in market_home.json()["main_uptrend_stages"]))
        self.assertIn("美股只作为次日 A 股映射观察", market_home.json()["next_day_mapping"]["rule"])
        self.assertEqual(1, market_home.json()["strategy_mining"]["total"])
        self.assertEqual("002185", market_home.json()["strategy_mining"]["items"][0]["symbol"])
        self.assertFalse(market_home.json()["strategy_mining"]["items"][0]["direct_order_eligible"])
        self.assertIn("交易前检查", market_home.json()["strategy_mining"]["boundary"])
        self.assertIn("live_universe_audit", market_home.json())
        self.assertIn("/api/market-home/live-universe-audit", market_home.json()["live_universe_audit"]["api"])
        self.assertIn("/api/market-home/quote-depth-sample", market_home.json()["api_hints"])
        self.assertIn("/api/market-home/live-stream", market_home.json()["api_hints"])
        self.assertIn("readable_summary", market_home.json()["live_universe_audit"])
        self.assertIn("不生成交易许可", market_home.json()["live_universe_audit"]["readable_summary"]["trade_permission_label"])
        self.assertFalse(market_home.json()["live_universe_audit"]["trade_permission"])
        self.assertEqual(2, market_home.json()["quote_depth_sample"]["summary"]["sample_count"])
        self.assertEqual(2, market_home.json()["quote_depth_sample"]["summary"]["compatible_depth"])
        self.assertEqual("兼容近似", market_home.json()["quote_depth_sample"]["readable_summary"]["state_label"])
        self.assertFalse(market_home.json()["quote_depth_sample"]["trade_permission"])

        market_depth = client.get(
            "/api/market-home/quote-depth-sample?date=2026-06-03&q=测试&quote_page_size=2"
        )
        self.assertEqual(200, market_depth.status_code)
        self.assertEqual(["000002", "000001"], market_depth.json()["requested_symbols"])
        self.assertEqual(market_depth.json()["items"], market_depth.json()["data"])
        self.assertEqual(2, market_depth.json()["summary"]["sample_count"])
        self.assertEqual(2, market_depth.json()["summary"]["compatible_depth"])
        self.assertEqual("compatible_for_observation", market_depth.json()["summary"]["sample_state"])
        self.assertEqual("兼容近似", market_depth.json()["readable_summary"]["state_label"])
        self.assertEqual("不生成交易许可", market_depth.json()["readable_summary"]["trade_permission_label"])
        self.assertEqual("兼容近似", market_depth.json()["items"][0]["depth_state_label"])
        self.assertFalse(market_depth.json()["items"][0]["trade_permission"])
        self.assertFalse(market_depth.json()["can_execute"])
        self.assertIn("不是逐笔盘口", market_depth.json()["boundary"])

        market_stream_json = client.get(
            "/api/market-home/live-stream?date=2026-06-03&format=json&include_consensus=false&include_audit=false"
        )
        self.assertEqual(200, market_stream_json.status_code)
        self.assertEqual("completed", market_stream_json.json()["status"])
        self.assertEqual(["meta", "snapshot", "quote_consensus", "audit", "done"], market_stream_json.json()["stream_protocol"]["event_names"])
        self.assertEqual(["meta", "snapshot", "quote_consensus", "audit"], [item["event"] for item in market_stream_json.json()["events"]])
        self.assertFalse(market_stream_json.json()["result"]["trade_permission"])
        self.assertFalse(market_stream_json.json()["result"]["can_execute"])
        self.assertIn("不是逐笔盘口", market_stream_json.json()["boundary"])
        self.assertIn("pre-trade-check", market_stream_json.json()["boundary"])
        market_stream_increment = client.get(
            "/api/market-home/live-stream?date=2026-06-03&format=json&include_consensus=false&include_audit=false&last_event_id=2"
        )
        self.assertEqual(["quote_consensus", "audit"], [item["event"] for item in market_stream_increment.json()["events"]])
        market_stream_sse = client.get(
            "/api/market-home/live-stream?date=2026-06-03&include_consensus=false&include_audit=false"
        )
        self.assertEqual(200, market_stream_sse.status_code)
        self.assertTrue(market_stream_sse.headers["content-type"].startswith("text/event-stream"))
        self.assertIn("event: meta", market_stream_sse.text)
        self.assertIn("event: snapshot", market_stream_sse.text)
        self.assertIn("event: quote_consensus", market_stream_sse.text)
        self.assertIn("event: audit", market_stream_sse.text)
        self.assertIn("event: done", market_stream_sse.text)
        self.assertIn("trade_permission", market_stream_sse.text)

        live_quote_time = strategy_miner.now_text()
        live_market_rows = [
            {
                "symbol": "000001",
                "name": "测试股份",
                "price": 11.0,
                "pct_change": 2.5,
                "amount": 12000000,
                "turnover_rate": 2.2,
                "industry": "测试行业",
                "provider": "eastmoney_delay_clist",
                "quote_time": live_quote_time,
            },
            {
                "symbol": "000002",
                "name": "样本股份",
                "price": 20.0,
                "pct_change": 1.2,
                "amount": 18000000,
                "turnover_rate": 3.1,
                "industry": "测试行业",
                "provider": "eastmoney_delay_clist",
                "quote_time": live_quote_time,
            },
        ]
        live_market_status = {
            "provider": "eastmoney_delay_clist",
            "data_quality": "delayed",
            "quote_count": 2,
            "total": 2,
            "coverage_ratio": 1.0,
            "latest_quote_time": live_quote_time,
            "host_tiers": ["delayed"],
            "errors": [],
            "fetched_at": live_quote_time,
            "universe": "mainboard",
            "sort": "amount",
        }

        def fake_live_independent_quotes(symbols):
            self.assertEqual(["000001", "000002"], symbols)
            return {
                "sina_quote": {
                    "000001": {"price": 11.01, "quote_time": live_quote_time, "provider": "sina_quote"},
                    "000002": {"price": 20.01, "quote_time": live_quote_time, "provider": "sina_quote"},
                },
                "tencent_quote": {
                    "000001": {"price": 11.02, "quote_time": live_quote_time, "provider": "tencent_quote"},
                    "000002": {"price": 20.02, "quote_time": live_quote_time, "provider": "tencent_quote"},
                },
            }, {"providers": [{"provider": "sina_quote"}, {"provider": "tencent_quote"}], "provider_count": 2, "errors": []}

        with patch("tools.a_stock_strategy_miner.fetch_eastmoney_market_snapshot", return_value=(live_market_rows, live_market_status)), \
             patch("tools.a_stock_strategy_miner.fetch_independent_quotes", side_effect=fake_live_independent_quotes):
            live_audit = client.get("/api/market-home/live-universe-audit?date=2026-06-03&page_size=2&max_pages=1&audit_sample=2")
        self.assertEqual(200, live_audit.status_code)
        self.assertEqual("eastmoney_universe_plus_independent_quote_consensus", live_audit.json()["source"])
        self.assertIn(live_audit.json()["summary"]["state"], {"live", "validated_stale", "close"})
        self.assertIn(live_audit.json()["summary"]["state_label"], {"盘中实时共识", "共识较旧", "收盘共识"})
        self.assertEqual(2, live_audit.json()["summary"]["audit_sample"])
        self.assertEqual(2, live_audit.json()["summary"]["refreshed_count"])
        self.assertEqual(0, live_audit.json()["summary"]["mismatch_count"])
        self.assertEqual(live_audit.json()["items"], live_audit.json()["data"])
        self.assertEqual("已验证", live_audit.json()["items"][0]["audit_status_label"])
        self.assertIn("readable_summary", live_audit.json())
        self.assertIn("截面", live_audit.json()["readable_summary"]["conclusion"])
        self.assertEqual("不生成交易许可", live_audit.json()["readable_summary"]["trade_permission_label"])
        self.assertFalse(live_audit.json()["items"][0]["trade_permission"])
        self.assertFalse(live_audit.json()["trade_permission"])
        self.assertFalse(live_audit.json()["can_execute"])
        self.assertIn("不是交易许可", live_audit.json()["boundary"])

        market_page = client.get("/market?date=2026-06-03")
        self.assertEqual(200, market_page.status_code)
        self.assertIn("页面轮询观察", market_page.text)
        self.assertIn("默认关闭，需手动开启", market_page.text)
        self.assertIn("开启轮询", market_page.text)
        self.assertIn("推送观察", market_page.text)
        self.assertIn("开启本地推送", market_page.text)
        self.assertIn("开启含独立报价", market_page.text)
        self.assertIn("推送 API", market_page.text)
        self.assertIn("EventSource 兼容层", market_page.text)
        self.assertIn('data-market-live-stream="disabled"', market_page.text)
        self.assertIn("不是逐笔盘口推送", market_page.text)
        self.assertIn("不生成交易许可", market_page.text)
        self.assertIn('data-market-auto-refresh="disabled"', market_page.text)
        self.assertIn("全市场实时截面审计", market_page.text)
        self.assertIn("市场盘口/报价深度抽样", market_page.text)
        self.assertIn("盘口抽样 API", market_page.text)
        self.assertIn("查看盘口 API", market_page.text)
        self.assertIn("兼容近似", market_page.text)
        self.assertIn("买卖价差", market_page.text)
        self.assertIn("刷新截面审计", market_page.text)
        self.assertIn("API 明细", market_page.text)
        self.assertIn("不生成交易许可", market_page.text)
        self.assertIn("尚未审计", market_page.text)
        self.assertNotIn("not_requested", market_page.text)
        self.assertNotIn("snapshot_approx", market_page.text)
        with patch("tools.a_stock_strategy_miner.fetch_eastmoney_market_snapshot", return_value=(live_market_rows, live_market_status)), \
             patch("tools.a_stock_strategy_miner.fetch_independent_quotes", side_effect=fake_live_independent_quotes):
            market_live_page = client.get("/market?date=2026-06-03&live_audit=true&live_external=true&live_page_size=2&live_max_pages=1&live_audit_sample=2")
        self.assertEqual(200, market_live_page.status_code)
        self.assertIn("抽样核验", market_live_page.text)
        self.assertIn("结果边界", market_live_page.text)
        self.assertIn("不是逐笔、盘口或买卖许可", market_live_page.text)
        self.assertNotIn("live_quarantined", market_live_page.text)
        self.assertNotIn("route_limited", market_live_page.text)

        market_stream_page = client.get("/market?date=2026-06-03&stream=true&stream_external=false")
        self.assertEqual(200, market_stream_page.status_code)
        self.assertIn("推送连接中", market_stream_page.text)
        self.assertIn("关闭推送", market_stream_page.text)
        self.assertIn('data-market-live-stream="enabled"', market_stream_page.text)
        self.assertIn("data-stream-url=", market_stream_page.text)
        self.assertIn("market-home/live-stream", market_stream_page.text)
        self.assertIn("不是逐笔盘口推送", market_stream_page.text)
        self.assertIn("仍必须经过建仓卡和 pre-trade-check", market_stream_page.text)

        with patch("tools.a_stock_strategy_miner.fetch_eastmoney_market_snapshot", return_value=(live_market_rows, live_market_status)):
            market_polling_page = client.get(
                "/market?date=2026-06-03&auto_refresh=true&refresh_seconds=45"
                "&quote_external=false&live_external=false&live_page_size=2&live_max_pages=1&live_audit_sample=2"
            )
        self.assertEqual(200, market_polling_page.status_code)
        self.assertIn("轮询开启", market_polling_page.text)
        self.assertIn("行情共识 + 截面审计", market_polling_page.text)
        self.assertIn("45 秒", market_polling_page.text)
        self.assertIn("关闭轮询", market_polling_page.text)
        self.assertIn("仍必须经过建仓卡和 pre-trade-check", market_polling_page.text)
        self.assertIn('data-market-auto-refresh="enabled"', market_polling_page.text)
        self.assertIn('data-refresh-seconds="45"', market_polling_page.text)
        self.assertIn("不是逐笔盘口推送", market_polling_page.text)
        self.assertNotIn("validated / weak / missing / mismatch", market_polling_page.text)

        realtime_post = client.post("/api/theme-heat/realtime-quotes", json={
            "date": "2026-06-03",
            "symbols": ["000001"],
        })
        self.assertEqual(200, realtime_post.status_code)
        self.assertEqual(["000001"], realtime_post.json()["requested_symbols"])
        self.assertEqual(1, realtime_post.json()["quote_count"])
        self.assertIn("realtime-quotes", realtime_post.json()["boundary"])
        self.assertIn("交易许可", realtime_post.json()["boundary"])

        independent_quotes = {
            "sina_quote": {"000001": {
                "price": 11.04,
                "prev_close": 10.0,
                "high": 11.2,
                "low": 10.8,
                "amount": 12000000,
                "quote_time": "2026-06-03 15:00:05",
            }},
            "tencent_quote": {"000001": {
                "price": 11.06,
                "prev_close": 10.0,
                "high": 11.22,
                "low": 10.82,
                "amount": 12100000,
                "turnover_rate": 2.3,
                "quote_time": "2026-06-03 15:00:08",
            }},
        }
        independent_status = {
            "providers": [
                {"provider": "sina_quote", "quote_count": 1, "errors": []},
                {"provider": "tencent_quote", "quote_count": 1, "errors": []},
            ],
            "provider_count": 2,
            "errors": [],
        }
        with patch("tools.a_stock_strategy_miner.fetch_independent_quotes", return_value=(independent_quotes, independent_status)):
            quote_consensus = client.get("/api/realtime-quote-consensus?date=2026-06-03&symbol=000001")
        self.assertEqual(200, quote_consensus.status_code)
        self.assertEqual(["000001"], quote_consensus.json()["requested_symbols"])
        self.assertEqual(1, quote_consensus.json()["quote_count"])
        self.assertEqual("validated", quote_consensus.json()["items"][0]["status"])
        self.assertEqual(11.0, quote_consensus.json()["items"][0]["local_price"])
        self.assertEqual(11.05, quote_consensus.json()["items"][0]["consensus_price"])
        self.assertFalse(quote_consensus.json()["items"][0]["trade_permission"])
        self.assertFalse(quote_consensus.json()["can_execute"])
        self.assertIn("不是交易许可", quote_consensus.json()["boundary"])

        quote_consensus_disabled = client.get("/quote-consensus?date=2026-06-03&code=000001&external=false")
        self.assertEqual(200, quote_consensus_disabled.status_code)
        self.assertEqual("local_snapshot_only", quote_consensus_disabled.json()["source"])
        self.assertEqual("missing", quote_consensus_disabled.json()["items"][0]["status"])
        self.assertFalse(quote_consensus_disabled.json()["items"][0]["trade_permission"])

        with patch("tools.a_stock_strategy_miner.fetch_independent_quotes", return_value=(independent_quotes, independent_status)):
            realtime_with_consensus = client.post("/api/theme-heat/realtime-quotes", json={
                "date": "2026-06-03",
                "symbols": ["000001"],
                "include_consensus": True,
            })
        self.assertEqual(200, realtime_with_consensus.status_code)
        self.assertIn("quote_consensus", realtime_with_consensus.json())
        self.assertEqual(1, realtime_with_consensus.json()["quote_consensus"]["summary"]["validated"])
        self.assertFalse(realtime_with_consensus.json()["quote_consensus"]["trade_permission"])

        with patch("tools.a_stock_strategy_miner.fetch_independent_quotes", return_value=(independent_quotes, independent_status)):
            market_consensus_page = client.get("/market?date=2026-06-03&q=测试&quote_consensus=true")
        self.assertEqual(200, market_consensus_page.status_code)
        self.assertIn("已验证", market_consensus_page.text)
        self.assertIn("共识价", market_consensus_page.text)
        self.assertIn("不是交易许可", market_consensus_page.text)

        kline = client.get("/api/tdx-kline?symbol=000001")
        self.assertEqual(200, kline.status_code)
        self.assertIsInstance(kline.json(), list)
        self.assertEqual(11.0, kline.json()[-1]["close"])
        kline_limited = client.get("/api/tdx-kline?code=000001&count=1")
        self.assertEqual(200, kline_limited.status_code)
        self.assertEqual(1, len(kline_limited.json()))
        self.assertEqual(11.0, kline_limited.json()[0]["close"])
        kline_object = client.get("/api/tdx-kline?symbol=000001&format=object")
        self.assertEqual(200, kline_object.status_code)
        self.assertEqual(11.0, kline_object.json()["points"][-1]["close"])

        quote_depth = client.get("/api/quote-depth?date=2026-06-03&symbol=000001&minute_limit=30")
        self.assertEqual(200, quote_depth.status_code)
        self.assertEqual("000001", quote_depth.json()["symbol"])
        self.assertEqual(11.0, quote_depth.json()["price"])
        self.assertEqual("兼容近似", quote_depth.json()["depth_quality"]["state_label"])
        self.assertEqual(5, quote_depth.json()["depth_quality"]["bid_count"])
        self.assertEqual(5, quote_depth.json()["depth_quality"]["ask_count"])
        self.assertAlmostEqual(10.99, quote_depth.json()["best_bid"])
        self.assertAlmostEqual(11.01, quote_depth.json()["best_ask"])
        self.assertAlmostEqual(0.02, quote_depth.json()["spread"])
        self.assertFalse(quote_depth.json()["trade_permission"])
        self.assertFalse(quote_depth.json()["can_execute"])
        self.assertEqual("observation_only", quote_depth.json()["action_permission"])
        self.assertIn("不是逐笔成交", quote_depth.json()["boundary"])
        self.assertIn("pre-trade-check", quote_depth.json()["next_gate"])

        chart_api = client.get("/api/stock-chart?date=2026-06-03&symbol=000001&limit=30")
        self.assertEqual(200, chart_api.status_code)
        self.assertEqual("000001", chart_api.json()["symbol"])
        self.assertEqual(16, chart_api.json()["metrics"]["sample_points"])
        self.assertIn("price_chart", chart_api.json())
        self.assertTrue(any(
            item.startswith("/api/stock-chart/live-kline-audit?symbol=000001")
            for item in chart_api.json()["api_hints"]
        ))
        self.assertIn("/api/quote-depth?symbol=000001", chart_api.json()["api_hints"])
        self.assertEqual(240, chart_api.json()["minute"]["count"])
        self.assertEqual("本地分时兼容", chart_api.json()["minute"]["source_label"])
        self.assertIn("bid_ask", chart_api.json()["quote_compat"])
        self.assertIn("quote_depth", chart_api.json())
        self.assertEqual("兼容近似", chart_api.json()["quote_depth"]["depth_quality"]["state_label"])
        self.assertFalse(chart_api.json()["quote_depth"]["trade_permission"])
        self.assertIn("data_health", chart_api.json())
        self.assertEqual("本地兼容", chart_api.json()["data_health"]["state_label"])
        self.assertIn("盘口近似", chart_api.json()["data_health"]["conclusion"])
        self.assertEqual("本地行情快照", chart_api.json()["data_health"]["metrics"][0]["note"])
        self.assertEqual("本地分时兼容", chart_api.json()["data_health"]["source_checks"][1]["value"])
        self.assertEqual("不生成交易许可", chart_api.json()["data_health"]["trade_permission_label"])
        self.assertIn("forward_returns", chart_api.json())
        self.assertEqual("T+1", chart_api.json()["forward_returns"]["rows"][0]["label"])
        self.assertIn("本地 close 快照", chart_api.json()["boundary"])

        fake_live_klines = [
            {"date": "2026-06-02", "open": 10.0, "high": 10.8, "low": 9.9, "close": 10.5, "volume_hands": 1000, "amount": 1000000},
            {"date": "2026-06-03", "open": 10.6, "high": 11.2, "low": 10.5, "close": 11.0, "volume_hands": 1200, "amount": 1320000},
        ]
        fake_live_meta = {
            "provider": "eastmoney_kline",
            "quote_merged": False,
            "quote_kline_validation": {
                "status": "validated",
                "quote_date": "2026-06-03",
                "kline_date": "2026-06-03",
                "quote_price": 11.0,
                "kline_close": 11.0,
                "diff_pct": 0.0,
            },
        }
        with patch("tools.a_stock_strategy_miner.fetch_strategy_klines", return_value=(fake_live_klines, fake_live_meta)):
            live_kline_audit = client.get("/api/stock-chart/live-kline-audit?date=2026-06-03&symbol=000001&days=2&autype=qfq")
        self.assertEqual(200, live_kline_audit.status_code)
        self.assertEqual("000001", live_kline_audit.json()["symbol"])
        self.assertEqual("validated", live_kline_audit.json()["audit_state"])
        self.assertEqual("eastmoney_kline", live_kline_audit.json()["source"])
        self.assertEqual(2, live_kline_audit.json()["point_count"])
        self.assertEqual(11.0, live_kline_audit.json()["latest_point"]["close"])
        self.assertFalse(live_kline_audit.json()["trade_permission"])
        self.assertFalse(live_kline_audit.json()["can_execute"])
        self.assertEqual("observation_only", live_kline_audit.json()["action_permission"])
        self.assertIn("不是交易许可", live_kline_audit.json()["boundary"])

        live_kline_post = client.post("/api/stock-chart/live-kline-audit", json={"symbol": ["000001"], "date": "2026-06-03", "external": False})
        self.assertEqual(200, live_kline_post.status_code)
        self.assertEqual("route_limited", live_kline_post.json()["audit_state"])
        self.assertFalse(live_kline_post.json()["trade_permission"])

        with patch("tools.a_stock_strategy_miner.fetch_strategy_klines", return_value=(fake_live_klines, fake_live_meta)), \
             patch("tools.a_stock_strategy_miner.fetch_independent_quotes", return_value=(independent_quotes, independent_status)):
            stock_stream_json = client.get("/api/stock-chart/live-stream?date=2026-06-03&symbol=000001&external=true&format=json&kline_days=2")
        self.assertEqual(200, stock_stream_json.status_code)
        self.assertEqual("000001", stock_stream_json.json()["symbol"])
        self.assertEqual(["meta", "snapshot", "quote_consensus", "kline_audit", "forward_returns", "done"], stock_stream_json.json()["stream_protocol"]["event_names"])
        self.assertEqual(["meta", "snapshot", "quote_consensus", "kline_audit", "forward_returns"], [
            item["event"] for item in stock_stream_json.json()["events"]
        ])
        self.assertEqual("000001", stock_stream_json.json()["result"]["snapshot"]["symbol"])
        self.assertEqual(1, stock_stream_json.json()["result"]["quote_consensus"]["validated"])
        self.assertEqual("validated", stock_stream_json.json()["result"]["kline_audit"]["audit_state"])
        self.assertFalse(stock_stream_json.json()["result"]["trade_permission"])
        self.assertFalse(stock_stream_json.json()["result"]["can_execute"])
        self.assertIn("pre-trade-check", stock_stream_json.json()["boundary"])

        with patch("tools.a_stock_strategy_miner.fetch_strategy_klines", return_value=(fake_live_klines, fake_live_meta)), \
             patch("tools.a_stock_strategy_miner.fetch_independent_quotes", return_value=(independent_quotes, independent_status)):
            stock_stream_increment = client.get("/api/stock-chart/live-stream?date=2026-06-03&symbol=000001&external=true&format=json&kline_days=2&last_event_id=3")
        self.assertEqual(200, stock_stream_increment.status_code)
        self.assertEqual(["kline_audit", "forward_returns"], [
            item["event"] for item in stock_stream_increment.json()["events"]
        ])

        stock_stream_sse = client.get("/api/stock-chart/live-stream?date=2026-06-03&symbol=000001&external=false&include_kline_audit=false")
        self.assertEqual(200, stock_stream_sse.status_code)
        self.assertIn("event: quote_consensus", stock_stream_sse.text)
        self.assertIn("event: kline_audit", stock_stream_sse.text)
        self.assertIn("event: done", stock_stream_sse.text)
        self.assertIn("不生成交易许可", stock_stream_sse.text)

        minute_snapshot = client.get("/stock-snapshot?code=000001&include_minute=true&minute_limit=30&end=2026-06-03")
        self.assertEqual(200, minute_snapshot.status_code)
        self.assertEqual("000001", minute_snapshot.json()["symbol"])
        self.assertEqual(30, minute_snapshot.json()["minute_count"])
        self.assertEqual(30, len(minute_snapshot.json()["minute_rows"]))
        self.assertIn("local_minute_compat", minute_snapshot.json()["minute_rows"][0]["source"])
        self.assertIn("1分钟K", minute_snapshot.json()["minute_boundary"])

        ranged_chart = client.get("/api/stock-chart?date=2026-06-03&symbol=000001&start=2026-05-20&end=2026-06-03&limit=10&autype=hfq")
        self.assertEqual(200, ranged_chart.status_code)
        self.assertEqual("hfq", ranged_chart.json()["range"]["autype"])
        self.assertEqual(11, ranged_chart.json()["range"]["filtered_points"])
        self.assertEqual(10, ranged_chart.json()["range"]["displayed_points"])
        self.assertTrue(ranged_chart.json()["range"]["can_load_more"])
        self.assertIn("compat", ranged_chart.json()["range"]["autype_status"])

        search = client.get("/api/stock-search?date=2026-06-03&q=测试")
        self.assertEqual(200, search.status_code)
        self.assertEqual("000001", search.json()["items"][0]["symbol"])
        self.assertIn("daily_quotes", search.json()["items"][0]["sources"])
        stock_meta = client.get("/api/stock-meta?code=000001")
        self.assertEqual(200, stock_meta.status_code)
        self.assertEqual("000001", stock_meta.json()["symbol"])

        hq_history = client.get("/API/StockHistoryDay?symbol=000001&start=2026-06-01&end=2026-06-03")
        self.assertEqual(200, hq_history.status_code)
        self.assertEqual(0, hq_history.json()["code"])
        self.assertEqual(11.0, hq_history.json()["stock"][0]["stockday"][0]["close"])
        self.assertIn("trade_boundary", hq_history.json())

        hq_history_post = client.post("/api/StockHistoryDay", json={"symbol": ["000001"]})
        self.assertEqual(200, hq_history_post.status_code)
        self.assertEqual("000001", hq_history_post.json()["symbol"])

        hq_kline2 = client.get("/API/KLine2?symbol=000001&count=2")
        self.assertEqual(200, hq_kline2.status_code)
        self.assertEqual(0, hq_kline2.json()["code"])
        self.assertEqual(2, len(hq_kline2.json()["data"]))
        self.assertEqual(11.0, hq_kline2.json()["data"][-1][5])
        self.assertIn("trade_boundary", hq_kline2.json())
        hq_kline2_post = client.post("/api/KLine2", json={"symbol": ["000001"], "count": 1})
        self.assertEqual(200, hq_kline2_post.status_code)
        self.assertEqual(1, len(hq_kline2_post.json()["data"]))

        hq_kline3 = client.get("/API/KLine3?symbol=000001&date=2026-06-03&count=30")
        self.assertEqual(200, hq_kline3.status_code)
        self.assertEqual(30, len(hq_kline3.json()["data"]))
        self.assertEqual(930, hq_kline3.json()["data"][0][8])
        self.assertIn("trade_boundary", hq_kline3.json())

        hq_stock = client.post("/api/Stock", json={"symbol": ["000001"], "date": "2026-06-03", "count": 30})
        self.assertEqual(200, hq_stock.status_code)
        self.assertEqual("000001", hq_stock.json()["stock"][0]["symbol"])
        self.assertEqual(11.0, hq_stock.json()["stock"][0]["price"])
        self.assertEqual(30, len(hq_stock.json()["stock"][0]["minute"]))
        self.assertIn("trade_boundary", hq_stock.json())

        hq_minute = client.get("/API/StockMinuteData?symbol=000001&date=2026-06-03&count=30")
        self.assertEqual(200, hq_minute.status_code)
        self.assertEqual(30, len(hq_minute.json()["minute"]["time"]))
        self.assertEqual(30, len(hq_minute.json()["data"]))
        self.assertEqual(11.0, hq_minute.json()["day"]["close"])
        self.assertIn("trade_boundary", hq_minute.json())

        page = client.get("/market?date=2026-06-03")
        self.assertEqual(200, page.status_code)
        self.assertIn("行情快照", page.text)
        self.assertIn("市场首页总控", page.text)
        self.assertIn("主升浪阶段", page.text)
        self.assertIn("风险", page.text)
        self.assertIn("美股次日映射", page.text)
        self.assertIn("展示列", page.text)
        self.assertIn("市场状态雷达", page.text)
        self.assertIn("主升浪状态", page.text)
        self.assertIn("仓位节奏", page.text)
        self.assertIn("涨跌停板分布对比", page.text)
        self.assertIn("涨停测试", page.text)
        self.assertIn("测试股份", page.text)
        self.assertIn("行情共识", page.text)
        self.assertIn("未刷新", page.text)
        self.assertIn("策略挖掘候选", page.text)
        self.assertIn("华天科技", page.text)
        self.assertIn("交易前检查", page.text)
        self.assertNotIn("trade_grade_research_candidate", page.text)
        self.assertIn("/stock-chart?symbol=000001", page.text)

        filtered_home = client.get("/home?date=2026-06-03&q=测试&quote_sort=pct_change&quote_order=desc&quote_page_size=2")
        self.assertEqual(200, filtered_home.status_code)
        self.assertIn("市场首页总控", filtered_home.text)
        self.assertIn("测试股份", filtered_home.text)

        chart_page = client.get("/stock-chart?date=2026-06-03&symbol=000001&q=测试&start=2026-05-20&end=2026-06-03&limit=10&autype=none")
        self.assertEqual(200, chart_page.status_code)
        self.assertIn("股票图表", chart_page.text)
        self.assertIn("测试股份", chart_page.text)
        self.assertIn("搜索候选", chart_page.text)
        self.assertIn("加自选", chart_page.text)
        self.assertIn("近半年", chart_page.text)
        self.assertIn("近一年", chart_page.text)
        self.assertIn("不复权(none)", chart_page.text)
        self.assertIn("加载更多历史", chart_page.text)
        self.assertIn("本地快照", chart_page.text)
        self.assertIn("分时兼容", chart_page.text)
        self.assertIn("买卖盘兼容", chart_page.text)
        self.assertIn("盘口/报价深度观察", chart_page.text)
        self.assertIn("卖盘近似", chart_page.text)
        self.assertIn("买盘近似", chart_page.text)
        self.assertIn("深度 API", chart_page.text)
        self.assertIn("行情数据健康", chart_page.text)
        self.assertIn("本地兼容", chart_page.text)
        self.assertIn("兼容近似", chart_page.text)
        self.assertIn("盘口近似", chart_page.text)
        self.assertIn("不生成交易许可", chart_page.text)
        self.assertIn("不是逐笔成交", chart_page.text)
        self.assertIn("个股推送观察", chart_page.text)
        self.assertIn("开启本地推送", chart_page.text)
        self.assertIn("开启含独立报价", chart_page.text)
        self.assertIn("推送 API", chart_page.text)
        self.assertIn('data-stock-chart-live-stream="disabled"', chart_page.text)
        self.assertIn("本地行情快照", chart_page.text)
        self.assertIn("本地分时兼容", chart_page.text)
        self.assertIn("行情共识", chart_page.text)
        self.assertIn("尚未刷新独立行情共识", chart_page.text)
        self.assertIn("真实K线审计", chart_page.text)
        self.assertIn("尚未拉取外部日K", chart_page.text)
        self.assertIn("刷新真实K线审计", chart_page.text)
        self.assertIn("1分钟K近似", chart_page.text)
        self.assertIn("/stock-snapshot?code=000001", chart_page.text)
        self.assertIn("/quote?code=000001", chart_page.text)
        self.assertIn("/api/quote-depth?date=2026-06-03&amp;symbol=000001", chart_page.text)
        self.assertIn("/api/stock-chart/live-kline-audit?symbol=000001", chart_page.text)
        self.assertIn("/api/stock-chart/live-stream?symbol=000001", chart_page.text)
        self.assertIn("复权选项先作为 aiwuchuan/HQChart 兼容参数", chart_page.text)
        self.assertIn("K线观察", chart_page.text)
        self.assertIn("MA5", chart_page.text)
        self.assertIn("人气排名", chart_page.text)
        self.assertIn("前向收益复盘", chart_page.text)
        self.assertIn("T+1", chart_page.text)
        self.assertIn("/api/qf/forward-returns?symbol=000001", chart_page.text)
        self.assertNotIn("local_quote_compat", chart_page.text)
        self.assertNotIn("local_minute_compat", chart_page.text)
        self.assertNotIn("compat_passthrough", chart_page.text)
        self.assertNotIn("snapshot_approx", chart_page.text)
        self.assertNotIn(">available<", chart_page.text)
        self.assertNotIn(">no_data<", chart_page.text)

        with patch("tools.a_stock_strategy_miner.fetch_strategy_klines", return_value=(fake_live_klines, fake_live_meta)), \
             patch("tools.a_stock_strategy_miner.fetch_independent_quotes", return_value=(independent_quotes, independent_status)):
            stock_stream_page = client.get("/stock-chart?date=2026-06-03&symbol=000001&stream=true&stream_external=true&stream_kline_days=2")
        self.assertEqual(200, stock_stream_page.status_code)
        self.assertIn('data-stock-chart-live-stream="enabled"', stock_stream_page.text)
        self.assertIn("推送完成", stock_stream_page.text)
        self.assertIn("服务端预载", stock_stream_page.text)
        self.assertIn("stock-chart/live-stream", stock_stream_page.text)
        self.assertIn("前向复盘", stock_stream_page.text)
        self.assertIn("不生成交易许可", stock_stream_page.text)
        self.assertIn("pre-trade-check", stock_stream_page.text)

        independent_quotes = {
            "sina_quote": {"000001": {"price": 11.04, "prev_close": 10.0, "quote_time": "2026-06-03 15:00:05"}},
            "tencent_quote": {"000001": {"price": 11.06, "prev_close": 10.0, "quote_time": "2026-06-03 15:00:08"}},
        }
        independent_status = {"providers": [], "provider_count": 2, "errors": []}
        with patch("tools.a_stock_strategy_miner.fetch_independent_quotes", return_value=(independent_quotes, independent_status)):
            chart_consensus_page = client.get("/stock-chart?date=2026-06-03&symbol=000001&quote_consensus=true")
        self.assertEqual(200, chart_consensus_page.status_code)
        self.assertIn("已验证", chart_consensus_page.text)
        self.assertIn("共识价", chart_consensus_page.text)
        self.assertIn("本地行情快照", chart_consensus_page.text)
        self.assertIn("只做触发校验", chart_consensus_page.text)
        self.assertNotIn("local_quote_compat", chart_consensus_page.text)

        with patch("tools.a_stock_strategy_miner.fetch_strategy_klines", return_value=(fake_live_klines, fake_live_meta)):
            live_kline_page = client.get("/stock-chart?date=2026-06-03&symbol=000001&live_kline_audit=true")
        self.assertEqual(200, live_kline_page.status_code)
        self.assertIn("K线与行情同日一致", live_kline_page.text)
        self.assertIn("K线已审计", live_kline_page.text)
        self.assertIn("外部K线与本地行情同日一致", live_kline_page.text)
        self.assertIn("审计 API", live_kline_page.text)
        self.assertIn("不生成交易许可", live_kline_page.text)

        add_watch = client.post("/watchlist/add", data={
            "date": "2026-06-03",
            "symbol": "000001",
            "name": "测试股份",
            "group": "默认观察",
            "source": "stock_chart_search",
            "watch_status": "needs_research",
            "evidence_state": "unverified",
            "thesis": "从股票图表搜索加入观察；仍需补公司/行业证据。",
        }, follow_redirects=False)
        self.assertEqual(303, add_watch.status_code)
        self.assertIn("/watchlist", add_watch.headers["location"])
        watchlist = client.get("/api/watchlist?group=默认观察")
        self.assertEqual(200, watchlist.status_code)
        self.assertEqual("stock_chart_search", watchlist.json()["items"][0]["source"])

        inline_watchlist = client.get("/watchlist?group=默认观察&date=2026-06-03&chart_symbol=000001&chart_limit=10&chart_autype=hfq")
        self.assertEqual(200, inline_watchlist.status_code)
        self.assertIn("自选日线", inline_watchlist.text)
        self.assertIn("后复权(hfq)", inline_watchlist.text)
        self.assertIn("加载更多历史", inline_watchlist.text)
        self.assertIn("MA5", inline_watchlist.text)
        self.assertIn("打开完整图表", inline_watchlist.text)
        self.assertIn("买卖动作仍必须进入建仓卡与 pre-trade-check", inline_watchlist.text)

        alias_page = client.get("/hq-stock-chart?date=2026-06-03&symbol=000001")
        self.assertEqual(200, alias_page.status_code)
        self.assertIn("外站图表兼容", alias_page.text)

    def test_screener_field_registry_matrix_and_page(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        harness.ingest_day("2026-06-03", self.root, db_path)
        with harness.connect(db_path) as conn:
            for trade_day, close in (("2026-06-03", 10.0), ("2026-06-04", 11.0)):
                conn.execute(
                    """
                    INSERT OR IGNORE INTO trading_days
                      (trading_day, market_context, emotion_state, daily_summary, review_status)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (trade_day, "screener fixture", "neutral", "screener fixture", "complete"),
                )
                conn.execute(
                    """
                    INSERT INTO positions
                      (trading_day, symbol, name, quantity, available_quantity, cost_price,
                       current_price, market_value, pnl, pnl_ratio, holding_type, fields_json)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        trade_day,
                        "002463",
                        "沪电股份",
                        100,
                        100,
                        10,
                        close,
                        close * 100,
                        (close - 10) * 100,
                        (close / 10 - 1) * 100,
                        "观察仓",
                        json.dumps({"source": "screener_fixture"}, ensure_ascii=False),
                    ),
                )
        write_selection_observation(self.root)
        selection_path = self.root / "research_system" / "reports" / "selection_observation_panel.json"
        strategy_report_dir = self.root / "research_system" / "reports"
        strategy_report_dir.mkdir(parents=True, exist_ok=True)
        (strategy_report_dir / "strategy_mining_latest.json").write_text(json.dumps({
            "generated_at": "2026-06-04 10:00:00",
            "strategy": "mimiwftt_cycle_capital_low_absorb",
            "universe": "mainboard",
            "candidate_exposure": {
                "visible_candidate_scope": "trade_grade_visible",
                "direct_order_eligible": False,
                "requires_entry_card": True,
                "requires_pre_trade_check": True,
            },
            "boundary": "策略挖掘只生成研究候选。",
            "all_candidates": [{
                "symbol": "002185",
                "name": "华天科技",
                "industry": "半导体",
                "score": 96,
                "status": "mining_hit",
                "signal_scope": "trade_grade_research_candidate",
                "market_data_trade_grade": True,
                "market_data_trade_grade_source": "independent_full_universe_live_consensus",
                "scores": {
                    "trend": 92,
                    "fund_flow": 88,
                    "liquidity": 85,
                    "position": 72,
                    "slope": 80,
                    "risk": 76,
                },
                "evidence_gaps": ["公司级证据待补"],
                "hard_blocks": [],
                "quote": {"amount": 123456789, "pct_change": 3.2},
                "technical": {"last_close": 18.7},
                "strategy_reasons": ["趋势转强"],
                "source_routes": ["Sina/Tencent盘中实时共识行情", "公司公告"],
                "next_step": "写入信息线索和主动研究任务，补证据；未过建仓卡前不买入。",
            }],
        }, ensure_ascii=False), encoding="utf-8")

        with patch("web.app.SELECTION_OBSERVATION_PATH", selection_path):
            client = TestClient(create_app(db_path, self.root))

            registry = client.get("/api/field-registry")
            self.assertEqual(200, registry.status_code)
            self.assertIn("industry_prosperity", [item["key"] for item in registry.json()["fields"]])
            self.assertIn("industry_prosperity", [item["key"] for item in registry.json()["quant_factors"]["fields"]])

            screened = client.get("/api/screen-stocks?min_composite=70&min_industry=80")
            self.assertEqual(200, screened.status_code)
            self.assertEqual(1, screened.json()["match_count"])
            self.assertEqual("002463", screened.json()["items"][0]["symbol"])
            self.assertEqual("pending_evidence", screened.json()["items"][0]["hard_gate_state"])

            strategy_screened = client.get("/api/screen-stocks?source_pool=strategy_mining_latest&min_composite=90")
            self.assertEqual(200, strategy_screened.status_code)
            self.assertEqual("strategy_mining_latest", strategy_screened.json()["source_pool"])
            self.assertEqual("最新策略挖掘候选", strategy_screened.json()["source_pool_label"])
            self.assertEqual(1, strategy_screened.json()["match_count"])
            self.assertEqual("002185", strategy_screened.json()["items"][0]["symbol"])
            self.assertTrue(strategy_screened.json()["items"][0]["market_data_trade_grade"])
            self.assertFalse(strategy_screened.json()["items"][0]["direct_order_eligible"])
            self.assertIn("研究候选", strategy_screened.json()["boundary"])
            self.assertNotIn("approved_observation", strategy_screened.json()["boundary"])

            local_preflight = client.get("/api/screen-stocks/live-preflight?date=2026-06-03&external=false")
            self.assertEqual(200, local_preflight.status_code)
            self.assertEqual("route_limited", local_preflight.json()["state"])
            self.assertEqual("只看本地占位", local_preflight.json()["state_label"])
            self.assertFalse(local_preflight.json()["trade_permission"])
            self.assertFalse(local_preflight.json()["can_execute"])
            self.assertFalse(local_preflight.json()["direct_order_eligible"])
            self.assertEqual("observation_only", local_preflight.json()["action_permission"])
            self.assertIn("观察/研究任务", local_preflight.json()["boundary"])

            live_stream_json = client.get(
                "/api/screen-stocks/live-stream?date=2026-06-03&format=json&external=false&include_preflight=false&limit=5"
            )
            self.assertEqual(200, live_stream_json.status_code)
            live_stream_payload = live_stream_json.json()
            self.assertEqual(["meta", "preflight", "snapshot", "matches", "action_cards"], [
                item["event"] for item in live_stream_payload["events"]
            ])
            self.assertEqual(1, live_stream_payload["result"]["snapshot"]["match_count"])
            self.assertEqual(1, live_stream_payload["result"]["matches"]["shown_count"])
            self.assertFalse(live_stream_payload["result"]["trade_permission"])
            self.assertFalse(live_stream_payload["result"]["can_execute"])
            self.assertFalse(live_stream_payload["result"]["action_cards"]["direct_order_eligible"])
            self.assertIn("pre-trade-check", live_stream_payload["boundary"])

            live_stream_incremental = client.get(
                "/api/screen-stocks/live-stream?date=2026-06-03&format=json&external=false&include_preflight=false&limit=5&last_event_id=3"
            )
            self.assertEqual(200, live_stream_incremental.status_code)
            self.assertEqual(["matches", "action_cards"], [
                item["event"] for item in live_stream_incremental.json()["events"]
            ])

            live_stream_sse = client.get(
                "/api/screen-stocks/live-stream?date=2026-06-03&external=false&include_preflight=false&limit=5"
            )
            self.assertEqual(200, live_stream_sse.status_code)
            self.assertIn("text/event-stream", live_stream_sse.headers["content-type"])
            self.assertIn("event: matches", live_stream_sse.text)
            self.assertIn("event: action_cards", live_stream_sse.text)
            self.assertIn("event: done", live_stream_sse.text)
            self.assertIn("不生成交易许可", live_stream_sse.text)

            preflight_payload = {
                "strategy": "mimiwftt_cycle_capital_low_absorb",
                "label": "低吸策略",
                "generated_at": "2026-06-04 10:30:00",
                "universe": "mainboard",
                "sort": "amount",
                "page_size": 50,
                "probe_symbols": ["002185"],
                "state": "trade_grade_ready",
                "trade_grade_ready": True,
                "close_grade_possible": True,
                "market_status": {
                    "provider": "eastmoney_clist",
                    "quote_count": 50,
                    "total": 3200,
                    "data_quality": "fresh",
                    "latest_quote_time": "2026-06-04 10:29:58",
                },
                "checks": [
                    {
                        "name": "eastmoney_market_snapshot",
                        "status": "pass",
                        "observed": {"quote_count": 50, "total": 3200},
                        "required": "non-delayed Eastmoney market snapshot",
                        "errors": [],
                    },
                    {
                        "name": "independent_quotes",
                        "status": "pass",
                        "provider_count": 2,
                        "observed": {"probe_count": 1, "validated": 1, "mismatch": 0, "providers": ["sina_quote", "tencent_quote"]},
                        "required": "Sina and Tencent quotes agree",
                        "errors": [],
                    },
                    {
                        "name": "eastmoney_kline_direct",
                        "status": "pass",
                        "symbol": "002185",
                        "days": 260,
                        "required": "Eastmoney forward-adjusted daily K-line",
                        "errors": [],
                    },
                ],
                "next_fix": ["数据源预检通过；候选仍需公告/财报证据、建仓卡和 pre-trade-check。"],
                "boundary": "预检只判断数据源可用性；不生成交易许可或买入建议。",
            }
            with patch("web.app.strategy_miner.strategy_data_preflight", return_value=preflight_payload):
                live_preflight = client.get("/api/screen-stocks/live-preflight", params={
                    "date": "2026-06-03",
                    "strategy": "mimiwftt_cycle_capital_low_absorb",
                    "universe": "mainboard",
                    "symbols": "002185",
                    "external": "true",
                })
                self.assertEqual(200, live_preflight.status_code)
                live_payload = live_preflight.json()
                self.assertEqual("trade_grade_ready", live_payload["state"])
                self.assertEqual("实时源可观察", live_payload["state_label"])
                self.assertEqual("50", live_payload["metrics"][0]["value"])
                self.assertFalse(live_payload["trade_permission"])
                self.assertFalse(live_payload["can_execute"])
                self.assertFalse(live_payload["direct_order_eligible"])
                self.assertIn("全市场实时筛选预检", live_payload["boundary"])
                self.assertIn("全市场行情截面", [item["label"] for item in live_payload["check_cards"]])

            matrix = client.get("/api/stock-eval-matrix")
            self.assertEqual(200, matrix.status_code)
            self.assertEqual(1, matrix.json()["candidate_count"])
            self.assertEqual(4, len(matrix.json()["rows"][0]["factor_rows"]))

            row = client.get("/api/stock-eval-matrix-row?symbol=002463.SZ")
            self.assertEqual(200, row.status_code)
            self.assertTrue(row.json()["found"])
            self.assertEqual("沪电股份", row.json()["row"]["name"])

            review_stats = client.get("/api/review-stats")
            self.assertEqual(200, review_stats.status_code)
            self.assertIsInstance(review_stats.json(), list)
            self.assertEqual(1, [item for item in review_stats.json() if item["metric"] == "candidate_count"][0]["value"])

            review_columns = client.get("/api/review-stats-columns")
            self.assertEqual(200, review_columns.status_code)
            self.assertIn("candidate_count", [item["key"] for item in review_columns.json()])

            advanced = client.post("/api/screen-stocks/advanced", json={
                "filters": [
                    {"field": "current_price", "op": ">=", "value": 10},
                    {"field": "day_count", "op": ">=", "value": 2},
                    {"field": "return_1d_pct", "op": ">=", "value": 5},
                ],
                "limit": 5,
            })
            self.assertEqual(200, advanced.status_code)
            advanced_payload = advanced.json()
            self.assertEqual("ready", advanced_payload["status"])
            self.assertEqual(["002463"], advanced_payload["symbols"])
            self.assertEqual(10.0, advanced_payload["matches"][0]["return_1d_pct"])
            self.assertIn("观察", advanced_payload["boundary"])
            self.assertIn("return_1d_pct", [item["key"] for item in advanced_payload["field_registry"]["fields"]])

            expression = client.get("/api/screen-stocks/expression", params={
                "expression": "current_price >= 10 and day_count >= 2 and return_1d_pct >= 5",
                "limit": 5,
            })
            self.assertEqual(200, expression.status_code)
            expression_payload = expression.json()
            self.assertEqual("ready", expression_payload["status"])
            self.assertEqual(["002463"], expression_payload["symbols"])
            self.assertIn("current_price", expression_payload["used_fields"])
            self.assertIn("return_1d_pct", expression_payload["used_fields"])
            self.assertIn("local_snapshot_pool", expression_payload["source_scope"])
            self.assertIn("命中不等于交易许可", expression_payload["boundary"])

            expression_post = client.post("/api/screen-stocks/expression", json={
                "expression": "close >= 10 and change_pct >= 5",
                "limit": 5,
            })
            self.assertEqual(200, expression_post.status_code)
            self.assertEqual(["002463"], expression_post.json()["symbols"])
            self.assertIn("close", expression_post.json()["used_fields"])

            expression_alias = client.get("/screen-stocks/expression", params={
                "expression": "current_price >= 10",
            })
            self.assertEqual(200, expression_alias.status_code)
            self.assertEqual("ready", expression_alias.json()["status"])

            blocked_expression = client.get("/api/screen-stocks/expression", params={
                "expression": "current_price < 0 and __import__('os')",
            })
            self.assertEqual(200, blocked_expression.status_code)
            self.assertEqual("blocked", blocked_expression.json()["status"])
            self.assertEqual("unsupported_expression", blocked_expression.json()["invalid"][0]["reason"])

            with patch("web.app.get_db_path", return_value=db_path):
                default_client = TestClient(create_app(None, self.root))
                default_advanced = default_client.post("/api/screen-stocks/advanced", json={
                    "filters": [
                        {"field": "current_price", "op": ">=", "value": 10},
                        {"field": "day_count", "op": ">=", "value": 2},
                        {"field": "return_1d_pct", "op": ">=", "value": 5},
                    ],
                    "limit": 5,
                })
            self.assertEqual(200, default_advanced.status_code)
            self.assertEqual(["002463"], default_advanced.json()["symbols"])

            macd_columns = client.get("/api/macd-columns")
            self.assertEqual(200, macd_columns.status_code)
            self.assertIsInstance(macd_columns.json(), list)
            self.assertIn("close", [item["key"] for item in macd_columns.json()])

            screen_post = client.post("/api/screen-stocks", json={
                "filters": [{"field": "close", "op": ">=", "value": 10}],
                "fields": ["symbol", "name", "close", "change_pct"],
                "sort": {"order_by": "close", "order_dir": "desc"},
                "pagination": {"limit": 5, "offset": 0},
            })
            self.assertEqual(200, screen_post.status_code)
            self.assertEqual(1, screen_post.json()["total"])
            self.assertEqual("002463", screen_post.json()["list"][0]["symbol"])
            self.assertIn("local_snapshot_pool", screen_post.json()["source_scope"])
            self.assertIn("交易许可", screen_post.json()["boundary"])

            page = client.get("/screener?date=2026-06-03&min_composite=70")
            self.assertEqual(200, page.status_code)
            self.assertIn("量化因子选股", page.text)
            self.assertIn("沪电股份", page.text)
            self.assertIn("我的策略", page.text)
            self.assertIn("保存策略", page.text)
            self.assertIn("/api/screen-stocks/advanced", page.text)
            self.assertIn("全市场实时筛选预检", page.text)
            self.assertIn("预检实时数据源", page.text)
            self.assertIn("筛选推送观察", page.text)
            self.assertIn('data-screener-live-stream="disabled"', page.text)
            self.assertIn("/api/screen-stocks/live-stream", page.text)
            self.assertIn("刷新因子", page.text)
            self.assertIn("导出图片", page.text)
            self.assertIn('data-factor-refresh-panel', page.text)
            self.assertIn('role="progressbar"', page.text)
            self.assertIn("当前数据库版本", page.text)
            self.assertIn('id="limit" name="limit" type="number" min="1" max="200" value="100"', page.text)

            stream_page = client.get("/screener?date=2026-06-03&stream=true&stream_external=false&stream_preflight=false&min_composite=70")
            self.assertEqual(200, stream_page.status_code)
            self.assertIn('data-screener-live-stream="enabled"', stream_page.text)
            self.assertIn("推送完成", stream_page.text)
            self.assertIn("服务端预载", stream_page.text)
            self.assertIn("screen-stocks/live-stream", stream_page.text)
            self.assertIn("交易前检查", stream_page.text)
            self.assertNotIn("direct_order_eligible", stream_page.text)

            strategy_page = client.get("/screener?date=2026-06-03&source_pool=strategy_mining_latest&min_composite=90")
            self.assertEqual(200, strategy_page.status_code)
            self.assertIn("最新策略挖掘候选", strategy_page.text)
            self.assertIn("华天科技", strategy_page.text)
            self.assertIn("策略命中", strategy_page.text)
            self.assertIn("交易级研究候选", strategy_page.text)
            self.assertIn("交易前检查", strategy_page.text)
            self.assertNotIn("trade_grade_research_candidate", strategy_page.text)
            self.assertNotIn("approved_observation", strategy_page.text)

            local_preflight_page = client.get("/screener?date=2026-06-03&live_preflight=true&live_external=false")
            self.assertEqual(200, local_preflight_page.status_code)
            self.assertIn("只看本地占位", local_preflight_page.text)
            self.assertIn("不生成", local_preflight_page.text)
            self.assertIn("观察/研究任务", local_preflight_page.text)
            self.assertNotIn("route_limited", local_preflight_page.text)
            self.assertNotIn("direct_order_eligible", local_preflight_page.text)

            with patch("web.app.strategy_miner.strategy_data_preflight", return_value=preflight_payload):
                live_preflight_page = client.get("/screener?date=2026-06-03&live_preflight=true&live_external=true&live_symbols=002185")
            self.assertEqual(200, live_preflight_page.status_code)
            self.assertIn("实时源可观察", live_preflight_page.text)
            self.assertIn("全市场行情截面", live_preflight_page.text)
            self.assertIn("不生成交易许可", live_preflight_page.text)
            self.assertNotIn("trade_grade_ready", live_preflight_page.text)

            advanced_page = client.get("/screener", params={
                "date": "2026-06-04",
                "filter1_field": "current_price",
                "filter1_op": ">=",
                "filter1_value": "10",
                "filter2_field": "day_count",
                "filter2_op": ">=",
                "filter2_value": "2",
                "filter3_field": "return_1d_pct",
                "filter3_op": ">=",
                "filter3_value": "5",
            })
            self.assertEqual(200, advanced_page.status_code)
            self.assertIn("高级条件预览", advanced_page.text)
            self.assertIn("近1日累计涨跌幅", advanced_page.text)
            self.assertIn("命中样本", advanced_page.text)
            self.assertIn("沪电股份", advanced_page.text)

            expression_page = client.get("/screener", params={
                "date": "2026-06-04",
                "expression": "current_price >= 10 and return_1d_pct >= 5",
            })
            self.assertEqual(200, expression_page.status_code)
            self.assertIn("表达式筛选", expression_page.text)
            self.assertIn("白名单执行器", expression_page.text)
            self.assertIn("命中样本", expression_page.text)
            self.assertIn("沪电股份", expression_page.text)
            self.assertIn("命中不等于交易许可", expression_page.text)

    def test_factor_refresh_progress_api_updates_snapshots(self) -> None:
        db_path = harness.init_db(self.root)
        market_rows = [
            {
                "symbol": "000001",
                "name": "平安银行",
                "industry": "银行",
                "price": 10.5,
                "prev_close": 10.0,
                "open": 10.1,
                "high": 10.8,
                "low": 9.9,
                "volume": 1200000,
                "amount": 12600000,
                "turnover_rate": 1.2,
                "volume_ratio": 1.1,
                "main_net_inflow": 800000,
                "market_cap": 200000000000,
                "float_market_cap": 190000000000,
                "pe_ttm": 6.5,
                "pb": 0.7,
                "quote_time": "2026-06-04 15:00:00",
            },
            {
                "symbol": "002463",
                "name": "沪电股份",
                "industry": "电子元件",
                "price": 40.0,
                "prev_close": 38.0,
                "open": 38.5,
                "high": 40.5,
                "low": 38.2,
                "volume": 900000,
                "amount": 36000000,
                "turnover_rate": 2.5,
                "volume_ratio": 1.4,
                "main_net_inflow": 2800000,
                "market_cap": 80000000000,
                "float_market_cap": 76000000000,
                "pe_ttm": 32.0,
                "pb": 5.2,
                "quote_time": "2026-06-04 15:00:00",
            },
        ]
        market_status = {
            "provider": "eastmoney_clist",
            "total": 2,
            "quote_count": 2,
            "coverage_ratio": 1.0,
            "pages": 1,
            "latest_quote_time": "2026-06-04 15:00:00",
            "data_quality": "fresh",
            "errors": [],
            "execution": "sequential_pages",
        }
        callback_seen = threading.Event()

        def fake_market_snapshot(*_args, **kwargs):
            progress_callback = kwargs.get("progress_callback")
            if progress_callback:
                progress_callback({
                    "phase": "fetching",
                    "pages_completed": 1,
                    "total_pages": 1,
                    "rows_fetched": 2,
                    "total_rows": 2,
                })
                callback_seen.set()
            return market_rows, market_status

        client = TestClient(create_app(db_path, self.root))
        idle = client.get("/api/factor-refresh/status")
        self.assertEqual(200, idle.status_code)
        self.assertEqual("idle", idle.json()["status"])

        with patch.dict(os.environ, {"A_STOCK_FACTOR_REFRESH_MIN_FREE_BYTES": "0"}), \
             patch("web.app.strategy_miner.fetch_eastmoney_market_snapshot", side_effect=fake_market_snapshot):
            started = client.post("/api/factor-refresh", json={"date": "2026-06-05"})
            self.assertEqual(200, started.status_code)
            self.assertIn(started.json()["status"], {"queued", "running"})
            final_status = started.json()
            for _ in range(500):
                final_status = client.get("/api/factor-refresh/status").json()
                if final_status["status"] in {"succeeded", "failed"}:
                    break
                threading.Event().wait(0.01)

        self.assertTrue(callback_seen.is_set())
        self.assertEqual("succeeded", final_status["status"], final_status.get("error"))
        self.assertEqual(100, final_status["progress"])
        self.assertEqual("2026-06-04", final_status["snapshot"]["data_day"])
        self.assertEqual(2, final_status["snapshot"]["symbol_count"])
        self.assertGreater(final_status["snapshot"]["factor_count"], 200)
        self.assertGreater(final_status["snapshot"]["factor_rows_written"], 0)
        self.assertEqual("实时源", final_status["snapshot"]["data_quality_label"])
        self.assertEqual("已更新至当前可用行情", final_status["state_label"])

        with harness.connect(db_path) as conn:
            factor_rows = conn.execute(
                "SELECT COUNT(*) FROM factor_snapshots WHERE trading_day = ?",
                ("2026-06-04",),
            ).fetchone()[0]
            manifest = harness.factor_refresh_manifest_status(conn, "2026-06-04")
        self.assertGreater(factor_rows, 0)
        self.assertEqual("complete", manifest["state"])
        self.assertEqual(2, manifest["expected_symbol_count"])
        self.assertEqual(2, manifest["persisted_symbol_count"])
        self.assertGreater(manifest["persisted_row_count"], 0)

        page = client.get("/screener?date=2026-06-04&source_pool=quant_factor_snapshots")
        self.assertEqual(200, page.status_code)
        self.assertIn("已更新至当前可用行情", page.text)
        self.assertIn("2026-06-04 15:00:00", page.text)
        self.assertIn('data-factor-refresh-button', page.text)

    def test_factor_refresh_idle_status_uses_data_day_not_updated_at(self) -> None:
        db_path = self.root / "factor-status.db"
        with patch("web.app.factor_refresh_snapshot_metadata", return_value={
            "exists": True,
            "data_day": "2026-07-13",
            "updated_at": "2026-07-14 09:00:00",
        }), patch("web.app.local_today_text", return_value="2026-07-14"):
            payload = factor_refresh_status_payload(db_path)

        self.assertEqual("idle", payload["status"])
        self.assertEqual("数据截至 2026-07-13", payload["state_label"])
        self.assertEqual("当前因子数据日：2026-07-13", payload["progress_text"])
        self.assertNotIn("今日", payload["progress_text"])

    def test_factor_refresh_manifest_excludes_incomplete_days_until_complete(self) -> None:
        db_path = harness.init_db(self.root)
        ensure_core_feature_schema(db_path)
        with harness.connect(db_path) as conn:
            for trading_day in ("2026-06-03", "2026-06-04"):
                conn.execute(
                    """
                    INSERT INTO factor_snapshots
                      (trading_day, symbol, name, factor_key, factor_value, factor_score,
                       source_status, source_snapshot_json, created_at)
                    VALUES (?, '000001', '测试股份', 'market_xsec_pct_change_score', 80, 80,
                            'eastmoney_market_snapshot', '{}', ?)
                    """,
                    (trading_day, f"{trading_day} 15:00:00"),
                )
            conn.execute(
                """
                INSERT INTO factor_refresh_versions
                  (job_id, trading_day, source_status, state, expected_symbol_count,
                   expected_row_count, persisted_symbol_count, persisted_row_count, started_at)
                VALUES ('factor-incomplete', '2026-06-04', 'eastmoney_market_snapshot', 'running',
                        1, 1, 1, 1, '2026-06-04 15:00:00')
                """
            )
            conn.commit()

        for state in ("running", "failed"):
            with harness.connect(db_path) as conn:
                conn.execute("UPDATE factor_refresh_versions SET state = ? WHERE job_id = 'factor-incomplete'", (state,))
                conn.commit()
                self.assertTrue(harness.factor_refresh_manifest_status(conn, "2026-06-03")["is_complete"])
                self.assertEqual("2026-06-03", latest_factor_snapshot_date(conn, "2026-06-04"))
                factor_day, _, _ = monitor.latest_factor_rows(
                    conn,
                    "000001",
                    "2026-06-04",
                    datetime(2026, 6, 4, 15, 0, 0),
                )
                self.assertEqual("2026-06-03", factor_day)
            self.assertEqual("2026-06-03", factor_refresh_snapshot_metadata(db_path)["data_day"])
            _, matrix_meta, _ = quant_factor_screener_rows(db_path, date="2026-06-04")
            self.assertEqual("2026-06-03", matrix_meta["as_of"])

        with harness.connect(db_path) as conn:
            conn.execute("UPDATE factor_refresh_versions SET state = 'complete' WHERE job_id = 'factor-incomplete'")
            conn.commit()
            self.assertEqual("2026-06-04", latest_factor_snapshot_date(conn, "2026-06-04"))
            factor_day, _, _ = monitor.latest_factor_rows(
                conn,
                "000001",
                "2026-06-04",
                datetime(2026, 6, 4, 15, 0, 0),
            )
            self.assertEqual("2026-06-04", factor_day)
        self.assertEqual("2026-06-04", factor_refresh_snapshot_metadata(db_path)["data_day"])
        _, matrix_meta, _ = quant_factor_screener_rows(db_path, date="2026-06-04")
        self.assertEqual("2026-06-04", matrix_meta["as_of"])

    def test_latest_complete_factor_snapshot_date_probes_one_day_at_a_time(self) -> None:
        db_path = harness.init_db(self.root)
        ensure_core_feature_schema(db_path)
        with harness.connect(db_path) as conn:
            conn.executemany(
                """
                INSERT INTO factor_snapshots
                  (trading_day, symbol, name, factor_key, factor_value, factor_score,
                   source_status, source_snapshot_json, created_at)
                VALUES (?, '000001', '测试股份', 'market_xsec_pct_change_score', 80, 80, ?, '{}', ?)
                """,
                [
                    ("2026-06-03", "eastmoney_market_snapshot", "2026-06-03 15:00:00"),
                    ("2026-06-04", "other_source", "2026-06-04 15:00:00"),
                    ("2026-06-05", "eastmoney_market_snapshot", "2026-06-05 15:00:00"),
                ],
            )
            conn.execute(
                """
                INSERT INTO factor_refresh_versions
                  (job_id, trading_day, source_status, state, expected_symbol_count,
                   expected_row_count, persisted_symbol_count, persisted_row_count, started_at)
                VALUES ('factor-failed-latest', '2026-06-05', 'eastmoney_market_snapshot', 'failed',
                        1, 1, 1, 1, '2026-06-05 15:00:00')
                """
            )
            conn.commit()
            statements: list[str] = []
            conn.set_trace_callback(statements.append)
            selected = harness.latest_complete_factor_snapshot_date(
                conn,
                requested_date="2026-06-05",
                source_status="eastmoney_market_snapshot",
                symbol="000001",
            )
            conn.set_trace_callback(None)

        self.assertEqual("2026-06-03", selected)
        factor_queries = [
            statement for statement in statements
            if "FROM factor_snapshots" in statement
        ]
        self.assertEqual(2, len(factor_queries))
        self.assertTrue(all("MAX(trading_day)" in statement for statement in factor_queries))
        self.assertTrue(all("DISTINCT" not in statement for statement in factor_queries))
        self.assertIn("trading_day < '2026-06-05'", factor_queries[1])

    def test_factor_refresh_complete_manifest_survives_snapshot_display_failure(self) -> None:
        db_path = harness.init_db(self.root)
        market_rows = [{
            "symbol": "000001",
            "name": "平安银行",
            "industry": "银行",
            "price": 10.5,
            "prev_close": 10.0,
            "open": 10.1,
            "high": 10.8,
            "low": 9.9,
            "volume": 1_200_000,
            "amount": 12_600_000,
            "turnover_rate": 1.2,
            "volume_ratio": 1.1,
            "main_net_inflow": 800_000,
            "market_cap": 200_000_000_000,
            "float_market_cap": 190_000_000_000,
            "pe_ttm": 6.5,
            "pb": 0.7,
            "quote_time": "2026-06-04 15:00:00",
        }]
        market_status = {
            "provider": "eastmoney_clist",
            "total": 1,
            "quote_count": 1,
            "coverage_ratio": 1.0,
            "latest_quote_time": "2026-06-04 15:00:00",
            "data_quality": "fresh",
            "errors": [],
        }
        with patch.dict(os.environ, {"A_STOCK_FACTOR_REFRESH_MIN_FREE_BYTES": "0"}), \
             patch("web.app.strategy_miner.fetch_eastmoney_market_snapshot", return_value=(market_rows, market_status)), \
             patch("web.app.factor_refresh_snapshot_metadata", side_effect=RuntimeError("display failure")):
            run_factor_refresh_job(db_path, "factor-complete-display-safe")

        with harness.connect(db_path) as conn:
            manifest = harness.factor_refresh_manifest_status(conn, "2026-06-04")
        self.assertEqual("complete", manifest["state"])

    def test_incomplete_factor_days_do_not_enter_market_quote_or_quant_paths(self) -> None:
        db_path = harness.init_db(self.root)
        ensure_core_feature_schema(db_path)
        with harness.connect(db_path) as conn:
            for trading_day in ("2026-06-03", "2026-06-04"):
                conn.execute(
                    """
                    INSERT INTO factor_snapshots
                      (trading_day, symbol, name, factor_key, factor_value, factor_score,
                       source_status, source_snapshot_json, created_at)
                    VALUES (?, '000001', '测试股份', 'momentum_return_1d', 1.2, 80,
                            'eastmoney_market_snapshot', '{}', ?)
                    """,
                    (trading_day, f"{trading_day} 15:00:00"),
                )
            conn.execute(
                """
                INSERT INTO factor_refresh_versions
                  (job_id, trading_day, source_status, state, expected_symbol_count,
                   expected_row_count, persisted_symbol_count, persisted_row_count, started_at)
                VALUES ('factor-incomplete-paths', '2026-06-04', 'eastmoney_market_snapshot', 'running',
                        1, 1, 1, 1, '2026-06-04 15:00:00')
                """
            )
            conn.commit()

        for state in ("running", "failed"):
            with harness.connect(db_path) as conn:
                conn.execute(
                    "UPDATE factor_refresh_versions SET state = ? WHERE job_id = 'factor-incomplete-paths'",
                    (state,),
                )
                conn.commit()
                self.assertEqual("2026-06-03", latest_market_snapshot_date(conn))
                self.assertFalse(has_market_quote_snapshot(conn, "2026-06-04"))
                self.assertEqual(0, merge_market_factor_snapshot_quotes(conn, {}, "2026-06-04"))
            quant = fetch_stock_quant_indicators("000001", date="2026-06-04", db_path=db_path)
            self.assertTrue(quant["exists"])
            self.assertEqual("2026-06-03", quant["as_of"])

    def test_watchlist_factor_materialization_falls_back_from_running_factor_day(self) -> None:
        db_path = harness.init_db(self.root)
        ensure_core_feature_schema(db_path)
        with harness.connect(db_path) as conn:
            group_id = conn.execute(
                "INSERT INTO watchlist_groups (group_name) VALUES ('因子回退测试')"
            ).lastrowid
            conn.execute(
                "INSERT INTO watchlist_items (symbol, name, group_id) VALUES ('000001', '测试股份', ?)",
                (group_id,),
            )
            for trading_day in ("2026-07-13", "2026-07-14"):
                conn.executemany(
                    """
                    INSERT INTO factor_snapshots
                      (trading_day, symbol, name, factor_key, factor_value, factor_score,
                       source_status, source_snapshot_json, created_at)
                    VALUES (?, '000001', '测试股份', ?, ?, 80,
                            'eastmoney_market_snapshot', '{}', ?)
                    """,
                    [
                        (trading_day, "momentum_return_1d", 1.2, f"{trading_day} 15:00:00"),
                        (trading_day, "volume_price_amount", 12_000_000, f"{trading_day} 15:00:00"),
                    ],
                )
            conn.execute(
                """
                INSERT INTO factor_refresh_versions
                  (job_id, trading_day, source_status, state, expected_symbol_count,
                   expected_row_count, persisted_symbol_count, persisted_row_count, started_at)
                VALUES ('factor-running-0714', '2026-07-14', 'eastmoney_market_snapshot', 'running',
                        1, 2, 1, 2, '2026-07-14 15:00:00')
                """
            )
            conn.execute(
                """
                INSERT INTO rotation_snapshots
                  (target_day, captured_at, market, group_key, basket_key, basket_name,
                   quote_count, avg_pct_change, positive_ratio, total_amount)
                VALUES ('2026-07-14', '2026-07-14 15:00:00', 'A股', 'industry', 'test', '测试行业',
                        1, 1.2, 1.0, 12000000)
                """
            )
            conn.execute(
                """
                INSERT INTO watchlist_quote_snapshots
                  (trading_day, captured_at, symbol, name, pct_change, amount, quote_state)
                VALUES ('2026-07-14', '2026-07-14 15:00:00', '000001', '测试股份', 1.2, 12000000, 'validated')
                """
            )
            conn.commit()

        result = materialize_watchlist_quote_snapshots_from_market_factors(db_path, date="2026-07-14")
        self.assertTrue(result["success"])
        self.assertEqual("2026-07-13", result["selected_date"])
        with harness.connect(db_path) as conn:
            materialized_day = conn.execute(
                """
                SELECT trading_day FROM watchlist_quote_snapshots
                WHERE captured_at = ? AND symbol = '000001'
                """,
                (result["captured_at"],),
            ).fetchone()[0]
        self.assertEqual("2026-07-13", materialized_day)

    def test_factor_refresh_rejects_small_same_day_replacement(self) -> None:
        db_path = harness.init_db(self.root)
        ensure_core_feature_schema(db_path)
        with harness.connect(db_path) as conn:
            conn.executemany(
                """
                INSERT INTO factor_snapshots
                  (trading_day, symbol, name, factor_key, factor_value, factor_score,
                   source_status, source_snapshot_json, created_at)
                VALUES ('2026-06-04', ?, '旧快照', 'momentum_return_1d', 1.2, 80,
                        'eastmoney_market_snapshot', '{}', '2026-06-04 15:00:00')
                """,
                [("000001",), ("000002",), ("000003",)],
            )
            conn.commit()
        market_status = {"latest_quote_time": "2026-06-04 15:00:00", "provider": "test"}
        with patch.dict(os.environ, {
            "A_STOCK_FACTOR_REFRESH_MIN_FREE_BYTES": "0",
            "A_STOCK_FACTOR_REFRESH_REPLACE_MIN_COVERAGE": "0.70",
        }), \
             patch(
                 "web.app.strategy_miner.fetch_eastmoney_market_snapshot",
                 return_value=([{"symbol": "000001"}, {"symbol": "000002"}], market_status),
             ):
            run_factor_refresh_job(db_path, "factor-small-replacement")

        with harness.connect(db_path) as conn:
            manifest = harness.factor_refresh_manifest_status(conn, "2026-06-04")
            old_symbol_count = conn.execute(
                """
                SELECT COUNT(DISTINCT symbol) FROM factor_snapshots
                WHERE trading_day = '2026-06-04' AND source_status = 'eastmoney_market_snapshot'
                """
            ).fetchone()[0]
        self.assertEqual("failed", manifest["state"])
        self.assertIn("replacement coverage below threshold", manifest["error"])
        self.assertIn("required=0.7000", manifest["error"])
        self.assertEqual(3, old_symbol_count)

    def test_factor_refresh_same_day_replacement_clears_old_job_residuals(self) -> None:
        db_path = harness.init_db(self.root)
        ensure_core_feature_schema(db_path)

        def market_row(symbol: str, name: str, price: float) -> dict[str, object]:
            return {
                "symbol": symbol,
                "name": name,
                "industry": "电子元件",
                "price": price,
                "prev_close": price - 0.5,
                "open": price - 0.3,
                "high": price + 0.4,
                "low": price - 0.6,
                "volume": 900_000,
                "amount": 36_000_000,
                "turnover_rate": 2.5,
                "volume_ratio": 1.4,
                "main_net_inflow": 2_800_000,
                "market_cap": 80_000_000_000,
                "float_market_cap": 76_000_000_000,
                "pe_ttm": 32.0,
                "pb": 5.2,
                "quote_time": "2026-06-04 15:00:00",
            }

        market_status = {
            "provider": "eastmoney_clist",
            "total": 3,
            "quote_count": 3,
            "coverage_ratio": 1.0,
            "latest_quote_time": "2026-06-04 15:00:00",
            "data_quality": "fresh",
            "errors": [],
        }
        with harness.connect(db_path) as conn:
            seed_factor_snapshots_from_market_rows(
                conn,
                [
                    market_row("000001", "旧一", 10.0),
                    market_row("000002", "旧二", 20.0),
                    market_row("000003", "旧三", 30.0),
                ],
                market_status,
                date="2026-06-04",
                refresh_job_id="factor-old-job",
            )
            conn.commit()

        new_rows = [
            market_row("000001", "新一", 11.0),
            market_row("000002", "新二", 21.0),
            market_row("000004", "新四", 41.0),
        ]
        with patch.dict(os.environ, {"A_STOCK_FACTOR_REFRESH_MIN_FREE_BYTES": "0"}), \
             patch(
                 "web.app.strategy_miner.fetch_eastmoney_market_snapshot",
                 return_value=(new_rows, market_status),
             ):
            run_factor_refresh_job(db_path, "factor-new-job")

        marker = '%"refresh_job_id": "factor-new-job"%'
        with harness.connect(db_path) as conn:
            manifest = harness.factor_refresh_manifest_status(conn, "2026-06-04")
            total_row_count = conn.execute(
                """
                SELECT COUNT(*) FROM factor_snapshots
                WHERE trading_day = '2026-06-04' AND source_status = 'eastmoney_market_snapshot'
                """
            ).fetchone()[0]
            current_job_row_count = conn.execute(
                """
                SELECT COUNT(*) FROM factor_snapshots
                WHERE trading_day = '2026-06-04'
                  AND source_status = 'eastmoney_market_snapshot'
                  AND source_snapshot_json LIKE ?
                """,
                (marker,),
            ).fetchone()[0]
            symbols = {
                row[0] for row in conn.execute(
                    """
                    SELECT DISTINCT symbol FROM factor_snapshots
                    WHERE trading_day = '2026-06-04' AND source_status = 'eastmoney_market_snapshot'
                    """
                ).fetchall()
            }
        self.assertEqual("complete", manifest["state"])
        self.assertEqual(manifest["expected_row_count"], total_row_count)
        self.assertEqual(total_row_count, current_job_row_count)
        self.assertEqual({"000001", "000002", "000004"}, symbols)

    def test_factor_refresh_storage_guard_checks_free_space_and_wal(self) -> None:
        conn = Mock()
        with patch("web.app.factor_refresh_storage_limits", return_value=(100, 512)), \
             patch("web.app.factor_refresh_storage_status", return_value={"free_bytes": 99, "wal_bytes": 0}):
            with self.assertRaisesRegex(RuntimeError, "requires at least 100"):
                ensure_factor_refresh_storage(conn, self.root / "factor.db")

        with patch("web.app.factor_refresh_storage_limits", return_value=(100, 512)), \
             patch("web.app.factor_refresh_storage_status", side_effect=[
                 {"free_bytes": 100, "wal_bytes": 513},
                 {"free_bytes": 100, "wal_bytes": 513},
             ]):
            with self.assertRaisesRegex(RuntimeError, "WAL remains above 512"):
                ensure_factor_refresh_storage(conn, self.root / "factor.db")
        conn.execute.assert_called_with("PRAGMA wal_checkpoint(TRUNCATE)")

    def test_factor_refresh_job_marks_manifest_failed_when_storage_guard_fails(self) -> None:
        db_path = harness.init_db(self.root)
        status = {"latest_quote_time": "2026-06-04 15:00:00", "provider": "test"}
        with patch("web.app.strategy_miner.fetch_eastmoney_market_snapshot", return_value=([{"symbol": "000001"}], status)), \
             patch("web.app.ensure_factor_refresh_storage", side_effect=RuntimeError("disk guard")):
            run_factor_refresh_job(db_path, "factor-storage-failed")
        with harness.connect(db_path) as conn:
            manifest = harness.factor_refresh_manifest_status(conn, "2026-06-04")
        self.assertEqual("failed", manifest["state"])
        self.assertIn("disk guard", manifest["error"])

    def test_factor_snapshot_batching_releases_lock_and_default_remains_atomic(self) -> None:
        db_path = harness.init_db(self.root)
        ensure_core_feature_schema(db_path)
        rows = [
            {
                "symbol": "000001",
                "name": "平安银行",
                "industry": "银行",
                "price": 10.5,
                "prev_close": 10.0,
                "open": 10.1,
                "high": 10.8,
                "low": 9.9,
                "volume": 1_200_000,
                "amount": 12_600_000,
                "turnover_rate": 1.2,
                "volume_ratio": 1.1,
                "main_net_inflow": 800_000,
                "market_cap": 200_000_000_000,
                "float_market_cap": 190_000_000_000,
                "pe_ttm": 6.5,
                "pb": 0.7,
                "quote_time": "2026-06-04 15:00:00",
            },
            {
                "symbol": "002463",
                "name": "沪电股份",
                "industry": "电子元件",
                "price": 40.0,
                "prev_close": 38.0,
                "open": 38.5,
                "high": 40.5,
                "low": 38.2,
                "volume": 900_000,
                "amount": 36_000_000,
                "turnover_rate": 2.5,
                "volume_ratio": 1.4,
                "main_net_inflow": 2_800_000,
                "market_cap": 80_000_000_000,
                "float_market_cap": 76_000_000_000,
                "pe_ttm": 32.0,
                "pb": 5.2,
                "quote_time": "2026-06-04 15:00:00",
            },
        ]
        status = {"provider": "test", "total": 2, "quote_count": 2, "coverage_ratio": 1.0}
        observed: list[int] = []

        def progress(payload: dict[str, object]) -> None:
            if payload.get("phase") != "persisting" or payload.get("completed") != 1:
                return
            with harness.connect(db_path) as peer:
                peer.execute("BEGIN IMMEDIATE")
                observed.append(
                    peer.execute(
                        "SELECT COUNT(*) FROM factor_snapshots WHERE trading_day = '2026-06-04'"
                    ).fetchone()[0]
                )
                peer.execute("ROLLBACK")

        with harness.connect(db_path) as conn:
            written = seed_factor_snapshots_from_market_rows(
                conn,
                rows,
                status,
                date="2026-06-04",
                progress_callback=progress,
                commit_every_symbols=1,
            )

        self.assertGreater(written, 0)
        self.assertTrue(observed)
        self.assertGreater(observed[0], 0)

        atomic_db_path = self.root / "factor-atomic.sqlite"
        ensure_core_feature_schema(atomic_db_path)
        progress_in_transaction: list[bool] = []

        def atomic_progress(payload: dict[str, object]) -> None:
            if payload.get("phase") == "persisting" and payload.get("completed") == 1:
                progress_in_transaction.append(atomic_conn.in_transaction)

        with harness.connect(atomic_db_path) as atomic_conn:
            seed_factor_snapshots_from_market_rows(
                atomic_conn,
                rows[:1],
                status,
                date="2026-06-04",
                progress_callback=atomic_progress,
            )

        self.assertEqual([True], progress_in_transaction)

    def test_screener_matrix_defaults_to_100_rows_and_exposes_image_export(self) -> None:
        db_path = harness.init_db(self.root)
        with harness.connect(db_path) as conn:
            for index in range(1, 121):
                symbol = f"{index:06d}"
                score = 100 - index / 10
                conn.execute(
                    """
                    INSERT INTO factor_snapshots
                      (trading_day, symbol, name, factor_key, factor_value, factor_score,
                       source_status, source_snapshot_json, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, 'eastmoney_market_snapshot', '{}', ?)
                    """,
                    (
                        "2026-06-04",
                        symbol,
                        f"测试股票{index}",
                        "momentum_return_1d",
                        score,
                        score,
                        "2026-06-04 15:01:00",
                    ),
                )

        client = TestClient(create_app(db_path, self.root))
        page = client.get("/screener?date=2026-06-04&source_pool=quant_factor_snapshots")
        self.assertEqual(200, page.status_code)
        self.assertEqual(100, page.text.count("data-factor-matrix-row"))
        self.assertIn("100 / 120", page.text)
        self.assertIn('data-factor-export-button', page.text)
        self.assertIn('data-export-source="200+实值因子池"', page.text)
        self.assertIn('data-export-date="2026-06-04"', page.text)
        self.assertIn('value="100"', page.text)

        limited_page = client.get(
            "/screener?date=2026-06-04&source_pool=quant_factor_snapshots&limit=30"
        )
        self.assertEqual(30, limited_page.text.count("data-factor-matrix-row"))
        self.assertIn("30 / 120", limited_page.text)

    def test_strategy_library_api_and_page_forms(self) -> None:
        db_path = harness.init_db(self.root)
        harness.init_day("2026-06-03", self.root)
        harness.ingest_day("2026-06-03", self.root, db_path)
        write_selection_observation(self.root)
        selection_path = self.root / "research_system" / "reports" / "selection_observation_panel.json"

        with patch("web.app.SELECTION_OBSERVATION_PATH", selection_path):
            client = TestClient(create_app(db_path, self.root))

            created = client.post("/api/strategies/", json={
                "name": "强门筛选策略",
                "source_page": "screener",
                "content": {
                    "filters": {"min_composite": 70, "require_no_gaps": True},
                    "strategy_meta": {"source_page": "screener"},
                },
            })
            self.assertEqual(200, created.status_code)
            self.assertTrue(created.json()["success"])
            strategy_id = created.json()["data"]["id"]
            self.assertIn("min_composite=70", created.json()["data"]["apply_url"])

            listed = client.get("/strategies/?source_page=screener")
            self.assertEqual(200, listed.status_code)
            self.assertEqual(1, listed.json()["total"])
            self.assertEqual("强门筛选策略", listed.json()["data"][0]["name"])

            voted = client.post(f"/strategies/{strategy_id}/vote", json={"vote": 1})
            self.assertEqual(200, voted.status_code)
            self.assertEqual(1, voted.json()["data"]["like_count"])
            self.assertEqual(1, voted.json()["data"]["user_vote"])

            saved_form = client.post("/screener/strategies/save", data={
                "redirect": "/screener?date=2026-06-03&min_composite=70",
                "name": "页面保存筛选策略",
                "source_pool": "strategy_mining_latest",
                "min_composite": "70",
                "min_industry": "80",
                "sort": "composite_desc",
                "limit": "20",
                "require_no_gaps": "true",
                "filter1_field": "current_price",
                "filter1_op": ">=",
                "filter1_value": "10",
                "filter2_field": "day_count",
                "filter2_op": ">=",
                "filter2_value": "2",
                "filter3_field": "return_1d_pct",
                "filter3_op": ">=",
                "filter3_value": "5",
                "advanced_limit": "5",
                "expression": "current_price >= 10 and return_1d_pct >= 5",
                "expression_limit": "5",
            }, follow_redirects=False)
            self.assertEqual(303, saved_form.status_code)
            self.assertIn("saved_strategy=true", saved_form.headers["location"])

            saved_screener = client.get("/api/strategies?source_page=screener&q=页面保存筛选策略")
            self.assertEqual(200, saved_screener.status_code)
            self.assertEqual(1, saved_screener.json()["total"])
            saved_content = saved_screener.json()["data"][0]["content"]
            self.assertEqual("strategy_mining_latest", saved_content["filters"]["source_pool"])
            self.assertEqual("return_1d_pct", saved_content["advanced_filters"][2]["field"])
            self.assertEqual("current_price >= 10 and return_1d_pct >= 5", saved_content["expression_params"]["expression"])
            self.assertIn("filter3_field=return_1d_pct", saved_screener.json()["data"][0]["apply_url"])
            self.assertIn("expression=current_price", saved_screener.json()["data"][0]["apply_url"])
            self.assertIn("expression_limit=5", saved_screener.json()["data"][0]["apply_url"])
            self.assertIn("source_pool=strategy_mining_latest", saved_screener.json()["data"][0]["apply_url"])

            page = client.get("/screener?date=2026-06-03&min_composite=70")
            self.assertEqual(200, page.status_code)
            self.assertIn("强门筛选策略", page.text)
            self.assertIn("页面保存筛选策略", page.text)
            self.assertIn("应用", page.text)

            backtest_form = client.post("/strategy-backtest/strategies/save", data={
                "redirect": "/strategy-backtest?strategy=manual_symbols&symbols=002463",
                "name": "页面保存回测策略",
                "strategy": "manual_symbols",
                "symbols": "002463",
                "initial_cash": "100000",
                "top_n": "3",
                "dsl": "universe: existing_positions\nwhere: current_price >= 10 and return_1d_pct >= 5\ntop_n: 3",
            }, follow_redirects=False)
            self.assertEqual(303, backtest_form.status_code)

            backtest_list = client.get("/api/strategies?source_page=backtest")
            self.assertEqual(200, backtest_list.status_code)
            self.assertEqual(1, backtest_list.json()["total"])
            self.assertIn("strategy=manual_symbols", backtest_list.json()["data"][0]["apply_url"])
            self.assertIn("dsl=universe", backtest_list.json()["data"][0]["apply_url"])
            self.assertIn("current_price", backtest_list.json()["data"][0]["content"]["dsl"])

            backtest_page = client.get("/strategy-backtest?strategy=manual_symbols&symbols=002463")
            self.assertEqual(200, backtest_page.status_code)
            self.assertIn("我的策略", backtest_page.text)
            self.assertIn("页面保存回测策略", backtest_page.text)

            deleted = client.delete(f"/api/strategies/{strategy_id}")
            self.assertEqual(200, deleted.status_code)
            self.assertTrue(deleted.json()["data"]["deleted"])

    def test_strategy_miner_executes_mimiwftt_rules_with_mock_eastmoney_data(self) -> None:
        market_path, kline_dir = write_strategy_mining_mocks(self.root)
        result = strategy_miner.mine_strategy(
            strategy=strategy_miner.MIMIWFTT_STRATEGY,
            mock_market=market_path,
            mock_kline_dir=kline_dir,
            market_limit=5,
            result_limit=5,
            require_trade_grade=False,
        )
        self.assertEqual("mock", result["market_status"]["data_quality"])
        self.assertEqual("fresh", result["data_quality"])
        self.assertTrue(result["market_data_trade_grade"])
        self.assertTrue(result["market_data_close_grade"])
        self.assertEqual("test_fixture_trade_grade", result["signal_scope"])
        self.assertEqual(1, result["hit_count"])
        self.assertEqual("000001", result["hits"][0]["symbol"])
        self.assertEqual("not_allowed_without_entry_card", result["hits"][0]["action_permission"])
        self.assertIn("测试夹具行情", result["hits"][0]["source_routes"])
        self.assertTrue(result["hits"][0]["rule_audit"])
        self.assertTrue(any(item["rule"] == "120日区间位置" for item in result["hits"][0]["rule_audit"]))
        self.assertEqual("trade_grade", result["data_readiness"]["state"])

    def test_strategy_miner_keeps_hits_when_required_trade_grade_passes(self) -> None:
        market_path, kline_dir = write_strategy_mining_mocks(self.root)
        result = strategy_miner.mine_strategy(
            strategy=strategy_miner.MIMIWFTT_STRATEGY,
            mock_market=market_path,
            mock_kline_dir=kline_dir,
            market_limit=5,
            result_limit=5,
            require_trade_grade=True,
        )
        self.assertEqual("trade_grade_required", result["execution_mode"])
        self.assertTrue(result["trade_grade_gate"]["required"])
        self.assertTrue(result["trade_grade_gate"]["passed"])
        self.assertEqual("trade_grade_visible", result["candidate_exposure"]["visible_candidate_scope"])
        self.assertTrue(result["candidate_exposure"]["trade_signal_eligible"])
        self.assertTrue(result["candidate_exposure"]["manual_plan_candidate_eligible"])
        self.assertFalse(result["candidate_exposure"]["direct_order_eligible"])
        self.assertEqual(1, result["hit_count"])
        self.assertEqual("000001", result["hits"][0]["symbol"])

    def test_strategy_miner_defaults_to_required_trade_grade(self) -> None:
        market_path, kline_dir = write_strategy_mining_mocks(self.root)
        result = strategy_miner.mine_strategy(
            strategy=strategy_miner.MIMIWFTT_STRATEGY,
            mock_market=market_path,
            mock_kline_dir=kline_dir,
            market_limit=5,
            result_limit=5,
        )
        self.assertEqual("trade_grade_required", result["execution_mode"])
        self.assertTrue(result["require_trade_grade"])
        self.assertTrue(result["trade_grade_gate"]["required"])
        self.assertEqual("trade_grade_visible", result["candidate_exposure"]["visible_candidate_scope"])
        self.assertTrue(result["candidate_exposure"]["manual_plan_candidate_eligible"])
        self.assertFalse(result["candidate_exposure"]["direct_order_eligible"])

    def test_strategy_miner_blocks_when_250_day_kline_is_missing(self) -> None:
        market_path, kline_dir = write_strategy_mining_mocks(self.root, days=40)
        result = strategy_miner.mine_strategy(
            strategy=strategy_miner.MIMIWFTT_STRATEGY,
            mock_market=market_path,
            mock_kline_dir=kline_dir,
            market_limit=5,
            result_limit=5,
            require_trade_grade=False,
        )
        self.assertEqual(0, result["hit_count"])
        self.assertTrue(result["blocked"])
        self.assertIn("历史K线不足250日", result["blocked"][0]["hard_blocks"][0])
        self.assertTrue(any(item["rule"] == "长期 K 线样本" and item["status"] == "block" for item in result["blocked"][0]["rule_audit"]))

    def test_symbol_snapshot_falls_back_to_stock_get_when_ulist_fails(self) -> None:
        def fake_eastmoney_request(hosts, path, params, timeout=12, retries=2):
            if path == "/api/qt/ulist.np/get":
                raise strategy_miner.StrategyMinerError("ulist route down")
            self.assertEqual("/api/qt/stock/get", path)
            return {
                "data": {
                    "f57": "002463",
                    "f58": "沪电股份",
                    "f43": 140.64,
                    "f44": 144.65,
                    "f45": 134.04,
                    "f46": 134.2,
                    "f47": 1101496,
                    "f48": 15332666433.54,
                    "f50": 1.14,
                    "f60": 134.2,
                    "f116": 126000000000,
                    "f117": 126000000000,
                    "f168": 5.8,
                    "f169": 6.44,
                    "f170": 4.8,
                    "f171": 7.9,
                },
            }, {"host": "push2.eastmoney.com"}

        with patch("tools.a_stock_strategy_miner.eastmoney_request_json", side_effect=fake_eastmoney_request):
            rows, status = strategy_miner.fetch_eastmoney_symbol_snapshot(["002463"])

        self.assertEqual("partial", status["data_quality"])
        self.assertEqual("eastmoney_ulist+stock_get", status["provider"])
        self.assertEqual(1, status["quote_count"])
        self.assertEqual("002463", rows[0]["symbol"])
        self.assertEqual("eastmoney_stock_get", rows[0]["provider"])
        self.assertTrue(status["route_warnings"])

    def test_market_snapshot_marks_eastmoney_delay_route(self) -> None:
        def fake_eastmoney_request(hosts, path, params, timeout=12, retries=2):
            self.assertEqual("/api/qt/clist/get", path)
            return {
                "data": {
                    "total": 1,
                    "diff": [{
                        "f12": "000001",
                        "f14": "测试趋势",
                        "f2": 13.0,
                        "f3": 2.5,
                        "f5": 300000,
                        "f6": 500000000,
                        "f8": 3.0,
                        "f10": 1.2,
                        "f18": 12.7,
                        "f20": 30000000000,
                        "f21": 20000000000,
                        "f62": 100000000,
                        "f100": "测试行业",
                        "f124": 1781595279,
                    }],
                },
            }, {"host": "push2delay.eastmoney.com", "host_tier": "delayed"}

        with patch("tools.a_stock_strategy_miner.eastmoney_request_json", side_effect=fake_eastmoney_request):
            rows, status = strategy_miner.fetch_eastmoney_market_snapshot(max_pages=1)

        self.assertEqual("delayed", status["data_quality"])
        self.assertEqual("eastmoney_delay_clist", status["provider"])
        self.assertEqual("eastmoney_delay_clist", rows[0]["provider"])

    def test_market_snapshot_reuses_delay_hosts_after_delay_route_selected(self) -> None:
        host_calls: list[tuple[str, ...]] = []

        def fake_eastmoney_request(hosts, path, params, timeout=12, retries=2):
            host_calls.append(hosts)
            page = int(params["pn"])
            return {
                "data": {
                    "total": 3,
                    "diff": [{
                        "f12": f"00000{page}",
                        "f14": "测试趋势",
                        "f2": 13.0,
                        "f3": 2.5,
                        "f5": 300000,
                        "f6": 500000000,
                        "f8": 3.0,
                        "f10": 1.2,
                        "f18": 12.7,
                        "f20": 30000000000,
                        "f21": 20000000000,
                        "f62": 100000000,
                        "f100": "测试行业",
                        "f124": 1781595279,
                    }],
                },
            }, {"host": "push2delay.eastmoney.com", "host_tier": "delayed"}

        with patch("tools.a_stock_strategy_miner.eastmoney_request_json", side_effect=fake_eastmoney_request):
            rows, status = strategy_miner.fetch_eastmoney_market_snapshot(page_size=1, max_pages=3)

        self.assertEqual(3, len(rows))
        self.assertEqual("delayed", status["data_quality"])
        self.assertEqual(strategy_miner.EASTMONEY_HOSTS, host_calls[0])
        self.assertEqual(strategy_miner.EASTMONEY_DELAY_HOSTS, host_calls[1])
        self.assertEqual(strategy_miner.EASTMONEY_DELAY_HOSTS, host_calls[2])

    def test_market_snapshot_defaults_to_full_eastmoney_pages(self) -> None:
        pages_seen: list[int] = []

        def fake_eastmoney_request(hosts, path, params, timeout=12, retries=2):
            self.assertEqual("/api/qt/clist/get", path)
            page = int(params["pn"])
            pages_seen.append(page)
            return {
                "data": {
                    "total": 3,
                    "diff": [{
                        "f12": f"00000{page}",
                        "f14": "测试趋势",
                        "f2": 13.0,
                        "f3": 2.5,
                        "f5": 300000,
                        "f6": 500000000,
                        "f8": 3.0,
                        "f10": 1.2,
                        "f18": 12.7,
                        "f20": 30000000000,
                        "f21": 20000000000,
                        "f62": 100000000,
                        "f100": "测试行业",
                        "f124": 1781595279,
                    }],
                },
            }, {"host": "push2.eastmoney.com", "host_tier": "realtime"}

        with patch("tools.a_stock_strategy_miner.eastmoney_request_json", side_effect=fake_eastmoney_request):
            rows, status = strategy_miner.fetch_eastmoney_market_snapshot(page_size=1)

        self.assertEqual(3, len(rows))
        self.assertEqual(0, status["max_pages"])
        self.assertEqual([1, 2, 3], pages_seen)

    def test_market_snapshot_parallelizes_large_full_page_scans(self) -> None:
        barrier = threading.Barrier(4)
        pages_seen: list[int] = []

        def fake_eastmoney_request(hosts, path, params, timeout=12, retries=2):
            self.assertEqual("/api/qt/clist/get", path)
            page = int(params["pn"])
            pages_seen.append(page)
            if page > 1:
                barrier.wait(timeout=2)
            return {
                "data": {
                    "total": 5,
                    "diff": [{
                        "f12": f"00000{page}",
                        "f14": "测试趋势",
                        "f2": 13.0,
                        "f3": 2.5,
                        "f5": 300000,
                        "f6": 500000000,
                        "f8": 3.0,
                        "f10": 1.2,
                        "f18": 12.7,
                        "f20": 30000000000,
                        "f21": 20000000000,
                        "f62": 100000000,
                        "f100": "测试行业",
                        "f124": 1781595279,
                    }],
                },
            }, {"host": "push2.eastmoney.com", "host_tier": "realtime"}

        with patch("tools.a_stock_strategy_miner.eastmoney_request_json", side_effect=fake_eastmoney_request):
            rows, status = strategy_miner.fetch_eastmoney_market_snapshot(page_size=1)

        self.assertEqual(5, len(rows))
        self.assertEqual("parallel_pages", status["execution"])
        self.assertEqual({1, 2, 3, 4, 5}, set(pages_seen))

    def test_market_snapshot_uses_actual_returned_page_size_for_full_scan(self) -> None:
        pages_seen: list[int] = []

        def fake_eastmoney_request(hosts, path, params, timeout=12, retries=2):
            self.assertEqual("/api/qt/clist/get", path)
            page = int(params["pn"])
            pages_seen.append(page)
            row_count = 50 if page == 3 else 100
            start = (page - 1) * 100
            return {
                "data": {
                    "total": 250,
                    "diff": [
                        {
                            "f12": f"{start + index:06d}",
                            "f14": "测试趋势",
                            "f2": 13.0,
                            "f3": 2.5,
                            "f5": 300000,
                            "f6": 500000000,
                            "f8": 3.0,
                            "f10": 1.2,
                            "f18": 12.7,
                            "f20": 30000000000,
                            "f21": 20000000000,
                            "f62": 100000000,
                            "f100": "测试行业",
                            "f124": 1781595279,
                        }
                        for index in range(row_count)
                    ],
                },
            }, {"host": "push2.eastmoney.com", "host_tier": "realtime"}

        with patch("tools.a_stock_strategy_miner.eastmoney_request_json", side_effect=fake_eastmoney_request):
            rows, status = strategy_miner.fetch_eastmoney_market_snapshot(page_size=200)

        self.assertEqual(250, len(rows))
        self.assertEqual([1, 2, 3], pages_seen)
        self.assertEqual(100, status["effective_page_size"])
        self.assertEqual(1.0, status["coverage_ratio"])

    def test_independent_quote_batches_run_concurrently(self) -> None:
        barrier = threading.Barrier(3)

        def fake_fetcher(chunk):
            barrier.wait(timeout=1)
            symbol = chunk[0]
            return {
                symbol: {
                    "symbol": symbol,
                    "price": 10.0,
                    "quote_time": "2026-06-16 10:00:00",
                },
            }, {"provider": "fake_quote", "quote_count": 1, "errors": []}

        quotes, status = strategy_miner.fetch_provider_quotes_batched(
            "fake_quote",
            fake_fetcher,
            ["000001", "000002", "000003"],
            batch_size=1,
            max_workers=3,
        )

        self.assertEqual(3, len(quotes))
        self.assertEqual(3, status["batch_count"])
        self.assertEqual(3, status["max_workers"])
        self.assertEqual("parallel_batch", status["execution"])
        self.assertFalse(status["errors"])

    def test_market_freshness_requires_realtime_source_for_trade_grade(self) -> None:
        live_now = datetime(2026, 6, 16, 10, 0, 0)
        delayed = strategy_miner.assess_market_freshness({
            "data_quality": "delayed",
            "host_tiers": ["delayed"],
            "latest_quote_time": "2026-06-16 09:59:30",
        }, now=live_now)
        self.assertFalse(delayed["market_data_trade_grade"])
        self.assertFalse(delayed["realtime_source"])

        realtime = strategy_miner.assess_market_freshness({
            "data_quality": "fresh",
            "host_tiers": ["realtime"],
            "latest_quote_time": "2026-06-16 09:59:30",
        }, now=live_now)
        self.assertTrue(realtime["market_data_trade_grade"])

        post_close = strategy_miner.assess_market_freshness({
            "data_quality": "delayed",
            "host_tiers": ["delayed"],
            "latest_quote_time": "2026-06-16 16:12:01",
        }, now=datetime(2026, 6, 16, 22, 0, 0))
        self.assertTrue(post_close["close_fresh"])
        self.assertFalse(post_close["market_data_trade_grade"])

    def test_market_session_state_converts_aware_time_to_china_timezone(self) -> None:
        utc_live = datetime(2026, 6, 16, 2, 0, 0, tzinfo=timezone.utc)
        utc_post_close = datetime(2026, 6, 16, 8, 0, 0, tzinfo=timezone.utc)

        self.assertEqual("live_session", strategy_miner.market_session_state(utc_live))
        self.assertEqual("post_close", strategy_miner.market_session_state(utc_post_close))

    def test_market_freshness_uses_china_timezone_for_aware_current_time(self) -> None:
        freshness = strategy_miner.assess_market_freshness({
            "data_quality": "fresh",
            "host_tiers": ["realtime"],
            "latest_quote_time": "2026-06-16 09:59:30",
        }, now=datetime(2026, 6, 16, 2, 0, 0, tzinfo=timezone.utc))

        self.assertEqual("live_session", freshness["session"])
        self.assertEqual(30, freshness["quote_age_seconds"])
        self.assertTrue(freshness["market_data_trade_grade"])

    def test_independent_quote_consensus_blocks_price_mismatch(self) -> None:
        consensus = strategy_miner.validate_independent_quote_consensus(
            {"symbol": "000001", "price": 100.0},
            {
                "sina_quote": {"000001": {"price": 100.1, "quote_time": "2026-06-16 15:00:00"}},
                "tencent_quote": {"000001": {"price": 100.05, "quote_time": "2026-06-16 15:00:00"}},
            },
        )
        self.assertEqual("validated", consensus["status"])
        self.assertEqual(2, consensus["validated_provider_count"])

        mismatch = strategy_miner.validate_independent_quote_consensus(
            {"symbol": "000001", "price": 100.0},
            {
                "sina_quote": {"000001": {"price": 100.1, "quote_time": "2026-06-16 15:00:00"}},
                "tencent_quote": {"000001": {"price": 101.0, "quote_time": "2026-06-16 15:00:00"}},
            },
        )
        self.assertEqual("mismatch", mismatch["status"])
        score = strategy_miner.score_mimiwftt_candidate(
            {
                "symbol": "000001",
                "name": "测试趋势",
                "price": 100.0,
                "pct_change": 2.5,
                "amount": 500000000,
                "turnover_rate": 3.0,
                "volume_ratio": 1.2,
                "main_net_inflow": 100000000,
                "float_market_cap": 20000000000,
                "amplitude": 3.0,
                "independent_quote_consensus": mismatch,
            },
            {
                "kline_days": 260,
                "ma20": 100,
                "ma60": 90,
                "ma250": 80,
                "price_vs_ma250_pct": 25,
                "position_120d_pct": 50,
                "pct_20d": 10,
                "pct_60d": 20,
                "quote_kline_validation": {"status": "validated"},
            },
        )
        self.assertEqual("blocked_data_quality", score["status"])
        self.assertIn("独立行情源价格不一致", "".join(score["hard_blocks"]))

    def test_realtime_quote_consensus_refreshes_delayed_quote_price(self) -> None:
        independent = {
            "sina_quote": {"000001": {
                "price": 101.0,
                "prev_close": 100.0,
                "high": 102.0,
                "low": 99.0,
                "amount": 600000000,
                "quote_time": "2026-06-16 10:00:20",
            }},
            "tencent_quote": {"000001": {
                "price": 101.1,
                "prev_close": 100.0,
                "high": 102.1,
                "low": 99.1,
                "amount": 610000000,
                "turnover_rate": 3.2,
                "quote_time": "2026-06-16 10:00:25",
            }},
        }
        consensus = strategy_miner.realtime_quote_consensus(
            {"symbol": "000001", "price": 99.0},
            independent,
            now=datetime(2026, 6, 16, 10, 1, 0),
        )
        self.assertEqual("validated", consensus["status"])
        self.assertTrue(consensus["live_fresh"])

        refreshed = strategy_miner.refresh_quote_with_realtime_consensus(
            {"symbol": "000001", "price": 99.0, "provider": "eastmoney_delay_clist"},
            independent,
        )
        self.assertTrue(refreshed["realtime_quote_refreshed"])
        self.assertAlmostEqual(101.05, refreshed["price"])
        self.assertIn("realtime_quote_consensus", refreshed["provider"])

    def test_live_quote_grade_does_not_override_delayed_universe_scan(self) -> None:
        permission = strategy_miner.build_signal_permission(
            "partial",
            {"data_quality": "delayed"},
            {"market_data_trade_grade": False, "close_fresh": False},
            kline_fallback_count=0,
            kline_errors=[],
            quote_kline_mismatch_count=0,
            independent_validated_count=1,
            independent_mismatch_count=0,
            live_quote_validated_count=1,
            live_quote_stale_count=0,
            evaluated_count=1,
        )
        self.assertFalse(permission["market_data_live_quote_grade"])
        self.assertFalse(permission["market_data_trade_grade"])
        self.assertEqual("none", permission["market_data_trade_grade_source"])
        self.assertEqual("research_observation_only", permission["signal_scope"])
        self.assertIn("行情未达到盘中实时交易级", "".join(permission["reasons"]))

    def test_independent_full_universe_live_consensus_can_be_trade_grade(self) -> None:
        permission = strategy_miner.build_signal_permission(
            "fresh",
            {"data_quality": "delayed"},
            {"market_data_trade_grade": False, "close_fresh": False},
            kline_fallback_count=0,
            kline_errors=[],
            quote_kline_mismatch_count=0,
            independent_validated_count=5,
            independent_mismatch_count=0,
            live_quote_validated_count=5,
            live_quote_stale_count=0,
            evaluated_count=5,
            universe_realtime_evaluated_count=100,
            universe_live_validated_count=100,
            universe_close_validated_count=0,
            universe_realtime_refreshed_count=100,
            universe_realtime_mismatch_count=0,
            universe_realtime_state="live",
            report_live_freshness={
                "live_fresh": True,
                "latest_quote_time": "2026-06-16 10:00:30",
                "quote_age_seconds": 30,
                "max_live_age_seconds": 180,
            },
        )
        self.assertTrue(permission["market_data_trade_grade"])
        self.assertTrue(permission["market_data_live_quote_grade"])
        self.assertEqual("independent_full_universe_live_consensus", permission["market_data_trade_grade_source"])

    def test_universe_refresh_quarantines_small_non_candidate_mismatches(self) -> None:
        quote_time = strategy_miner.now_text()
        quotes = []
        sina_quotes = {}
        tencent_quotes = {}
        for index in range(100):
            symbol = f"000{index + 1:03d}"
            price = 10.0 + index / 100
            quotes.append({
                "symbol": symbol,
                "name": f"测试{index + 1}",
                "price": price,
                "pct_change": 2.0,
                "amount": 100000000 + index,
                "turnover_rate": 2.5,
                "provider": "eastmoney_delay_clist",
                "quote_time": quote_time,
            })
            base_quote = {
                "symbol": symbol,
                "price": price,
                "prev_close": price - 0.1,
                "open": price - 0.05,
                "high": price + 0.2,
                "low": price - 0.2,
                "amount": 100000000 + index,
                "turnover_rate": 2.5,
                "quote_time": quote_time,
            }
            sina_quotes[symbol] = {**base_quote, "provider": "sina_quote"}
            tencent_quotes[symbol] = {**base_quote, "provider": "tencent_quote"}
        tencent_quotes["000001"]["price"] = 10.5

        with patch("tools.a_stock_strategy_miner.market_session_state", return_value="live_session"):
            refreshed, consensus = strategy_miner.refresh_market_quotes_with_independent_consensus(
                quotes,
                {"sina_quote": sina_quotes, "tencent_quote": tencent_quotes},
            )

        self.assertEqual("live_quarantined", consensus["state"])
        self.assertEqual(1, consensus["mismatch_count"])
        self.assertEqual(1, consensus["quarantined_count"])
        self.assertEqual(0.01, consensus["mismatch_ratio"])
        prefiltered = strategy_miner.prefilter_quotes(refreshed, 100, require_realtime_validated=True)
        self.assertNotIn("000001", {item["symbol"] for item in prefiltered})

    def test_live_quarantined_universe_can_be_trade_grade_when_candidates_are_clean(self) -> None:
        permission = strategy_miner.build_signal_permission(
            "fresh",
            {"data_quality": "delayed"},
            {"market_data_trade_grade": False, "close_fresh": False},
            kline_fallback_count=0,
            kline_errors=[],
            quote_kline_mismatch_count=0,
            independent_validated_count=5,
            independent_mismatch_count=0,
            live_quote_validated_count=5,
            live_quote_stale_count=0,
            evaluated_count=5,
            universe_realtime_evaluated_count=100,
            universe_live_validated_count=99,
            universe_close_validated_count=0,
            universe_realtime_refreshed_count=99,
            universe_realtime_mismatch_count=1,
            universe_realtime_state="live_quarantined",
            report_live_freshness={
                "live_fresh": True,
                "latest_quote_time": "2026-06-16 10:00:30",
                "quote_age_seconds": 30,
                "max_live_age_seconds": 180,
            },
        )

        self.assertTrue(permission["market_data_trade_grade"])
        self.assertEqual("independent_full_universe_live_consensus", permission["market_data_trade_grade_source"])

    def test_live_quarantined_universe_blocks_when_quarantine_ratio_is_too_high(self) -> None:
        permission = strategy_miner.build_signal_permission(
            "fresh",
            {"data_quality": "delayed"},
            {"market_data_trade_grade": False, "close_fresh": False},
            kline_fallback_count=0,
            kline_errors=[],
            quote_kline_mismatch_count=0,
            independent_validated_count=5,
            independent_mismatch_count=0,
            live_quote_validated_count=5,
            live_quote_stale_count=0,
            evaluated_count=5,
            universe_realtime_evaluated_count=100,
            universe_live_validated_count=98,
            universe_close_validated_count=0,
            universe_realtime_refreshed_count=98,
            universe_realtime_mismatch_count=2,
            universe_realtime_state="live_quarantined",
            report_live_freshness={
                "live_fresh": True,
                "latest_quote_time": "2026-06-16 10:00:30",
                "quote_age_seconds": 30,
                "max_live_age_seconds": 180,
            },
        )

        self.assertFalse(permission["market_data_trade_grade"])
        self.assertEqual("none", permission["market_data_trade_grade_source"])
        self.assertIn("全市场扫描截面未达到盘中实时覆盖", "".join(permission["reasons"]))

    def test_quarantined_universe_still_blocks_candidate_mismatch_and_route_errors(self) -> None:
        candidate_mismatch = strategy_miner.build_signal_permission(
            "fresh",
            {"data_quality": "delayed"},
            {"market_data_trade_grade": False, "close_fresh": False},
            kline_fallback_count=0,
            kline_errors=[],
            quote_kline_mismatch_count=0,
            independent_validated_count=4,
            independent_mismatch_count=1,
            live_quote_validated_count=5,
            live_quote_stale_count=0,
            evaluated_count=5,
            universe_realtime_evaluated_count=100,
            universe_live_validated_count=99,
            universe_close_validated_count=0,
            universe_realtime_refreshed_count=99,
            universe_realtime_mismatch_count=1,
            universe_realtime_state="live_quarantined",
            report_live_freshness={
                "live_fresh": True,
                "latest_quote_time": "2026-06-16 10:00:30",
                "quote_age_seconds": 30,
                "max_live_age_seconds": 180,
            },
        )
        self.assertFalse(candidate_mismatch["market_data_trade_grade"])
        self.assertIn("候选的独立行情源价格不一致", "".join(candidate_mismatch["reasons"]))

        route_error = strategy_miner.build_signal_permission(
            "fresh",
            {"data_quality": "delayed"},
            {"market_data_trade_grade": False, "close_fresh": False},
            kline_fallback_count=0,
            kline_errors=[],
            quote_kline_mismatch_count=0,
            independent_validated_count=5,
            independent_mismatch_count=0,
            live_quote_validated_count=5,
            live_quote_stale_count=0,
            evaluated_count=5,
            universe_realtime_evaluated_count=100,
            universe_live_validated_count=99,
            universe_close_validated_count=0,
            universe_realtime_refreshed_count=99,
            universe_realtime_mismatch_count=1,
            universe_realtime_state="live_quarantined",
            report_live_freshness={
                "live_fresh": True,
                "latest_quote_time": "2026-06-16 10:00:30",
                "quote_age_seconds": 30,
                "max_live_age_seconds": 180,
            },
            independent_route_errors=["sina_quote batch 2: TimeoutError"],
        )
        self.assertFalse(route_error["market_data_trade_grade"])
        self.assertIn("独立行情批次存在", "".join(route_error["reasons"]))

    def test_data_readiness_accepts_live_quarantined_full_universe_consensus(self) -> None:
        permission = {
            "market_data_trade_grade": True,
            "market_data_close_grade": False,
            "market_data_live_quote_grade": True,
            "market_data_trade_grade_source": "independent_full_universe_live_consensus",
        }
        readiness = strategy_miner.build_data_readiness(
            "fresh",
            {"provider": "eastmoney_delay_clist", "data_quality": "delayed", "quote_count": 100, "latest_quote_time": "2026-06-16 10:00:00"},
            {"market_data_trade_grade": False, "session": "live_session", "quote_age_seconds": 360, "realtime_source": False},
            permission,
            kline_fallback_count=0,
            kline_errors=[],
            quote_kline_mismatch_count=0,
            independent_validated_count=5,
            independent_mismatch_count=0,
            live_quote_validated_count=5,
            live_quote_stale_count=0,
            evaluated_count=5,
            universe_realtime_evaluated_count=100,
            universe_live_validated_count=99,
            universe_close_validated_count=0,
            universe_realtime_refreshed_count=99,
            universe_realtime_mismatch_count=1,
            universe_realtime_state="live_quarantined",
            report_live_freshness={
                "live_fresh": True,
                "latest_quote_time": "2026-06-16 10:00:30",
                "quote_age_seconds": 30,
                "max_live_age_seconds": 180,
            },
        )

        self.assertEqual("trade_grade", readiness["state"])
        checks = {item["name"]: item for item in readiness["checks"]}
        self.assertEqual("pass", checks["universe_realtime_refresh"]["status"])
        self.assertTrue(checks["universe_realtime_refresh"]["observed"]["quarantine_allowed"])
        self.assertEqual(1, checks["universe_realtime_refresh"]["observed"]["quarantined_count"])

    def test_report_age_blocks_stale_live_consensus_from_trade_grade(self) -> None:
        permission = strategy_miner.build_signal_permission(
            "fresh",
            {"data_quality": "delayed"},
            {"market_data_trade_grade": False, "close_fresh": False},
            kline_fallback_count=0,
            kline_errors=[],
            quote_kline_mismatch_count=0,
            independent_validated_count=5,
            independent_mismatch_count=0,
            live_quote_validated_count=5,
            live_quote_stale_count=0,
            evaluated_count=5,
            universe_realtime_evaluated_count=100,
            universe_live_validated_count=100,
            universe_close_validated_count=0,
            universe_realtime_refreshed_count=100,
            universe_realtime_mismatch_count=0,
            universe_realtime_state="live",
            report_live_freshness={
                "live_fresh": False,
                "latest_quote_time": "2026-06-16 10:00:30",
                "quote_age_seconds": 240,
                "max_live_age_seconds": 180,
            },
        )

        self.assertFalse(permission["market_data_trade_grade"])
        self.assertFalse(permission["market_data_live_quote_grade"])
        self.assertEqual("none", permission["market_data_trade_grade_source"])
        self.assertIn("报告生成时行情已超过实时年龄窗口", "".join(permission["reasons"]))

    def test_data_readiness_lists_trade_grade_blockers(self) -> None:
        permission = {
            "market_data_trade_grade": False,
            "market_data_close_grade": True,
            "market_data_live_quote_grade": False,
        }
        readiness = strategy_miner.build_data_readiness(
            "partial",
            {"provider": "eastmoney_delay_clist", "data_quality": "delayed", "quote_count": 20, "latest_quote_time": "2026-06-16 16:12:01"},
            {"market_data_trade_grade": False, "session": "post_close", "quote_age_seconds": 24000, "realtime_source": False},
            permission,
            kline_fallback_count=5,
            kline_errors=[],
            quote_kline_mismatch_count=0,
            independent_validated_count=5,
            independent_mismatch_count=0,
            live_quote_validated_count=0,
            live_quote_stale_count=5,
            evaluated_count=5,
        )
        self.assertEqual("close_grade", readiness["state"])
        self.assertIn("universe_freshness", readiness["blocking_checks"])
        self.assertIn("live_shortlist_refresh", readiness["soft_checks"])
        self.assertIn("kline_route", readiness["soft_checks"])

    def test_data_readiness_accepts_independent_full_universe_live_consensus(self) -> None:
        permission = {
            "market_data_trade_grade": True,
            "market_data_close_grade": False,
            "market_data_live_quote_grade": True,
            "market_data_trade_grade_source": "independent_full_universe_live_consensus",
        }
        readiness = strategy_miner.build_data_readiness(
            "fresh",
            {"provider": "eastmoney_delay_clist", "data_quality": "delayed", "quote_count": 100, "latest_quote_time": "2026-06-16 10:00:00"},
            {"market_data_trade_grade": False, "session": "live_session", "quote_age_seconds": 360, "realtime_source": False},
            permission,
            kline_fallback_count=0,
            kline_errors=[],
            quote_kline_mismatch_count=0,
            independent_validated_count=5,
            independent_mismatch_count=0,
            live_quote_validated_count=5,
            live_quote_stale_count=0,
            evaluated_count=5,
            universe_realtime_evaluated_count=100,
            universe_live_validated_count=100,
            universe_close_validated_count=0,
            universe_realtime_refreshed_count=100,
            universe_realtime_mismatch_count=0,
            universe_realtime_state="live",
            report_live_freshness={
                "live_fresh": True,
                "latest_quote_time": "2026-06-16 10:00:30",
                "quote_age_seconds": 30,
                "max_live_age_seconds": 180,
            },
        )
        self.assertEqual("trade_grade", readiness["state"])
        self.assertNotIn("universe_freshness", readiness["blocking_checks"])
        checks = {item["name"]: item for item in readiness["checks"]}
        self.assertEqual("pass", checks["universe_freshness"]["status"])
        self.assertEqual("pass", checks["report_live_age"]["status"])
        self.assertTrue(checks["universe_freshness"]["observed"]["independent_full_universe_live_grade"])

    def test_quote_kline_validation_blocks_mismatched_price_systems(self) -> None:
        validation = strategy_miner.validate_quote_against_kline(
            [{"date": "2026-06-16", "close": 100.0}],
            {"quote_time": "2026-06-16 10:00:00", "price": 102.5},
        )
        self.assertEqual("mismatch", validation["status"])
        score = strategy_miner.score_mimiwftt_candidate(
            {
                "symbol": "000001",
                "name": "测试趋势",
                "price": 102.5,
                "pct_change": 2.5,
                "amount": 500000000,
                "turnover_rate": 3.0,
                "volume_ratio": 1.2,
                "main_net_inflow": 100000000,
                "float_market_cap": 20000000000,
                "amplitude": 3.0,
            },
            {
                "kline_days": 260,
                "ma20": 100,
                "ma60": 90,
                "ma250": 80,
                "price_vs_ma250_pct": 28,
                "position_120d_pct": 50,
                "pct_20d": 10,
                "pct_60d": 20,
                "quote_kline_validation": validation,
            },
        )
        self.assertIn("数据体系不一致", "".join(score["hard_blocks"]))

    def test_strategy_miner_marks_close_grade_when_post_close_sources_align(self) -> None:
        market_path, kline_dir = write_strategy_mining_mocks(self.root)
        market_rows, market_status = strategy_miner.load_mock_market(market_path)
        for row in market_rows:
            row["provider"] = "eastmoney_delay_clist"
            row["quote_time"] = "2026-06-16 15:00:00"
        market_status.update({
            "provider": "eastmoney_delay_clist",
            "data_quality": "delayed",
            "latest_quote_time": "2026-06-16 15:00:00",
            "host_tiers": ["delayed"],
            "fetched_at": "2026-06-16 16:12:01",
            "errors": [],
        })
        kline_rows = strategy_miner.load_mock_klines("000001", kline_dir) or []
        kline_rows[-1].update({
            "date": "2026-06-16",
            "close": 13.0,
            "high": 13.2,
            "low": 12.8,
        })

        def fake_strategy_klines(symbol, days=420, mock_kline_dir=None, quote=None,
                                 baostock_session=None, eastmoney_disabled_error=None):
            self.assertEqual("000001", symbol)
            return kline_rows, {
                "provider": "baostock_qfq_fallback",
                "symbol": symbol,
                "days": len(kline_rows),
                "fallback": True,
                "quote_merged": True,
                "quote_kline_validation": {
                    "status": "validated",
                    "quote_date": "2026-06-16",
                    "kline_date": "2026-06-16",
                    "quote_price": 13.0,
                    "kline_close": 13.0,
                    "diff_pct": 0.0,
                },
            }

        def fake_independent_quotes(symbols):
            self.assertEqual(["000001", "000002"], symbols)
            return {
                "sina_quote": {
                    "000001": {"price": 13.0, "quote_time": "2026-06-16 15:00:00"},
                    "000002": {"price": 20.0, "quote_time": "2026-06-16 15:00:00"},
                },
                "tencent_quote": {
                    "000001": {"price": 13.0, "quote_time": "2026-06-16 15:00:00"},
                    "000002": {"price": 20.0, "quote_time": "2026-06-16 15:00:00"},
                },
            }, {"providers": [{"provider": "sina_quote"}, {"provider": "tencent_quote"}], "provider_count": 2, "errors": []}

        with patch("tools.a_stock_strategy_miner.fetch_eastmoney_market_snapshot", return_value=(market_rows, market_status)), \
             patch("tools.a_stock_strategy_miner.fetch_strategy_klines", side_effect=fake_strategy_klines), \
             patch("tools.a_stock_strategy_miner.fetch_independent_quotes", side_effect=fake_independent_quotes), \
             patch("tools.a_stock_strategy_miner.assess_market_freshness", return_value={
                 "session": "post_close",
                 "latest_quote_time": "2026-06-16 15:00:00",
                 "quote_age_seconds": 3600,
                 "realtime_source": False,
                 "live_fresh": False,
                 "close_fresh": True,
                 "market_data_trade_grade": False,
             }):
            result = strategy_miner.mine_strategy(
                strategy=strategy_miner.MIMIWFTT_STRATEGY,
                market_limit=5,
                result_limit=5,
                require_trade_grade=False,
            )

        self.assertFalse(result["market_data_trade_grade"])
        self.assertTrue(result["market_data_close_grade"])
        self.assertEqual("close_grade_research_candidate", result["signal_scope"])
        self.assertEqual(1, result["hit_count"])
        self.assertEqual(1, result["independent_quote_consensus"]["validated_count"])
        self.assertEqual(0, result["kline_status"]["quote_kline_mismatch_count"])
        self.assertEqual("validated", result["hits"][0]["quote"]["independent_quote_consensus"]["status"])

    def test_strategy_miner_prefilters_after_universe_realtime_refresh(self) -> None:
        market_rows = [
            {
                "symbol": "000001",
                "name": "延迟高额",
                "price": 10.0,
                "pct_change": 2.0,
                "prev_close": 9.8,
                "high": 10.2,
                "low": 9.7,
                "open": 9.8,
                "amount": 900000000,
                "turnover_rate": 3.0,
                "volume_ratio": 1.1,
                "main_net_inflow": 200000000,
                "float_market_cap": 20000000000,
                "market_cap": 25000000000,
                "amplitude": 4.0,
                "industry": "测试行业",
                "provider": "eastmoney_delay_clist",
                "quote_time": "2026-06-16 10:00:00",
            },
            {
                "symbol": "000002",
                "name": "实时放量",
                "price": 10.0,
                "pct_change": 0.5,
                "prev_close": 9.95,
                "high": 10.1,
                "low": 9.9,
                "open": 9.95,
                "amount": 70000000,
                "turnover_rate": 1.0,
                "volume_ratio": 1.0,
                "main_net_inflow": 100000000,
                "float_market_cap": 20000000000,
                "market_cap": 25000000000,
                "amplitude": 2.0,
                "industry": "测试行业",
                "provider": "eastmoney_delay_clist",
                "quote_time": "2026-06-16 10:00:00",
            },
        ]
        market_status = {
            "provider": "eastmoney_delay_clist",
            "data_quality": "delayed",
            "quote_count": 2,
            "total": 2,
            "latest_quote_time": "2026-06-16 10:00:00",
            "host_tiers": ["delayed"],
            "errors": [],
            "fetched_at": "2026-06-16 10:01:00",
        }

        def fake_independent_quotes(symbols):
            self.assertEqual(["000001", "000002"], symbols)
            quotes = {
                "000001": {
                    "price": 9.5,
                    "prev_close": 10.0,
                    "open": 9.9,
                    "high": 10.0,
                    "low": 9.4,
                    "amount": 50000000,
                    "turnover_rate": 0.4,
                    "volume_hands": 50000,
                    "quote_time": "2026-06-16 10:00:30",
                },
                "000002": {
                    "price": 10.3,
                    "prev_close": 10.0,
                    "open": 10.0,
                    "high": 10.4,
                    "low": 9.9,
                    "amount": 700000000,
                    "turnover_rate": 3.5,
                    "volume_hands": 700000,
                    "quote_time": "2026-06-16 10:00:30",
                },
            }
            return {
                "sina_quote": {symbol: {**item, "provider": "sina_quote"} for symbol, item in quotes.items()},
                "tencent_quote": {symbol: {**item, "provider": "tencent_quote"} for symbol, item in quotes.items()},
            }, {"providers": [{"provider": "sina_quote"}, {"provider": "tencent_quote"}], "provider_count": 2, "errors": []}

        called_symbols: list[str] = []

        def fake_strategy_klines(symbol, days=420, mock_kline_dir=None, quote=None,
                                 baostock_session=None, eastmoney_disabled_error=None):
            called_symbols.append(symbol)
            self.assertEqual("000002", symbol)
            rows = [
                {
                    "date": f"2025-01-{(index % 28) + 1:02d}",
                    "open": 10.0,
                    "close": 10.0,
                    "high": 10.5,
                    "low": 9.5,
                    "amount": 100000000,
                    "turnover_rate": 2.0,
                }
                for index in range(260)
            ]
            rows[-1]["date"] = "2026-06-16"
            rows[-1]["close"] = 10.3
            return rows, {
                "provider": "eastmoney_kline",
                "symbol": symbol,
                "days": len(rows),
                "fallback": False,
                "quote_merged": True,
                "quote_kline_validation": {
                    "status": "validated",
                    "quote_date": "2026-06-16",
                    "kline_date": "2026-06-16",
                    "quote_price": 10.3,
                    "kline_close": 10.3,
                    "diff_pct": 0.0,
                },
            }

        with patch("tools.a_stock_strategy_miner.fetch_eastmoney_market_snapshot", return_value=(market_rows, market_status)), \
             patch("tools.a_stock_strategy_miner.fetch_independent_quotes", side_effect=fake_independent_quotes), \
             patch("tools.a_stock_strategy_miner.fetch_strategy_klines", side_effect=fake_strategy_klines), \
             patch("tools.a_stock_strategy_miner.assess_market_freshness", return_value={
                 "session": "live_session",
                 "latest_quote_time": "2026-06-16 10:00:30",
                 "quote_age_seconds": 30,
                 "realtime_source": False,
                 "live_fresh": False,
                 "close_fresh": False,
                 "market_data_trade_grade": False,
             }):
            result = strategy_miner.mine_strategy(
                strategy=strategy_miner.MIMIWFTT_STRATEGY,
                market_limit=1,
                result_limit=5,
                require_trade_grade=False,
            )

        self.assertEqual(["000002"], called_symbols)
        self.assertEqual(1, result["evaluated_count"])
        self.assertEqual("000002", result["all_candidates"][0]["symbol"])
        self.assertEqual(700000000, result["all_candidates"][0]["quote"]["amount"])
        self.assertEqual("validated_stale", result["universe_realtime_consensus"]["state"])
        self.assertEqual(2, result["universe_realtime_consensus"]["refreshed_count"])

    def test_strategy_miner_fetches_candidate_klines_concurrently(self) -> None:
        market_path, _ = write_strategy_mining_mocks(self.root)
        payload = json.loads(market_path.read_text(encoding="utf-8"))
        payload["data"]["diff"][1]["f3"] = 2.0
        market_path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        barrier = threading.Barrier(2)
        called: list[str] = []

        def fake_strategy_klines(symbol, days=420, mock_kline_dir=None, quote=None,
                                 baostock_session=None, eastmoney_disabled_error=None):
            called.append(symbol)
            barrier.wait(timeout=1)
            price = strategy_miner.clean_number((quote or {}).get("price")) or 13.0
            rows = [
                {
                    "date": f"2025-01-{(index % 28) + 1:02d}",
                    "open": price,
                    "close": price,
                    "high": price * 1.01,
                    "low": price * 0.99,
                    "amount": 100000000,
                    "turnover_rate": 2.0,
                }
                for index in range(260)
            ]
            rows[-1]["date"] = strategy_miner.now_text()[:10]
            return rows, {
                "provider": "mock_parallel_kline",
                "symbol": symbol,
                "days": len(rows),
                "fallback": False,
                "quote_merged": True,
                "quote_kline_validation": {
                    "status": "validated",
                    "quote_date": rows[-1]["date"],
                    "kline_date": rows[-1]["date"],
                    "quote_price": price,
                    "kline_close": price,
                    "diff_pct": 0.0,
                },
            }

        with patch("tools.a_stock_strategy_miner.fetch_strategy_klines", side_effect=fake_strategy_klines):
            result = strategy_miner.mine_strategy(
                strategy=strategy_miner.MIMIWFTT_STRATEGY,
                mock_market=market_path,
                market_limit=2,
                result_limit=5,
            )

        self.assertEqual({"000001", "000002"}, set(called))
        self.assertFalse(result["kline_errors"])
        self.assertEqual(2, result["evaluated_count"])

    def test_strategy_mining_api_exposes_live_grade_candidates_without_trade_permission(self) -> None:
        db_path = harness.init_db(self.root)
        harness.init_day("2026-06-03", self.root)
        market_path, kline_dir = write_strategy_mining_mocks(self.root)
        market_rows, _ = strategy_miner.load_mock_market(market_path)
        quote_time = strategy_miner.now_text()
        quote_date = quote_time[:10]
        for row in market_rows:
            row["provider"] = "eastmoney_delay_clist"
            row["quote_time"] = "2026-06-16 10:00:00"
        market_rows[0]["price"] = 12.8
        market_status = {
            "provider": "eastmoney_delay_clist",
            "data_quality": "delayed",
            "quote_count": len(market_rows),
            "total": len(market_rows),
            "coverage_ratio": 1.0,
            "latest_quote_time": "2026-06-16 10:00:00",
            "host_tiers": ["delayed"],
            "errors": [],
            "fetched_at": quote_time,
        }

        def fake_independent_quotes(symbols):
            self.assertEqual(["000001", "000002"], symbols)
            live_quotes = {
                "000001": {
                    "symbol": "000001",
                    "price": 13.0,
                    "prev_close": 12.7,
                    "open": 12.9,
                    "high": 13.2,
                    "low": 12.8,
                    "amount": 500000000,
                    "turnover_rate": 3.0,
                    "volume_hands": 300000,
                    "quote_time": quote_time,
                },
                "000002": {
                    "symbol": "000002",
                    "price": 20.0,
                    "prev_close": 18.2,
                    "open": 18.2,
                    "high": 20.0,
                    "low": 18.0,
                    "amount": 400000000,
                    "turnover_rate": 5.0,
                    "volume_hands": 200000,
                    "quote_time": quote_time,
                },
            }
            return {
                "sina_quote": {symbol: {**item, "provider": "sina_quote"} for symbol, item in live_quotes.items()},
                "tencent_quote": {symbol: {**item, "provider": "tencent_quote"} for symbol, item in live_quotes.items()},
            }, {
                "providers": [
                    {"provider": "sina_quote", "execution": "parallel_batch", "quote_count": 2},
                    {"provider": "tencent_quote", "execution": "parallel_batch", "quote_count": 2},
                ],
                "provider_count": 2,
                "errors": [],
            }

        def fake_strategy_klines(symbol, days=420, mock_kline_dir=None, quote=None,
                                 baostock_session=None, eastmoney_disabled_error=None):
            rows = strategy_miner.load_mock_klines(symbol, kline_dir) or []
            price = strategy_miner.clean_number((quote or {}).get("price")) or 13.0
            rows[-1].update({
                "date": quote_date,
                "close": price,
                "high": price * 1.01,
                "low": price * 0.99,
            })
            return rows, {
                "provider": "eastmoney_kline",
                "symbol": symbol,
                "days": len(rows),
                "fallback": False,
                "quote_merged": True,
                "quote_kline_validation": {
                    "status": "validated",
                    "quote_date": quote_date,
                    "kline_date": quote_date,
                    "quote_price": price,
                    "kline_close": price,
                    "diff_pct": 0.0,
                },
            }

        client = TestClient(create_app(db_path, self.root))
        with patch("tools.a_stock_strategy_miner.fetch_eastmoney_market_snapshot", return_value=(market_rows, market_status)), \
             patch("tools.a_stock_strategy_miner.fetch_independent_quotes", side_effect=fake_independent_quotes), \
             patch("tools.a_stock_strategy_miner.fetch_strategy_klines", side_effect=fake_strategy_klines), \
             patch("tools.a_stock_strategy_miner.market_session_state", return_value="live_session"):
            api = client.get("/api/strategy-mining?symbols=&market_limit=5&result_limit=5")

        self.assertEqual(200, api.status_code)
        result = api.json()
        self.assertEqual("trade_grade_required", result["execution_mode"])
        self.assertTrue(result["trade_grade_gate"]["passed"])
        self.assertEqual("passed", result["trade_grade_gate"]["state"])
        self.assertEqual("independent_full_universe_live_consensus", result["market_data_trade_grade_source"])
        self.assertEqual("trade_grade_visible", result["candidate_exposure"]["visible_candidate_scope"])
        self.assertTrue(result["candidate_exposure"]["trade_signal_eligible"])
        self.assertTrue(result["candidate_exposure"]["manual_plan_candidate_eligible"])
        self.assertFalse(result["candidate_exposure"]["direct_order_eligible"])
        self.assertTrue(result["candidate_exposure"]["requires_entry_card"])
        self.assertTrue(result["candidate_exposure"]["requires_pre_trade_check"])
        self.assertEqual(1, result["hit_count"])
        self.assertEqual("000001", result["hits"][0]["symbol"])
        self.assertEqual("not_allowed_without_entry_card", result["hits"][0]["action_permission"])
        self.assertIn("Sina/Tencent盘中实时共识行情", result["hits"][0]["source_routes"][0])
        self.assertIn("候选价已由 Sina/Tencent 独立行情共识刷新", "".join(result["hits"][0]["evidence_gaps"]))
        self.assertEqual(13.0, result["hits"][0]["quote"]["price"])
        self.assertEqual(12.8, result["hits"][0]["quote"]["eastmoney_quote_consensus"]["base_price"])
        self.assertEqual("eastmoney_delay_clist", result["hits"][0]["quote"]["eastmoney_quote_consensus"]["base_provider"])
        self.assertEqual("mismatch", result["hits"][0]["quote"]["eastmoney_quote_consensus"]["status"])
        self.assertEqual("validated", result["hits"][0]["quote"]["independent_quote_consensus"]["status"])
        self.assertEqual("validated", result["hits"][0]["quote"]["realtime_quote_consensus"]["status"])
        self.assertTrue(result["hits"][0]["quote"]["realtime_quote_consensus"]["live_fresh"])
        self.assertTrue(result["report_live_freshness"]["live_fresh"])
        self.assertEqual("pass", {item["name"]: item for item in result["data_readiness"]["checks"]}["report_live_age"]["status"])
        self.assertEqual("live", result["universe_realtime_consensus"]["state"])
        self.assertEqual(2, result["universe_realtime_consensus"]["live_validated_count"])
        self.assertIn("建仓卡", "".join(result["candidate_exposure"]["warnings"]))

    def test_strategy_miner_falls_back_to_baostock_kline_when_eastmoney_kline_fails(self) -> None:
        market_path, kline_dir = write_strategy_mining_mocks(self.root)
        fallback_rows = strategy_miner.load_mock_klines("000001", kline_dir)

        with patch("tools.a_stock_strategy_miner.fetch_eastmoney_klines", side_effect=strategy_miner.StrategyMinerError("eastmoney kline down")), \
             patch("tools.a_stock_strategy_miner.fetch_tencent_klines", side_effect=strategy_miner.StrategyMinerError("tencent kline down")), \
             patch("tools.a_stock_strategy_miner.fetch_baostock_klines", return_value=(fallback_rows, {
                 "provider": "baostock_qfq",
                 "symbol": "000001",
                 "days": len(fallback_rows),
                 "fallback": True,
             })):
            result = strategy_miner.mine_strategy(
                strategy=strategy_miner.MIMIWFTT_STRATEGY,
                mock_market=market_path,
                market_limit=5,
                result_limit=5,
                require_trade_grade=False,
            )

        self.assertEqual("partial", result["data_quality"])
        self.assertFalse(result["market_data_trade_grade"])
        self.assertEqual("research_observation_only", result["signal_scope"])
        self.assertEqual("research_visible", result["candidate_exposure"]["visible_candidate_scope"])
        self.assertFalse(result["candidate_exposure"]["trade_signal_eligible"])
        self.assertFalse(result["candidate_exposure"]["manual_plan_candidate_eligible"])
        self.assertFalse(result["candidate_exposure"]["direct_order_eligible"])
        self.assertTrue(any("研究模式" in item for item in result["candidate_exposure"]["warnings"]))
        self.assertEqual(1, result["kline_status"]["fallback_count"])
        self.assertEqual(0, result["kline_status"]["quote_kline_mismatch_count"])
        self.assertEqual(["baostock_qfq_fallback"], result["kline_status"]["providers"])
        self.assertEqual(0, result["hit_count"])
        self.assertEqual(1, result["watch_count"])
        self.assertEqual("watch_only_data_quality", result["watch_only"][0]["status"])
        self.assertEqual("research_only_due_to_data_quality", result["watch_only"][0]["action_permission"])
        self.assertIn("Baostock前复权日K兜底", result["watch_only"][0]["source_routes"])

    def test_strategy_miner_uses_tencent_kline_before_baostock_when_eastmoney_fails(self) -> None:
        market_path, kline_dir = write_strategy_mining_mocks(self.root)
        tencent_rows = strategy_miner.load_mock_klines("000001", kline_dir)

        with patch("tools.a_stock_strategy_miner.fetch_eastmoney_klines", side_effect=strategy_miner.StrategyMinerError("eastmoney kline down")), \
             patch("tools.a_stock_strategy_miner.fetch_tencent_klines", return_value=(tencent_rows, {
                 "provider": "tencent_qfq_kline",
                 "symbol": "000001",
                 "days": len(tencent_rows),
                 "fallback": False,
             })), \
             patch("tools.a_stock_strategy_miner.fetch_baostock_klines") as baostock:
            result = strategy_miner.mine_strategy(
                strategy=strategy_miner.MIMIWFTT_STRATEGY,
                mock_market=market_path,
                market_limit=5,
                result_limit=5,
            )

        baostock.assert_not_called()
        self.assertEqual("fresh", result["data_quality"])
        self.assertTrue(result["market_data_trade_grade"])
        self.assertEqual(0, result["kline_status"]["fallback_count"])
        self.assertEqual(["tencent_qfq_kline"], result["kline_status"]["providers"])
        self.assertIn("腾讯前复权日K二级校验", result["hits"][0]["source_routes"])

    def test_strategy_miner_hides_candidates_when_required_trade_grade_fails(self) -> None:
        market_path, kline_dir = write_strategy_mining_mocks(self.root)
        fallback_rows = strategy_miner.load_mock_klines("000001", kline_dir)

        with patch("tools.a_stock_strategy_miner.fetch_eastmoney_klines", side_effect=strategy_miner.StrategyMinerError("eastmoney kline down")), \
             patch("tools.a_stock_strategy_miner.fetch_tencent_klines", side_effect=strategy_miner.StrategyMinerError("tencent kline down")), \
             patch("tools.a_stock_strategy_miner.fetch_baostock_klines", return_value=(fallback_rows, {
                 "provider": "baostock_qfq",
                 "symbol": "000001",
                 "days": len(fallback_rows),
                 "fallback": True,
             })):
            result = strategy_miner.mine_strategy(
                strategy=strategy_miner.MIMIWFTT_STRATEGY,
                mock_market=market_path,
                market_limit=5,
                result_limit=5,
                require_trade_grade=True,
            )

        self.assertEqual("trade_grade_required", result["execution_mode"])
        self.assertTrue(result["trade_grade_gate"]["required"])
        self.assertFalse(result["trade_grade_gate"]["passed"])
        self.assertEqual("blocked", result["trade_grade_gate"]["state"])
        self.assertEqual(0, result["hit_count"])
        self.assertEqual(0, result["watch_count"])
        self.assertEqual([], result["hits"])
        self.assertEqual("hidden_by_trade_grade_gate", result["candidate_exposure"]["visible_candidate_scope"])
        self.assertFalse(result["candidate_exposure"]["trade_signal_eligible"])
        self.assertFalse(result["candidate_exposure"]["manual_plan_candidate_eligible"])
        self.assertFalse(result["candidate_exposure"]["direct_order_eligible"])
        self.assertGreater(result["suppressed_by_trade_grade_gate"]["candidate_count"], 0)
        self.assertEqual(
            result["suppressed_by_trade_grade_gate"]["candidate_count"],
            result["candidate_exposure"]["suppressed_candidate_count"],
        )
        first_suppressed = result["suppressed_by_trade_grade_gate"]["symbols"][0]
        self.assertEqual("baostock_qfq_fallback", first_suppressed["kline_provider"])
        self.assertIn("score", first_suppressed)

    def test_strategy_data_preflight_reports_fallback_only_when_eastmoney_kline_fails(self) -> None:
        market_rows = [{
            "symbol": "000001",
            "name": "测试趋势",
            "price": 13.0,
            "quote_time": "2026-06-16 15:00:00",
            "provider": "eastmoney_delay_clist",
        }]
        market_status = {
            "provider": "eastmoney_delay_clist",
            "data_quality": "delayed",
            "quote_count": 1,
            "total": 1,
            "latest_quote_time": "2026-06-16 15:00:00",
            "host_tiers": ["delayed"],
            "errors": [],
            "fetched_at": "2026-06-16 15:10:00",
        }
        fallback_rows = [{"date": "2026-06-16", "close": 13.0} for _ in range(260)]

        with patch("tools.a_stock_strategy_miner.fetch_eastmoney_market_snapshot", return_value=(market_rows, market_status)), \
             patch("tools.a_stock_strategy_miner.fetch_independent_quotes", return_value=({
                 "sina_quote": {"000001": {"price": 13.0, "quote_time": "2026-06-16 15:00:00"}},
                 "tencent_quote": {"000001": {"price": 13.0, "quote_time": "2026-06-16 15:00:00"}},
             }, {"providers": [{"provider": "sina_quote"}, {"provider": "tencent_quote"}], "provider_count": 2, "errors": []})), \
             patch("tools.a_stock_strategy_miner.fetch_eastmoney_klines", side_effect=strategy_miner.StrategyMinerError("eastmoney kline down")), \
             patch("tools.a_stock_strategy_miner.fetch_tencent_klines", side_effect=strategy_miner.StrategyMinerError("tencent kline down")), \
             patch("tools.a_stock_strategy_miner.fetch_baostock_klines", return_value=(fallback_rows, {
                 "provider": "baostock_qfq",
                 "symbol": "000001",
                 "days": 260,
                 "fallback": True,
             })), \
             patch("tools.a_stock_strategy_miner.assess_market_freshness", return_value={
                 "session": "post_close",
                 "latest_quote_time": "2026-06-16 15:00:00",
                 "quote_age_seconds": 600,
                 "realtime_source": False,
                 "live_fresh": False,
                 "close_fresh": True,
                 "market_data_trade_grade": False,
             }):
            result = strategy_miner.strategy_data_preflight(
                strategy=strategy_miner.MIMIWFTT_STRATEGY,
                universe="mainboard",
            )

        self.assertEqual("fallback_only", result["state"])
        self.assertFalse(result["trade_grade_ready"])
        self.assertTrue(result["close_grade_possible"])
        checks = {item["name"]: item for item in result["checks"]}
        self.assertEqual("block", checks["eastmoney_kline_direct"]["status"])
        self.assertEqual("block", checks["tencent_kline_alternative"]["status"])
        self.assertEqual("pass", checks["baostock_kline_fallback"]["status"])
        self.assertIn("腾讯K线可作为已校验二级路由", " ".join(result["next_fix"]))

    def test_strategy_data_preflight_accepts_tencent_kline_alternative(self) -> None:
        market_rows = [{
            "symbol": "000001",
            "name": "测试趋势",
            "price": 13.0,
            "quote_time": "2026-06-16 15:00:00",
            "provider": "eastmoney_delay_clist",
        }]
        market_status = {
            "provider": "eastmoney_delay_clist",
            "data_quality": "delayed",
            "quote_count": 1,
            "total": 1,
            "latest_quote_time": "2026-06-16 15:00:00",
            "host_tiers": ["delayed"],
            "errors": [],
            "fetched_at": "2026-06-16 15:10:00",
        }
        tencent_rows = [{"date": "2026-06-16", "close": 13.0} for _ in range(260)]

        with patch("tools.a_stock_strategy_miner.fetch_eastmoney_market_snapshot", return_value=(market_rows, market_status)), \
             patch("tools.a_stock_strategy_miner.fetch_independent_quotes", return_value=({
                 "sina_quote": {"000001": {"price": 13.0, "quote_time": "2026-06-16 15:00:00"}},
                 "tencent_quote": {"000001": {"price": 13.0, "quote_time": "2026-06-16 15:00:00"}},
             }, {"providers": [{"provider": "sina_quote"}, {"provider": "tencent_quote"}], "provider_count": 2, "errors": []})), \
             patch("tools.a_stock_strategy_miner.fetch_eastmoney_klines", side_effect=strategy_miner.StrategyMinerError("eastmoney kline down")), \
             patch("tools.a_stock_strategy_miner.fetch_tencent_klines", return_value=(tencent_rows, {
                 "provider": "tencent_qfq_kline",
                 "symbol": "000001",
                 "days": 260,
                 "fallback": False,
             })), \
             patch("tools.a_stock_strategy_miner.fetch_baostock_klines") as baostock, \
             patch("tools.a_stock_strategy_miner.assess_market_freshness", return_value={
                 "session": "post_close",
                 "latest_quote_time": "2026-06-16 15:00:00",
                 "quote_age_seconds": 600,
                 "realtime_source": False,
                 "live_fresh": False,
                 "close_fresh": True,
                 "market_data_trade_grade": False,
             }):
            result = strategy_miner.strategy_data_preflight(
                strategy=strategy_miner.MIMIWFTT_STRATEGY,
                universe="mainboard",
            )

        baostock.assert_not_called()
        self.assertEqual("close_grade_ready", result["state"])
        self.assertFalse(result["trade_grade_ready"])
        self.assertTrue(result["close_grade_possible"])
        checks = {item["name"]: item for item in result["checks"]}
        self.assertEqual("block", checks["eastmoney_kline_direct"]["status"])
        self.assertEqual("pass", checks["tencent_kline_alternative"]["status"])
        self.assertEqual("skipped", checks["baostock_kline_fallback"]["status"])

    def test_strategy_latest_report_requires_matching_fresh_params(self) -> None:
        params = strategy_miner.strategy_input_params(symbols=["000001"])
        report = {
            "strategy": strategy_miner.MIMIWFTT_STRATEGY,
            "input_params": params,
            "cache_key": strategy_miner.strategy_cache_key(params),
            "generated_at": strategy_miner.now_text(),
            "data_quality": "cached_test",
        }
        strategy_miner.write_latest_report(report, self.root)

        cached = strategy_miner.latest_report_for_params(params, self.root, max_age_seconds=3600)
        self.assertIsNotNone(cached)
        self.assertTrue(cached["cache_status"]["used"])
        self.assertEqual("cached_test", cached["data_quality"])

        other_params = strategy_miner.strategy_input_params(symbols=["000002"])
        self.assertIsNone(strategy_miner.latest_report_for_params(other_params, self.root, max_age_seconds=3600))
        self.assertIsNone(strategy_miner.latest_report_for_params(params, self.root, max_age_seconds=-1))

    def test_cached_trade_grade_report_is_review_only_not_trade_signal(self) -> None:
        params = strategy_miner.strategy_input_params(symbols=["000001"])
        strategy_miner.write_latest_report({
            "strategy": strategy_miner.MIMIWFTT_STRATEGY,
            "input_params": params,
            "cache_key": strategy_miner.strategy_cache_key(params),
            "generated_at": strategy_miner.now_text(),
            "data_quality": "fresh",
            "candidate_exposure": {
                "visible_candidate_scope": "trade_grade_visible",
                "visible_candidate_count": 1,
                "trade_signal_eligible": True,
                "manual_plan_candidate_eligible": True,
                "direct_order_eligible": True,
                "warnings": ["数据达到交易级。"],
            },
        }, self.root)

        cached = strategy_miner.latest_report_for_params(params, self.root, max_age_seconds=3600)

        self.assertIsNotNone(cached)
        self.assertTrue(cached["cache_status"]["used"])
        self.assertTrue(cached["cache_status"]["disables_trade_signal"])
        self.assertEqual("cached_trade_grade_review", cached["candidate_exposure"]["visible_candidate_scope"])
        self.assertFalse(cached["candidate_exposure"]["trade_signal_eligible"])
        self.assertFalse(cached["candidate_exposure"]["manual_plan_candidate_eligible"])
        self.assertFalse(cached["candidate_exposure"]["direct_order_eligible"])
        self.assertIn("不形成实时交易信号", "".join(cached["candidate_exposure"]["warnings"]))

    def test_strategy_mining_page_and_api_use_selected_strategy(self) -> None:
        db_path = harness.init_db(self.root)
        harness.init_day("2026-06-03", self.root)
        fake_result = {
            "strategy": strategy_miner.MIMIWFTT_STRATEGY,
            "label": "@mimiwftt 大周期资金低吸",
            "generated_at": "2026-06-03 10:00:00",
            "data_quality": "fresh",
            "market_data_trade_grade": True,
            "market_data_close_grade": False,
            "market_data_live_quote_grade": True,
            "market_data_trade_grade_source": "eastmoney_realtime_with_independent_live_consensus",
            "signal_scope": "trade_grade_research_candidate",
            "signal_permission_reasons": [],
            "market_status": {
                "provider": "eastmoney_clist",
                "quote_count": 1,
                "total": 1,
                "coverage_ratio": 1.0,
                "fetched_at": "2026-06-03 10:00:00",
                "errors": [],
            },
            "data_readiness": {
                "summary": "交易级",
                "blocking_checks": [],
                "soft_checks": [],
            },
            "independent_quote_consensus": {
                "validated_count": 1,
                "mismatch_count": 0,
                "evaluated_count": 1,
                "weak_count": 0,
                "missing_count": 0,
            },
            "realtime_quote_consensus": {
                "live_validated_count": 1,
                "stale_validated_count": 0,
                "evaluated_count": 1,
                "refreshed_count": 1,
                "mismatch_count": 0,
                "missing_count": 0,
            },
            "candidate_exposure": {
                "mode": "trade_grade_required",
                "visible_candidate_scope": "trade_grade_visible",
                "visible_candidate_count": 1,
                "suppressed_candidate_count": 0,
                "trade_signal_eligible": True,
                "manual_plan_candidate_eligible": True,
                "direct_order_eligible": False,
                "requires_entry_card": True,
                "requires_pre_trade_check": True,
                "market_data_trade_grade_source": "eastmoney_realtime_with_independent_live_consensus",
                "warnings": ["数据达到交易级，但仍需建仓卡、证据核验和 pre-trade-check 后才可进入人工交易计划。"],
            },
            "hit_count": 1,
            "watch_count": 0,
            "elapsed_seconds": 0.1,
            "boundary": "只生成研究候选。",
            "hits": [{
                "symbol": "000001",
                "name": "测试趋势",
                "industry": "测试行业",
                "score": 88,
                "status": "mining_hit",
                "quote": {"pct_change": 2.5, "amount": 500000000},
                "technical": {"price_vs_ma250_pct": 10, "position_120d_pct": 45},
                "rule_audit": [{"status": "pass", "rule": "测试规则"}],
                "next_step": "补证据。",
            }],
            "watch_only": [],
            "blocked": [],
        }
        client = TestClient(create_app(db_path, self.root))
        with patch("web.app.strategy_miner.mine_strategy", return_value=fake_result) as mined:
            page = client.get("/strategy-mining?date=2026-06-03&run=1&symbols=000001")
            self.assertEqual(200, page.status_code)
            self.assertIn("市场标的挖掘", page.text)
            self.assertIn("测试趋势", page.text)
            self.assertIn("交易级来源", page.text)
            self.assertIn("候选暴露", page.text)
            mined.assert_called()
            self.assertTrue(mined.call_args.kwargs["require_trade_grade"])
            self.assertEqual(1, mined.call_args.kwargs["max_pages"])

            api = client.get("/api/strategy-mining?symbols=000001")
            self.assertEqual(200, api.status_code)
            self.assertEqual("fresh", api.json()["data_quality"])
            self.assertTrue(mined.call_args.kwargs["require_trade_grade"])
            self.assertEqual(0, mined.call_args.kwargs["max_pages"])

            api_research = client.get("/api/strategy-mining?symbols=000001&require_trade_grade=0")
            self.assertEqual(200, api_research.status_code)
            self.assertFalse(mined.call_args.kwargs["require_trade_grade"])

    def test_strategy_preflight_page_and_api(self) -> None:
        db_path = harness.init_db(self.root)
        fake_preflight = {
            "strategy": strategy_miner.MIMIWFTT_STRATEGY,
            "label": "@mimiwftt 大周期资金低吸",
            "generated_at": "2026-06-03 10:00:00",
            "universe": "mainboard",
            "sort": "amount",
            "page_size": 20,
            "probe_symbols": ["000001"],
            "state": "fallback_only",
            "trade_grade_ready": False,
            "close_grade_possible": True,
            "checks": [{
                "name": "eastmoney_kline_direct",
                "status": "block",
                "provider": "eastmoney_kline",
                "observed": {"days": 0},
                "required": "Eastmoney forward-adjusted daily K-line, >=250 rows",
                "errors": ["eastmoney kline down"],
            }],
            "market_status": {"latest_quote_time": "2026-06-03 15:00:00"},
            "market_freshness": {"session": "post_close"},
            "next_fix": ["修复东方财富历史K线路由。"],
            "boundary": "预检只判断数据源可用性。",
            "elapsed_seconds": 0.1,
        }
        client = TestClient(create_app(db_path, self.root))
        with patch("web.app.strategy_miner.strategy_data_preflight", return_value=fake_preflight) as preflight:
            page = client.get("/strategy-mining?date=2026-06-03&preflight=1&symbols=000001")
            self.assertEqual(200, page.status_code)
            self.assertIn("数据栈预检", page.text)
            self.assertIn("fallback_only", page.text)

            api = client.get("/api/strategy-preflight?symbols=000001")
            self.assertEqual(200, api.status_code)
            self.assertEqual("fallback_only", api.json()["state"])
            preflight.assert_called()

    def test_strategy_mining_api_can_reuse_explicit_latest_report(self) -> None:
        db_path = harness.init_db(self.root)
        params = strategy_miner.strategy_input_params(symbols=["000001"], require_trade_grade=True)
        strategy_miner.write_latest_report({
            "strategy": strategy_miner.MIMIWFTT_STRATEGY,
            "input_params": params,
            "cache_key": strategy_miner.strategy_cache_key(params),
            "generated_at": strategy_miner.now_text(),
            "data_quality": "cached_test",
            "market_status": {"provider": "cached"},
        }, self.root)

        client = TestClient(create_app(db_path, self.root))
        with patch("web.app.strategy_miner.mine_strategy") as mined:
            api = client.get("/api/strategy-mining?symbols=000001&use_latest=1&max_latest_age_seconds=3600")
            self.assertEqual(200, api.status_code)
            self.assertEqual("cached_test", api.json()["data_quality"])
            self.assertTrue(api.json()["cache_status"]["used"])
            mined.assert_not_called()

    def test_strategy_backtest_api_compare_and_page(self) -> None:
        db_path = harness.init_db(self.root)
        day1 = harness.init_day("2026-06-03", self.root)
        write_json_block(day1 / "output" / "10_操作复盘.md", {
            "review_summary": "回测第一天",
            "account_snapshot": {"total_assets": 100000},
            "positions": [
                {"symbol": "002463", "name": "沪电股份", "quantity": 100, "current_price": 10, "market_value": 1000},
                {"symbol": "000001", "name": "测试股份", "quantity": 100, "current_price": 20, "market_value": 2000},
            ],
            "trades": [],
        })
        harness.ingest_day("2026-06-03", self.root, db_path)
        day2 = harness.init_day("2026-06-04", self.root)
        write_json_block(day2 / "output" / "10_操作复盘.md", {
            "review_summary": "回测第二天",
            "account_snapshot": {"total_assets": 101000},
            "positions": [
                {"symbol": "002463", "name": "沪电股份", "quantity": 100, "current_price": 11, "market_value": 1100},
                {"symbol": "000001", "name": "测试股份", "quantity": 100, "current_price": 18, "market_value": 1800},
            ],
            "trades": [],
        })
        harness.ingest_day("2026-06-04", self.root, db_path)
        write_selection_observation(self.root)
        selection_path = self.root / "research_system" / "reports" / "selection_observation_panel.json"

        with patch("web.app.SELECTION_OBSERVATION_PATH", selection_path):
            client = TestClient(create_app(db_path, self.root))

            backtest = client.get("/api/backtest?strategy=manual_symbols&symbols=002463&initial_cash=100000")
            self.assertEqual(200, backtest.status_code)
            self.assertEqual("manual_symbols", backtest.json()["strategy"])
            self.assertEqual(10.0, backtest.json()["metrics"]["total_return_pct"])
            self.assertEqual("002463", backtest.json()["included_symbols"][0]["symbol"])
            self.assertIn("evaluation", backtest.json())
            self.assertIn("breakdown", backtest.json()["evaluation"])
            self.assertIn("risk_flags", backtest.json()["evaluation"])

            compare = client.get("/api/backtest/compare?top_n=2")
            self.assertEqual(200, compare.status_code)
            self.assertEqual(2, len(compare.json()["runs"]))
            self.assertIn("evaluation", compare.json()["runs"][0])

            evolve = client.get("/api/backtest/evolve?strategy=four_factor_top")
            self.assertEqual(200, evolve.status_code)
            self.assertTrue(evolve.json()["candidates"])

            evolve_post = client.post("/api/backtest/evolve", json={
                "strategy": "four_factor_top",
                "initial_cash": 100000,
            })
            self.assertEqual(200, evolve_post.status_code)
            self.assertTrue(evolve_post.json()["candidates"])
            self.assertTrue(evolve_post.json()["data"]["candidates"])
            self.assertIn("参数演化", evolve_post.json()["boundary"])

            evolve_alias_post = client.post("/backtest/evolve", json={"strategy": "four_factor_top"})
            self.assertEqual(200, evolve_alias_post.status_code)
            self.assertTrue(evolve_alias_post.json()["ranked"])
            self.assertTrue(evolve_alias_post.json()["data"]["ranked"])

            field_registry = client.get("/api/backtest/field-registry")
            self.assertEqual(200, field_registry.status_code)
            self.assertIn("current_price", [item["key"] for item in field_registry.json()["fields"]])
            self.assertIn("return_1d_pct", [item["key"] for item in field_registry.json()["fields"]])

            custom_payload = {
                "filters": [
                    {"field": "current_price", "op": ">=", "value": 10},
                    {"field": "market_value", "op": ">=", "value": 1000},
                    {"field": "day_count", "op": ">=", "value": 2},
                ],
                "backtest_params": {"initial_cash": 100000, "top_n": 5},
                "strategy_meta": {"strategy_name": "三条件测试"},
            }
            custom = client.post("/api/backtest", json=custom_payload)
            self.assertEqual(200, custom.status_code)
            self.assertEqual("completed", custom.json()["status"])
            self.assertEqual("custom_filter", custom.json()["result"]["strategy"])
            self.assertEqual(3, custom.json()["filters"]["valid_count"])
            self.assertGreaterEqual(custom.json()["result"]["custom_filter"]["match_count"], 1)
            self.assertIn("components", custom.json()["evaluation"])
            self.assertIn("return_1d_pct", custom.json()["result"]["custom_filter"]["matches"][0])

            return_payload = {
                "filters": [
                    {"field": "current_price", "op": ">=", "value": 10},
                    {"field": "day_count", "op": ">=", "value": 2},
                    {"field": "return_1d_pct", "op": ">=", "value": 5},
                ],
                "backtest_params": {"initial_cash": 100000, "top_n": 5},
                "strategy_meta": {"strategy_name": "近N日涨跌幅测试"},
            }
            return_filtered = client.post("/api/backtest", json=return_payload)
            self.assertEqual(200, return_filtered.status_code)
            self.assertEqual("completed", return_filtered.json()["status"])
            self.assertEqual(["002463"], return_filtered.json()["result"]["custom_filter"]["symbols"])
            self.assertEqual(10.0, return_filtered.json()["result"]["custom_filter"]["matches"][0]["return_1d_pct"])

            dsl_text = "universe: existing_positions\nwhere: current_price >= 10 and return_1d_pct >= 5\ntop_n: 5\ninitial_cash: 100000\nrebalance: equal_weight"
            dsl = client.get("/api/backtest/dsl", params={"dsl": dsl_text})
            self.assertEqual(200, dsl.status_code)
            self.assertEqual("completed", dsl.json()["status"])
            self.assertEqual(["002463"], dsl.json()["compiled"]["selected_symbols"])
            self.assertEqual("manual_symbols", dsl.json()["compiled"]["run_strategy"])
            self.assertIn("白名单回测描述语言", dsl.json()["boundary"])
            self.assertIn("return_1d_pct", dsl.json()["expression"]["used_fields"])

            dsl_post = client.post("/api/backtest/dsl", json={
                "dsl": {
                    "universe": "existing_positions",
                    "where": "current_price >= 10 and return_1d_pct >= 5",
                    "top_n": 5,
                    "initial_cash": 100000,
                }
            })
            self.assertEqual(200, dsl_post.status_code)
            self.assertEqual("completed", dsl_post.json()["status"])
            self.assertTrue(dsl_post.json()["result"]["included_symbols"])

            dsl_alias = client.get("/backtest/dsl", params={"where": "current_price >= 10", "top_n": 2})
            self.assertEqual(200, dsl_alias.status_code)
            self.assertIn(dsl_alias.json()["status"], {"completed", "no_match"})

            blocked_dsl = client.get("/api/backtest/dsl", params={
                "dsl": "universe: existing_positions\nwhere: current_price < 0 and __import__('os')",
            })
            self.assertEqual(200, blocked_dsl.status_code)
            self.assertEqual("blocked", blocked_dsl.json()["status"])
            self.assertEqual("unsupported_expression", blocked_dsl.json()["preflight"]["invalid"][0]["reason"])

            export_custom = client.post("/api/backtest/export", json=custom_payload)
            self.assertEqual(200, export_custom.status_code)
            self.assertIn("equity_curve", export_custom.json()["content"])

            records = client.get("/api/backtest/experiment-records")
            self.assertEqual(200, records.status_code)
            self.assertEqual("snapshot-existing-positions", records.json()["records"][0]["record_id"])
            self.assertEqual("snapshot-existing-positions", records.json()["data"]["items"][0]["record_id"])

            versions = client.get("/api/backtest/strategy-versions")
            self.assertEqual(200, versions.status_code)
            self.assertEqual(4, versions.json()["total"])
            self.assertIn("task_id", versions.json()["items"][0])
            self.assertEqual(versions.json()["items"], versions.json()["data"])
            task_id = versions.json()["items"][0]["task_id"]

            queue = client.get("/api/backtest/queue-status")
            self.assertEqual(200, queue.status_code)
            self.assertEqual("local_inline", queue.json()["budget"]["worker_mode"])
            self.assertEqual("idle", queue.json()["worker_status"])

            policy = client.get("/api/backtest/schedule-policy")
            self.assertEqual(200, policy.status_code)
            self.assertFalse(policy.json()["enabled"])
            self.assertIn("manual_preview", policy.json()["mode"])
            self.assertEqual("manual_preview", policy.json()["data"]["mode"])

            night_batch = client.get("/api/backtest/night-batch")
            self.assertEqual(200, night_batch.status_code)
            self.assertTrue(night_batch.json()["tasks"])
            self.assertEqual("idle", night_batch.json()["queue_status"]["worker_status"])
            self.assertTrue(night_batch.json()["data"]["tasks"])

            compare_lab = client.get("/api/backtest/compare-lab?strategy_ids=existing_positions&strategy_ids=four_factor_top")
            self.assertEqual(200, compare_lab.status_code)
            self.assertIn("queue_limit", compare_lab.json()["queue"]["budget"])
            self.assertEqual(2, len(compare_lab.json()["comparison"]["items"]))
            self.assertIn("score_breakdown", compare_lab.json()["comparison"]["items"][0])

            compare_post = client.post("/api/backtest/compare", json={"strategy_ids": ["existing_positions", "manual_symbols"]})
            self.assertEqual(200, compare_post.status_code)
            self.assertIn("winner", compare_post.json())
            self.assertEqual(2, len(compare_post.json()["items"]))
            self.assertEqual(2, len(compare_post.json()["data"]["items"]))
            self.assertIn("risk_flags", compare_post.json()["items"][0])

            batch_post = client.post("/api/backtest/night-batch", json={
                "strategy_ids": ["existing_positions", "four_factor_top"],
                "dry_run": False,
            })
            self.assertEqual(200, batch_post.status_code)
            self.assertFalse(batch_post.json()["dry_run"])
            self.assertTrue(batch_post.json()["submitted"])
            self.assertEqual(2, batch_post.json()["plan"]["task_count"])
            self.assertEqual(2, batch_post.json()["data"]["plan"]["task_count"])

            task = client.get(f"/api/backtest/task/{task_id}")
            self.assertEqual(200, task.status_code)
            self.assertTrue(task.json()["found"])
            self.assertEqual(task_id, task.json()["task_id"])
            self.assertIn("result", task.json())
            self.assertIn("status_label", task.json())
            self.assertIn("evaluation", task.json())
            self.assertIn("export_url", task.json())
            self.assertIn("rerun_url", task.json())
            self.assertIn("risk_flags", task.json())

            task_page = client.get(f"/strategy-backtest/task/{task_id}?date=2026-06-04")
            self.assertEqual(200, task_page.status_code)
            self.assertIn("回测任务详情", task_page.text)
            self.assertIn("任务状态", task_page.text)
            self.assertIn("导出CSV", task_page.text)
            self.assertIn("一键再回测", task_page.text)
            self.assertIn("风险红旗", task_page.text)
            self.assertIn("不代表真实后台队列、实盘收益或交易许可", task_page.text)

            missing_task = client.get("/api/backtest/task/not-real-task")
            self.assertEqual(404, missing_task.status_code)
            self.assertIn("回测任务不存在或已过期", missing_task.text)

            missing_task_page = client.get("/strategy-backtest/task/not-real-task?date=2026-06-04")
            self.assertEqual(200, missing_task_page.status_code)
            self.assertIn("回测任务不存在或已过期", missing_task_page.text)
            self.assertIn("当前本地研究任务目录没有这个 task_id", missing_task_page.text)

            forward_returns = client.get("/api/qf/forward-returns?symbol=002463&horizon=1")
            self.assertEqual(200, forward_returns.status_code)
            self.assertEqual(1, forward_returns.json()["total"])
            self.assertEqual(10.0, forward_returns.json()["items"][0]["forward_return_pct"])

            forward_returns_post = client.post("/api/qf/forward-returns", json={
                "symbols": ["002463"],
                "horizons": [1, 3, 5],
            })
            self.assertEqual(200, forward_returns_post.status_code)
            self.assertEqual([1, 3, 5], forward_returns_post.json()["horizons"])
            self.assertIn("002463", forward_returns_post.json()["by_symbol"])
            self.assertIn("1", forward_returns_post.json()["by_symbol"]["002463"])
            self.assertIn("未来收益承诺", forward_returns_post.json()["boundary"])

            popularity = client.get("/api/popularity-rank-series?symbol=002463")
            self.assertEqual(200, popularity.status_code)
            self.assertEqual("002463", popularity.json()["symbol"])
            self.assertEqual(2, popularity.json()["total"])

            exported = client.get("/api/backtest/export?strategy=manual_symbols&symbols=002463&initial_cash=100000")
            self.assertEqual(200, exported.status_code)
            self.assertIn("included_symbol", exported.json()["content"])

            page = client.get("/strategy-backtest?strategy=manual_symbols&symbols=002463&date=2026-06-04")
            self.assertEqual(200, page.status_code)
            self.assertIn("策略回测", page.text)
            self.assertIn("沪电股份", page.text)
            self.assertIn("策略 DSL", page.text)
            self.assertIn("/api/backtest/dsl", page.text)
            self.assertIn("策略版本", page.text)
            self.assertIn("队列与夜批次", page.text)
            self.assertIn("自定义条件", page.text)
            self.assertIn("导出CSV", page.text)
            self.assertIn("可解释评分", page.text)
            self.assertIn("夏普修正", page.text)
            self.assertIn("/strategy-backtest/task/", page.text)

            custom_page = client.get(
                "/strategy-backtest?strategy=custom_filter"
                "&filter1_field=current_price&filter1_op=%3E%3D&filter1_value=10"
                "&filter2_field=market_value&filter2_op=%3E%3D&filter2_value=1000"
                "&filter3_field=day_count&filter3_op=%3E%3D&filter3_value=2"
            )
            self.assertEqual(200, custom_page.status_code)
            self.assertIn("命中样本", custom_page.text)
            self.assertIn("一键再回测", custom_page.text)
            self.assertIn("近1日累计涨跌幅", custom_page.text)
            self.assertIn("近N日累计涨跌幅条件已映射", custom_page.text)

            dsl_page = client.get("/strategy-backtest", params={"date": "2026-06-04", "dsl": dsl_text})
            self.assertEqual(200, dsl_page.status_code)
            self.assertIn("白名单回测描述", dsl_page.text)
            self.assertIn("命中标的", dsl_page.text)
            self.assertIn("002463", dsl_page.text)
            self.assertIn("不支持任意代码", dsl_page.text)

            compare_page = client.get("/strategy-compare?strategy_ids=existing_positions&strategy_ids=four_factor_top")
            self.assertEqual(200, compare_page.status_code)
            self.assertIn("跨策略实验页", compare_page.text)
            self.assertIn("队列预算", compare_page.text)
            self.assertIn("开始对比", compare_page.text)
            self.assertIn("盘后批量离线评估", compare_page.text)
            self.assertIn("收益贡献", compare_page.text)
            self.assertIn("/strategy-backtest/task/", compare_page.text)

    def test_dashboard_discipline_metrics_counts_no_card_buy(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-03", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "纪律指标测试",
            "account_snapshot": {"total_assets": 100000},
            "positions": [],
            "trades": [{
                "trade_time": "10:30",
                "symbol": "000001",
                "name": "测试股份",
                "side": "买入",
                "price": 10,
                "quantity": 100,
                "trade_point_review": "未等建仓卡买入。",
                "reasonableness": "不合理",
                "review_detail": "该笔交易没有批准建仓卡。",
                "improvement": "次日禁止加仓，先补证据。",
                "signal_origin": "emotion_compensation",
                "pre_trade_plan_status": "no_card_violation",
                "secondary_source_influence": "xueqiu",
                "entry_card_id": "NONE",
                "violation_fix": "补线索和建仓卡前不再买入。",
            }],
        })
        write_discovery_and_entry_card(day, entry_card(
            card_id="C20260603-VIOLATION",
            status="violation_review_only",
            position_budget="新增仓位0",
        ))
        harness.ingest_day("2026-06-03", self.root, db_path)

        client = TestClient(create_app(db_path))
        response = client.get("/api/discipline")

        self.assertEqual(200, response.status_code)
        data = response.json()
        self.assertEqual(1, data["selected_day"]["buy_trades"])
        self.assertEqual(1, data["selected_day"]["no_card_violation_buys"])
        self.assertEqual(1, data["selected_day"]["secondary_influenced_buys"])
        self.assertEqual(1, data["selected_day"]["emotion_compensation_buys"])
        self.assertEqual(1, data["selected_day"]["gate_breach_buys"])
        self.assertEqual("breach", data["selected_day"]["gate_state"])

    def test_research_report_ingest_and_dashboard(self) -> None:
        db_path = harness.init_db(self.root)
        payload = {
            "report": {
                "report_key": "test_ai_report",
                "report_date": "2026-06-05",
                "title": "AI主线测试报告",
                "theme": "AI主线",
                "status": "no_trigger",
                "decision": "A0空",
                "summary": "测试报告摘要",
                "source_path": "/tmp/report.md",
            },
            "metrics": [{
                "metric_key": "focused",
                "label": "Focused-run候选",
                "value": "0",
                "unit": "条",
            }],
            "assets": [{
                "bucket": "P0",
                "symbol": "002463",
                "name": "沪电股份",
                "role": "AI PCB",
                "signal_status": "等待H1",
                "action_state": "观察",
                "leader_label": "行业龙头",
                "evidence_ids": ["R001"],
            }],
            "evidence": [{
                "evidence_id": "R001",
                "source_type": "local",
                "source_url": "/tmp/report.md",
                "claim": "无硬触发",
                "summary": "focused-run candidates=0",
                "confidence": "high",
                "limitations": "测试限制",
                "tickers": ["002463.SZ"],
                "themes": ["AI PCB"],
            }],
            "loopholes": [{
                "loophole": "后续公告可能更新",
                "fix_or_guardrail": "重新监控",
                "status": "documented",
                "severity": "medium",
            }],
        }
        payload_path = self.root / "report.json"
        payload_path.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")

        result = harness.ingest_research_report(payload_path, self.root, db_path)
        self.assertEqual(1, result["assets"])
        self.assertEqual(1, result["evidence"])
        self.assertEqual(1, len(harness.query_research_reports(self.root, db_path)))

        client = TestClient(create_app(db_path))
        list_response = client.get("/research-reports")
        self.assertEqual(200, list_response.status_code)
        self.assertIn("AI主线测试报告", list_response.text)

        index_response = client.get("/")
        self.assertEqual(200, index_response.status_code)
        self.assertIn("最新调研报告", index_response.text)
        self.assertIn("AI主线测试报告", index_response.text)

        detail_response = client.get("/research-reports/1")
        self.assertEqual(200, detail_response.status_code)
        self.assertIn("证据台账", detail_response.text)
        self.assertIn("沪电股份", detail_response.text)

        api_response = client.get("/api/research-reports/1")
        self.assertEqual(200, api_response.status_code)
        self.assertEqual("A0空", api_response.json()["report"]["decision"])

    def test_monitor_schedule_and_dry_run_signal(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-04", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "monitor test",
            "account_snapshot": {"total_assets": 100000},
            "positions": [{
                "symbol": "002463",
                "name": "沪电股份",
                "quantity": 200,
                "available_quantity": 200,
                "cost_price": 130,
                "current_price": 140,
            }],
            "trades": [],
        })
        write_json_block(day / "output" / "40_明日操作计划.md", {
            "daily_action_plans": [{
                "symbol": "002463",
                "name": "沪电股份",
                "action": "正T",
                "trigger_condition": "冲高不能回封",
                "price_or_indicator_range": "以140为锚",
                "position_limit": "100股",
                "base_position_protection": "保留100股",
                "invalidation": "强势回封",
                "forbidden_conditions": "禁止追高加仓",
                "evidence_gap": "缺板块确认",
                "priority": "P1",
                "risk_level": "high",
                "status": "waiting",
                **advice_logic(reason_category="资金面"),
            }],
        })
        harness.ingest_day("2026-06-04", self.root, db_path)

        scheduled = monitor.schedule_monitor("2026-06-04", "2026-06-05", self.root, db_path)
        self.assertEqual(1, scheduled["rules"])
        self.assertTrue((self.root / "股票" / "实盘" / "2026-06-05" / "monitor" / "rules.json").exists())
        monitor.schedule_monitor("2026-06-04", "2026-06-05", self.root, db_path)
        with harness.connect(db_path) as conn:
            rule_count = conn.execute(
                "SELECT COUNT(*) FROM monitor_rules WHERE target_day = ?",
                ("2026-06-05",),
            ).fetchone()[0]
        self.assertEqual(1, rule_count)

        quotes_path = self.root / "quotes.json"
        quotes_path.write_text(json.dumps({
            "quotes": [{
                "symbol": "002463",
                "name": "沪电股份",
                "price": 144,
                "pct_change": 2.8,
                "amount": 50000000,
            }],
        }, ensure_ascii=False), encoding="utf-8")

        result = monitor.monitor_once("2026-06-05", self.root, db_path, quotes_path, dry_run=True)
        self.assertEqual(1, result["signals"])
        self.assertEqual("dry_run", result["events"][0]["delivery_status"])

        duplicate = monitor.monitor_once("2026-06-05", self.root, db_path, quotes_path, dry_run=True)
        self.assertEqual(0, duplicate["signals"])

    def test_monitor_market_hours_and_launch_agent_plist(self) -> None:
        active = monitor.trading_window_status("2026-06-05", datetime(2026, 6, 5, 9, 30))
        self.assertTrue(active["active"])
        inactive = monitor.trading_window_status("2026-06-05", datetime(2026, 6, 5, 12, 0))
        self.assertFalse(inactive["active"])

        plist = monitor.launch_agent_plist("2026-06-05", interval_seconds=60, root=self.root)
        self.assertEqual("com.franciscoqi.astock.monitor.2026-06-05", plist["Label"])
        self.assertIn(Path(plist["ProgramArguments"][0]).name, {"python", "python3"})
        self.assertTrue(plist["ProgramArguments"][1].endswith("monitor_runtime.py"))
        self.assertIn("--account", plist["ProgramArguments"])
        self.assertIn("兴业", plist["ProgramArguments"])
        self.assertEqual(str(self.root), plist["WorkingDirectory"])
        self.assertIn("--market-hours-only", plist["ProgramArguments"])
        self.assertIn("--send-discord", plist["ProgramArguments"])

    def test_export_launch_runtime_writes_complete_hashed_sources(self) -> None:
        db_path = harness.init_db(self.root)
        app_dir = self.root / "app-support"

        with patch.object(monitor, "app_support_dir", return_value=app_dir):
            result = monitor.export_launch_runtime(
                "2026-06-05",
                self.root,
                db_path,
                account_name="兴业",
            )

        runtime_path = Path(result["runtime_path"])
        rules_path = Path(result["rules_path"])
        runtime_source = runtime_path.read_text(encoding="utf-8")
        rules_source = rules_path.read_text(encoding="utf-8")
        compile(runtime_source, str(runtime_path), "exec")
        self.assertEqual(hashlib.sha256(runtime_source.encode("utf-8")).hexdigest(), result["runtime_source_sha256"])
        self.assertEqual(result["runtime_source_sha256"], result["source_hash"])
        self.assertEqual(hashlib.sha256(rules_source.encode("utf-8")).hexdigest(), result["rules_sha256"])
        self.assertFalse(any(path.name.endswith(".tmp") for path in app_dir.iterdir()))

    def test_new_launch_agent_removes_only_other_dates_for_same_account(self) -> None:
        harness.init_db(self.root)
        launch_dir = self.root / "launch-agents"
        launch_dir.mkdir(parents=True, exist_ok=True)
        old_xingye = launch_dir / f"{monitor.launch_label('2026-06-04', '兴业')}.plist"
        target_xingye = launch_dir / f"{monitor.launch_label('2026-06-05', '兴业')}.plist"
        old_fangzheng = launch_dir / f"{monitor.launch_label('2026-06-04', '方正')}.plist"
        for path in (old_xingye, target_xingye, old_fangzheng):
            path.write_bytes(b"old")

        self.assertEqual(
            [old_xingye],
            monitor.stale_launch_agent_paths("2026-06-05", "兴业", launch_dir),
        )
        self.assertEqual(
            [old_fangzheng],
            monitor.stale_launch_agent_paths("2026-06-05", "方正", launch_dir),
        )

        app_dir = self.root / "app-support"
        log_dir = self.root / "app-logs"
        with patch.object(monitor, "app_support_dir", return_value=app_dir), \
             patch.object(monitor, "app_support_log_dir", return_value=log_dir), \
             patch.object(monitor.subprocess, "run") as launchctl_run:
            result = monitor.install_launch_agent(
                "2026-06-05",
                load=False,
                root=self.root,
                account_name="兴业",
                launch_agents_dir=launch_dir,
            )

        self.assertFalse(old_xingye.exists())
        self.assertTrue(target_xingye.exists())
        self.assertTrue(old_fangzheng.exists())
        self.assertEqual([str(old_xingye)], result["removed_launch_agents"])
        launchctl_run.assert_not_called()

    def test_loaded_launch_agent_starts_new_target_before_removing_old_date(self) -> None:
        harness.init_db(self.root)
        launch_dir = self.root / "launch-agent-success"
        launch_dir.mkdir(parents=True, exist_ok=True)
        old_path = launch_dir / f"{monitor.launch_label('2026-06-04', '兴业')}.plist"
        old_path.write_bytes(b"old")
        calls: list[list[str]] = []

        def fake_run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
            calls.append(command)
            return subprocess.CompletedProcess(command, 0, stdout=f"{command[1]} ok\n", stderr="")

        app_dir = self.root / "app-support-success"
        log_dir = self.root / "app-logs-success"
        with patch.object(monitor, "app_support_dir", return_value=app_dir), \
             patch.object(monitor, "app_support_log_dir", return_value=log_dir), \
             patch.object(monitor.subprocess, "run", side_effect=fake_run):
            result = monitor.install_launch_agent(
                "2026-06-05",
                load=True,
                root=self.root,
                account_name="兴业",
                launch_agents_dir=launch_dir,
            )

        self.assertEqual(["bootstrap", "enable", "kickstart", "bootout"], [item[1] for item in calls])
        self.assertEqual(str(old_path), calls[-1][-1])
        self.assertFalse(old_path.exists())
        self.assertTrue(result["loaded"])
        self.assertEqual([str(old_path)], result["removed_launch_agents"])

    def test_loaded_launch_agent_failure_preserves_previous_date_agent(self) -> None:
        harness.init_db(self.root)
        for failed_stage in ("bootstrap", "enable", "kickstart"):
            with self.subTest(failed_stage=failed_stage):
                launch_dir = self.root / f"launch-agent-fail-{failed_stage}"
                launch_dir.mkdir(parents=True, exist_ok=True)
                old_path = launch_dir / f"{monitor.launch_label('2026-06-04', '兴业')}.plist"
                old_path.write_bytes(b"old")
                calls: list[list[str]] = []

                def fake_run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
                    calls.append(command)
                    failed = command[1] == failed_stage
                    return subprocess.CompletedProcess(
                        command,
                        1 if failed else 0,
                        stdout="" if failed else f"{command[1]} ok\n",
                        stderr=f"{failed_stage} failed" if failed else "",
                    )

                app_dir = self.root / f"app-support-fail-{failed_stage}"
                log_dir = self.root / f"app-logs-fail-{failed_stage}"
                with patch.object(monitor, "app_support_dir", return_value=app_dir), \
                     patch.object(monitor, "app_support_log_dir", return_value=log_dir), \
                     patch.object(monitor.subprocess, "run", side_effect=fake_run):
                    with self.assertRaisesRegex(monitor.MonitorError, failed_stage):
                        monitor.install_launch_agent(
                            "2026-06-05",
                            load=True,
                            root=self.root,
                            account_name="兴业",
                            launch_agents_dir=launch_dir,
                        )

                expected_prefix = ["bootstrap", "enable", "kickstart"]
                self.assertEqual(
                    expected_prefix[:expected_prefix.index(failed_stage) + 1],
                    [item[1] for item in calls[:expected_prefix.index(failed_stage) + 1]],
                )
                self.assertTrue(old_path.exists())
                self.assertFalse(any(str(old_path) in item for item in calls))

    def test_same_date_launch_agent_bootstrap_failure_restores_and_reloads_old_target(self) -> None:
        harness.init_db(self.root)
        launch_dir = self.root / "launch-agent-same-date-rollback"
        launch_dir.mkdir(parents=True, exist_ok=True)
        target_path = launch_dir / f"{monitor.launch_label('2026-06-05', '兴业')}.plist"
        previous_bytes = b"old same-date plist bytes\n"
        target_path.write_bytes(previous_bytes)
        calls: list[list[str]] = []
        recovery_bootstrap_bytes: list[bytes] = []
        bootstrap_count = 0

        def fake_run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
            nonlocal bootstrap_count
            calls.append(command)
            if command[1] == "bootstrap":
                bootstrap_count += 1
                if bootstrap_count == 1:
                    return subprocess.CompletedProcess(command, 1, stdout="", stderr="new bootstrap failed")
                recovery_bootstrap_bytes.append(target_path.read_bytes())
            return subprocess.CompletedProcess(command, 0, stdout=f"{command[1]} ok\n", stderr="")

        app_dir = self.root / "app-support-same-date-rollback"
        log_dir = self.root / "app-logs-same-date-rollback"
        with patch.object(monitor, "app_support_dir", return_value=app_dir), \
             patch.object(monitor, "app_support_log_dir", return_value=log_dir), \
             patch.object(monitor.subprocess, "run", side_effect=fake_run):
            with self.assertRaisesRegex(
                monitor.MonitorError,
                "old same-date plist restored and agent reloaded",
            ):
                monitor.install_launch_agent(
                    "2026-06-05",
                    load=True,
                    root=self.root,
                    account_name="兴业",
                    launch_agents_dir=launch_dir,
                )

        self.assertEqual(
            ["bootout", "bootstrap", "bootout", "bootstrap", "enable", "kickstart"],
            [item[1] for item in calls],
        )
        self.assertEqual([previous_bytes], recovery_bootstrap_bytes)
        self.assertEqual(previous_bytes, target_path.read_bytes())

    def test_failed_launch_agent_without_same_date_target_removes_new_plist(self) -> None:
        harness.init_db(self.root)
        launch_dir = self.root / "launch-agent-no-target-cleanup"
        calls: list[list[str]] = []

        def fake_run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
            calls.append(command)
            failed = command[1] == "enable"
            return subprocess.CompletedProcess(
                command,
                1 if failed else 0,
                stdout="" if failed else f"{command[1]} ok\n",
                stderr="enable failed" if failed else "",
            )

        app_dir = self.root / "app-support-no-target-cleanup"
        log_dir = self.root / "app-logs-no-target-cleanup"
        with patch.object(monitor, "app_support_dir", return_value=app_dir), \
             patch.object(monitor, "app_support_log_dir", return_value=log_dir), \
             patch.object(monitor.subprocess, "run", side_effect=fake_run):
            with self.assertRaisesRegex(monitor.MonitorError, "failed new plist removed"):
                monitor.install_launch_agent(
                    "2026-06-05",
                    load=True,
                    root=self.root,
                    account_name="兴业",
                    launch_agents_dir=launch_dir,
                )

        target_path = launch_dir / f"{monitor.launch_label('2026-06-05', '兴业')}.plist"
        self.assertFalse(target_path.exists())
        self.assertEqual(["bootstrap", "enable", "bootout"], [item[1] for item in calls])

    def test_same_date_launch_agent_success_keeps_new_plist_and_loaded_result(self) -> None:
        harness.init_db(self.root)
        launch_dir = self.root / "launch-agent-same-date-success"
        launch_dir.mkdir(parents=True, exist_ok=True)
        target_path = launch_dir / f"{monitor.launch_label('2026-06-05', '兴业')}.plist"
        previous_bytes = b"old same-date plist bytes\n"
        target_path.write_bytes(previous_bytes)
        calls: list[list[str]] = []

        def fake_run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
            calls.append(command)
            return subprocess.CompletedProcess(command, 0, stdout=f"{command[1]} ok\n", stderr="")

        app_dir = self.root / "app-support-same-date-success"
        log_dir = self.root / "app-logs-same-date-success"
        with patch.object(monitor, "app_support_dir", return_value=app_dir), \
             patch.object(monitor, "app_support_log_dir", return_value=log_dir), \
             patch.object(monitor.subprocess, "run", side_effect=fake_run):
            result = monitor.install_launch_agent(
                "2026-06-05",
                load=True,
                root=self.root,
                account_name="兴业",
                launch_agents_dir=launch_dir,
            )

        self.assertEqual(["bootout", "bootstrap", "enable", "kickstart"], [item[1] for item in calls])
        self.assertNotEqual(previous_bytes, target_path.read_bytes())
        self.assertEqual(result["label"], plistlib.loads(target_path.read_bytes())["Label"])
        self.assertTrue(result["loaded"])

    def test_same_date_launch_agent_reports_rollback_reload_failure(self) -> None:
        harness.init_db(self.root)
        launch_dir = self.root / "launch-agent-rollback-failure"
        launch_dir.mkdir(parents=True, exist_ok=True)
        target_path = launch_dir / f"{monitor.launch_label('2026-06-05', '兴业')}.plist"
        previous_bytes = b"old same-date plist bytes\n"
        target_path.write_bytes(previous_bytes)
        bootstrap_count = 0

        def fake_run(command: list[str], **_: object) -> subprocess.CompletedProcess[str]:
            nonlocal bootstrap_count
            if command[1] == "bootstrap":
                bootstrap_count += 1
                message = "new bootstrap failed" if bootstrap_count == 1 else "old bootstrap failed"
                return subprocess.CompletedProcess(command, 1, stdout="", stderr=message)
            return subprocess.CompletedProcess(command, 0, stdout=f"{command[1]} ok\n", stderr="")

        app_dir = self.root / "app-support-rollback-failure"
        log_dir = self.root / "app-logs-rollback-failure"
        with patch.object(monitor, "app_support_dir", return_value=app_dir), \
             patch.object(monitor, "app_support_log_dir", return_value=log_dir), \
             patch.object(monitor.subprocess, "run", side_effect=fake_run):
            with self.assertRaisesRegex(
                monitor.MonitorError,
                "rollback failed at launchctl bootstrap: old bootstrap failed",
            ):
                monitor.install_launch_agent(
                    "2026-06-05",
                    load=True,
                    root=self.root,
                    account_name="兴业",
                    launch_agents_dir=launch_dir,
                )

        self.assertEqual(previous_bytes, target_path.read_bytes())

    def test_right_side_watchpool_installs_db_only_with_account_scope(self) -> None:
        metrics = {
            "as_of": "2026-06-19",
            "prev_close": 10.0,
            "latest_high": 10.5,
            "latest_low": 9.6,
            "ma5": 10.1,
            "ma10": 10.2,
            "ma20": 9.8,
            "ma60": 8.9,
            "high20": 11.0,
            "avg20_volume": 1_000_000,
        }
        with patch.object(right_side_watchpool, "ROOT", self.root), \
             patch.object(right_side_watchpool, "daily_metrics", return_value=metrics):
            result = right_side_watchpool.install_watchpool("2026-06-22", account_name="方正")

        self.assertEqual("方正", result["account_name"])
        self.assertEqual(len(right_side_watchpool.WATCHLIST), result["rules"])
        self.assertFalse(result["rules_file_written"])
        self.assertFalse((self.root / "股票" / "实盘" / "2026-06-22").exists())

        with harness.connect(harness.db_path_for(self.root)) as conn:
            fangzheng_rules = monitor.active_rules(conn, "2026-06-22", "方正")
            xingye_rules = monitor.active_rules(conn, "2026-06-22", "兴业")
        self.assertEqual(len(right_side_watchpool.WATCHLIST), len(fangzheng_rules))
        self.assertEqual(0, len(xingye_rules))
        symbols = {str(rule["symbol"]) for rule in fangzheng_rules}
        self.assertIn("002281", symbols)
        self.assertIn("600183", symbols)
        self.assertIn("300990", symbols)

    def test_right_side_watchpool_adds_account_holdings_with_sell_and_t_levels(self) -> None:
        db_path = harness.init_db(self.root)
        harness.init_db_day("2026-06-17", self.root, db_path, account_name="方正")
        with harness.connect(db_path) as conn:
            conn.execute(
                """
                INSERT INTO positions
                  (trading_day, account_name, symbol, name, quantity, available_quantity,
                   cost_price, current_price, market_value, pnl, pnl_ratio, fields_json)
                VALUES ('2026-06-17', '方正', '000001', '测试持仓', 300, 200,
                        8.5, 10.0, 3000, 450, 17.6, '{}')
                """
            )
            conn.commit()
        metrics = {
            "as_of": "2026-06-19",
            "prev_close": 10.0,
            "latest_high": 10.5,
            "latest_low": 9.6,
            "ma5": 9.8,
            "ma10": 9.9,
            "ma20": 9.6,
            "ma60": 8.9,
            "high20": 10.8,
            "avg20_volume": 1_000_000,
        }
        with patch.object(right_side_watchpool, "ROOT", self.root), \
             patch.object(right_side_watchpool, "daily_metrics", return_value=metrics):
            result = right_side_watchpool.install_watchpool("2026-06-22", account_name="方正")

        self.assertEqual(len(right_side_watchpool.WATCHLIST) + 1, result["rules"])
        with harness.connect(db_path) as conn:
            rules = monitor.active_rules(conn, "2026-06-22", "方正")
        holding_rule = next(rule for rule in rules if rule["symbol"] == "000001")
        plan = holding_rule["right_side_plan"]
        self.assertEqual("持仓观察", holding_rule["action"])
        self.assertEqual("holding_t1_watch", plan["watch_mode"])
        self.assertEqual(300, plan["position_quantity"])
        self.assertEqual(200, plan["available_quantity"])
        self.assertIn("止损", holding_rule["price_or_indicator_range"])
        self.assertIn("止盈", holding_rule["price_or_indicator_range"])
        self.assertIn("T买", holding_rule["price_or_indicator_range"])
        self.assertIn("T卖", holding_rule["price_or_indicator_range"])
        self.assertGreater(plan["take_profit_level"], plan["reference_close"])
        self.assertLess(plan["stop_loss_level"], plan["reference_close"])

    def test_monitor_health_reports_readiness(self) -> None:
        db_path = harness.init_db(self.root)
        day = harness.init_day("2026-06-04", self.root)
        (day / "input" / "screenshots" / "holdings.png").write_bytes(b"fake")
        write_json_block(day / "output" / "10_操作复盘.md", {
            "review_summary": "health test",
            "account_snapshot": {"total_assets": 100000},
            "positions": [],
            "trades": [],
        })
        write_json_block(day / "output" / "40_明日操作计划.md", {
            "daily_action_plans": [{
                "symbol": "002463",
                "name": "沪电股份",
                "action": "正T",
                "trigger_condition": "冲高不能回封",
                "price_or_indicator_range": "以140为锚",
                "position_limit": "100股",
                "base_position_protection": "保留100股",
                "invalidation": "强势回封",
                "forbidden_conditions": "禁止追高加仓",
                "evidence_gap": "缺板块确认",
                "priority": "P1",
                "risk_level": "high",
                "status": "waiting",
                **advice_logic(reason_category="资金面"),
            }],
        })
        harness.ingest_day("2026-06-04", self.root, db_path)
        monitor.schedule_monitor("2026-06-04", "2026-06-05", self.root, db_path)
        health = monitor.monitor_health("2026-06-05", self.root, db_path)
        self.assertEqual(1, health["db"]["active_rules"])
        self.assertIn("configured", health["discord"])

        template = monitor.live_quote_template("2026-06-05", self.root, db_path)
        self.assertEqual("002463", template["quotes"][0]["symbol"])
        quotes_path = self.root / "quotes.json"
        quotes_path.write_text(json.dumps({
            "quotes": [{"symbol": "002463", "name": "沪电股份", "price": 144, "pct_change": 2.5, "amount": 10000000}]
        }, ensure_ascii=False), encoding="utf-8")
        updated = monitor.update_live_quotes("2026-06-05", quotes_path, self.root, db_path)
        self.assertEqual(1, updated["quotes"])

    def test_monitor_health_reports_holding_rule_coverage_gaps(self) -> None:
        db_path = harness.init_db(self.root)
        harness.init_db_day("2026-06-03", self.root, db_path, account_name="方正")
        with harness.connect(db_path) as conn:
            conn.execute(
                """
                INSERT INTO positions
                  (trading_day, account_name, symbol, name, quantity, available_quantity,
                   cost_price, current_price, market_value, pnl, pnl_ratio, fields_json)
                VALUES ('2026-06-03', '方正', '000001', '测试一', 100, 100,
                        8.5, 10.0, 1000, 150, 15.0, '{}')
                """
            )
            conn.execute(
                """
                INSERT INTO positions
                  (trading_day, account_name, symbol, name, quantity, available_quantity,
                   cost_price, current_price, market_value, pnl, pnl_ratio, fields_json)
                VALUES ('2026-06-03', '方正', '000002', '测试二', 200, 0,
                        8.5, 9.0, 1800, 100, 5.0, '{}')
                """
            )
            rule_payload = {
                "kind": "right_side",
                "target_day": "2026-06-04",
                "symbol": "000001",
                "name": "测试一",
                "action": "持仓观察",
                "right_side_plan": {
                    "watch_mode": "holding_t1_watch",
                    "position_day": "2026-06-02",
                    "position_quantity": 50,
                    "available_quantity": 0,
                },
            }
            conn.execute(
                """
                INSERT INTO monitor_rules
                  (target_day, account_name, source_day, source_kind, source_table, source_id,
                   symbol, name, action, priority, reason_category, status, rule_json)
                VALUES ('2026-06-04', '方正', '2026-06-03', 'right_side', 'watchlist_items',
                        1, '000001', '测试一', '持仓观察', 'H', '技术面', 'active', ?)
                """,
                (json.dumps(rule_payload, ensure_ascii=False),),
            )
            conn.commit()

        health = monitor.monitor_health("2026-06-04", self.root, db_path, account_name="方正")
        coverage = health["coverage"]
        self.assertFalse(coverage["ready"])
        self.assertEqual("2026-06-03", coverage["latest_positions_day"])
        self.assertEqual(["000001"], coverage["holding_rule_symbols"])
        self.assertEqual(["000002"], [item["symbol"] for item in coverage["missing_holding_rules"]])
        self.assertEqual(["000001"], [item["symbol"] for item in coverage["stale_holding_rules"]])

    def test_quote_fetch_falls_back_to_yahoo_chart(self) -> None:
        yahoo_quotes = {
            "603296": {
                "symbol": "603296",
                "name": "华勤技术",
                "price": 110.1,
                "pct_change": -3.8,
                "provider": "yahoo_chart",
            },
        }
        with patch.object(monitor, "fetch_eastmoney_quotes", side_effect=RuntimeError("eastmoney down")), \
             patch.object(monitor, "fetch_sina_quotes", side_effect=RuntimeError("sina down")), \
             patch.object(monitor, "fetch_yahoo_chart_quotes", return_value=yahoo_quotes) as yahoo:
            quotes = monitor.fetch_quotes(["603296"])
        yahoo.assert_called_once()
        self.assertEqual(yahoo_quotes, quotes)
        self.assertEqual("yahoo_chart", monitor.quote_provider_name(quotes, "network"))

    def test_monitor_signal_includes_volume_ratio_and_avg_line(self) -> None:
        rule = {
            "target_day": "2026-06-05",
            "kind": "plan",
            "source_id": 1,
            "symbol": "002463",
            "name": "沪电股份",
            "action": "买入观察",
            "reason_category": "资金面",
            "logic_summary": "测试均价线和量比触发。",
            "tomorrow_watch": "观察分时均线和量比。",
            "forbidden_conditions": "禁止追高",
            "reference_price": 140,
            "advice_url": "/advice/plan/1?level=beginner",
            "decision_points": [{
                "factor": "分时确认",
                "watch": "站上均价线",
                "if_yes": "进入观察",
                "if_no": "等待",
                "action": "只观察",
            }],
        }
        quote = {
            "symbol": "002463",
            "name": "沪电股份",
            "price": 143,
            "pct_change": 0.8,
            "amount": 50_000_000,
            "volume_ratio": 2.6,
            "avg_price": 141,
            "turnover_rate": 3.2,
            "high": 143.5,
            "low": 139,
            "provider": "eastmoney",
        }

        signal = monitor.signal_candidate(rule, quote)

        self.assertIsNotNone(signal)
        assert signal is not None
        self.assertEqual("research_observation_watch", signal["signal_type"])
        self.assertEqual("buy_watch", signal["original_signal_type"])
        codes = {item["code"] for item in signal["trigger_reasons"]}
        self.assertIn("avg_line_reclaim", codes)
        self.assertIn("volume_ratio_high", codes)
        self.assertIn("amount_gate", codes)
        message = monitor.message_for_signal(rule, quote, signal)
        self.assertIn("盘口指标", message)
        self.assertIn("量比 2.60", message)
        self.assertIn("价/均 1.42%", message)
        self.assertIn("触发项", message)

    def test_operational_research_only_downgrades_offense_and_preserves_risk(self) -> None:
        rule = {
            "target_day": "2026-06-18",
            "kind": "plan",
            "source_id": 77,
            "symbol": "002463",
            "name": "沪电股份",
            "action": "买入观察",
            "trade_permission": True,
            "reference_price": 100,
        }
        quote = {
            "symbol": "002463",
            "price": 102,
            "pct_change": 2.0,
            "amount": 50_000_000,
            "avg_price": 101,
            "high": 102.5,
            "low": 99.5,
        }

        signal = monitor.signal_candidate(rule, quote)

        self.assertIsNotNone(signal)
        assert signal is not None
        self.assertEqual("research_observation_watch", signal["signal_type"])
        self.assertEqual("buy_watch", signal["original_signal_type"])
        self.assertEqual(0, signal["position_limit"])
        message = monitor.message_for_signal(rule, quote, signal)
        title = message.splitlines()[0]
        self.assertEqual("【A_Stock研究观察提醒】002463 沪电股份 / 仅观察", title)
        self.assertNotIn("操作信号", title)
        self.assertNotIn("买入观察", title)
        self.assertNotIn("建仓", title)
        self.assertIn("仓位许可: 0", message)
        self.assertIn("trade_permission=False", message)
        self.assertIn("执行边界: 研究观察安全模式", message)

        with patch.object(monitor, "OPERATIONAL_RESEARCH_ONLY", False):
            no_permission = monitor.signal_candidate({**rule, "trade_permission": False}, quote)
            allowed = monitor.signal_candidate(rule, quote)
        self.assertEqual("research_observation_watch", no_permission["signal_type"])
        self.assertEqual("buy_watch", allowed["signal_type"])

        risk_signal = {
            "signal_type": "holding_breakdown_watch",
            "signal_key": "2026-06-18:right_side:77:holding_breakdown_watch",
        }
        reviewed_risk = monitor.apply_operational_signal_safety(rule, risk_signal)
        self.assertEqual("holding_breakdown_watch", reviewed_risk["signal_type"])
        self.assertTrue(reviewed_risk["defensive_risk_review"])
        self.assertFalse(reviewed_risk["trade_permission"])

    def test_research_only_downgrades_waiting_and_unknown_neutral_signals(self) -> None:
        rule = {
            "target_day": "2026-06-18",
            "kind": "plan",
            "source_id": 78,
            "symbol": "000001",
            "name": "测试观察",
            "action": "等待补证据",
            "trade_permission": False,
            "reference_price": 10,
        }
        quote = {
            "symbol": "000001",
            "price": 10.3,
            "pct_change": 3.0,
            "amount": 50_000_000,
            "avg_price": 10.1,
            "high": 10.4,
            "low": 9.9,
        }

        waiting_signal = monitor.signal_candidate(rule, quote)

        self.assertIsNotNone(waiting_signal)
        assert waiting_signal is not None
        self.assertEqual("research_observation_watch", waiting_signal["signal_type"])
        self.assertEqual("watch_only_large_move", waiting_signal["original_signal_type"])
        waiting_title = monitor.message_for_signal(rule, quote, waiting_signal).splitlines()[0]
        self.assertIn("研究观察提醒", waiting_title)
        self.assertNotIn("操作信号", waiting_title)

        unknown_signal = monitor.apply_operational_signal_safety(rule, {
            "signal_type": "unknown_neutral_signal",
            "signal_key": "2026-06-18:plan:78:unknown_neutral_signal",
            "explanation": "未知中性观察。",
            "metrics": {},
            "trigger_reasons": [],
        })
        self.assertEqual("research_observation_watch", unknown_signal["signal_type"])
        self.assertEqual("unknown_neutral_signal", unknown_signal["original_signal_type"])
        unknown_title = monitor.message_for_signal(rule, quote, unknown_signal).splitlines()[0]
        self.assertIn("研究观察提醒", unknown_title)
        self.assertNotIn("操作信号", unknown_title)

    def test_right_side_signal_uses_technical_plan(self) -> None:
        rule = {
            "target_day": "2026-06-18",
            "kind": "right_side",
            "source_id": 1,
            "symbol": "002463",
            "name": "沪电股份",
            "action": "买入观察",
            "reason_category": "技术面",
            "logic_summary": "右侧测试计划。",
            "tomorrow_watch": "观察触发位和量能。",
            "forbidden_conditions": "高开过度不追。",
            "reference_price": 100,
            "advice_url": "/advice/right_side/1",
            "technical_signal_strategy": "right_side_v1",
            "right_side_plan": {
                "support_level": 101,
                "breakout_level": 104,
                "ma20": 96,
                "avg20_volume": 1_000_000,
                "max_gap_up_pct": 5.5,
                "max_intraday_chase_pct": 7.5,
                "max_dist_ma20_pct": 18,
                "min_pct_change_pct": 0.5,
                "min_volume_progress_ratio": 0,
                "min_amount": 10_000_000,
                "support_buffer_pct": 0.8,
                "require_avg_line": True,
                "min_confirming_reasons": 5,
            },
        }
        quote = {
            "symbol": "002463",
            "name": "沪电股份",
            "price": 105,
            "pct_change": 5.0,
            "open": 101,
            "prev_close": 100,
            "low": 102,
            "high": 105.5,
            "avg_price": 104,
            "amount": 80_000_000,
            "volume": 500_000,
            "provider": "sina_realtime",
            "quote_date": "2026-06-18",
            "minute_bars_5m": [
                {"date": "2026-06-18", "time": "09:35:00", "open": 101, "high": 102, "low": 100.8, "close": 101.8, "volume": 100000},
                {"date": "2026-06-18", "time": "09:40:00", "open": 101.8, "high": 102.5, "low": 101.5, "close": 102.3, "volume": 110000},
                {"date": "2026-06-18", "time": "09:45:00", "open": 102.3, "high": 103.0, "low": 102.0, "close": 102.8, "volume": 120000},
                {"date": "2026-06-18", "time": "09:50:00", "open": 102.8, "high": 104.2, "low": 102.7, "close": 104.1, "volume": 130000},
                {"date": "2026-06-18", "time": "09:55:00", "open": 104.1, "high": 104.6, "low": 103.9, "close": 104.4, "volume": 140000},
                {"date": "2026-06-18", "time": "10:00:00", "open": 104.4, "high": 105.2, "low": 104.2, "close": 105.0, "volume": 220000},
            ],
        }

        signal = monitor.signal_candidate(rule, quote)

        self.assertIsNotNone(signal)
        assert signal is not None
        self.assertEqual("research_observation_watch", signal["signal_type"])
        self.assertEqual("right_side_buy_watch", signal["original_signal_type"])
        codes = {item["code"] for item in signal["trigger_reasons"]}
        self.assertIn("right_side_breakout", codes)
        self.assertIn("right_side_avg_line", codes)
        self.assertIn("right_side_amount", codes)
        self.assertIn("right_side_5m_volume", codes)
        self.assertIn("right_side_5m_close_strong", codes)

        stale_quote = dict(quote)
        stale_quote["quote_date"] = "2026-06-17"
        self.assertIsNone(monitor.signal_candidate(rule, stale_quote))

        weak_kline_quote = dict(quote)
        weak_kline_quote["minute_bars_5m"] = [
            {"date": "2026-06-18", "time": "09:35:00", "open": 101, "high": 102, "low": 100.8, "close": 101.8, "volume": 100000},
            {"date": "2026-06-18", "time": "09:40:00", "open": 101.8, "high": 102.5, "low": 101.5, "close": 102.3, "volume": 100000},
            {"date": "2026-06-18", "time": "09:45:00", "open": 102.3, "high": 103.0, "low": 102.0, "close": 102.8, "volume": 100000},
            {"date": "2026-06-18", "time": "09:50:00", "open": 102.8, "high": 104.2, "low": 102.7, "close": 104.1, "volume": 100000},
            {"date": "2026-06-18", "time": "09:55:00", "open": 104.1, "high": 104.6, "low": 103.9, "close": 104.4, "volume": 100000},
            {"date": "2026-06-18", "time": "10:00:00", "open": 105.0, "high": 105.2, "low": 104.0, "close": 104.1, "volume": 50000},
        ]
        self.assertIsNone(monitor.signal_candidate(rule, weak_kline_quote))

    def test_right_side_plan_can_emit_pullback_stabilization_signal(self) -> None:
        rule = {
            "target_day": "2026-06-18",
            "kind": "right_side",
            "source_id": 2,
            "symbol": "688450",
            "name": "光格科技",
            "action": "买入观察",
            "reason_category": "技术面",
            "reference_price": 61.78,
            "technical_signal_strategy": "right_side_v1",
            "right_side_plan": {
                "support_level": 58.3,
                "breakout_level": 62.0,
                "ma20": 48.0,
                "avg20_volume": 1_000_000,
                "min_volume_progress_ratio": 0,
                "min_amount": 10_000_000,
                "require_avg_line": True,
                "min_confirming_reasons": 5,
                "pullback_stabilization_enabled": True,
                "pullback_support_level": 58.3,
                "pullback_zone_lower": 57.4,
                "pullback_zone_upper": 59.0,
                "pullback_max_rebound_from_support_pct": 4.0,
                "pullback_max_pct_change_pct": 6.0,
                "pullback_min_amount": 10_000_000,
                "min_pullback_reasons": 5,
                "disable_standard_right_side_buy": True,
            },
        }
        quote = {
            "symbol": "688450",
            "name": "光格科技",
            "price": 59.0,
            "pct_change": 2.1,
            "open": 60.5,
            "prev_close": 57.8,
            "low": 58.0,
            "high": 60.6,
            "avg_price": 58.8,
            "amount": 90_000_000,
            "volume": 1_000_000,
            "provider": "sina_realtime",
            "quote_date": "2026-06-18",
            "minute_bars_5m": [
                {"date": "2026-06-18", "time": "09:35:00", "open": 60.5, "high": 60.6, "low": 59.0, "close": 59.2, "volume": 120000},
                {"date": "2026-06-18", "time": "09:40:00", "open": 59.2, "high": 59.4, "low": 58.2, "close": 58.4, "volume": 140000},
                {"date": "2026-06-18", "time": "09:45:00", "open": 58.4, "high": 58.8, "low": 58.0, "close": 58.3, "volume": 130000},
                {"date": "2026-06-18", "time": "09:50:00", "open": 58.3, "high": 58.7, "low": 58.1, "close": 58.6, "volume": 145000},
                {"date": "2026-06-18", "time": "09:55:00", "open": 58.6, "high": 58.9, "low": 58.5, "close": 58.8, "volume": 150000},
                {"date": "2026-06-18", "time": "10:00:00", "open": 58.8, "high": 59.1, "low": 58.7, "close": 59.0, "volume": 220000},
                {"date": "2026-06-18", "time": "10:05:00", "open": 59.0, "high": 59.3, "low": 58.8, "close": 59.2, "volume": 230000},
            ],
        }

        signal = monitor.signal_candidate(rule, quote)

        self.assertIsNotNone(signal)
        assert signal is not None
        self.assertEqual("research_observation_watch", signal["signal_type"])
        self.assertEqual("pullback_stabilization_buy_watch", signal["original_signal_type"])
        codes = {item["code"] for item in signal["trigger_reasons"]}
        self.assertIn("pullback_touch_zone", codes)
        self.assertIn("pullback_above_support", codes)
        self.assertIn("pullback_avg_reclaim", codes)
        self.assertIn("pullback_5m_volume_repair", codes)

        no_pullback_quote = dict(quote)
        no_pullback_quote["low"] = 60.0
        no_pullback_quote["minute_bars_5m"] = [
            {**bar, "low": max(60.0, float(bar["low"]) + 2.0), "close": float(bar["close"]) + 2.0}
            for bar in quote["minute_bars_5m"]
        ]
        self.assertIsNone(monitor.signal_candidate(rule, no_pullback_quote))

        breakout_without_pullback = dict(no_pullback_quote)
        breakout_without_pullback["price"] = 63.0
        breakout_without_pullback["pct_change"] = 5.2
        breakout_without_pullback["avg_price"] = 62.0
        breakout_without_pullback["high"] = 63.2
        self.assertIsNone(monitor.signal_candidate(rule, breakout_without_pullback))

    def test_late_session_capital_flow_can_emit_watch_signal(self) -> None:
        rule = {
            "target_day": "2026-06-18",
            "kind": "right_side",
            "source_id": 5,
            "symbol": "002463",
            "name": "沪电股份",
            "action": "买入观察",
            "reason_category": "技术面",
            "reference_price": 100,
            "technical_signal_strategy": "right_side_v1",
            "right_side_plan": {
                "support_level": 101,
                "breakout_level": 110,
                "ma20": 96,
                "avg20_volume": 1_000_000,
                "max_gap_up_pct": 5.5,
                "max_intraday_chase_pct": 7.5,
                "max_dist_ma20_pct": 18,
                "min_pct_change_pct": 0.5,
                "min_volume_progress_ratio": 1.15,
                "min_amount": 50_000_000,
                "support_buffer_pct": 0.8,
                "require_avg_line": True,
                "min_confirming_reasons": 5,
            },
        }
        quote = {
            "symbol": "002463",
            "name": "沪电股份",
            "price": 104.2,
            "pct_change": 1.2,
            "open": 101,
            "prev_close": 103,
            "low": 101.8,
            "high": 104.5,
            "avg_price": 103.8,
            "amount": 800_000_000,
            "volume": 5_000_000,
            "main_net_inflow": 120_000_000,
            "provider": "eastmoney",
            "quote_date": "2026-06-18",
            "quote_time": "14:50:00",
            "minute_bars_5m": [],
        }

        signal = monitor.signal_candidate(rule, quote)

        self.assertIsNotNone(signal)
        assert signal is not None
        self.assertEqual("research_observation_watch", signal["signal_type"])
        self.assertEqual("late_session_capital_inflow_watch", signal["original_signal_type"])
        codes = {item["code"] for item in signal["trigger_reasons"]}
        self.assertIn("late_main_net_inflow", codes)
        self.assertIn("late_inflow_ratio", codes)
        self.assertIn("late_avg_line_confirm", codes)

        morning_quote = dict(quote)
        morning_quote["quote_time"] = "13:50:00"
        self.assertIsNone(monitor.signal_candidate(rule, morning_quote))

    def test_shenhuo_20260708_late_flow_buy_label_is_research_only(self) -> None:
        rule = {
            "target_day": "2026-07-08",
            "kind": "right_side",
            "source_id": 2034,
            "symbol": "000933",
            "name": "神火股份",
            "action": "买入观察",
            "trade_permission": False,
            "technical_signal_strategy": "right_side_v1",
            "right_side_plan": {
                "support_level": 27.552,
                "breakout_level": 32.49,
                "ma20": 27.43,
                "avg20_volume": 1_000_000,
                "min_volume_progress_ratio": 1.15,
                "min_amount": 50_000_000,
                "require_avg_line": True,
                "min_confirming_reasons": 5,
            },
        }
        quote = {
            "symbol": "000933",
            "name": "神火股份",
            "price": 21.99,
            "pct_change": 0.96,
            "open": 21.85,
            "prev_close": 21.78,
            "low": 21.70,
            "high": 22.56,
            "avg_price": 22.11,
            "amount": 899_000_000,
            "volume": 4_000_000,
            "main_net_inflow": 52_381_000,
            "provider": "eastmoney",
            "quote_date": "2026-07-08",
            "quote_time": "14:50:00",
            "minute_bars_5m": [],
        }

        signal = monitor.signal_candidate(rule, quote)

        self.assertIsNotNone(signal)
        assert signal is not None
        self.assertEqual("research_observation_watch", signal["signal_type"])
        self.assertEqual("late_session_capital_inflow_watch", signal["original_signal_type"])
        self.assertEqual(0, signal["position_limit"])
        title = monitor.message_for_signal(rule, quote, signal).splitlines()[0]
        self.assertNotIn("操作信号", title)
        self.assertNotIn("买入观察", title)

    def test_market_scope_snapshot_detects_active_sector_and_overall_flow(self) -> None:
        rows = [
            {"symbol": "000001", "name": "机器一", "industry": "机器人", "pct_change": 3.0, "amount": 500_000_000, "main_net_inflow": 400_000_000},
            {"symbol": "000002", "name": "机器二", "industry": "机器人", "pct_change": 2.0, "amount": 400_000_000, "main_net_inflow": 250_000_000},
            {"symbol": "000003", "name": "机器三", "industry": "机器人", "pct_change": -0.5, "amount": 200_000_000, "main_net_inflow": 80_000_000},
            {"symbol": "600001", "name": "半导一", "industry": "半导体", "pct_change": -1.0, "amount": 300_000_000, "main_net_inflow": -50_000_000},
            {"symbol": "600002", "name": "半导二", "industry": "半导体", "pct_change": 1.2, "amount": 300_000_000, "main_net_inflow": 450_000_000},
        ]
        status = {
            "provider": "eastmoney_clist",
            "data_quality": "fresh",
            "total": 5,
            "coverage_ratio": 1.0,
            "latest_quote_time": "2026-06-18 14:35:00",
        }

        snapshot = monitor.build_market_scope_snapshot("2026-06-18", rows, status, captured_at="2026-06-18 14:35:00")
        signals = monitor.market_scope_signal_candidates(snapshot)

        self.assertEqual("market_risk_on_inflow", snapshot["state"])
        self.assertEqual("机器人", snapshot["active_sectors"][0]["industry_name"])
        self.assertEqual(5, snapshot["summary"]["quote_count"])
        self.assertEqual(
            {"market_scope_overall_fund_flow_watch", "market_scope_active_sector_watch"},
            {signal["signal_type"] for signal in signals},
        )

    def test_market_scope_signal_keys_dedupe_semantic_state_across_time_buckets(self) -> None:
        rows = [
            {"symbol": "000001", "name": "半导一", "industry": "半导体", "pct_change": 3.0, "amount": 700_000_000, "main_net_inflow": 500_000_000},
            {"symbol": "000002", "name": "半导二", "industry": "半导体", "pct_change": 2.0, "amount": 500_000_000, "main_net_inflow": 350_000_000},
            {"symbol": "600001", "name": "算力一", "industry": "算力", "pct_change": 1.0, "amount": 300_000_000, "main_net_inflow": 200_000_000},
        ]
        status = {"provider": "eastmoney_clist", "data_quality": "fresh", "total": 3, "coverage_ratio": 1.0}
        first = monitor.market_scope_signal_candidates(
            monitor.build_market_scope_snapshot("2026-06-18", rows, status, captured_at="2026-06-18 09:35:00")
        )
        later = monitor.market_scope_signal_candidates(
            monitor.build_market_scope_snapshot("2026-06-18", rows, status, captured_at="2026-06-18 14:20:00")
        )

        self.assertEqual(
            {item["signal_key"] for item in first},
            {item["signal_key"] for item in later},
        )
        sector_signal = next(item for item in later if item["signal_type"] == "market_scope_active_sector_watch")
        message = monitor.message_for_market_scope_signal(
            {"name": "当前活跃资金板块"},
            sector_signal,
        )
        self.assertIn("不得据此清空原持仓或全仓换股", message)

    def test_monitor_once_emits_market_scope_without_stock_rules(self) -> None:
        db_path = harness.init_db(self.root)
        harness.init_db_day("2026-06-18", self.root, db_path, account_name="兴业")
        rows = [
            {"symbol": "000001", "name": "机器一", "industry": "机器人", "pct_change": 3.0, "amount": 500_000_000, "main_net_inflow": 500_000_000},
            {"symbol": "000002", "name": "机器二", "industry": "机器人", "pct_change": 2.0, "amount": 400_000_000, "main_net_inflow": 300_000_000},
            {"symbol": "600001", "name": "算力一", "industry": "算力", "pct_change": 1.0, "amount": 300_000_000, "main_net_inflow": 300_000_000},
        ]
        status = {
            "provider": "eastmoney_clist",
            "data_quality": "fresh",
            "total": 3,
            "coverage_ratio": 1.0,
            "latest_quote_time": "2026-06-18 14:35:00",
        }
        with patch.object(monitor, "trading_window_status", return_value={"active": True, "reason": "test market window"}), \
             patch("tools.a_stock_strategy_miner.fetch_eastmoney_market_snapshot", return_value=(rows, status)):
            result = monitor.monitor_once("2026-06-18", self.root, db_path, dry_run=True, account_name="兴业")

        self.assertEqual(0, result["rules"])
        self.assertEqual(2, result["signals"])
        self.assertFalse(result["market_scope"]["skipped"])
        self.assertEqual(
            {"market_scope_overall_fund_flow_watch", "market_scope_active_sector_watch"},
            {event["signal_type"] for event in result["events"]},
        )
        with harness.connect(db_path) as conn:
            self.assertEqual(
                2,
                conn.execute(
                    "SELECT COUNT(*) FROM monitor_rules WHERE target_day = '2026-06-18' AND source_kind = 'market_scope' AND status = 'system'"
                ).fetchone()[0],
            )
            self.assertEqual(
                2,
                conn.execute(
                    "SELECT COUNT(*) FROM signal_events WHERE target_day = '2026-06-18' AND delivery_status = 'dry_run'"
                ).fetchone()[0],
            )

    def test_monitor_commits_market_scope_before_stock_quote_fetch(self) -> None:
        db_path = harness.init_db(self.root)
        with harness.connect(db_path) as conn:
            conn.execute(
                """
                INSERT INTO monitor_rules
                  (target_day, account_name, source_day, source_kind, source_table, source_id,
                   symbol, name, action, priority, reason_category, status, rule_json)
                VALUES ('2026-06-18', '兴业', '2026-06-17', 'test', 'test', 1,
                        '000001', '测试股份', '不操作', 'A', '技术面', 'active', '{}')
                """
            )
            conn.commit()
        quote_fetch_saw_released_writer = threading.Event()

        def fake_market_scope(conn: sqlite3.Connection, *_args: object, **_kwargs: object) -> dict[str, object]:
            conn.execute("UPDATE monitor_rules SET updated_at = CURRENT_TIMESTAMP WHERE target_day = '2026-06-18'")
            return {"events": [], "signals": 0, "sent": 0}

        def fake_fetch_quotes(*_args: object, **_kwargs: object) -> dict[str, object]:
            with sqlite3.connect(db_path, timeout=0) as peer:
                peer.execute("PRAGMA busy_timeout = 0")
                peer.execute("BEGIN IMMEDIATE")
                peer.execute("ROLLBACK")
            quote_fetch_saw_released_writer.set()
            return {}

        with patch.object(monitor, "market_scope_monitor_pass", side_effect=fake_market_scope), \
             patch.object(monitor, "fetch_quotes", side_effect=fake_fetch_quotes):
            monitor.monitor_once("2026-06-18", self.root, db_path, account_name="兴业")

        self.assertTrue(quote_fetch_saw_released_writer.is_set())

    def test_holding_t1_watch_can_emit_breakdown_signal(self) -> None:
        rule = {
            "target_day": "2026-06-18",
            "kind": "right_side",
            "source_id": 3,
            "symbol": "603773",
            "name": "沃格光电",
            "action": "持仓观察",
            "reason_category": "技术面",
            "reference_price": 50,
            "technical_signal_strategy": "right_side_v1",
            "right_side_plan": {
                "support_level": 49.5,
                "breakout_level": 52,
                "ma20": 48,
                "avg20_volume": 1_000_000,
                "max_gap_up_pct": 5.5,
                "max_intraday_chase_pct": 7.5,
                "max_dist_ma20_pct": 20,
                "min_pct_change_pct": 0.5,
                "min_volume_progress_ratio": 1.15,
                "min_amount": 10_000_000,
                "support_buffer_pct": 0.8,
                "require_avg_line": True,
                "require_intraday_kline": True,
                "holding_observation": True,
                "breakdown_level": 49.1,
                "position_quantity": 700,
                "available_quantity": 600,
                "min_confirming_reasons": 5,
            },
        }
        quote = {
            "symbol": "603773",
            "name": "沃格光电",
            "price": 48.9,
            "pct_change": -2.2,
            "open": 50.1,
            "prev_close": 50,
            "low": 48.8,
            "high": 50.2,
            "avg_price": 49.6,
            "amount": 60_000_000,
            "volume": 800_000,
            "provider": "sina_realtime",
            "quote_date": "2026-06-18",
            "minute_bars_5m": [
                {"date": "2026-06-18", "time": "09:35:00", "open": 50.0, "high": 50.1, "low": 49.6, "close": 49.7, "volume": 100000},
                {"date": "2026-06-18", "time": "09:40:00", "open": 49.7, "high": 49.8, "low": 49.2, "close": 49.3, "volume": 130000},
                {"date": "2026-06-18", "time": "09:45:00", "open": 49.3, "high": 49.4, "low": 48.8, "close": 48.9, "volume": 160000},
            ],
        }

        signal = monitor.signal_candidate(rule, quote)

        self.assertIsNotNone(signal)
        assert signal is not None
        self.assertEqual("stop_loss_sell_watch", signal["signal_type"])
        codes = {item["code"] for item in signal["trigger_reasons"]}
        self.assertIn("stop_loss_price", codes)
        self.assertIn("stop_loss_avg_line", codes)
        self.assertIn("stop_loss_5m_down", codes)
        self.assertTrue(signal["defensive_risk_review"])
        message = monitor.message_for_signal(rule, quote, signal)
        title = message.splitlines()[0]
        self.assertEqual("【A_Stock防御风险复核】603773 沃格光电 / 仅复核", title)
        self.assertIn("仓位许可: 0", message)
        self.assertIn("持仓约束: 研究模式不展示账户数量", message)
        self.assertNotIn("持仓 700", message)
        self.assertNotIn("可用 600", message)
        self.assertNotIn("操作信号", title)

    def test_holding_watch_can_emit_take_profit_sell_signal(self) -> None:
        rule = {
            "target_day": "2026-06-18",
            "kind": "right_side",
            "source_id": 4,
            "symbol": "000636",
            "name": "风华高科",
            "action": "持仓观察",
            "reason_category": "技术面",
            "reference_price": 70,
            "technical_signal_strategy": "right_side_v1",
            "right_side_plan": {
                "support_level": 66.0,
                "breakout_level": 72.0,
                "ma20": 65.0,
                "avg20_volume": 1_000_000,
                "holding_observation": True,
                "take_profit_enabled": True,
                "take_profit_level": 72.0,
                "take_profit_zone_pct": 0.5,
                "take_profit_min_pct": 2.0,
                "min_take_profit_reasons": 3,
            },
        }
        quote = {
            "symbol": "000636",
            "name": "风华高科",
            "price": 71.8,
            "pct_change": 2.4,
            "open": 70.5,
            "prev_close": 70.1,
            "low": 70.1,
            "high": 72.2,
            "avg_price": 71.9,
            "amount": 180_000_000,
            "volume": 1_200_000,
            "provider": "sina_realtime",
            "quote_date": "2026-06-18",
            "minute_bars_5m": [
                {"date": "2026-06-18", "time": "09:35:00", "open": 70.5, "high": 71.2, "low": 70.4, "close": 71.0, "volume": 200000},
                {"date": "2026-06-18", "time": "09:40:00", "open": 71.0, "high": 72.2, "low": 70.9, "close": 72.0, "volume": 300000},
                {"date": "2026-06-18", "time": "09:45:00", "open": 72.0, "high": 72.1, "low": 71.6, "close": 71.7, "volume": 260000},
            ],
        }

        signal = monitor.signal_candidate(rule, quote)

        self.assertIsNotNone(signal)
        assert signal is not None
        self.assertEqual("take_profit_sell_watch", signal["signal_type"])
        codes = {item["code"] for item in signal["trigger_reasons"]}
        self.assertIn("take_profit_zone", codes)
        self.assertIn("take_profit_5m_down", codes)

    def test_right_side_factor_context_uses_sector_stock_and_capital_gates(self) -> None:
        db_path = harness.init_db(self.root)
        aliases = {
            "version": "test_aliases",
            "bucket_aliases": [{"contains": ["元件"], "industry_name": "元件"}],
            "symbol_overrides": {"000636": "元件"},
        }
        with harness.connect(db_path) as conn:
            for index in range(20):
                name = "元件" if index == 0 else f"行业{index:02d}"
                conn.execute(
                    """
                    INSERT INTO industry_fund_flow_snapshots
                      (target_day, captured_at, industry_key, industry_name, net_inflow,
                       main_net_inflow, total_amount, avg_pct_change, positive_ratio,
                       source_status, fields_json)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'akshare_ths_industry_fund_flow', '{}')
                    """,
                    (
                        "2026-06-18",
                        "2026-06-18 10:00:00",
                        f"k{index:02d}",
                        name,
                        100 - index,
                        100 - index,
                        200 - index,
                        5 - index * 0.1,
                        0.9 - index * 0.01,
                    ),
                )
            for key, score in {
                "capital_flow_main_net_inflow": 80,
                "market_xsec_amount_sector_score": 72,
                "market_xsec_flow_price_confirm_score": 74,
                "market_xsec_main_net_inflow_sector_score": 76,
                "market_xsec_pct_change_score": 78,
                "market_xsec_pct_change_sector_score": 82,
                "market_xsec_volume_ratio_sector_score": 70,
            }.items():
                conn.execute(
                    """
                    INSERT INTO factor_snapshots
                      (trading_day, symbol, name, factor_key, factor_value, factor_score,
                       source_status, source_snapshot_json)
                    VALUES ('2026-06-18', '000636', '风华高科', ?, ?, ?, 'test_factor', '{}')
                    """,
                    (key, score, score),
                )
            conn.execute(
                """
                INSERT INTO market_sentiment_snapshots
                  (target_day, captured_at, sentiment_score, main_uptrend_confirmed,
                   breadth_ratio, source_status)
                VALUES ('2026-06-18', '2026-06-18 10:00:00', 70, 1, 0.62, 'test_sentiment')
                """
            )
            conn.commit()
            context = monitor.build_right_side_factor_context(
                conn,
                {"symbol": "000636", "right_side_plan": {"bucket": "元件"}},
                "2026-06-18",
                datetime(2026, 6, 18, 10, 5, 0),
                aliases,
            )

        self.assertEqual("ok", context["sector_context_status"])
        self.assertEqual("元件", context["sector_name"])
        self.assertEqual("pass", context["offensive_gate_status"])
        self.assertEqual("pass", context["t_buy_gate_status"])
        self.assertFalse(context["capital_retreat_flag"])

    def test_take_profit_requires_current_sell_location_even_with_capital_retreat(self) -> None:
        rule = {
            "target_day": "2026-06-18",
            "kind": "right_side",
            "source_id": 44,
            "symbol": "000636",
            "name": "风华高科",
            "action": "持仓观察",
            "reference_price": 70,
            "technical_signal_strategy": "right_side_v1",
            "right_side_plan": {
                "holding_observation": True,
                "take_profit_enabled": True,
                "take_profit_level": 72.0,
                "take_profit_zone_pct": 0.5,
                "sell_location_retest_buffer_pct": 0.3,
                "min_take_profit_reasons": 3,
                "factor_context": {
                    "capital_retreat_flag": True,
                    "capital_retreat_score": 80,
                    "sector_strength_score": 50,
                    "stock_relative_strength_score": 50,
                },
            },
        }
        quote = {
            "symbol": "000636",
            "price": 71.0,
            "pct_change": 2.4,
            "high": 72.2,
            "low": 70.1,
            "avg_price": 71.5,
            "provider": "eastmoney",
            "volume_ratio": 2.5,
            "quote_date": "2026-06-18",
            "minute_bars_5m": [
                {"date": "2026-06-18", "time": "09:35:00", "open": 71.5, "high": 71.8, "low": 71.0, "close": 71.2, "volume": 100000},
                {"date": "2026-06-18", "time": "09:40:00", "open": 71.2, "high": 72.2, "low": 71.0, "close": 71.9, "volume": 100000},
                {"date": "2026-06-18", "time": "09:45:00", "open": 71.9, "high": 72.0, "low": 70.8, "close": 71.0, "volume": 120000},
            ],
        }

        self.assertIsNone(monitor.signal_candidate(rule, quote))

    def test_avg_line_fade_distribution_requires_price_below_avg(self) -> None:
        rule = {
            "target_day": "2026-06-18",
            "kind": "right_side",
            "source_id": 45,
            "symbol": "000636",
            "name": "风华高科",
            "action": "持仓观察",
            "reference_price": 70,
            "technical_signal_strategy": "right_side_v1",
            "right_side_plan": {
                "holding_observation": True,
                "take_profit_enabled": True,
                "take_profit_level": 72.0,
                "take_profit_zone_pct": 0.5,
                "min_take_profit_reasons": 3,
            },
        }
        quote = {
            "symbol": "000636",
            "price": 71.8,
            "pct_change": 2.4,
            "high": 72.2,
            "low": 70.1,
            "avg_price": 71.0,
            "provider": "sina_realtime",
            "quote_date": "2026-06-18",
            "minute_bars_5m": [
                {"date": "2026-06-18", "time": "09:35:00", "open": 70.5, "high": 71.2, "low": 70.4, "close": 71.0, "volume": 200000},
                {"date": "2026-06-18", "time": "09:40:00", "open": 71.0, "high": 72.2, "low": 70.9, "close": 72.0, "volume": 300000},
                {"date": "2026-06-18", "time": "09:45:00", "open": 72.0, "high": 72.1, "low": 71.6, "close": 71.7, "volume": 260000},
            ],
        }

        self.assertIsNone(monitor.signal_candidate(rule, quote))
        weak_quote = dict(quote)
        weak_quote["avg_price"] = 71.9
        self.assertIsNotNone(monitor.signal_candidate(rule, weak_quote))

    def test_high_position_take_profit_requires_volume_price_confirmation(self) -> None:
        rule = {
            "target_day": "2026-06-18",
            "kind": "right_side",
            "source_id": 4,
            "symbol": "000636",
            "name": "风华高科",
            "action": "持仓观察",
            "reason_category": "技术面",
            "reference_price": 70,
            "technical_signal_strategy": "right_side_v1",
            "right_side_plan": {
                "support_level": 66.0,
                "breakout_level": 72.0,
                "ma20": 65.0,
                "avg20_volume": 1_000_000,
                "holding_observation": True,
                "high_position": True,
                "position_style": "high_position_volume_price",
                "take_profit_enabled": True,
                "take_profit_level": 72.0,
                "take_profit_zone_pct": 0.5,
                "take_profit_min_pct": 2.0,
                "require_take_profit_volume_price": True,
                "take_profit_volume_ratio_strong": 2.0,
                "take_profit_volume_ratio_weak": 0.8,
                "min_take_profit_reasons": 4,
            },
        }
        base_quote = {
            "symbol": "000636",
            "name": "风华高科",
            "price": 71.8,
            "pct_change": 2.4,
            "open": 70.5,
            "prev_close": 70.1,
            "low": 70.1,
            "high": 72.2,
            "avg_price": 71.9,
            "amount": 180_000_000,
            "volume": 1_200_000,
            "provider": "sina_realtime",
            "quote_date": "2026-06-18",
            "minute_bars_5m": [
                {"date": "2026-06-18", "time": "09:35:00", "open": 70.5, "high": 71.2, "low": 70.4, "close": 71.0, "volume": 250000},
                {"date": "2026-06-18", "time": "09:40:00", "open": 71.0, "high": 72.2, "low": 70.9, "close": 72.0, "volume": 250000},
                {"date": "2026-06-18", "time": "09:45:00", "open": 72.0, "high": 72.1, "low": 71.6, "close": 71.7, "volume": 250000},
            ],
        }

        self.assertIsNone(monitor.signal_candidate(rule, base_quote))

        sina_volume_quote = dict(base_quote)
        sina_volume_quote["volume_ratio"] = 2.3
        self.assertIsNone(monitor.signal_candidate(rule, sina_volume_quote))

        volume_quote = dict(base_quote)
        volume_quote["provider"] = "eastmoney"
        volume_quote["volume_ratio"] = 2.3
        signal = monitor.signal_candidate(rule, volume_quote)

        self.assertIsNotNone(signal)
        assert signal is not None
        self.assertEqual("take_profit_sell_watch", signal["signal_type"])
        codes = {item["code"] for item in signal["trigger_reasons"]}
        self.assertIn("take_profit_volume_expand", codes)

    def test_holding_t1_watch_can_emit_t_buy_and_sell_signals(self) -> None:
        base_rule = {
            "target_day": "2026-06-18",
            "kind": "right_side",
            "source_id": 4,
            "symbol": "000636",
            "name": "风华高科",
            "action": "持仓观察",
            "reason_category": "技术面",
            "reference_price": 70,
            "technical_signal_strategy": "right_side_v1",
            "right_side_plan": {
                "support_level": 66.0,
                "breakout_level": 72.0,
                "ma20": 65.0,
                "avg20_volume": 1_000_000,
                "max_gap_up_pct": 5.5,
                "max_intraday_chase_pct": 7.5,
                "max_dist_ma20_pct": 20,
                "min_pct_change_pct": 0.5,
                "min_volume_progress_ratio": 1.15,
                "min_amount": 10_000_000,
                "support_buffer_pct": 0.8,
                "require_avg_line": True,
                "require_intraday_kline": True,
                "holding_observation": True,
                "breakdown_level": 64.5,
                "holding_t_enabled": True,
                "t_buy_level": 66.0,
                "t_sell_level": 72.0,
                "t_buy_zone_pct": 0.8,
                "t_sell_zone_pct": 0.5,
                "t_sell_min_pct": 1.5,
                "min_t_buy_reasons": 4,
                "min_t_sell_reasons": 3,
                "min_confirming_reasons": 5,
            },
        }
        buy_quote = {
            "symbol": "000636",
            "name": "风华高科",
            "price": 66.2,
            "pct_change": -0.8,
            "open": 66.5,
            "prev_close": 66.7,
            "low": 65.9,
            "high": 67.0,
            "avg_price": 66.0,
            "amount": 80_000_000,
            "volume": 900_000,
            "provider": "sina_realtime",
            "quote_date": "2026-06-18",
            "minute_bars_5m": [
                {"date": "2026-06-18", "time": "09:35:00", "open": 66.5, "high": 66.6, "low": 65.9, "close": 66.0, "volume": 150000},
                {"date": "2026-06-18", "time": "09:40:00", "open": 66.0, "high": 66.3, "low": 65.95, "close": 66.2, "volume": 160000},
                {"date": "2026-06-18", "time": "09:45:00", "open": 66.2, "high": 66.5, "low": 66.1, "close": 66.4, "volume": 180000},
            ],
        }
        buy_signal = monitor.signal_candidate(base_rule, buy_quote)
        self.assertIsNotNone(buy_signal)
        assert buy_signal is not None
        self.assertEqual("research_observation_watch", buy_signal["signal_type"])
        self.assertEqual("holding_t_buy_watch", buy_signal["original_signal_type"])

        sell_quote = {
            "symbol": "000636",
            "name": "风华高科",
            "price": 71.8,
            "pct_change": 2.4,
            "open": 70.5,
            "prev_close": 70.1,
            "low": 70.1,
            "high": 72.2,
            "avg_price": 71.9,
            "amount": 180_000_000,
            "volume": 1_200_000,
            "provider": "sina_realtime",
            "quote_date": "2026-06-18",
            "minute_bars_5m": [
                {"date": "2026-06-18", "time": "09:35:00", "open": 70.5, "high": 71.2, "low": 70.4, "close": 71.0, "volume": 200000},
                {"date": "2026-06-18", "time": "09:40:00", "open": 71.0, "high": 72.2, "low": 70.9, "close": 72.0, "volume": 300000},
                {"date": "2026-06-18", "time": "09:45:00", "open": 72.0, "high": 72.1, "low": 71.6, "close": 71.7, "volume": 260000},
            ],
        }
        sell_signal = monitor.signal_candidate(base_rule, sell_quote)
        self.assertIsNotNone(sell_signal)
        assert sell_signal is not None
        self.assertEqual("holding_t_sell_watch", sell_signal["signal_type"])

    def test_reverse_t_down_move_is_buyback_not_sell_watch(self) -> None:
        rule = {
            "target_day": "2026-06-05",
            "kind": "plan",
            "source_id": 2,
            "symbol": "002463",
            "name": "沪电股份",
            "action": "反T",
            "reference_price": 140,
            "price_or_indicator_range": "卖出145.00；回补132.00；参考140.00",
        }
        quote = {
            "symbol": "002463",
            "name": "沪电股份",
            "price": 133,
            "pct_change": -5.0,
            "amount": 50_000_000,
            "avg_price": 134,
            "provider": "eastmoney",
        }

        signal = monitor.signal_candidate(rule, quote)

        self.assertIsNotNone(signal)
        assert signal is not None
        self.assertEqual("research_observation_watch", signal["signal_type"])
        self.assertEqual("reverse_t_buyback_watch", signal["original_signal_type"])

    def test_standalone_runtime_is_repo_independent(self) -> None:
        source = monitor.standalone_runtime_source()

        self.assertNotIn("from tools import a_stock_monitor", source)
        self.assertNotIn("a_stock_monitor.monitor_once", source)
        self.assertIn("runtime\": \"standalone_app_support", source)
        self.assertIn("hq.sinajs.cn", source)
        self.assertNotIn("push2.eastmoney.com", source)

    def test_rotation_once_and_dashboard(self) -> None:
        db_path = harness.init_db(self.root)
        a_quotes = []
        for basket in rotation.A_SHARE_BASKETS:
            pct = -2.0 if basket["group_key"] == "high_ai" else 2.0
            for symbol, name in basket["symbols"].items():
                a_quotes.append({
                    "symbol": symbol,
                    "name": name,
                    "price": 10,
                    "pct_change": pct,
                    "amount": 20000000,
                })
        us_quotes = []
        for basket in rotation.US_BASKETS:
            pct = -1.5 if basket["group_key"] == "us_ai" else 1.2
            for symbol, name in basket["symbols"].items():
                us_quotes.append({
                    "symbol": symbol,
                    "name": name,
                    "price": 100,
                    "pct_change": pct,
                    "volume": 1000000,
                })
        quotes_path = self.root / "rotation_quotes.json"
        quotes_path.write_text(json.dumps({
            "a_quotes": a_quotes,
            "us_quotes": us_quotes,
        }, ensure_ascii=False), encoding="utf-8")

        result = rotation.rotation_once("2026-06-08", self.root, db_path, quotes_path, dry_run=True)
        self.assertEqual("研究观察", result["state"])
        self.assertEqual("观察切换", result["original_state"])
        self.assertFalse(result["trade_permission"])
        self.assertEqual(0, result["position_limit"])
        self.assertEqual(8, result["snapshots"])

        latest = rotation.latest_rotation("2026-06-08", self.root, db_path)
        self.assertEqual("研究观察", latest["latest_signal"]["state"])
        self.assertEqual("观察切换", latest["latest_signal"]["original_state"])
        self.assertEqual(8, len(latest["snapshots"]))

        client = TestClient(create_app(db_path))
        page = client.get("/rotation?date=2026-06-08")
        self.assertEqual(200, page.status_code)
        self.assertIn("科技轮动监控", page.text)
        self.assertIn("研究观察", page.text)

        api = client.get("/api/rotation?date=2026-06-08")
        self.assertEqual(200, api.status_code)
        self.assertEqual("研究观察", api.json()["latest_signal"]["state"])
        self.assertEqual("观察切换", api.json()["latest_signal"]["fields_json"]["original_state"])

        sectors_page = client.get("/sectors?date=2026-06-08&sector=robotics&q=机器人")
        self.assertEqual(200, sectors_page.status_code)
        self.assertIn("行业概念全景", sectors_page.text)
        self.assertIn("物理AI/机器人", sectors_page.text)
        self.assertIn("排序字段", sectors_page.text)
        self.assertIn("资金流向(亿)", sectors_page.text)
        self.assertIn("上涨(0~5%)", sectors_page.text)
        self.assertIn("/screener?chain=", sectors_page.text)
        self.assertIn("不构成买卖许可", sectors_page.text)
        self.assertIn("全市场行业成分审计", sectors_page.text)
        self.assertIn("行业成分健康", sectors_page.text)
        self.assertIn("尚未刷新全市场行业成分", sectors_page.text)
        self.assertIn("刷新页内审计", sectors_page.text)
        self.assertIn("不生成交易许可", sectors_page.text)
        self.assertIn("live-components", sectors_page.text)
        self.assertIn("行业推送观察", sectors_page.text)
        self.assertIn("开启成分推送", sectors_page.text)
        self.assertIn("只看本地全景", sectors_page.text)
        self.assertIn("推送 API", sectors_page.text)
        self.assertIn("EventSource 兼容层", sectors_page.text)
        self.assertIn('data-sector-live-stream="disabled"', sectors_page.text)
        self.assertIn("sector-kline-panel", sectors_page.text)
        self.assertIn("K线观察", sectors_page.text)
        self.assertIn("chart_symbol", sectors_page.text)
        self.assertIn("右侧 K 线只做同花顺式观察补位", sectors_page.text)

        live_sector_rows = [
            {
                "symbol": "000001",
                "name": "测试股份",
                "industry": "机器人",
                "price": 11.0,
                "pct_change": 3.0,
                "amount": 120000000,
                "turnover_rate": 2.5,
                "provider": "eastmoney_clist",
                "quote_time": "2026-06-08 15:00:00",
            },
            {
                "symbol": "000002",
                "name": "样本股份",
                "industry": "机器人",
                "price": 20.0,
                "pct_change": -1.0,
                "amount": 80000000,
                "turnover_rate": 1.5,
                "provider": "eastmoney_clist",
                "quote_time": "2026-06-08 15:00:00",
            },
            {
                "symbol": "000003",
                "name": "算力股份",
                "industry": "算力",
                "price": 9.5,
                "pct_change": 10.0,
                "amount": 60000000,
                "turnover_rate": 3.0,
                "provider": "eastmoney_clist",
                "quote_time": "2026-06-08 15:00:00",
            },
        ]
        live_sector_status = {
            "provider": "eastmoney_clist",
            "data_quality": "fresh",
            "quote_count": 3,
            "total": 3,
            "coverage_ratio": 1.0,
            "latest_quote_time": "2026-06-08 15:00:00",
            "host_tiers": ["realtime"],
            "errors": [],
            "fetched_at": "2026-06-08 15:00:05",
            "universe": "mainboard",
            "sort": "amount",
        }
        with patch("tools.a_stock_strategy_miner.fetch_eastmoney_market_snapshot", return_value=(live_sector_rows, live_sector_status)):
            live_components = client.get("/api/sector-live-components?date=2026-06-08&sector=机器人&page_size=3&max_pages=1")
        self.assertEqual(200, live_components.status_code)
        self.assertEqual("eastmoney_universe_industry_components", live_components.json()["source"])
        self.assertEqual("成分可审计", live_components.json()["summary"]["state_label"])
        self.assertIn("readable_summary", live_components.json())
        self.assertEqual("成分可审计", live_components.json()["readable_summary"]["state_label"])
        self.assertIn("行业成分覆盖可用于板块宽度", live_components.json()["readable_summary"]["conclusion"])
        self.assertEqual("不生成交易许可", live_components.json()["readable_summary"]["trade_permission_label"])
        self.assertEqual(2, live_components.json()["summary"]["industry_count"])
        self.assertEqual(3, live_components.json()["summary"]["component_count"])
        self.assertEqual(1, live_components.json()["summary"]["filtered_industry_count"])
        self.assertEqual(live_components.json()["items"], live_components.json()["data"])
        self.assertEqual("机器人", live_components.json()["items"][0]["sector_name"])
        self.assertEqual(2, live_components.json()["items"][0]["component_count"])
        self.assertEqual(1, live_components.json()["items"][0]["up_count"])
        self.assertEqual(1, live_components.json()["items"][0]["down_count"])
        self.assertFalse(live_components.json()["items"][0]["trade_permission"])
        self.assertFalse(live_components.json()["trade_permission"])
        self.assertFalse(live_components.json()["can_execute"])
        self.assertIn("不是交易许可", live_components.json()["boundary"])

        with patch("tools.a_stock_strategy_miner.fetch_eastmoney_market_snapshot", return_value=(live_sector_rows, live_sector_status)):
            sector_stream_json = client.get(
                "/api/sector-live-stream?date=2026-06-08&sector=机器人&page_size=3&max_pages=1&format=json"
            )
        self.assertEqual(200, sector_stream_json.status_code)
        self.assertEqual("completed", sector_stream_json.json()["status"])
        self.assertEqual(
            ["meta", "panorama", "live_components", "action_cards", "done"],
            sector_stream_json.json()["stream_protocol"]["event_names"],
        )
        self.assertEqual(
            ["meta", "panorama", "live_components", "action_cards"],
            [item["event"] for item in sector_stream_json.json()["events"]],
        )
        self.assertEqual("机器人", sector_stream_json.json()["sector"])
        self.assertEqual(3, sector_stream_json.json()["result"]["live_components"]["component_count"])
        self.assertEqual(1, sector_stream_json.json()["result"]["action_cards"]["item_count"])
        self.assertEqual(4, sector_stream_json.json()["result"]["action_cards"]["card_count"])
        self.assertFalse(sector_stream_json.json()["result"]["trade_permission"])
        self.assertFalse(sector_stream_json.json()["result"]["can_execute"])
        self.assertIn("pre-trade-check", sector_stream_json.json()["boundary"])

        with patch("tools.a_stock_strategy_miner.fetch_eastmoney_market_snapshot", return_value=(live_sector_rows, live_sector_status)):
            sector_stream_increment = client.get(
                "/api/sector-live-stream?date=2026-06-08&sector=机器人&page_size=3&max_pages=1&format=json&last_event_id=2"
            )
        self.assertEqual(
            ["live_components", "action_cards"],
            [item["event"] for item in sector_stream_increment.json()["events"]],
        )

        with patch("tools.a_stock_strategy_miner.fetch_eastmoney_market_snapshot", return_value=(live_sector_rows, live_sector_status)):
            sector_stream_sse = client.get(
                "/api/sector-live-stream?date=2026-06-08&sector=机器人&page_size=3&max_pages=1"
            )
        self.assertEqual(200, sector_stream_sse.status_code)
        self.assertIn("text/event-stream", sector_stream_sse.headers["content-type"])
        self.assertIn("event: panorama", sector_stream_sse.text)
        self.assertIn("event: live_components", sector_stream_sse.text)
        self.assertIn("event: action_cards", sector_stream_sse.text)
        self.assertIn("event: done", sector_stream_sse.text)
        self.assertIn("不生成交易许可", sector_stream_sse.text)

        with patch("tools.a_stock_strategy_miner.fetch_eastmoney_market_snapshot", return_value=(live_sector_rows, live_sector_status)):
            live_components_page = client.get(
                "/sectors?date=2026-06-08&sector=机器人&live_components=true&live_page_size=3&live_max_pages=1"
            )
        self.assertEqual(200, live_components_page.status_code)
        self.assertIn("行业成分健康", live_components_page.text)
        self.assertIn("成分可审计", live_components_page.text)
        self.assertIn("行业成分覆盖可用于板块宽度", live_components_page.text)
        self.assertIn("结果边界", live_components_page.text)
        self.assertIn("不是逐笔、盘口或买卖许可", live_components_page.text)
        self.assertNotIn("route_limited", live_components_page.text)

        with patch("tools.a_stock_strategy_miner.fetch_eastmoney_market_snapshot", return_value=(live_sector_rows, live_sector_status)):
            sector_stream_page = client.get(
                "/sectors?date=2026-06-08&sector=机器人&stream=true&stream_page_size=3&stream_max_pages=1"
            )
        self.assertEqual(200, sector_stream_page.status_code)
        self.assertIn("行业推送观察", sector_stream_page.text)
        self.assertIn("推送完成", sector_stream_page.text)
        self.assertIn("服务端预载", sector_stream_page.text)
        self.assertIn("行动卡", sector_stream_page.text)
        self.assertIn('data-sector-live-stream="enabled"', sector_stream_page.text)
        self.assertIn("sector-live-stream", sector_stream_page.text)
        self.assertIn("成分样本 3 个", sector_stream_page.text)
        self.assertIn("行动卡 4 张", sector_stream_page.text)
        self.assertIn("不生成交易许可", sector_stream_page.text)
        self.assertIn("行业强度只能改变观察和研究优先级", sector_stream_page.text)

        panorama = client.get("/api/sector-panorama?date=2026-06-08")
        self.assertEqual(200, panorama.status_code)
        self.assertEqual(8, panorama.json()["item_count"])
        self.assertEqual("行业/概念全景是市场结构观察工具；不能把板块热度直接转成买入指令。", panorama.json()["boundary"])
        self.assertIn("stats", panorama.json())
        self.assertIn("quick_filters", panorama.json())

        filtered_panorama = client.get(
            "/api/sector-panorama?date=2026-06-08&sort=money_flow_billions&order=asc&filter_field=change_pct&min_value=0&max_value=5&page_size=3"
        )
        self.assertEqual(200, filtered_panorama.status_code)
        filtered_payload = filtered_panorama.json()
        self.assertEqual("money_flow_billions", filtered_payload["sort"])
        self.assertEqual("asc", filtered_payload["order"])
        self.assertEqual(8, filtered_payload["item_count"])
        self.assertEqual(4, filtered_payload["filtered_count"])
        self.assertLessEqual(len(filtered_payload["items"]), 3)
        self.assertTrue(all(0 <= item["change_pct"] <= 5 for item in filtered_payload["items"]))
        self.assertIn("screener_url", filtered_payload["items"][0])

        quick_panorama = client.get("/api/sector-panorama?date=2026-06-08&quick=up")
        self.assertEqual(200, quick_panorama.status_code)
        self.assertEqual("up", quick_panorama.json()["filters"]["quick"])
        self.assertEqual(4, quick_panorama.json()["filtered_count"])

        sector_data = client.get("/api/sector-data?date=2026-06-08&sector=robotics")
        self.assertEqual(200, sector_data.status_code)
        self.assertIsInstance(sector_data.json(), list)
        self.assertEqual(1, len(sector_data.json()))
        sector_detail = client.get("/api/sector-data?date=2026-06-08&sector_id=robotics&format=object")
        self.assertEqual(200, sector_detail.status_code)
        self.assertEqual("物理AI/机器人", sector_detail.json()["selected_sector"]["sector_name"])
        self.assertEqual(1, len(sector_detail.json()["history"]))
        sector_list = client.get("/api/sector-data?date=2026-06-08&limit=2")
        self.assertEqual(200, sector_list.status_code)
        self.assertEqual(2, len(sector_list.json()))

        concept_data = client.get("/api/concept-data?date=2026-06-08&q=机器人")
        self.assertEqual(200, concept_data.status_code)
        self.assertIsInstance(concept_data.json(), list)
        self.assertEqual(2, len(concept_data.json()))
        concept_detail = client.get("/api/concept-data?date=2026-06-08&concept_id=机器人&format=object")
        self.assertEqual(200, concept_detail.status_code)
        self.assertEqual(2, concept_detail.json()["concept_count"])

        concept_filtered = client.get("/api/concept-data?date=2026-06-08&q=机器人&sort=rank&order=asc&page_size=1&format=object")
        self.assertEqual(200, concept_filtered.status_code)
        self.assertEqual(2, concept_filtered.json()["concept_count"])
        self.assertEqual(2, concept_filtered.json()["filtered_count"])
        self.assertEqual(1, len(concept_filtered.json()["concepts"]))
        self.assertIn("type=concept", concept_filtered.json()["concepts"][0]["screener_url"])
        concept_limited = client.get("/api/concept-data?date=2026-06-08&q=机器人&limit=1")
        self.assertEqual(200, concept_limited.status_code)
        self.assertEqual(1, len(concept_limited.json()))

        sector_count = client.get("/api/sector-total-count?date=2026-06-08")
        self.assertEqual(200, sector_count.status_code)
        self.assertEqual(8, sector_count.json()["total"])
        self.assertEqual(8, sector_count.json()["total_count"])

        concept_count = client.get("/api/concept-total-count?date=2026-06-08&q=机器人")
        self.assertEqual(200, concept_count.status_code)
        self.assertEqual(2, concept_count.json()["total"])
        self.assertEqual(2, concept_count.json()["total_count"])

        sector_row = client.get("/api/sector-panorama-row?date=2026-06-08&sector=robotics")
        self.assertEqual(200, sector_row.status_code)
        self.assertTrue(sector_row.json()["found"])
        self.assertEqual("物理AI/机器人", sector_row.json()["row"]["sector_name"])

        sector_series = client.get("/api/sector-panorama-series?date=2026-06-08&sector=robotics")
        self.assertEqual(200, sector_series.status_code)
        self.assertTrue(sector_series.json()["found"])
        self.assertEqual(1, len(sector_series.json()["series"]))

        heat_files = client.get("/api/theme-heat/files?date=2026-06-08")
        self.assertEqual(200, heat_files.status_code)
        self.assertEqual(1, heat_files.json()["total"])
        self.assertIn("rotation:", heat_files.json()["files"][0]["file_id"])

        latest_date = client.get("/api/latest-date?date=2026-06-08")
        self.assertEqual(200, latest_date.status_code)
        self.assertEqual("2026-06-08", latest_date.json()["latest_date"])

        chain_report = client.get("/api/industry-chain-report?date=2026-06-08")
        self.assertEqual(200, chain_report.status_code)
        self.assertIn("sector_items", chain_report.json())

        settings_view = client.get(
            "/api/settings/llm-analysis?date=2026-06-08&sector_q=机器人&sector_sort=rank&sector_order=asc&sector_page_size=1&sector_columns=rank,sector_name,change_pct&matrix_sort=composite&matrix_page_size=2"
        )
        self.assertEqual(200, settings_view.status_code)
        sector_table = settings_view.json()["sector_table"]
        self.assertEqual("rank", sector_table["sort"])
        self.assertEqual("asc", sector_table["order"])
        self.assertEqual(1, len(sector_table["items"]))
        self.assertEqual(["rank", "sector_name", "change_pct"], [item["key"] for item in sector_table["columns"]])
        self.assertIn("rotation_up", sector_table["insights"])
        self.assertTrue(sector_table["trend_series"])
        self.assertIn("stock_matrix_table", settings_view.json())
        self.assertEqual(2, settings_view.json()["stock_matrix_table"]["page_size"])

        settings_filtered_page = client.get(
            "/settings?date=2026-06-08&sector_q=机器人&sector_sort=rank&sector_order=asc&sector_page_size=1"
        )
        self.assertEqual(200, settings_filtered_page.status_code)
        self.assertIn("个股评估矩阵", settings_filtered_page.text)
        self.assertIn("轮动上行", settings_filtered_page.text)
        self.assertIn("低吸观察", settings_filtered_page.text)
        self.assertIn("高位风险", settings_filtered_page.text)
        self.assertIn("物理AI/机器人", settings_filtered_page.text)

        popularity = client.get("/api/popularity-rank-series?date=2026-06-08")
        self.assertEqual(200, popularity.status_code)
        self.assertTrue(popularity.json()["series"])

        old_webhook = os.environ.get("DISCORD_WEBHOOK_URL")
        os.environ["DISCORD_WEBHOOK_URL"] = "https://discord.com/api/webhooks/test/token"
        try:
            with patch.object(monitor, "send_discord", return_value=True) as send_discord:
                first = rotation.rotation_once("2026-06-09", self.root, db_path, quotes_path, send=True)
                second = rotation.rotation_once("2026-06-09", self.root, db_path, quotes_path, send=True)
        finally:
            if old_webhook is None:
                os.environ.pop("DISCORD_WEBHOOK_URL", None)
            else:
                os.environ["DISCORD_WEBHOOK_URL"] = old_webhook
        self.assertEqual("sent", first["delivery_status"])
        self.assertEqual("duplicate_state", second["delivery_status"])
        self.assertEqual(1, send_discord.call_count)

        skipped = rotation.rotation_once(
            "2099-01-01",
            self.root,
            db_path,
            quotes_path,
            dry_run=True,
            market_windows_only=True,
        )
        self.assertTrue(skipped["skipped"])
        self.assertEqual("skipped", skipped["delivery_status"])

    def test_rotation_hard_trigger_is_research_only_before_persist_and_send(self) -> None:
        db_path = harness.init_db(self.root)
        a_quotes = []
        for basket in rotation.A_SHARE_BASKETS:
            pct = -2.0 if basket["group_key"] == "high_ai" else 2.0
            for symbol, name in basket["symbols"].items():
                a_quotes.append({
                    "symbol": symbol,
                    "name": name,
                    "price": 10,
                    "pct_change": pct,
                    "amount": 20_000_000,
                })
        us_quotes = []
        for basket in rotation.US_BASKETS:
            pct = -1.5 if basket["group_key"] == "us_ai" else 1.2
            for symbol, name in basket["symbols"].items():
                us_quotes.append({
                    "symbol": symbol,
                    "name": name,
                    "price": 100,
                    "pct_change": pct,
                    "volume": 1_000_000,
                })
        quotes_path = self.root / "rotation_hard_trigger_quotes.json"
        quotes_path.write_text(
            json.dumps({"a_quotes": a_quotes, "us_quotes": us_quotes}, ensure_ascii=False),
            encoding="utf-8",
        )
        persisted_at_send: dict[str, object] = {}

        def capture_send(message: str, _: str) -> bool:
            with harness.connect(db_path) as conn:
                row = harness.one(
                    conn,
                    "SELECT * FROM rotation_signals WHERE target_day = ? ORDER BY id DESC LIMIT 1",
                    ("2026-06-10",),
                )
            assert row is not None
            persisted_at_send.update(dict(row))
            persisted_at_send["fields"] = monitor.json_loads(row.get("fields_json"), {})
            persisted_at_send["message"] = message
            return True

        old_webhook = os.environ.get("DISCORD_WEBHOOK_URL")
        os.environ["DISCORD_WEBHOOK_URL"] = "https://discord.com/api/webhooks/test/token"
        try:
            with patch.object(monitor, "discord_config_status", return_value={"configured": True}), \
                 patch.object(monitor, "send_discord", side_effect=capture_send) as send_discord:
                result = rotation.rotation_once(
                    "2026-06-10",
                    self.root,
                    db_path,
                    quotes_path,
                    send=True,
                    evidence_state="hard_trigger_confirmed",
                )
        finally:
            if old_webhook is None:
                os.environ.pop("DISCORD_WEBHOOK_URL", None)
            else:
                os.environ["DISCORD_WEBHOOK_URL"] = old_webhook

        self.assertEqual(1, send_discord.call_count)
        self.assertEqual("研究观察", result["state"])
        self.assertEqual("局部切换", result["original_state"])
        self.assertIn("腾挪", result["original_action_bias"])
        self.assertFalse(result["trade_permission"])
        self.assertEqual(0, result["position_limit"])
        self.assertEqual(8, result["snapshots"])
        self.assertEqual("研究观察", persisted_at_send["state"])
        self.assertEqual("局部切换", persisted_at_send["fields"]["original_state"])
        self.assertFalse(persisted_at_send["fields"]["trade_permission"])
        self.assertEqual(0, persisted_at_send["fields"]["position_limit"])
        message = str(persisted_at_send["message"])
        self.assertIn("交易许可: false", message)
        self.assertIn("仓位许可: 0", message)
        for forbidden in ("局部切换", "腾挪", "调整持仓"):
            self.assertNotIn(forbidden, message)

    def test_rotation_market_window_status(self) -> None:
        a_window = rotation.rotation_window_status("2026-06-08", datetime(2026, 6, 8, 9, 30))
        self.assertTrue(a_window["active"])
        us_window = rotation.rotation_window_status("2026-06-08", datetime(2026, 6, 8, 21, 30))
        self.assertTrue(us_window["active"])
        weekend = rotation.rotation_window_status("2026-06-08", datetime(2026, 6, 6, 14, 0))
        self.assertFalse(weekend["active"])

    def test_rotation_launch_agent_plist_and_no_load_install(self) -> None:
        harness.init_db(self.root)
        agent_date = "2099-01-02"
        plist = rotation.rotation_launch_agent_plist(
            agent_date,
            interval_seconds=120,
            send=True,
            root=self.root,
            python_path="/tmp/python",
        )
        self.assertEqual("com.franciscoqi.astock.rotation.2099-01-02", plist["Label"])
        self.assertEqual("/tmp/python", plist["ProgramArguments"][0])
        self.assertIn("tech-rotation-once", plist["ProgramArguments"])
        self.assertIn("--send-discord", plist["ProgramArguments"])
        self.assertIn("--market-windows-only", plist["ProgramArguments"])
        self.assertEqual(str(self.root), plist["WorkingDirectory"])
        self.assertGreaterEqual(plist["StartInterval"], 60)

        installed = rotation.install_rotation_launch_agent(
            agent_date,
            interval_seconds=120,
            root=self.root,
            python_path="/tmp/python",
            load=False,
        )
        self.assertFalse(installed["loaded"])
        self.assertTrue(Path(installed["plist_path"]).exists())
        self.assertEqual("com.franciscoqi.astock.rotation.2099-01-02", installed["label"])

        uninstalled = rotation.uninstall_rotation_launch_agent(agent_date)
        self.assertTrue(uninstalled["removed"])
        self.assertFalse(Path(installed["plist_path"]).exists())

    def test_x_sentiment_aggregates_chinese_market_discussion(self) -> None:
        items = [
            {
                "id": "1",
                "url": "https://x.com/test/status/1",
                "created_at": "2026-06-20T10:00:00+08:00",
                "text": "A股AI算力CPO今天放量突破，赚钱效应回来了，看多光模块和PCB。",
                "likes": 12,
                "reposts": 2,
            },
            {
                "id": "2",
                "url": "https://x.com/test/status/2",
                "created_at": "2026-06-19T22:10:00+08:00",
                "text": "美股NVDA和AVGO继续新高，中文圈觉得AI链条还是主线，但高位有分歧，不追。",
                "likes": 20,
            },
            {
                "id": "3",
                "url": "https://x.com/test/status/3",
                "created_at": "2026-06-18T11:30:00+08:00",
                "text": "A股机器人退潮，亏钱效应明显，先观望，等回踩。",
            },
            {
                "id": "4",
                "created_at": "2026-05-30T11:30:00+08:00",
                "text": "券商股放量突破。",
            },
            {
                "id": "5",
                "created_at": "2026-06-20T11:30:00+08:00",
                "text": "Plain English unrelated post.",
            },
        ]

        result = x_sentiment_aggregator.analyze_items(items, as_of="2026-06-21", days=7)
        topics = {item["key"]: item for item in result["hot_topics"]}

        self.assertEqual(3, result["input"]["included_count"])
        self.assertEqual(1, result["input"]["excluded"]["outside_window"])
        self.assertEqual(1, result["input"]["excluded"]["non_chinese"])
        self.assertFalse(result["direct_order_eligible"])
        self.assertTrue(result["requires_discovery_gate"])
        self.assertIn("ai_compute", topics)
        self.assertIn("us_mega_cap", topics)
        self.assertIn("NVDA", result["top_symbols"])
        self.assertIn(result["emotion_state"]["key"], {"split_cautious", "constructive", "risk_on"})
        self.assertEqual("secondary", result["suggested_information_leads"][0]["source_quality"])
        self.assertIn("不得升级为买入观察", result["suggested_information_leads"][0]["next_step"])

    def test_x_api_collector_writes_posts_and_replies_with_metadata(self) -> None:
        def fake_request(_url: str, params: dict[str, object], _token: str) -> dict:
            query = str(params["query"])
            if query.startswith("conversation_id:100"):
                return {
                    "data": [{
                        "id": "101",
                        "text": "回复：AI链热度还在，但高位兑现风险要看量能。",
                        "author_id": "u2",
                        "conversation_id": "100",
                        "created_at": "2026-06-20T10:03:00Z",
                        "lang": "zh",
                        "in_reply_to_user_id": "u1",
                        "referenced_tweets": [{"type": "replied_to", "id": "100"}],
                        "public_metrics": {"like_count": 2, "retweet_count": 0, "reply_count": 0},
                    }],
                    "includes": {"users": [{"id": "u2", "name": "回复者", "username": "reply_user"}]},
                    "meta": {"result_count": 1},
                }
            return {
                "data": [{
                    "id": "100",
                    "text": "A股AI算力CPO放量，中文圈讨论光模块和PCB主线。",
                    "author_id": "u1",
                    "conversation_id": "100",
                    "created_at": "2026-06-20T10:00:00Z",
                    "lang": "zh",
                    "public_metrics": {"like_count": 10, "retweet_count": 1, "reply_count": 1},
                }],
                "includes": {"users": [{"id": "u1", "name": "测试作者", "username": "seed_user"}]},
                "meta": {"result_count": 1},
            }

        result = x_api_collector.collect_x_api(
            root=self.root,
            queries=["A股 AI lang:zh"],
            as_of="2026-06-21",
            target_count=1000,
            token="test-token",
            max_post_pages=1,
            max_reply_pages_per_post=1,
            append=False,
            request_json_fn=fake_request,
        )
        rows = x_sentiment_aggregator.read_dataset(self.root)

        self.assertEqual("in_progress", result["status"])
        self.assertEqual(2, result["dataset"]["collected_count"])
        self.assertEqual(1, result["dataset"]["reply_count"])
        self.assertTrue(result["dataset"]["all_replies_complete"])
        seed = next(item for item in rows if item["post_id"] == "100")
        reply = next(item for item in rows if item["post_id"] == "101")
        self.assertEqual("thread_complete", seed["fetch_status"])
        self.assertEqual("100", seed["x_post_id"])
        self.assertEqual("reply", reply["record_type"])
        self.assertEqual("100", reply["parent_id"])
        self.assertEqual("x_api_recent_search", reply["source_method"])
        queue = x_sentiment_aggregator.read_collection_queue(self.root)
        self.assertEqual(1, queue["queue_counts"]["complete"])
        self.assertEqual("complete", queue["conversations"][0]["queue_status"])

    def test_x_api_collector_records_missing_token_status(self) -> None:
        def should_not_call(_url: str, _params: dict[str, object], _token: str) -> dict:
            raise AssertionError("collector should not call X API without a token")

        with patch.dict(os.environ, {
            "X_BEARER_TOKEN": "",
            "X_API_BEARER_TOKEN": "",
            "TWITTER_BEARER_TOKEN": "",
        }):
            result = x_api_collector.collect_x_api(
                root=self.root,
                queries=["A股 lang:zh"],
                as_of="2026-06-21",
                token="",
                request_json_fn=should_not_call,
            )
        status = x_sentiment_aggregator.read_collection_status(self.root)

        self.assertEqual("blocked_missing_x_api_bearer_token", result["status"])
        self.assertEqual(0, result["dataset"]["collected_count"])
        self.assertTrue(status["blockers"])
        self.assertIn("X_BEARER_TOKEN", status["blockers"][0]["detail"])
        queue = x_sentiment_aggregator.read_collection_queue(self.root)
        self.assertEqual(1, len(queue["queries"]))
        self.assertEqual("pending_seed_search", queue["queries"][0]["queue_status"])

    def test_x_sentiment_writes_and_ingests_research_report(self) -> None:
        db_path = harness.init_db(self.root)
        input_file = self.root / "x_samples.json"
        input_file.write_text(json.dumps({
            "items": [
                {
                    "id": "1",
                    "url": "https://x.com/test/status/1",
                    "created_at": "2026-06-20T10:00:00+08:00",
                    "text": "A股AI算力CPO放量突破，赚钱效应回来了，但不追高。",
                    "likes": 8,
                },
                {
                    "id": "2",
                    "url": "https://x.com/test/status/2",
                    "created_at": "2026-06-20T21:00:00+08:00",
                    "text": "美股英伟达NVDA新高，中文讨论继续映射AI服务器和PCB。",
                    "likes": 5,
                },
            ]
        }, ensure_ascii=False), encoding="utf-8")

        result = x_sentiment_aggregator.analyze_file(input_file, as_of="2026-06-21", days=7)
        written = x_sentiment_aggregator.write_reports(result, self.root)
        dataset_items = x_sentiment_aggregator.load_items(input_file)
        dataset_items.append(x_sentiment_aggregator.normalize_item({
            "id": "2-r1",
            "url": "https://x.com/test/status/2-r1",
            "created_at": "2026-06-20T21:05:00+08:00",
            "text": "回复：AI服务器和PCB讨论热，但评论区仍提醒高位兑现风险。",
            "record_type": "reply",
            "parent_id": "2",
            "conversation_id": "2",
            "reply_depth": 1,
            "source_method": "chrome_thread",
            "fetch_status": "thread_partial",
        }, 3))
        dataset_write = x_sentiment_aggregator.write_dataset(
            dataset_items,
            root=self.root,
            source_file=input_file,
            target_count=1000,
            append=False,
        )
        counts = harness.ingest_research_report(Path(written["latest"]), self.root, db_path)
        reports = harness.query_research_reports(self.root, db_path)
        client = TestClient(create_app(db_path, self.root))
        api = client.get("/api/x-sentiment")
        dataset_api = client.get("/api/x-sentiment/dataset?q=AI")
        page = client.get("/x-sentiment")

        self.assertEqual("x_sentiment_2026-06-21_7d", counts["report_key"])
        self.assertGreaterEqual(counts["metrics"], 4)
        self.assertGreaterEqual(counts["assets"], 1)
        self.assertGreaterEqual(counts["evidence"], 1)
        self.assertTrue(Path(written["archived_markdown"]).exists())
        self.assertEqual("X中文投资讨论近7日热点与情绪", reports[0]["title"])
        self.assertEqual("研究观察；不生成交易许可", reports[0]["decision"])
        self.assertEqual(200, api.status_code)
        self.assertTrue(api.json()["exists"])
        self.assertEqual(2, api.json()["metrics"]["included"])
        self.assertTrue(api.json()["hot_topics"])
        self.assertEqual(3, dataset_write["dataset"]["collected_count"])
        self.assertEqual(1, dataset_write["dataset"]["reply_count"])
        self.assertFalse(dataset_write["dataset"]["all_replies_complete"])
        self.assertEqual(200, dataset_api.status_code)
        self.assertEqual(3, dataset_api.json()["meta"]["collected_count"])
        self.assertEqual(1, dataset_api.json()["meta"]["reply_count"])
        self.assertGreaterEqual(dataset_api.json()["pagination"]["total"], 2)
        self.assertEqual(200, page.status_code)
        self.assertIn("中文投资讨论热点", page.text)
        self.assertIn("采集数据集", page.text)
        self.assertIn("3/1000", page.text)
        self.assertIn("thread_partial", page.text)
        self.assertIn("热点图", page.text)
        self.assertIn("AI算力链", page.text)


if __name__ == "__main__":
    unittest.main()
