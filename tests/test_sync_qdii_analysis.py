"""Unit tests for scripts/sync_qdii_analysis.py."""

from __future__ import annotations

import json
from pathlib import Path
import sqlite3

import pytest

from scripts.sync_qdii_analysis import (
    build_us_sync_payload,
    main,
    resolve_sync_endpoint,
)


def _init_test_db(db_path: Path) -> None:
    conn = sqlite3.connect(str(db_path))
    try:
        conn.execute(
            """
            CREATE TABLE analysis_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                query_id TEXT,
                code TEXT NOT NULL,
                name TEXT,
                report_type TEXT,
                sentiment_score INTEGER,
                operation_advice TEXT,
                trend_prediction TEXT,
                analysis_summary TEXT,
                raw_result TEXT,
                news_content TEXT,
                context_snapshot TEXT,
                ideal_buy REAL,
                secondary_buy REAL,
                stop_loss REAL,
                take_profit REAL,
                created_at TEXT
            )
            """
        )
        conn.commit()
    finally:
        conn.close()


def test_build_us_sync_payload_filters_watchlist_and_keeps_us_indices(tmp_path: Path) -> None:
    db_path = tmp_path / "stock_analysis.db"
    _init_test_db(db_path)

    conn = sqlite3.connect(str(db_path))
    try:
        # Personal watchlist stocks that MUST be excluded
        conn.execute(
            """
            INSERT INTO analysis_history (
                code, name, report_type, sentiment_score, operation_advice,
                trend_prediction, analysis_summary, raw_result, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "600519",
                "贵州茅台",
                "simple",
                65,
                "观望",
                "震荡",
                "A股自选股不应同步",
                json.dumps({"current_price": 1500.0}),
                "2027-01-01T14:00:00",
            ),
        )
        conn.execute(
            """
            INSERT INTO analysis_history (
                code, name, report_type, sentiment_score, operation_advice,
                trend_prediction, analysis_summary, raw_result, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "NVDA",
                "NVIDIA",
                "simple",
                80,
                "买入",
                "看多",
                "个股自选股不应同步",
                json.dumps({"current_price": 140.0}),
                "2027-01-01T14:00:00",
            ),
        )

        # US index ETFs that MUST be kept
        spy_raw = {
            "current_price": 598.42,
            "change_pct": 0.68,
            "decision_type": "buy",
            "confidence_level": "高",
            "key_points": "均线多头排列；成交量温和放大",
            "risk_warning": "临近前高压力",
            "buy_reason": "回踩 MA10 支撑有效",
            "model_used": "dots3-note-prev",
            "dashboard": {
                "core_conclusion": {"one_sentence": "趋势偏强，适合按日限额分批低吸。"},
                "data_perspective": {
                    "trend_status": {"ma_alignment": "多头排列"},
                    "price_position": {
                        "bias_ma5": 0.85,
                        "support_level": 588.0,
                        "resistance_level": 605.0,
                    },
                },
            },
        }
        conn.execute(
            """
            INSERT INTO analysis_history (
                code, name, report_type, sentiment_score, operation_advice,
                trend_prediction, analysis_summary, raw_result,
                ideal_buy, secondary_buy, stop_loss, take_profit, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "SPY",
                "SPDR S&P 500 ETF",
                "simple",
                74,
                "分批低吸",
                "震荡偏强",
                "默认摘要",
                json.dumps(spy_raw, ensure_ascii=False),
                590.0,
                584.5,
                576.0,
                612.0,
                "2027-01-01T14:01:00",
            ),
        )

        qqq_raw = {
            "current_price": 521.15,
            "change_pct": -0.35,
            "decision_type": "hold",
            "key_points": ["科技权重短线整固", "中期上升通道完好"],
            "risk_warning": "关注美债收益率回升",
        }
        conn.execute(
            """
            INSERT INTO analysis_history (
                code, name, report_type, sentiment_score, operation_advice,
                trend_prediction, analysis_summary, raw_result,
                ideal_buy, stop_loss, take_profit, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "QQQ",
                "Invesco QQQ Trust",
                "simple",
                62,
                "观望",
                "高位震荡",
                "短线乖离偏大，回踩后再加仓。",
                json.dumps(qqq_raw, ensure_ascii=False),
                512.0,
                498.0,
                540.0,
                "2027-01-01T14:02:00",
            ),
        )

        # CN market review should be skipped; US market review should be picked
        conn.execute(
            """
            INSERT INTO analysis_history (
                code, name, report_type, analysis_summary, context_snapshot, created_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                "MARKET",
                "大盘复盘",
                "market_review",
                "A股复盘不应同步",
                json.dumps({"market_review_region": "cn"}),
                "2027-01-01T14:05:00",
            ),
        )
        us_review_ctx = {
            "market_review_region": "us",
            "market_review_payload": {
                "region": "us",
                "date": "2026-12-31",
                "title": "美股大盘复盘",
                "indices": [
                    {"code": "SPX", "name": "标普500", "current": 5985.2, "change_pct": 0.68},
                    {"code": "IXIC", "name": "纳斯达克", "current": 19680.5, "change_pct": -0.22},
                ],
                "markdown_report": "## 美股复盘\n标普温和走强，科技股分化。",
            },
        }
        conn.execute(
            """
            INSERT INTO analysis_history (
                code, name, report_type, analysis_summary, context_snapshot, created_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                "MARKET",
                "大盘复盘",
                "market_review",
                "美股三大指数分化，标普收涨 0.68%，建议维持定投节奏。",
                json.dumps(us_review_ctx, ensure_ascii=False),
                "2027-01-01T14:03:00",
            ),
        )
        conn.commit()
    finally:
        conn.close()

    payload = build_us_sync_payload(db_path)

    assert payload["market"] == "US"
    assert [t["index"] for t in payload["targets"]] == ["SP500", "NDX100"]
    assert [t["code"] for t in payload["targets"]] == ["SPY", "QQQ"]

    spy = payload["targets"][0]
    assert spy["sentimentScore"] == 74
    assert spy["oneSentence"] == "趋势偏强，适合按日限额分批低吸。"
    assert spy["levels"]["idealBuy"] == 590.0
    assert spy["keyPoints"] == ["均线多头排列", "成交量温和放大"]

    mr = payload["marketReview"]
    assert mr is not None
    assert mr["region"] == "us"
    assert mr["date"] == "2026-12-31"
    assert len(mr["indices"]) == 2
    assert mr["indices"][0]["name"] == "标普500"


def test_resolve_sync_endpoint() -> None:
    assert (
        resolve_sync_endpoint("https://qdii-quota-monitor.example.workers.dev/")
        == "https://qdii-quota-monitor.example.workers.dev/api/analysis-sync"
    )
    assert (
        resolve_sync_endpoint("https://qdii-quota-monitor.example.workers.dev/api/analysis-sync")
        == "https://qdii-quota-monitor.example.workers.dev/api/analysis-sync"
    )
    with pytest.raises(ValueError):
        resolve_sync_endpoint("ftp://invalid.example.com")


def test_main_skips_when_sync_env_missing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db_path = tmp_path / "missing.db"
    monkeypatch.delenv("QDII_SYNC_URL", raising=False)
    monkeypatch.delenv("QDII_SYNC_TOKEN", raising=False)
    assert main(["--db-path", str(db_path)]) == 0


def test_us_market_review_prefers_blockquote_when_summary_is_title(tmp_path: Path) -> None:
    db_path = tmp_path / "review.db"
    _init_test_db(db_path)
    conn = sqlite3.connect(str(db_path))
    try:
        ctx = {
            "market_review_region": "us",
            "market_review_payload": {
                "region": "us",
                "date": "2027-01-01",
                "title": "📉 2027-01-01 大盘复盘",
                "indices": [],
                "markdown_report": "## 📉 2027-01-01 大盘复盘\n\n> 三大指数温和回调，VIX 维持低位，建议控制仓位观察支撑。\n\n### 一、盘面总览\n正文内容",
            },
        }
        conn.execute(
            """
            INSERT INTO analysis_history (
                code, name, report_type, analysis_summary, context_snapshot, created_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                "MARKET",
                "大盘复盘",
                "market_review",
                "📉 2027-01-01 大盘复盘",
                json.dumps(ctx, ensure_ascii=False),
                "2027-01-01T15:10:00",
            ),
        )
        conn.commit()
    finally:
        conn.close()

    payload = build_us_sync_payload(db_path)
    assert payload["marketReview"] is not None
    assert payload["marketReview"]["summary"] == "三大指数温和回调，VIX 维持低位，建议控制仓位观察支撑。"

