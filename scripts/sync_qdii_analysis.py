#!/usr/bin/env python3
"""Export latest US index ETF analyses and US market review to the Cloudflare QDII Worker.

Only US index ETF proxies mapped to SP500 / NDX100 and the US market review are
included; personal watchlist stocks are explicitly excluded.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
import logging
import math
import os
from pathlib import Path
import sqlite3
import sys
from typing import Any, Dict, List, Optional, Tuple
import urllib.error
import urllib.parse
import urllib.request

logger = logging.getLogger("sync_qdii_analysis")

# Strictly map US index ETF proxies to the two QDII quota indices.
# Any non-listed ticker (e.g. A-share, HK, or personal watchlist stock) is ignored.
ALLOWED_US_INDEX_MAP: Dict[str, Tuple[str, str]] = {
    "SPY": ("SP500", "标普500"),
    "VOO": ("SP500", "标普500"),
    "IVV": ("SP500", "标普500"),
    "QQQ": ("NDX100", "纳指100"),
    "QQQM": ("NDX100", "纳指100"),
}

INDEX_PRIORITY_ORDER: Dict[str, int] = {
    "SP500": 0,
    "NDX100": 1,
}

MAX_MARKDOWN_CHARS = 12000
MAX_SUMMARY_CHARS = 600
MAX_TEXT_CHARS = 300
MAX_KEY_POINTS = 4
DEFAULT_TIMEOUT_SECONDS = 15


def _safe_json_loads(raw: Any) -> Dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    if not isinstance(raw, str) or not raw.strip():
        return {}
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else {}
    except Exception:
        return {}


def _clean_text(value: Any, max_len: int = MAX_TEXT_CHARS) -> str:
    if value is None:
        return ""
    text = str(value).strip()
    if len(text) > max_len:
        return text[: max_len - 1].rstrip() + "…"
    return text


def _clean_float(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num):
        return None
    return round(num, 4)


def _clean_int(value: Any) -> Optional[int]:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = int(round(float(value)))
    except (TypeError, ValueError):
        return None
    return num


def _normalize_key_points(value: Any) -> List[str]:
    if isinstance(value, list):
        items = [_clean_text(item, 140) for item in value]
        return [item for item in items if item][:MAX_KEY_POINTS]
    if isinstance(value, str) and value.strip():
        parts = [
            seg.lstrip("-•*0123456789.、 ").strip()
            for seg in value.replace("；", "\n").replace(";", "\n").splitlines()
        ]
        cleaned = [_clean_text(seg, 140) for seg in parts if seg.strip()]
        return cleaned[:MAX_KEY_POINTS]
    return []


def _extract_nested(mapping: Dict[str, Any], *path: str) -> Any:
    current: Any = mapping
    for key in path:
        if not isinstance(current, dict):
            return None
        current = current.get(key)
    return current


def _extract_target_entry(row: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    raw_code = str(row.get("code") or "").strip().upper()
    if raw_code not in ALLOWED_US_INDEX_MAP:
        return None

    index_key, index_label = ALLOWED_US_INDEX_MAP[raw_code]
    raw_result = _safe_json_loads(row.get("raw_result"))
    context_snapshot = _safe_json_loads(row.get("context_snapshot"))
    dashboard = raw_result.get("dashboard") if isinstance(raw_result.get("dashboard"), dict) else {}
    market_snapshot = (
        raw_result.get("market_snapshot")
        if isinstance(raw_result.get("market_snapshot"), dict)
        else {}
    )
    today_ctx = (
        context_snapshot.get("today")
        if isinstance(context_snapshot.get("today"), dict)
        else {}
    )

    one_sentence = _clean_text(
        _extract_nested(dashboard, "core_conclusion", "one_sentence")
        or row.get("analysis_summary")
        or raw_result.get("analysis_summary"),
        260,
    )
    current_price = _clean_float(
        raw_result.get("current_price")
        or market_snapshot.get("close")
        or market_snapshot.get("price")
        or _extract_nested(dashboard, "data_perspective", "price_position", "current_price")
        or today_ctx.get("close")
    )
    change_pct = _clean_float(
        raw_result.get("change_pct")
        or market_snapshot.get("pct_chg")
        or today_ctx.get("pct_chg")
    )
    ma_status = _clean_text(
        _extract_nested(dashboard, "data_perspective", "trend_status", "ma_alignment")
        or raw_result.get("ma_analysis")
        or raw_result.get("trend_analysis"),
        140,
    )
    bias_ma5 = _clean_float(
        _extract_nested(dashboard, "data_perspective", "price_position", "bias_ma5")
    )

    sniper = _extract_nested(dashboard, "battle_plan", "sniper_points")
    sniper_dict = sniper if isinstance(sniper, dict) else {}

    levels = {
        "idealBuy": _clean_float(row.get("ideal_buy")),
        "secondaryBuy": _clean_float(row.get("secondary_buy")),
        "stopLoss": _clean_float(row.get("stop_loss")),
        "takeProfit": _clean_float(row.get("take_profit")),
        "supportLevel": _clean_float(
            _extract_nested(dashboard, "data_perspective", "price_position", "support_level")
        ),
        "resistanceLevel": _clean_float(
            _extract_nested(dashboard, "data_perspective", "price_position", "resistance_level")
        ),
        "idealBuyText": _clean_text(sniper_dict.get("ideal_buy"), 80),
        "stopLossText": _clean_text(sniper_dict.get("stop_loss"), 80),
        "takeProfitText": _clean_text(sniper_dict.get("take_profit"), 80),
    }

    key_points = _normalize_key_points(raw_result.get("key_points"))
    if not key_points:
        highlights = _extract_nested(dashboard, "intelligence", "positive_catalysts")
        key_points = _normalize_key_points(highlights)

    risk_warning = _clean_text(raw_result.get("risk_warning"), 220)
    if not risk_warning:
        risk_alerts = _extract_nested(dashboard, "intelligence", "risk_alerts")
        if isinstance(risk_alerts, list) and risk_alerts:
            risk_warning = _clean_text("；".join(str(x) for x in risk_alerts[:2]), 220)

    decision_type = _clean_text(raw_result.get("decision_type"), 24).lower()
    operation_advice = _clean_text(
        row.get("operation_advice")
        or raw_result.get("operation_advice")
        or raw_result.get("action_label"),
        32,
    )
    if not decision_type:
        if any(tok in operation_advice for tok in ("买", "吸", "加仓", "Buy", "buy")):
            decision_type = "buy"
        elif any(tok in operation_advice for tok in ("卖", "减", "回避", "Sell", "sell")):
            decision_type = "sell"
        else:
            decision_type = "hold"

    score = _clean_int(row.get("sentiment_score"))
    if score is not None:
        score = max(0, min(100, score))

    return {
        "index": index_key,
        "indexLabel": index_label,
        "code": raw_code,
        "name": _clean_text(row.get("name") or raw_result.get("name") or raw_code, 80),
        "sentimentScore": score,
        "operationAdvice": operation_advice or "观望",
        "decisionType": decision_type,
        "confidenceLevel": _clean_text(raw_result.get("confidence_level"), 24),
        "trendPrediction": _clean_text(
            row.get("trend_prediction") or raw_result.get("trend_prediction"), 60
        ),
        "oneSentence": one_sentence,
        "currentPrice": current_price,
        "changePct": change_pct,
        "maStatus": ma_status,
        "biasMa5": bias_ma5,
        "levels": levels,
        "keyPoints": key_points,
        "riskWarning": risk_warning,
        "buyReason": _clean_text(raw_result.get("buy_reason"), 200),
        "analyzedAt": _clean_text(row.get("created_at"), 64),
    }


def _extract_us_market_review(row: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    context_snapshot = _safe_json_loads(row.get("context_snapshot"))
    raw_result = _safe_json_loads(row.get("raw_result"))
    mr_payload = (
        context_snapshot.get("market_review_payload")
        if isinstance(context_snapshot.get("market_review_payload"), dict)
        else {}
    )
    region = str(
        context_snapshot.get("market_review_region")
        or mr_payload.get("region")
        or ""
    ).strip().lower()

    # If a combined payload ("both") exists, extract only the US sub-payload.
    us_payload = mr_payload
    if isinstance(mr_payload.get("markets"), dict):
        if "us" not in mr_payload["markets"]:
            return None
        us_payload = mr_payload["markets"]["us"]
        region = "us"
    elif region and region != "us":
        return None

    indices_raw = us_payload.get("indices") if isinstance(us_payload.get("indices"), list) else []
    indices: List[Dict[str, Any]] = []
    for item in indices_raw[:6]:
        if not isinstance(item, dict):
            continue
        name = _clean_text(item.get("name") or item.get("code"), 40)
        if not name:
            continue
        indices.append(
            {
                "code": _clean_text(item.get("code"), 24),
                "name": name,
                "current": _clean_float(item.get("current") or item.get("close")),
                "changePct": _clean_float(item.get("change_pct") or item.get("pct_chg")),
            }
        )

    markdown = _clean_text(
        us_payload.get("markdown_report")
        or raw_result.get("raw_response")
        or row.get("news_content")
        or "",
        MAX_MARKDOWN_CHARS,
    )
    title = _clean_text(us_payload.get("title") or "美股大盘复盘", 80)
    summary = _clean_text(
        row.get("analysis_summary") or raw_result.get("analysis_summary") or "",
        MAX_SUMMARY_CHARS,
    )
    if markdown and (not summary or summary == title or len(summary) < 28):
        quote_lines = [
            ln.strip().lstrip("> ").strip()
            for ln in markdown.splitlines()
            if ln.strip().startswith(">")
        ]
        if quote_lines:
            summary = _clean_text(" ".join(quote_lines[:2]), MAX_SUMMARY_CHARS)
        else:
            body_lines = [
                ln.strip().lstrip("-*• ").strip()
                for ln in markdown.splitlines()
                if ln.strip()
                and not ln.strip().startswith("#")
                and not ln.strip().startswith("---")
            ]
            if body_lines:
                summary = _clean_text(" ".join(body_lines[:2]), MAX_SUMMARY_CHARS)

    if not summary and not markdown and not indices:
        return None

    return {
        "region": "us",
        "date": _clean_text(us_payload.get("date"), 32),
        "title": title,
        "summary": summary,
        "indices": indices,
        "markdown": markdown,
        "analyzedAt": _clean_text(row.get("created_at"), 64),
    }


def _load_market_review_fallback_file(reports_dir: Path) -> Optional[Dict[str, Any]]:
    if not reports_dir.is_dir():
        return None
    candidates = sorted(reports_dir.glob("market_review_*.md"), reverse=True)
    if not candidates:
        return None
    latest = candidates[0]
    try:
        text = latest.read_text(encoding="utf-8").strip()
    except OSError:
        return None
    if not text:
        return None
    # Guard against syncing CN-only fallback reports when US-only is required.
    us_markers = ("美股", "标普", "纳斯达克", "道琼斯", "S&P", "Nasdaq", "Dow")
    if not any(marker in text for marker in us_markers):
        return None
    date_part = latest.stem.replace("market_review_", "")
    if len(date_part) == 8 and date_part.isdigit():
        date_str = f"{date_part[:4]}-{date_part[4:6]}-{date_part[6:8]}"
    else:
        date_str = date_part
    first_lines = [
        ln.strip().lstrip("#>-* ")
        for ln in text.splitlines()
        if ln.strip() and not ln.strip().startswith("---")
    ]
    return {
        "region": "us",
        "date": date_str,
        "title": "美股大盘复盘",
        "summary": _clean_text(" ".join(first_lines[:3]), MAX_SUMMARY_CHARS),
        "indices": [],
        "markdown": _clean_text(text, MAX_MARKDOWN_CHARS),
        "analyzedAt": datetime.fromtimestamp(latest.stat().st_mtime, tz=timezone.utc).isoformat(),
    }


def build_us_sync_payload(
    db_path: Path,
    reports_dir: Optional[Path] = None,
) -> Dict[str, Any]:
    """Read latest US index analyses and US market review from SQLite."""
    targets_by_index: Dict[str, Dict[str, Any]] = {}
    market_review: Optional[Dict[str, Any]] = None

    if db_path.is_file():
        conn = sqlite3.connect(str(db_path))
        conn.row_factory = sqlite3.Row
        try:
            cur = conn.cursor()
            cur.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='analysis_history'"
            )
            if cur.fetchone():
                placeholders = ",".join("?" for _ in ALLOWED_US_INDEX_MAP)
                cur.execute(
                    f"""
                    SELECT code, name, report_type, sentiment_score, operation_advice,
                           trend_prediction, analysis_summary, raw_result, news_content,
                           context_snapshot, ideal_buy, secondary_buy, stop_loss,
                           take_profit, created_at
                    FROM analysis_history
                    WHERE UPPER(code) IN ({placeholders})
                    ORDER BY created_at DESC, id DESC
                    LIMIT 30
                    """,
                    tuple(ALLOWED_US_INDEX_MAP.keys()),
                )
                for row in cur.fetchall():
                    entry = _extract_target_entry(dict(row))
                    if entry and entry["index"] not in targets_by_index:
                        targets_by_index[entry["index"]] = entry

                cur.execute(
                    """
                    SELECT code, name, report_type, sentiment_score, operation_advice,
                           trend_prediction, analysis_summary, raw_result, news_content,
                           context_snapshot, created_at
                    FROM analysis_history
                    WHERE UPPER(code) = 'MARKET' OR report_type = 'market_review'
                    ORDER BY created_at DESC, id DESC
                    LIMIT 10
                    """
                )
                for row in cur.fetchall():
                    review = _extract_us_market_review(dict(row))
                    if review:
                        market_review = review
                        break
        finally:
            conn.close()
    else:
        logger.warning("SQLite database not found at %s", db_path)

    if market_review is None and reports_dir is not None:
        market_review = _load_market_review_fallback_file(reports_dir)

    targets = sorted(
        targets_by_index.values(),
        key=lambda item: INDEX_PRIORITY_ORDER.get(item["index"], 99),
    )

    return {
        "version": 1,
        "source": "daily_stock_analysis",
        "market": "US",
        "syncedAt": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "targets": targets,
        "marketReview": market_review,
    }


def resolve_sync_endpoint(raw_url: str) -> str:
    cleaned = raw_url.strip().rstrip("/")
    parsed = urllib.parse.urlparse(cleaned)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError("QDII_SYNC_URL must be a valid http(s) URL")
    if parsed.path.endswith("/api/analysis-sync"):
        return cleaned
    return f"{cleaned}/api/analysis-sync"


def push_sync_payload(
    endpoint: str,
    token: str,
    payload: Dict[str, Any],
    timeout: int = DEFAULT_TIMEOUT_SECONDS,
) -> Dict[str, Any]:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        endpoint,
        data=body,
        method="POST",
        headers={
            "Content-Type": "application/json; charset=utf-8",
            "Authorization": f"Bearer {token}",
            "User-Agent": "daily_stock_analysis-qdii-sync/1.0",
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8", errors="replace")
        try:
            return json.loads(raw)
        except Exception:
            return {"status": resp.status, "body": raw[:200]}


def main(argv: Optional[List[str]] = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    parser = argparse.ArgumentParser(
        description="Sync latest US index ETF analysis and US market review to Cloudflare QDII Worker"
    )
    parser.add_argument(
        "--db-path",
        default=os.getenv("DATABASE_PATH", "data/stock_analysis.db"),
        help="Path to SQLite database (default: DATABASE_PATH or data/stock_analysis.db)",
    )
    parser.add_argument(
        "--reports-dir",
        default="reports",
        help="Fallback reports directory for market_review_*.md",
    )
    parser.add_argument(
        "--url",
        default=os.getenv("QDII_SYNC_URL", ""),
        help="Target Worker base URL or /api/analysis-sync endpoint",
    )
    parser.add_argument(
        "--token",
        default=os.getenv("QDII_SYNC_TOKEN", ""),
        help="Bearer token matching Worker DSA_SYNC_TOKEN secret",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=DEFAULT_TIMEOUT_SECONDS,
        help="HTTP request timeout in seconds",
    )
    parser.add_argument(
        "--output",
        default="",
        help="Optional path to write the built JSON payload",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Build and print JSON payload without sending HTTP request",
    )
    args = parser.parse_args(argv)

    payload = build_us_sync_payload(Path(args.db_path), Path(args.reports_dir))

    if args.output:
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
        )
        logger.info("Wrote US sync payload to %s", out_path)

    if args.dry_run:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0

    if not args.url.strip() or not args.token.strip():
        logger.info(
            "Skipping QDII analysis sync because QDII_SYNC_URL or QDII_SYNC_TOKEN is not configured"
        )
        return 0

    if not payload["targets"] and not payload["marketReview"]:
        logger.warning(
            "Skipping QDII analysis sync because no US index analysis or US market review was found"
        )
        return 0

    try:
        endpoint = resolve_sync_endpoint(args.url)
        result = push_sync_payload(endpoint, args.token.strip(), payload, timeout=args.timeout)
        logger.info(
            "Synced US analysis payload successfully: targets=%d has_review=%s response=%s",
            len(payload["targets"]),
            bool(payload["marketReview"]),
            result,
        )
        return 0
    except urllib.error.HTTPError as exc:
        logger.error("QDII analysis sync HTTP error: status=%s reason=%s", exc.code, exc.reason)
        return 1
    except Exception as exc:
        logger.error("QDII analysis sync failed: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
