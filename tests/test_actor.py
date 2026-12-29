"""Unit and schema guardrail tests for apac-exchange-filings-mcp."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import httpx

from src.main import PPE_EVENT_NAME, run_pipeline

REPO_ROOT = Path(__file__).resolve().parents[1]


def _mock_transport() -> httpx.MockTransport:
    def _handler(req: httpx.Request) -> httpx.Response:
        url = str(req.url)
        if "activestock_sehk_e.json" in url:
            return httpx.Response(200, json=[{"i": 7609, "c": "00700", "n": "TENCENT"}])
        if "titleSearchServlet.do" in url:
            rows = [
                {
                    "NEWS_ID": "12468259",
                    "STOCK_CODE": "00700",
                    "STOCK_NAME": "TENCENT",
                    "TITLE": "Next Day Disclosure Return - Share Buyback",
                    "LONG_TEXT": "Next Day Disclosure Returns",
                    "DATE_TIME": "29/12/2026 15:43",
                    "FILE_TYPE": "PDF",
                    "FILE_INFO": "120KB",
                    "FILE_LINK": "/listedco/listconews/sehk/2026/1229/2026122900999.pdf",
                }
            ]
            return httpx.Response(200, json={"result": json.dumps(rows)})
        if "t187ap04_L" in url:
            return httpx.Response(
                200,
                json=[
                    {
                        "發言日期": "1151228",
                        "發言時間": "183000",
                        "公司代號": "2330",
                        "公司名稱": "台積電",
                        "主旨 ": "董事會決議資本支出預算",
                        "符合條款": "第14款",
                        "說明": "資本支出公告內容",
                    }
                ],
            )
        return httpx.Response(404)

    return httpx.MockTransport(_handler)


def test_unified_hkex_and_twse() -> None:
    items: list[dict[str, Any]] = []

    async def _push(rec: dict[str, Any], ev: str) -> bool:
        assert ev == PPE_EVENT_NAME
        items.append(rec)
        return False

    summary = asyncio.run(
        run_pipeline(
            {"mode": "unified_apac_disclosures", "hkexStockCodes": ["700"], "twseTickers": ["2330"], "maxItems": 10},
            push_and_charge=_push,
            transport=_mock_transport(),
        )
    )
    assert summary["warnings"] == []
    assert summary["recordsReturned"] == 2
    assert summary["marketBreakdown"] == {"HK": 1, "TW": 1}
    assert items[0]["publishedAtIso"] == "2026-12-29T15:43:00+08:00"
    assert items[1]["publishedAtIso"] == "2026-12-28T18:30:00+08:00"


def test_schema_guardrails() -> None:
    actor = json.loads((REPO_ROOT / ".actor/actor.json").read_text(encoding="utf-8"))
    assert actor["version"] == "1.0"
    assert len(actor["title"]) <= 63
    assert actor["output"] == "./output_schema.json"
    inp = json.loads((REPO_ROOT / ".actor/input_schema.json").read_text(encoding="utf-8"))
    for k, v in inp["properties"].items():
        if v.get("editor") == "stringList":
            assert "enum" not in (v.get("items") or {}), k
    ppe = json.loads((REPO_ROOT / ".actor/pay_per_event.json").read_text(encoding="utf-8"))
    assert ppe[PPE_EVENT_NAME]["eventPriceUsd"] == 0.01
