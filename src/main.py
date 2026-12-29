"""Main pipeline for APAC Exchange Filings MCP (HKEXnews + TWSE)."""

from __future__ import annotations

import argparse
import json
import re
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx

from .client import ApacFilingsClient, normalize_hkex_item, normalize_twse_item

PPE_EVENT_NAME = "record-extracted"
VALID_MODES = frozenset({"unified_apac_disclosures", "hkex_filings", "twse_material_announcements"})
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

PushAndChargeFn = Callable[[dict[str, Any], str], Awaitable[bool]]


def _clean_list(raw: Any) -> list[str]:
    if not raw:
        return []
    if isinstance(raw, str):
        items = [x.strip() for x in raw.split(",")]
    elif isinstance(raw, list):
        items = [str(x).strip() for x in raw]
    else:
        return []
    seen: set[str] = set()
    out: list[str] = []
    for x in items:
        if x and x not in seen:
            seen.add(x)
            out.append(x)
    return out


def parse_actor_input(raw_input: dict[str, Any] | None) -> dict[str, Any]:
    data = raw_input or {}
    mode = str(data.get("mode") or "unified_apac_disclosures").strip()
    if mode not in VALID_MODES:
        mode = "unified_apac_disclosures"
    hkex_market = str(data.get("hkexMarket") or "SEHK").strip().upper()
    if hkex_market not in {"SEHK", "GEM"}:
        hkex_market = "SEHK"

    from_date = str(data.get("fromDate") or "").strip() or None
    to_date = str(data.get("toDate") or "").strip() or None
    if from_date and not _DATE_RE.match(from_date):
        from_date = None
    if to_date and not _DATE_RE.match(to_date):
        to_date = None

    return {
        "mode": mode,
        "hkexStockCodes": _clean_list(data.get("hkexStockCodes")),
        "hkexMarket": hkex_market,
        "twseTickers": [t.upper() for t in _clean_list(data.get("twseTickers"))],
        "keywords": _clean_list(data.get("keywords")),
        "lookbackDays": max(1, min(int(data.get("lookbackDays") or 7), 90)),
        "fromDate": from_date,
        "toDate": to_date,
        "maxItems": max(0, min(int(data.get("maxItems") if data.get("maxItems") is not None else 25), 500)),
    }


def _matches_keywords(rec: dict[str, Any], keywords: list[str]) -> bool:
    if not keywords:
        return True
    hay = " ".join(
        str(rec.get(k) or "") for k in ("ticker", "companyName", "category", "title", "summary")
    ).lower()
    return any(kw.lower() in hay for kw in keywords)


async def run_pipeline(
    raw_input: dict[str, Any] | None,
    *,
    push_and_charge: PushAndChargeFn,
    transport: httpx.AsyncBaseTransport | None = None,
) -> dict[str, Any]:
    cfg = parse_actor_input(raw_input)
    mode = cfg["mode"]
    checked_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    warnings: list[str] = []
    records: list[dict[str, Any]] = []
    seen_ids: set[str] = set()

    def _add(rec: dict[str, Any]) -> None:
        fid = str(rec.get("filingId") or "")
        if fid and fid in seen_ids:
            return
        if not _matches_keywords(rec, cfg["keywords"]):
            return
        ts = str(rec.get("publishedAtIso") or "")[:10]
        if cfg["fromDate"] and ts and ts < cfg["fromDate"]:
            return
        if cfg["toDate"] and ts and ts > cfg["toDate"]:
            return
        if fid:
            seen_ids.add(fid)
        rec["checkedAtIso"] = checked_at
        records.append(rec)

    async with ApacFilingsClient(transport=transport) as client:
        if mode in {"unified_apac_disclosures", "hkex_filings"}:
            row_limit = max(25, cfg["maxItems"] or 50)
            try:
                if cfg["hkexStockCodes"]:
                    resolved = await client.resolve_hkex_stock_ids(cfg["hkexStockCodes"], market=cfg["hkexMarket"])
                    for raw_code in cfg["hkexStockCodes"]:
                        padded = raw_code.strip().lstrip("0").zfill(5)
                        if padded not in resolved:
                            warnings.append(f"HKEX stock code not found in active {cfg['hkexMarket']} list: {raw_code}")
                    for _code, sid in resolved.items():
                        hk_rows = await client.fetch_hkex_filings(
                            stock_id=sid,
                            market=cfg["hkexMarket"],
                            from_date=cfg["fromDate"],
                            to_date=cfg["toDate"],
                            lookback_days=cfg["lookbackDays"],
                            row_range=row_limit,
                        )
                        for row in hk_rows:
                            _add(normalize_hkex_item(row, market=cfg["hkexMarket"]))
                else:
                    hk_rows = await client.fetch_hkex_filings(
                        stock_id=-1,
                        market=cfg["hkexMarket"],
                        from_date=cfg["fromDate"],
                        to_date=cfg["toDate"],
                        lookback_days=cfg["lookbackDays"],
                        row_range=row_limit,
                    )
                    for row in hk_rows:
                        _add(normalize_hkex_item(row, market=cfg["hkexMarket"]))
            except RuntimeError as exc:
                warnings.append(f"HKEXnews fetch error: {exc}")

        if mode in {"unified_apac_disclosures", "twse_material_announcements"}:
            try:
                tw_rows = await client.fetch_twse_announcements()
                ticker_set = set(cfg["twseTickers"])
                for row in tw_rows:
                    norm = normalize_twse_item(row)
                    if ticker_set and norm["ticker"].upper() not in ticker_set:
                        continue
                    _add(norm)
            except RuntimeError as exc:
                warnings.append(f"TWSE OpenAPI fetch error: {exc}")

    records.sort(key=lambda r: str(r.get("publishedAtIso") or ""), reverse=True)
    matched_total = len(records)
    if cfg["maxItems"] > 0:
        records = records[: cfg["maxItems"]]

    pushed = 0
    budget_hit = False
    for rec in records:
        hit = await push_and_charge(rec, PPE_EVENT_NAME)
        pushed += 1
        if hit:
            budget_hit = True
            break

    market_breakdown: dict[str, int] = {}
    for rec in records[:pushed]:
        mkt = str(rec.get("market") or "OTHER")
        market_breakdown[mkt] = market_breakdown.get(mkt, 0) + 1

    return {
        "schemaVersion": "1.0",
        "mode": mode,
        "matchedRecords": matched_total,
        "recordsReturned": pushed,
        "marketBreakdown": market_breakdown,
        "budgetLimitReached": budget_hit,
        "ppeEventName": PPE_EVENT_NAME,
        "warnings": warnings,
        "checkedAtIso": checked_at,
    }


async def run_apify_actor() -> None:
    from apify import Actor

    async with Actor:
        raw_input = await Actor.get_input() or {}
        cfg = parse_actor_input(raw_input)
        Actor.log.info("Starting APAC Exchange Filings MCP (mode=%s)", cfg["mode"])

        async def _push_and_charge(record: dict[str, Any], event_name: str) -> bool:
            res = await Actor.push_data(record, charged_event_name=event_name)
            return bool(getattr(res, "event_charge_limit_reached", False))

        summary = await run_pipeline(raw_input, push_and_charge=_push_and_charge)
        await Actor.set_value("OUTPUT", summary)
        Actor.log.info(
            "Completed run: recordsReturned=%s breakdown=%s warnings=%s",
            summary["recordsReturned"],
            summary["marketBreakdown"],
            len(summary["warnings"]),
        )


async def cli_or_actor_main() -> None:
    parser = argparse.ArgumentParser(description="APAC Exchange Filings MCP")
    parser.add_argument("--local-input", type=str, default=None)
    args, _ = parser.parse_known_args()
    if args.local_input is not None:
        raw_input = json.loads(Path(args.local_input).read_text(encoding="utf-8"))
        items: list[dict[str, Any]] = []

        async def _local_push(rec: dict[str, Any], _ev: str) -> bool:
            items.append(rec)
            return False

        summary = await run_pipeline(raw_input, push_and_charge=_local_push)
        print(json.dumps({"summary": summary, "items": items}, ensure_ascii=False, indent=2))
        return
    await run_apify_actor()
