"""Async HTTP clients and normalizers for HKEXnews (SEHK/GEM) and TWSE OpenAPI."""

from __future__ import annotations

import asyncio
import html
import json
import re
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx

HKEX_SEARCH_URL = "https://www1.hkexnews.hk/search/titleSearchServlet.do"
HKEX_ACTIVE_STOCKS_SEHK_URL = "https://www1.hkexnews.hk/ncms/script/eds/activestock_sehk_e.json"
HKEX_ACTIVE_STOCKS_GEM_URL = "https://www1.hkexnews.hk/ncms/script/eds/activestock_gem_e.json"
HKEX_FILE_BASE = "https://www1.hkexnews.hk"
TWSE_MATERIAL_NEWS_URL = "https://openapi.twse.com.tw/v1/opendata/t187ap04_L"
TWSE_MOPS_FALLBACK_URL = "https://mops.twse.com.tw/mops/web/t05sr01_1"

_HTML_TAG_RE = re.compile(r"<[^>]+>")


def _clean_text(raw: Any) -> str:
    text = html.unescape(str(raw or ""))
    text = _HTML_TAG_RE.sub(" ", text)
    return " ".join(text.split())


def parse_hkex_datetime(raw: str | None) -> str | None:
    """Convert HKEX 'DD/MM/YYYY HH:MM' (HKT UTC+8) into ISO-8601 string."""
    s = (raw or "").strip()
    if not s:
        return None
    for fmt in ("%d/%m/%Y %H:%M", "%d/%m/%Y"):
        try:
            dt = datetime.strptime(s, fmt)
            return dt.strftime("%Y-%m-%dT%H:%M:00+08:00")
        except ValueError:
            continue
    return s


def parse_roc_date_time(roc_date: str | None, hhmmss: str | None = None) -> str | None:
    """Convert Taiwan ROC date ('1151228' -> 2026-12-28) and optional time ('5705' -> 00:57:05) to ISO-8601."""
    d = str(roc_date or "").strip()
    if len(d) < 7 or not d.isdigit():
        return None
    year = int(d[:-4]) + 1911
    month = int(d[-4:-2])
    day = int(d[-2:])
    t = str(hhmmss or "").strip().zfill(6)
    if len(t) == 6 and t.isdigit():
        return f"{year:04d}-{month:02d}-{day:02d}T{t[:2]}:{t[2:4]}:{t[4:6]}+08:00"
    return f"{year:04d}-{month:02d}-{day:02d}T00:00:00+08:00"


def normalize_hkex_item(item: dict[str, Any], *, market: str = "SEHK") -> dict[str, Any]:
    file_link = str(item.get("FILE_LINK") or "").strip()
    doc_url = f"{HKEX_FILE_BASE}{file_link}" if file_link.startswith("/") else file_link
    stock_code = _clean_text(item.get("STOCK_CODE"))
    stock_name = _clean_text(item.get("STOCK_NAME"))
    category = _clean_text(item.get("LONG_TEXT") or item.get("SHORT_TEXT"))
    title = _clean_text(item.get("TITLE"))
    return {
        "recordType": "exchange_filing",
        "market": "HK",
        "exchange": f"HKEX-{market}",
        "filingId": f"HKEX:{item.get('NEWS_ID') or ''}",
        "ticker": stock_code,
        "companyName": stock_name,
        "category": category or "Regulatory Announcement",
        "title": title,
        "summary": category,
        "publishedAtIso": parse_hkex_datetime(item.get("DATE_TIME")),
        "fileType": _clean_text(item.get("FILE_TYPE")) or None,
        "fileSize": _clean_text(item.get("FILE_INFO")) or None,
        "documentUrl": doc_url or "https://www1.hkexnews.hk/",
        "language": "en",
    }


def normalize_twse_item(item: dict[str, Any]) -> dict[str, Any]:
    # TWSE OpenAPI occasionally has trailing whitespace in keys like "主旨 "
    cleaned = {str(k).strip(): v for k, v in item.items()}
    ticker = str(cleaned.get("公司代號") or "").strip()
    company = str(cleaned.get("公司名稱") or "").strip()
    subject = _clean_text(cleaned.get("主旨"))
    clause = _clean_text(cleaned.get("符合條款"))
    body = str(cleaned.get("說明") or "").strip()
    spoken_date = str(cleaned.get("發言日期") or "").strip()
    spoken_time = str(cleaned.get("發言時間") or "").strip()
    iso_ts = parse_roc_date_time(spoken_date, spoken_time)
    return {
        "recordType": "exchange_filing",
        "market": "TW",
        "exchange": "TWSE",
        "filingId": f"TWSE:{ticker}:{spoken_date}:{spoken_time}",
        "ticker": ticker,
        "companyName": company,
        "category": f"Material Announcement ({clause})" if clause else "Material Announcement",
        "title": subject,
        "summary": body[:1200] if body else subject,
        "publishedAtIso": iso_ts,
        "fileType": "JSON",
        "fileSize": None,
        "documentUrl": (
            f"https://mops.twse.com.tw/mops/web/t05st01?co_id={ticker}" if ticker else TWSE_MOPS_FALLBACK_URL
        ),
        "language": "zh-TW",
    }


class ApacFilingsClient:
    """Async read-only client for HKEXnews and TWSE OpenAPI."""

    def __init__(
        self,
        *,
        timeout: float = 20.0,
        max_retries: int = 3,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.timeout = timeout
        self.max_retries = max_retries
        self._transport = transport
        self._client: httpx.AsyncClient | None = None

    async def __aenter__(self) -> "ApacFilingsClient":
        self._client = httpx.AsyncClient(
            timeout=httpx.Timeout(self.timeout),
            headers={"User-Agent": "Mozilla/5.0 NorthstarDataLab-APAC-Filings/1.0", "Accept": "application/json"},
            follow_redirects=True,
            transport=self._transport,
        )
        return self

    async def __aexit__(self, *_args: Any) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def _get_json(self, url: str, params: dict[str, Any] | None = None) -> Any:
        if self._client is None:
            raise RuntimeError("Client must be used inside async with")
        last_err: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            try:
                resp = await self._client.get(url, params=params)
                resp.raise_for_status()
                return resp.json()
            except (httpx.HTTPError, ValueError) as exc:
                last_err = exc
                if attempt < self.max_retries:
                    await asyncio.sleep(0.5 * attempt)
        raise RuntimeError(f"GET {url} failed after {self.max_retries} attempts: {last_err}")

    async def resolve_hkex_stock_ids(self, stock_codes: list[str], *, market: str = "SEHK") -> dict[str, int]:
        if not stock_codes:
            return {}
        url = HKEX_ACTIVE_STOCKS_GEM_URL if market == "GEM" else HKEX_ACTIVE_STOCKS_SEHK_URL
        entries = await self._get_json(url)
        lookup: dict[str, int] = {}
        for entry in entries or []:
            code = str(entry.get("c") or "").strip().zfill(5)
            if code and entry.get("i") is not None:
                lookup[code] = int(entry["i"])
        resolved: dict[str, int] = {}
        for raw_code in stock_codes:
            norm = raw_code.strip().lstrip("0")
            padded = norm.zfill(5) if norm else "00000"
            if padded in lookup:
                resolved[padded] = lookup[padded]
        return resolved

    async def fetch_hkex_filings(
        self,
        *,
        stock_id: int = -1,
        market: str = "SEHK",
        from_date: str | None = None,
        to_date: str | None = None,
        lookback_days: int = 7,
        title_query: str = "",
        row_range: int = 25,
    ) -> list[dict[str, Any]]:
        now_hkt = datetime.now(timezone(timedelta(hours=8)))
        end_dt = to_date.replace("-", "") if to_date else now_hkt.strftime("%Y%m%d")
        if from_date:
            start_dt = from_date.replace("-", "")
        else:
            start_dt = (now_hkt - timedelta(days=lookback_days)).strftime("%Y%m%d")

        params = {
            "sortDir": "0",
            "sortByOptions": "DateTime",
            "category": "0",
            "market": market,
            "stockId": str(stock_id),
            "documentType": "-1",
            "fromDate": start_dt,
            "toDate": end_dt,
            "title": title_query,
            "searchType": "0",
            "t1code": "-2",
            "t2Gcode": "-2",
            "t2code": "-2",
            "rowRange": str(max(1, min(row_range, 100))),
            "lang": "E",
        }
        body = await self._get_json(HKEX_SEARCH_URL, params=params)
        raw_result = (body or {}).get("result")
        if not raw_result or raw_result == "null":
            return []
        parsed = json.loads(raw_result) if isinstance(raw_result, str) else raw_result
        return parsed if isinstance(parsed, list) else []

    async def fetch_twse_announcements(self) -> list[dict[str, Any]]:
        data = await self._get_json(TWSE_MATERIAL_NEWS_URL)
        return data if isinstance(data, list) else []
