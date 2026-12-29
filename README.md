# APAC Exchange Filings MCP: HKEXnews & TWSE Disclosures

Zero-proxy, ultra-fast, **MCP-ready** unified APAC regulatory filings Actor combining **Hong Kong Stock Exchange (HKEXnews SEHK & GEM)** and **Taiwan Stock Exchange (TWSE OpenAPI)** material corporate announcements into a single clean JSON schema.

Built for **equity analysts & hedge funds**, **AI investment-research agents (Claude, Cursor via Apify MCP)**, **Asia tech supply-chain monitors**, and **event-driven alert pipelines**.

---

## 3 Disclosure Modes
1. **`unified_apac_disclosures` (Default)** — Queries HKEXnews + TWSE in parallel and merges filings into one chronologically sorted cross-market stream (`market: "HK" | "TW"`).
2. **`hkex_filings`** — Official HKEXnews JSON API with automatic 5-digit stock-code resolution (`00700`, `09988`, `00005`, etc.), SEHK/GEM board selection, lookback/date filters, and direct PDF/XLSX filing links.
3. **`twse_material_announcements`** — Official TWSE OpenAPI material corporate announcements (`t187ap04_L`) with automatic ROC-to-ISO-8601 timestamp conversion, ticker filters (`2330`, `2317`, `2454`), and regulatory clause parsing.

## Using with AI Agents via Apify MCP
```text
https://mcp.apify.com/?tools=northstar-data-lab/apac-exchange-filings-mcp
```

## Pay-Per-Event (PPE) Pricing
- **Event**: `record-extracted` — **\$0.01 per normalized filing record** pushed to the Dataset.

Built and maintained by **Northstar Data Lab** (MIT Licensed).
