import express from "express";
import fetch from "node-fetch";

const app = express();
const PORT = process.env.PORT || 3000;
const API_BASE = "https://fapi.binance.com";

/* =========================================================
   CONFIG
========================================================= */

const CONFIG = {
  minQuoteVolume: 8_000_000,
  maxSymbols: 80,            // REDUZIDO para evitar ban
  concurrency: 5,            // menor paralelismo
  klines: { interval: "5m", limit: 25 },
  oi: { period: "5m", limit: 25 }
};

/* =========================================================
   HELPERS
========================================================= */

async function fetchJson(url) {
  const res = await fetch(url);
  if (!res.ok) {
    const text = await res.text().catch(() => "");
    throw new Error(`Fetch error ${res.status} -> ${text}`);
  }
  return res.json();
}

function safeNum(v, fallback = 0) {
  const n = Number(v);
  return Number.isFinite(n) ? n : fallback;
}

function pct(from, to) {
  if (!from || from === 0) return 0;
  return ((to - from) / Math.abs(from)) * 100;
}

async function mapLimit(items, limit, fn) {
  const results = [];
  let index = 0;

  const workers = new Array(limit).fill(0).map(async () => {
    while (index < items.length) {
      const current = index++;
      try {
        results[current] = await fn(items[current]);
      } catch {
        results[current] = null;
      }
    }
  });

  await Promise.all(workers);
  return results;
}

/* =========================================================
   HEALTHCHECK
========================================================= */

app.get("/", (_req, res) => {
  res.json({
    ok: true,
    service: "binance-futures-scanner",
    ts: Date.now()
  });
});

/* =========================================================
   SAFE OI BATCH ENDPOINT (ANTI-BAN)
========================================================= */

const OI_CACHE_TTL_MS = 60_000; // 60 segundos
const oiCache = new Map();      // symbol -> { ts, data }

app.get("/oi", async (req, res) => {
  try {
    const symbolsParam = String(req.query.symbols || "").trim();
    if (!symbolsParam) {
      return res.status(400).json({
        ok: false,
        error: "Use /oi?symbols=SNXUSDT,AGLDUSDT,...",
        ts: Date.now()
      });
    }

    const symbols = symbolsParam
      .split(",")
      .map(s => s.trim().toUpperCase())
      .filter(s => /^[A-Z0-9]+USDT$/.test(s))
      .slice(0, 40); // HARD LIMIT

    const now = Date.now();

    async function getOi(symbol) {
      const cached = oiCache.get(symbol);
      if (cached && (now - cached.ts) < OI_CACHE_TTL_MS) {
        return cached.data;
      }

      const url =
        `${API_BASE}/futures/data/openInterestHist?symbol=${encodeURIComponent(symbol)}` +
        `&period=${CONFIG.oi.period}&limit=${CONFIG.oi.limit}`;

      const oiResp = await fetchJson(url);

      if (!Array.isArray(oiResp) || oiResp.length < 2) return null;

      const getOiVal = (e) =>
        safeNum(
          e?.sumOpenInterestValue ??
          e?.sumOpenInterest ??
          e?.openInterest,
          null
        );

      const first = getOiVal(oiResp[0]);
      const last = getOiVal(oiResp[oiResp.length - 1]);
      if (first == null || last == null) return null;

      const oiChg = pct(first, last);

      const data = {
        symbol,
        oiFirst: first,
        oiLast: last,
        oiChg: Number(oiChg.toFixed(4)),
        ts: now
      };

      oiCache.set(symbol, { ts: now, data });
      return data;
    }

    const results = await mapLimit(symbols, 3, getOi);

    res.json({
      ok: true,
      ts: now,
      count: symbols.length,
      results: results.filter(Boolean)
    });

  } catch (err) {
    res.status(500).json({
      ok: false,
      error: err.message,
      ts: Date.now()
    });
  }
});

/* =========================================================
   LIMITED SCAN (USE ONLY FOR DEBUG)
========================================================= */

app.get("/scan", async (_req, res) => {
  try {
    const exchangeInfo = await fetchJson(`${API_BASE}/fapi/v1/exchangeInfo`);
    const symbolsAll = Array.isArray(exchangeInfo.symbols)
      ? exchangeInfo.symbols
      : [];

    const perpUsdt = symbolsAll
      .filter(s =>
        s.contractType === "PERPETUAL" &&
        s.quoteAsset === "USDT" &&
        s.status === "TRADING"
      )
      .map(s => s.symbol);

    const tickers = await fetchJson(`${API_BASE}/fapi/v1/ticker/24hr`);
    const tickerMap = new Map();
    for (const t of tickers) tickerMap.set(t.symbol, t);

    const candidates = perpUsdt
      .filter(sym => safeNum(tickerMap.get(sym)?.quoteVolume) >= CONFIG.minQuoteVolume)
      .slice(0, CONFIG.maxSymbols);

    const analyzed = candidates.length;

    const results = await mapLimit(
      candidates,
      CONFIG.concurrency,
      async (symbol) => {
        const t = tickerMap.get(symbol);

        const klinesUrl =
          `${API_BASE}/fapi/v1/klines?symbol=${symbol}` +
          `&interval=${CONFIG.klines.interval}` +
          `&limit=${CONFIG.klines.limit}`;

        const premiumUrl =
          `${API_BASE}/fapi/v1/premiumIndex?symbol=${symbol}`;

        const [klinesResp, premiumResp] = await Promise.all([
          fetchJson(klinesUrl),
          fetchJson(premiumUrl)
        ]);

        if (!Array.isArray(klinesResp) || klinesResp.length < 2)
          return null;

        const firstClose = safeNum(klinesResp[0][4]);
        const lastClose = safeNum(klinesResp[klinesResp.length - 1][4]);
        const priceChg = pct(firstClose, lastClose);

        const fundingDecimal = safeNum(premiumResp?.lastFundingRate, 0);
        const fundingPct = fundingDecimal * 100;

        const alerts = [];

        if (fundingPct <= -0.10)
          alerts.push("Funding <= -0.10%");

        if (fundingPct >= 0.10)
          alerts.push("Funding >= +0.10%");

        if (!alerts.length) return null;

        return {
          symbol,
          priceChg: Number(priceChg.toFixed(4)),
          fundingPct: Number(fundingPct.toFixed(4)),
          volume24h: safeNum(t?.quoteVolume),
          alerts
        };
      }
    );

    const flagged = results.filter(Boolean);

    res.json({
      ts: Date.now(),
      analyzed,
      flaggedCount: flagged.length,
      flagged
    });

  } catch (err) {
    res.status(500).json({
      ok: false,
      error: err.message,
      ts: Date.now()
    });
  }
});

/* ========================================================= */

app.listen(PORT, () => {
  console.log(`binance-futures-scanner listening on port ${PORT}`);
});
