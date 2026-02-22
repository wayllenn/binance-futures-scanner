import express from "express";
import fetch from "node-fetch";

const app = express();
const PORT = process.env.PORT || 3000;
const API_BASE = "https://fapi.binance.com";

app.get("/", (_req, res) => {
  res.json({
    ok: true,
    service: "binance-futures-scanner",
    ts: Date.now()
  });
});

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

// Limita concorrência para evitar rate limit
async function mapLimit(items, limit, fn) {
  const results = [];
  let index = 0;

  const workers = new Array(limit).fill(0).map(async () => {
    while (index < items.length) {
      const currentIndex = index++;
      try {
        results[currentIndex] = await fn(items[currentIndex]);
      } catch {
        results[currentIndex] = null;
      }
    }
  });

  await Promise.all(workers);
  return results;
}

app.get("/scan", async (_req, res) => {
  const config = {
    minQuoteVolume: 8_000_000,
    maxSymbols: 150,
    concurrency: 8,
    klines: { interval: "5m", limit: 25 },
    oi: { period: "5m", limit: 25 }
  };

  try {
    // 1️⃣ Pega todos os contratos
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

    // 2️⃣ Pega ticker 24h de uma vez
    const tickers = await fetchJson(`${API_BASE}/fapi/v1/ticker/24hr`);
    const tickerMap = new Map();
    if (Array.isArray(tickers)) {
      for (const t of tickers) {
        tickerMap.set(t.symbol, t);
      }
    }

    const candidates = perpUsdt
      .filter(sym => {
        const t = tickerMap.get(sym);
        const quoteVol = safeNum(t?.quoteVolume);
        return quoteVol >= config.minQuoteVolume;
      })
      .slice(0, config.maxSymbols);

    const analyzed = candidates.length;

    const results = await mapLimit(
      candidates,
      config.concurrency,
      async (symbol) => {
        const t = tickerMap.get(symbol);
        const volume24h = safeNum(t?.quoteVolume);

        const klinesUrl =
          `${API_BASE}/fapi/v1/klines?symbol=${symbol}` +
          `&interval=${config.klines.interval}` +
          `&limit=${config.klines.limit}`;

        const oiUrl =
          `${API_BASE}/futures/data/openInterestHist?symbol=${symbol}` +
          `&period=${config.oi.period}` +
          `&limit=${config.oi.limit}`;

        const premiumUrl =
          `${API_BASE}/fapi/v1/premiumIndex?symbol=${symbol}`;

        const [klinesResp, oiResp, premiumResp] = await Promise.all([
          fetchJson(klinesUrl),
          fetchJson(oiUrl),
          fetchJson(premiumUrl)
        ]);

        if (!Array.isArray(klinesResp) || klinesResp.length < 2)
          return null;

        const firstClose = safeNum(klinesResp[0][4]);
        const lastClose =
          safeNum(klinesResp[klinesResp.length - 1][4]);
        const priceChg = pct(firstClose, lastClose);

        if (!Array.isArray(oiResp) || oiResp.length < 2)
          return null;

        const getOiVal = (e) =>
          safeNum(
            e?.sumOpenInterestValue ??
            e?.sumOpenInterest ??
            e?.openInterest,
            null
          );

        const oiFirst = getOiVal(oiResp[0]);
        const oiLast = getOiVal(oiResp[oiResp.length - 1]);

        if (oiFirst == null || oiLast == null)
          return null;

        const oiChg = pct(oiFirst, oiLast);

        const fundingDecimal =
          safeNum(premiumResp?.lastFundingRate, 0);

        const fundingPct = fundingDecimal * 100;

        const price =
          safeNum(t?.lastPrice, lastClose);

        const alerts = [];

        if (oiChg >= 6 && Math.abs(priceChg) <= 1.2) {
          alerts.push(
            "OI increase >= 6% AND price flat <= 1.2%"
          );
        }

        if (fundingPct >= 0.10) {
          alerts.push("Funding >= +0.10%");
        }

        if (fundingPct <= -0.10) {
          alerts.push("Funding <= -0.10%");
        }

        if (priceChg < -2 && oiChg < -2) {
          alerts.push(
            "Price drop > 2% AND OI drop > 2%"
          );
        }

        if (!alerts.length) return null;

        return {
          symbol,
          price,
          priceChg: Number(priceChg.toFixed(4)),
          oiChg: Number(oiChg.toFixed(4)),
          fundingDecimal: Number(fundingDecimal.toFixed(6)),
          fundingPct: Number(fundingPct.toFixed(5)),
          volume24h,
          alerts
        };
      }
    );

    const flagged = results.filter(Boolean);

    flagged.sort((a, b) => {
      if (b.alerts.length !== a.alerts.length)
        return b.alerts.length - a.alerts.length;
      return Math.abs(b.fundingPct) -
             Math.abs(a.fundingPct);
    });

    res.json({
      ts: Date.now(),
      analyzed,
      flaggedCount: flagged.length,
      flagged,
      config
    });

  } catch (err) {
    console.error("Scan error:", err);
    res.status(500).json({
      ok: false,
      error: err.message,
      ts: Date.now()
    });
  }
});

app.listen(PORT, () => {
  console.log(
    `binance-futures-scanner listening on port ${PORT}`
  );
});
