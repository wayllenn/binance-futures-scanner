import express from "express";
import fetch from "node-fetch";

const app = express();
const PORT = process.env.PORT || 3000;

app.get("/", (_req, res) => {
  res.json({
    ok: true,
    service: "binance-futures-scanner",
    ts: Date.now()
  });
});

const API_BASE = "https://fapi.binance.com";

async function fetchJson(url, opts = {}) {
  const res = await fetch(url, opts);
  if (!res.ok) {
    const text = await res.text().catch(() => "");
    throw new Error(`Fetch error ${res.status} ${res.statusText} -> ${text}`);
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

app.get("/scan", async (_req, res) => {
  const config = {
    minQuoteVolume: 8000000,
    maxSymbols: 150,
    klines: { interval: "5m", limit: 25 },
    oi: { period: "5m", limit: 25 },
    endpoints: {
      exchangeInfo: `${API_BASE}/fapi/v1/exchangeInfo`,
      ticker24: `${API_BASE}/fapi/v1/ticker/24hr`,
      klines: `${API_BASE}/fapi/v1/klines`,
      openInterestHist: `${API_BASE}/futures/data/openInterestHist`,
      premiumIndex: `${API_BASE}/fapi/v1/premiumIndex`
    }
  };

  try {
    const exchangeInfo = await fetchJson(config.endpoints.exchangeInfo);
    const symbolsAll = Array.isArray(exchangeInfo.symbols) ? exchangeInfo.symbols : [];

    const perpUsdt = symbolsAll
      .filter(s => {
        const isPerp =
          (s.contractType && s.contractType.toUpperCase() === "PERPETUAL") ||
          (s.contractType && s.contractType.toUpperCase() === "PERPETUAL_CONTRACT");
        const isUSDT = (s.quoteAsset && s.quoteAsset.toUpperCase() === "USDT") || (s.symbol && s.symbol.endsWith("USDT"));
        const isTrading = (s.status && s.status.toUpperCase() === "TRADING");
        return isPerp && isUSDT && isTrading;
      })
      .map(s => s.symbol);

    const tickers = await fetchJson(config.endpoints.ticker24);
    const tickerMap = new Map();
    if (Array.isArray(tickers)) {
      for (const t of tickers) {
        if (t && t.symbol) tickerMap.set(t.symbol, t);
      }
    }

    const candidates = perpUsdt
      .filter(sym => {
        const t = tickerMap.get(sym);
        if (!t) return false;
        const quoteVol = safeNum(t.quoteVolume, 0);
        return quoteVol >= config.minQuoteVolume;
      })
      .slice(0, config.maxSymbols);

    const flagged = [];
    const analyzed = candidates.length;

    const tasks = candidates.map(async (symbol) => {
      try {
        const t = tickerMap.get(symbol);
        const volume24h = safeNum(t?.quoteVolume ?? t?.quoteVolume ?? 0);
        const klinesUrl = `${config.endpoints.klines}?symbol=${encodeURIComponent(symbol)}&interval=${config.klines.interval}&limit=${config.klines.limit}`;
        const oiUrl = `${config.endpoints.openInterestHist}?symbol=${encodeURIComponent(symbol)}&period=${config.oi.period}&limit=${config.oi.limit}`;
        const premiumUrl = `${config.endpoints.premiumIndex}?symbol=${encodeURIComponent(symbol)}`;

        const [klinesResp, oiResp, premiumResp] = await Promise.all([
          fetchJson(klinesUrl).catch(e => { throw new Error(`klines:${e.message}`); }),
          fetchJson(oiUrl).catch(e => { throw new Error(`oi:${e.message}`); }),
          fetchJson(premiumUrl).catch(e => { throw new Error(`premium:${e.message}`); })
        ]);

        if (!Array.isArray(klinesResp) || klinesResp.length < 2) return null;
        const firstClose = safeNum(klinesResp[0][4]);
        const lastClose = safeNum(klinesResp[klinesResp.length - 1][4]);
        const priceChg = pct(firstClose, lastClose);

        if (!Array.isArray(oiResp) || oiResp.length < 2) return null;
        const normalizeOiVal = (entry) => {
          if (entry == null) return null;
          if (entry.sumOpenInterest !== undefined) return safeNum(entry.sumOpenInterest, null);
          if (entry.openInterest !== undefined) return safeNum(entry.openInterest, null);
          for (const k of Object.keys(entry)) {
            const val = Number(entry[k]);
            if (Number.isFinite(val)) return val;
          }
          return null;
        };
        const oiFirst = normalizeOiVal(oiResp[0]);
        const oiLast = normalizeOiVal(oiResp[oiResp.length - 1]);
        if (oiFirst == null || oiLast == null) return null;
        const oiChg = pct(oiFirst, oiLast);

        const fundingRaw = safeNum(premiumResp?.lastFundingRate ?? premiumResp?.fundingRate ?? premiumResp?.lastFunding, 0);
        const fundingPct = fundingRaw * 100;

        const price = safeNum(t?.lastPrice ?? lastClose, lastClose);

        const alerts = [];

        if (oiChg >= 6 && Math.abs(priceChg) <= 1.2) {
          alerts.push("OI increase >= 6% AND price flat <= 1.2%");
        }

        if (fundingPct >= 0.10) {
          alerts.push("Funding >= +0.10%");
        }

        if (fundingPct <= -0.10) {
          alerts.push("Funding <= -0.10%");
        }

        if (priceChg < -2 && oiChg < -2) {
          alerts.push("Price drop > 2% AND OI drop > 2%");
        }

        if (alerts.length > 0) {
          return {
            symbol,
            price,
            priceChg: Number(priceChg.toFixed(4)),
            oiChg: Number(oiChg.toFixed(4)),
            funding: Number(fundingPct.toFixed(5)),
            volume24h,
            alerts
          };
        }

        return null;
      } catch (err) {
        return null;
      }
    });

    const results = await Promise.all(tasks);
    for (const r of results) {
      if (r) flagged.push(r);
    }

    flagged.sort((a, b) => {
      if (b.alerts.length !== a.alerts.length) return b.alerts.length - a.alerts.length;
      return Math.abs(b.funding) - Math.abs(a.funding);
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
  console.log(`binance-futures-scanner listening on port ${PORT}`);
});
