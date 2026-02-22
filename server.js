import express from "express";
import fetch from "node-fetch";
import http from "http";
import WebSocket, { WebSocketServer } from "ws";

const app = express();
const PORT = process.env.PORT || 3000;
const API_BASE = "https://fapi.binance.com";

// ===== CORS (ajuda no fetch do browser) =====
app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET,OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");
  if (req.method === "OPTIONS") return res.sendStatus(204);
  next();
});

/* =========================================================
   CONFIG
========================================================= */
const CONFIG = {
  minQuoteVolume: 8_000_000,
  maxSymbols: 80, // limite por execução (evita rate limit/ban)
  concurrency: 5,
  klines: { interval: "5m", limit: 25 },
  oi: { period: "5m", limit: 25 },

  oiMaxSymbols: 40,
  oiCacheTtlMs: 60_000,

  rsi: {
    maxSymbols: 15,
    cacheTtlMs: 60_000,
    defaultInterval: "5m",
    defaultPeriod: 14,
    defaultLimit: 150
  }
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
   ROUTES
========================================================= */
app.get("/", (_req, res) => {
  res.json({ ok: true, service: "binance-futures-scanner", ts: Date.now() });
});

/* ✅ FUTURES SYMBOLS LIST
   GET /api/futures-symbols
   Retorna lista completa: PERPETUAL + USDT + TRADING
*/
app.get("/api/futures-symbols", async (_req, res) => {
  try {
    const ex = await fetchJson(`${API_BASE}/fapi/v1/exchangeInfo`);
    const symbolsAll = Array.isArray(ex.symbols) ? ex.symbols : [];

    const symbols = symbolsAll
      .filter(
        (s) =>
          String(s.contractType).toUpperCase() === "PERPETUAL" &&
          String(s.quoteAsset).toUpperCase() === "USDT" &&
          String(s.status).toUpperCase() === "TRADING"
      )
      .map((s) => s.symbol);

    res.json({
      ok: true,
      source: "exchangeInfo",
      count: symbols.length,
      symbols,
      ts: Date.now()
    });
  } catch (err) {
    // fallback (10) caso Binance falhe
    const fallback = [
      "BTCUSDT",
      "ETHUSDT",
      "BNBUSDT",
      "SOLUSDT",
      "XRPUSDT",
      "DOGEUSDT",
      "ADAUSDT",
      "AVAXUSDT",
      "LINKUSDT",
      "MATICUSDT"
    ];
    res.status(200).json({
      ok: true,
      source: "fallback",
      count: fallback.length,
      symbols: fallback,
      error: err.message,
      ts: Date.now()
    });
  }
});

/* ---------- OI batch endpoint (safe) ---------- */
const oiCache = new Map(); // symbol -> { ts, data }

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
      .map((s) => s.trim().toUpperCase())
      .filter((s) => /^[A-Z0-9]+USDT$/.test(s))
      .slice(0, CONFIG.oiMaxSymbols);

    const now = Date.now();

    async function getOi(symbol) {
      const cached = oiCache.get(symbol);
      if (cached && now - cached.ts < CONFIG.oiCacheTtlMs) return cached.data;

      const url =
        `${API_BASE}/futures/data/openInterestHist?symbol=${encodeURIComponent(symbol)}` +
        `&period=${CONFIG.oi.period}&limit=${CONFIG.oi.limit}`;

      const oiResp = await fetchJson(url);
      if (!Array.isArray(oiResp) || oiResp.length < 2) return null;

      const getOiVal = (e) =>
        safeNum(e?.sumOpenInterestValue ?? e?.sumOpenInterest ?? e?.openInterest, null);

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
    res.status(500).json({ ok: false, error: err.message, ts: Date.now() });
  }
});

/* ---------- RSI endpoint (RSI 14 via klines, com cache) ---------- */
const rsiCache = new Map(); // key: `${symbol}|${interval}|${period}|${limit}` -> { ts, data }

function computeRSI(closes, period = 14) {
  if (!Array.isArray(closes) || closes.length < period + 1) return null;

  let gains = 0;
  let losses = 0;

  // seed
  for (let i = 1; i <= period; i++) {
    const diff = closes[i] - closes[i - 1];
    if (diff >= 0) gains += diff;
    else losses += -diff;
  }

  let avgGain = gains / period;
  let avgLoss = losses / period;

  // Wilder smoothing
  for (let i = period + 1; i < closes.length; i++) {
    const diff = closes[i] - closes[i - 1];
    const gain = diff > 0 ? diff : 0;
    const loss = diff < 0 ? -diff : 0;

    avgGain = (avgGain * (period - 1) + gain) / period;
    avgLoss = (avgLoss * (period - 1) + loss) / period;
  }

  if (avgLoss === 0) return 100;
  const rs = avgGain / avgLoss;
  const rsi = 100 - 100 / (1 + rs);
  return rsi;
}

app.get("/api/rsi", async (req, res) => {
  try {
    const interval = String(req.query.interval || CONFIG.rsi.defaultInterval).trim();
    const period = Math.max(2, Math.min(50, Number(req.query.period || CONFIG.rsi.defaultPeriod)));
    const limit = Math.max(50, Math.min(300, Number(req.query.limit || CONFIG.rsi.defaultLimit)));

    // Segurança: só permitir alguns intervalos (evita abuso)
    const allowedIntervals = new Set(["1m", "3m", "5m", "15m", "1h", "4h"]);
    if (!allowedIntervals.has(interval)) {
      return res.status(400).json({
        ok: false,
        error: `interval inválido. Use: ${Array.from(allowedIntervals).join(", ")}`,
        ts: Date.now()
      });
    }

    const symbolsParam = String(req.query.symbols || "").trim();
    if (!symbolsParam) {
      return res.status(400).json({
        ok: false,
        error: "Use /api/rsi?symbols=BTCUSDT,ETHUSDT&interval=5m&period=14",
        ts: Date.now()
      });
    }

    const symbols = symbolsParam
      .split(",")
      .map((s) => s.trim().toUpperCase())
      .filter((s) => /^[A-Z0-9]+USDT$/.test(s))
      .slice(0, CONFIG.rsi.maxSymbols);

    const now = Date.now();

    async function getRSI(symbol) {
      const key = `${symbol}|${interval}|${period}|${limit}`;
      const cached = rsiCache.get(key);
      if (cached && now - cached.ts < CONFIG.rsi.cacheTtlMs) return cached.data;

      const url =
        `${API_BASE}/fapi/v1/klines?symbol=${encodeURIComponent(symbol)}` +
        `&interval=${encodeURIComponent(interval)}&limit=${limit}`;

      const klines = await fetchJson(url);
      if (!Array.isArray(klines) || klines.length < period + 1) return null;

      const closes = klines
        .map((k) => safeNum(k?.[4], null))
        .filter((v) => v != null);

      if (closes.length < period + 1) return null;

      const rsi = computeRSI(closes, period);
      if (rsi == null) return null;

      const data = {
        symbol,
        interval,
        period,
        rsi: Number(rsi.toFixed(2)),
        ts: now
      };

      rsiCache.set(key, { ts: now, data });
      return data;
    }

    // concorrência baixa pra não estourar rate limit
    const results = await mapLimit(symbols, 3, getRSI);

    res.json({
      ok: true,
      ts: now,
      count: symbols.length,
      results: results.filter(Boolean)
    });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message, ts: Date.now() });
  }
});

/* ---------- /scan (debug) ---------- */
app.get("/scan", async (_req, res) => {
  try {
    const exchangeInfo = await fetchJson(`${API_BASE}/fapi/v1/exchangeInfo`);
    const symbolsAll = Array.isArray(exchangeInfo.symbols) ? exchangeInfo.symbols : [];

    const perpUsdt = symbolsAll
      .filter(
        (s) => s.contractType === "PERPETUAL" && s.quoteAsset === "USDT" && s.status === "TRADING"
      )
      .map((s) => s.symbol);

    const tickers = await fetchJson(`${API_BASE}/fapi/v1/ticker/24hr`);
    const tickerMap = new Map();
    for (const t of tickers) tickerMap.set(t.symbol, t);

    const candidates = perpUsdt
      .filter((sym) => safeNum(tickerMap.get(sym)?.quoteVolume) >= CONFIG.minQuoteVolume)
      .slice(0, CONFIG.maxSymbols);

    const analyzed = candidates.length;

    const results = await mapLimit(candidates, CONFIG.concurrency, async (symbol) => {
      const t = tickerMap.get(symbol);

      const klinesUrl =
        `${API_BASE}/fapi/v1/klines?symbol=${symbol}&interval=${CONFIG.klines.interval}&limit=${CONFIG.klines.limit}`;
      const premiumUrl = `${API_BASE}/fapi/v1/premiumIndex?symbol=${symbol}`;

      const [klinesResp, premiumResp] = await Promise.all([
        fetchJson(klinesUrl),
        fetchJson(premiumUrl)
      ]);

      if (!Array.isArray(klinesResp) || klinesResp.length < 2) return null;

      const firstClose = safeNum(klinesResp[0][4]);
      const lastClose = safeNum(klinesResp[klinesResp.length - 1][4]);
      const priceChg = pct(firstClose, lastClose);

      const fundingDecimal = safeNum(premiumResp?.lastFundingRate, 0);
      const fundingPct = fundingDecimal * 100;

      const alerts = [];
      if (fundingPct <= -0.10) alerts.push("Funding <= -0.10%");
      if (fundingPct >= 0.10) alerts.push("Funding >= +0.10%");
      if (!alerts.length) return null;

      return {
        symbol,
        priceChg: Number(priceChg.toFixed(4)),
        fundingPct: Number(fundingPct.toFixed(4)),
        volume24h: safeNum(t?.quoteVolume),
        alerts
      };
    });

    const flagged = results.filter(Boolean);

    res.json({ ts: Date.now(), analyzed, flaggedCount: flagged.length, flagged });
  } catch (err) {
    res.status(500).json({ ok: false, error: err.message, ts: Date.now() });
  }
});

/* =========================================================
   WEBSOCKET PROXY (/ws)
   Browser connects to: wss://<railway-domain>/ws
========================================================= */

const server = http.createServer(app);
const wss = new WebSocketServer({ noServer: true });

const BINANCE_STREAM =
  "wss://fstream.binance.com/stream?streams=!markPrice@arr@1s/!miniTicker@arr@1s/!forceOrder@arr";

let upstream = null;
let upstreamConnecting = false;
let upstreamRetryAttempt = 0;
let upstreamRetryTimer = null;
let upstreamPingTimer = null;

function broadcast(obj) {
  const msg = typeof obj === "string" ? obj : JSON.stringify(obj);
  for (const client of wss.clients) {
    if (client.readyState === WebSocket.OPEN) client.send(msg);
  }
}

function stopUpstreamTimers() {
  clearTimeout(upstreamRetryTimer);
  upstreamRetryTimer = null;
  clearInterval(upstreamPingTimer);
  upstreamPingTimer = null;
}

function connectUpstream() {
  if (upstreamConnecting) return;
  if (
    upstream &&
    (upstream.readyState === WebSocket.OPEN || upstream.readyState === WebSocket.CONNECTING)
  )
    return;

  upstreamConnecting = true;
  stopUpstreamTimers();

  const ws = new WebSocket(BINANCE_STREAM);
  upstream = ws;

  ws.onopen = () => {
    upstreamConnecting = false;
    upstreamRetryAttempt = 0;
    broadcast({ type: "upstream_status", status: "open", ts: Date.now() });

    // Keepalive
    upstreamPingTimer = setInterval(() => {
      try {
        if (ws.readyState === WebSocket.OPEN) ws.ping();
      } catch {}
    }, 25_000);
  };

  ws.onmessage = (ev) => {
    broadcast(ev.data.toString());
  };

  ws.onerror = () => {
    broadcast({ type: "upstream_status", status: "error", ts: Date.now() });
  };

  ws.onclose = () => {
    upstreamConnecting = false;
    stopUpstreamTimers();
    broadcast({ type: "upstream_status", status: "closed", ts: Date.now() });

    // backoff exponencial até 30s
    const delay = Math.min(1000 * 2 ** upstreamRetryAttempt, 30_000);
    upstreamRetryAttempt += 1;
    upstreamRetryTimer = setTimeout(connectUpstream, delay);
  };
}

// upgrade HTTP -> WS only for /ws
server.on("upgrade", (req, socket, head) => {
  try {
    const { url } = req;
    if (!url || !url.startsWith("/ws")) {
      socket.destroy();
      return;
    }
    wss.handleUpgrade(req, socket, head, (client) => {
      wss.emit("connection", client, req);
    });
  } catch {
    socket.destroy();
  }
});

wss.on("connection", (client) => {
  connectUpstream();
  client.send(JSON.stringify({ type: "server_status", status: "connected", ts: Date.now() }));
});

server.listen(PORT, () => {
  console.log(`binance-futures-scanner listening on port ${PORT}`);
});
