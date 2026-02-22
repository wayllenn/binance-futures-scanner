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
  maxSymbols: 80,          // scan limitado (debug)
  concurrency: 5,
  klines: { interval: "5m", limit: 25 },
  oi: { period: "5m", limit: 25 },

  oiMaxSymbols: 40,
  oiCacheTtlMs: 60_000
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
      .map(s => s.trim().toUpperCase())
      .filter(s => /^[A-Z0-9]+USDT$/.test(s))
      .slice(0, CONFIG.oiMaxSymbols);

    const now = Date.now();

    async function getOi(symbol) {
      const cached = oiCache.get(symbol);
      if (cached && (now - cached.ts) < CONFIG.oiCacheTtlMs) return cached.data;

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

/* ---------- /scan (debug) ---------- */
app.get("/scan", async (_req, res) => {
  try {
    const exchangeInfo = await fetchJson(`${API_BASE}/fapi/v1/exchangeInfo`);
    const symbolsAll = Array.isArray(exchangeInfo.symbols) ? exchangeInfo.symbols : [];

    const perpUsdt = symbolsAll
      .filter(s => s.contractType === "PERPETUAL" && s.quoteAsset === "USDT" && s.status === "TRADING")
      .map(s => s.symbol);

    const tickers = await fetchJson(`${API_BASE}/fapi/v1/ticker/24hr`);
    const tickerMap = new Map();
    for (const t of tickers) tickerMap.set(t.symbol, t);

    const candidates = perpUsdt
      .filter(sym => safeNum(tickerMap.get(sym)?.quoteVolume) >= CONFIG.minQuoteVolume)
      .slice(0, CONFIG.maxSymbols);

    const analyzed = candidates.length;

    const results = await mapLimit(candidates, CONFIG.concurrency, async (symbol) => {
      const t = tickerMap.get(symbol);

      const klinesUrl =
        `${API_BASE}/fapi/v1/klines?symbol=${symbol}&interval=${CONFIG.klines.interval}&limit=${CONFIG.klines.limit}`;
      const premiumUrl = `${API_BASE}/fapi/v1/premiumIndex?symbol=${symbol}`;

      const [klinesResp, premiumResp] = await Promise.all([fetchJson(klinesUrl), fetchJson(premiumUrl)]);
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
   Backend connects to Binance: combined stream and broadcasts messages.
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
  if (upstream && (upstream.readyState === WebSocket.OPEN || upstream.readyState === WebSocket.CONNECTING)) return;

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
    // repassa exatamente como veio (stream + data)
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
  // quando alguém conectar, garante upstream ligado
  connectUpstream();

  client.send(JSON.stringify({ type: "server_status", status: "connected", ts: Date.now() }));

  client.on("close", () => {
    // se ninguém mais estiver conectado, pode manter upstream (ou desligar)
    // aqui vamos manter para reconectar rápido para novos usuários
  });
});

/* ========================================================= */

server.listen(PORT, () => {
  console.log(`binance-futures-scanner listening on port ${PORT}`);
});
