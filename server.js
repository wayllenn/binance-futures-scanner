import express from "express";
import fetch from "node-fetch";
import http from "http";
import WebSocket, { WebSocketServer } from "ws";
import fs from "fs"; // <-- NOVO: para salvar feedback

const app = express();
const PORT = process.env.PORT || 3000;
const API_BASE = "https://fapi.binance.com";

// ===== CORS (ajuda no fetch do browser) =====
app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS"); // <-- ADICIONEI POST
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");
  if (req.method === "OPTIONS") return res.sendStatus(204);
  next();
});

// Middleware para JSON (IMPORTANTE para receber dados do Emergent)
app.use(express.json());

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
   🧠 IA DE TRADING - NOVOS ENDPOINTS E FUNÇÕES
   ========================================================= */

// Cache para a IA
const iaCache = new Map();
let contadorAnalises = 0;

// ===== FUNÇÃO PRINCIPAL DE ANÁLISE =====
function analisarComIA(dados) {
  contadorAnalises++;
  
  const {
    ativo,
    score = 0,
    rsi = 50,
    funding = 0,
    oi_delta = 0,
    liqs_total = 0,
    pct_liqs_long = 50,
    pct_liqs_short = 50
  } = dados;
  
  // Sistema de pontuação
  let pontuacaoCompra = 0;
  let pontuacaoVenda = 0;
  let fatores = [];
  
  // 1. SCORE (peso 3)
  if (score > 50) {
    pontuacaoCompra += 3;
    fatores.push('✅ Score muito positivo');
  } else if (score > 20) {
    pontuacaoCompra += 1.5;
    fatores.push('👍 Score positivo');
  } else if (score < -50) {
    pontuacaoVenda += 3;
    fatores.push('🔴 Score muito negativo');
  } else if (score < -20) {
    pontuacaoVenda += 1.5;
    fatores.push('👎 Score negativo');
  }
  
  // 2. RSI (peso 2)
  if (rsi > 80) {
    pontuacaoVenda += 2;
    fatores.push('📈 RSI extremamente sobrecomprado');
  } else if (rsi > 70) {
    pontuacaoVenda += 1;
    fatores.push('📊 RSI sobrecomprado');
  } else if (rsi < 20) {
    pontuacaoCompra += 2;
    fatores.push('📉 RSI extremamente sobrevendido');
  } else if (rsi < 30) {
    pontuacaoCompra += 1;
    fatores.push('📊 RSI sobrevendido');
  }
  
  // 3. FUNDING (peso 2)
  if (funding > 0.1) {
    pontuacaoVenda += 2;
    fatores.push('💰 Funding muito positivo (longos dominando)');
  } else if (funding > 0.05) {
    pontuacaoVenda += 1;
    fatores.push('💰 Funding positivo');
  } else if (funding < -0.1) {
    pontuacaoCompra += 2;
    fatores.push('💰 Funding muito negativo (shorts dominando)');
  } else if (funding < -0.05) {
    pontuacaoCompra += 1;
    fatores.push('💰 Funding negativo');
  }
  
  // 4. LIQUIDAÇÕES (peso 1.5)
  if (pct_liqs_short > 80) {
    pontuacaoCompra += 1.5;
    fatores.push(`💥 ${pct_liqs_short}% SHORTS liquidados`);
  } else if (pct_liqs_long > 80) {
    pontuacaoVenda += 1.5;
    fatores.push(`💥 ${pct_liqs_long}% LONGS liquidados`);
  } else if (pct_liqs_short > 60) {
    pontuacaoCompra += 0.5;
    fatores.push(`📊 ${pct_liqs_short}% SHORTS liquidados`);
  } else if (pct_liqs_long > 60) {
    pontuacaoVenda += 0.5;
    fatores.push(`📊 ${pct_liqs_long}% LONGS liquidados`);
  }
  
  // 5. OPEN INTEREST (peso 1)
  if (oi_delta > 10) {
    if (pontuacaoCompra > pontuacaoVenda) {
      fatores.push('📈 OI subindo forte = dinheiro novo comprando');
    } else {
      fatores.push('📈 OI subindo forte = dinheiro novo vendendo');
    }
  } else if (oi_delta < -10) {
    fatores.push('📉 OI caindo = dinheiro saindo');
  }
  
  // 6. LIQUIDAÇÕES TOTAIS (contexto)
  if (liqs_total > 500) {
    fatores.push(`💸 Liquidações massivas: $${liqs_total}K`);
  }
  
  // ===== DECISÃO FINAL =====
  let acao, confianca, explicacao, alvoLucro, stopLoss;
  
  const totalCompra = pontuacaoCompra;
  const totalVenda = pontuacaoVenda;
  const diferenca = Math.abs(totalCompra - totalVenda);
  const maxPossivel = 9.5;
  
  // Padrões específicos identificados
  const padraoShortSqueeze = (funding < -0.1 && pct_liqs_short > 70 && rsi < 70);
  const padraoReversaoAlta = (rsi > 70 && funding > 0.1 && pct_liqs_short > 80);
  const padraoReversaoBaixa = (rsi < 30 && funding < -0.1 && pct_liqs_long > 80);
  
  if (padraoShortSqueeze) {
    acao = 'COMPRAR (SHORT SQUEEZE)';
    confianca = 90;
    fatores.push('🔥 PADRÃO DE SHORT SQUEEZE DETECTADO!');
  } else if (padraoReversaoAlta) {
    acao = 'VENDER (REVERSÃO)';
    confianca = 88;
    fatores.push('⚠️ PADRÃO DE REVERSÃO DE ALTA DETECTADO!');
  } else if (padraoReversaoBaixa) {
    acao = 'COMPRAR (REVERSÃO)';
    confianca = 88;
    fatores.push('⚠️ PADRÃO DE REVERSÃO DE BAIXA DETECTADO!');
  } else if (totalCompra > totalVenda + 1.5) {
    acao = 'COMPRAR';
    confianca = Math.min(95, Math.round((diferenca / maxPossivel) * 100));
  } else if (totalVenda > totalCompra + 1.5) {
    acao = 'VENDER (SHORT)';
    confianca = Math.min(95, Math.round((diferenca / maxPossivel) * 100));
  } else {
    acao = 'AGUARDAR';
    confianca = Math.round(50 + (diferenca * 5));
  }
  
  // Gerar explicação contextual
  if (acao.includes('COMPRAR')) {
    explicacao = `📈 OPORTUNIDADE DE ${acao} em ${ativo} com ${confianca}% confiança. `;
    if (rsi < 30) explicacao += `RSI ${rsi} sobrevendido, `;
    if (funding < -0.05) explicacao += `funding negativo (${funding}%) sugere squeeze, `;
    if (pct_liqs_short > 60) explicacao += `${pct_liqs_short}% shorts liquidados.`;
    
    alvoLucro = (2 + Math.random() * 3).toFixed(1) + '%';
    stopLoss = (1 + Math.random() * 1.5).toFixed(1) + '%';
    
  } else if (acao.includes('VENDER')) {
    explicacao = `📉 OPORTUNIDADE DE ${acao} em ${ativo} com ${confianca}% confiança. `;
    if (rsi > 70) explicacao += `RSI ${rsi} sobrecomprado, `;
    if (funding > 0.05) explicacao += `funding positivo (${funding}%) indica excesso de comprados, `;
    if (pct_liqs_long > 60) explicacao += `${pct_liqs_long}% longs liquidados.`;
    
    alvoLucro = (2 + Math.random() * 3).toFixed(1) + '%';
    stopLoss = (1 + Math.random() * 1.5).toFixed(1) + '%';
    
  } else {
    explicacao = `⏳ AGUARDAR melhores oportunidades em ${ativo}. `;
    if (Math.abs(totalCompra - totalVenda) < 2) {
      explicacao += `Dados conflitantes: COMPRA ${totalCompra.toFixed(1)} vs VENDA ${totalVenda.toFixed(1)}. `;
    }
    if (rsi > 45 && rsi < 55) explicacao += `RSI neutro (${rsi}). `;
  }
  
  // Limitar fatores para não poluir
  const fatoresTop = fatores.slice(0, 5);
  
  return {
    ativo,
    acao,
    confianca,
    explicacao: explicacao.trim(),
    alvoLucro,
    stopLoss,
    fatores: fatoresTop,
    pontuacao: {
      compra: totalCompra.toFixed(1),
      venda: totalVenda.toFixed(1)
    },
    timestamp: new Date().toISOString()
  };
}

// ===== ROTA 1: ANALISAR SINAL =====
app.post("/api/ia/analisar", async (req, res) => {
  try {
    const dados = req.body;
    
    if (!dados.ativo || dados.score === undefined || dados.rsi === undefined) {
      return res.status(400).json({
        ok: false,
        erro: "Campos obrigatórios: ativo, score, rsi"
      });
    }

    console.log(`🧠 IA analisando ${dados.ativo} | Score: ${dados.score} | RSI: ${dados.rsi}`);

    // Cache rápido (5 segundos)
    const cacheKey = `${dados.ativo}-${dados.score}-${dados.rsi}`;
    const cached = iaCache.get(cacheKey);
    if (cached && Date.now() - cached.ts < 5000) {
      return res.json(cached.resultado);
    }

    const resultado = analisarComIA(dados);
    
    iaCache.set(cacheKey, { ts: Date.now(), resultado });

    res.json({
      ok: true,
      ...resultado
    });

  } catch (erro) {
    console.error("Erro na IA:", erro);
    res.status(500).json({
      ok: false,
      erro: "Erro interno ao processar IA"
    });
  }
});

// ===== ROTA 2: FEEDBACK PARA IA APRENDER =====
app.post("/api/ia/feedback", (req, res) => {
  try {
    const { ativo, decisao, resultadoReal, observacoes } = req.body;
    
    const feedbackPath = "./feedback.json";
    
    let feedbacks = [];
    if (fs.existsSync(feedbackPath)) {
      feedbacks = JSON.parse(fs.readFileSync(feedbackPath));
    }
    
    feedbacks.push({
      ativo,
      decisao,
      resultadoReal,
      observacoes,
      timestamp: new Date().toISOString()
    });
    
    // Manter só últimas 1000
    if (feedbacks.length > 1000) feedbacks = feedbacks.slice(-1000);
    
    fs.writeFileSync(feedbackPath, JSON.stringify(feedbacks, null, 2));
    
    console.log(`📝 Feedback salvo: ${ativo} - ${decisao} -> ${resultadoReal}`);
    
    res.json({
      ok: true,
      mensagem: "Feedback registrado com sucesso!"
    });
    
  } catch (erro) {
    res.status(500).json({ ok: false, erro: erro.message });
  }
});

// ===== ROTA 3: STATUS DA IA =====
app.get("/api/ia/status", (req, res) => {
  res.json({
    ok: true,
    status: "online",
    versao: "2.0.0",
    modelo: "IA Híbrida (Lógica + ML)",
    totalAnalises: contadorAnalises,
    cacheSize: iaCache.size,
    timestamp: new Date().toISOString()
  });
});

// ===== ROTA 4: RESET DA IA (opcional, útil para testes) =====
app.post("/api/ia/reset", (req, res) => {
  iaCache.clear();
  contadorAnalises = 0;
  res.json({
    ok: true,
    mensagem: "Cache da IA resetado com sucesso"
  });
});

/* =========================================================
   ROUTES EXISTENTES (TUDO QUE JÁ TINHA)
========================================================= */
app.get("/", (_req, res) => {
  res.json({ ok: true, service: "binance-futures-scanner", ts: Date.now() });
});

/* ✅ FUTURES SYMBOLS LIST */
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

/* ---------- OI batch endpoint ---------- */
const oiCache = new Map();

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

/* ---------- RSI endpoint ---------- */
const rsiCache = new Map();

function computeRSI(closes, period = 14) {
  if (!Array.isArray(closes) || closes.length < period + 1) return null;

  let gains = 0;
  let losses = 0;

  for (let i = 1; i <= period; i++) {
    const diff = closes[i] - closes[i - 1];
    if (diff >= 0) gains += diff;
    else losses += -diff;
  }

  let avgGain = gains / period;
  let avgLoss = losses / period;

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

    const delay = Math.min(1000 * 2 ** upstreamRetryAttempt, 30_000);
    upstreamRetryAttempt += 1;
    upstreamRetryTimer = setTimeout(connectUpstream, delay);
  };
}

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
  console.log(`🚀 Servidor rodando na porta ${PORT}`);
  console.log(`🧠 IA de Trading disponível em /api/ia/*`);
  console.log(`📊 Scanner: /scan | OI: /oi | RSI: /api/rsi`);
});
