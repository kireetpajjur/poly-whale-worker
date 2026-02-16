require("dotenv").config();
const { Client } = require("pg");

const fetchFn = globalThis.fetch;
if (!fetchFn) {
  console.error("❌ fetch is not available. Use Node 18+.");
  process.exit(1);
}

const TELEGRAM_TOKEN = process.env.TELEGRAM_BOT_TOKEN;
const TELEGRAM_CHAT_ID = process.env.TELEGRAM_CHAT_ID;

if (!process.env.DATABASE_URL) {
  console.error("❌ Missing DATABASE_URL in .env");
  process.exit(1);
}
if (!TELEGRAM_TOKEN || !TELEGRAM_CHAT_ID) {
  console.error("❌ Missing TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID in .env");
  process.exit(1);
}

const db = new Client({
  connectionString: process.env.DATABASE_URL,
  ssl: { rejectUnauthorized: false },
});

// ===================== CONFIG =====================

// Data API
const DATA_API_TRADES_BASE = "https://data-api.polymarket.com/trades";
const LEADERBOARD_URL = "https://data-api.polymarket.com/v1/leaderboard";
const CLOSED_POSITIONS_URL = "https://data-api.polymarket.com/closed-positions";

// Gamma API (market metadata incl. liquidity, bestBid/bestAsk, outcomePrices)
const GAMMA_MARKETS_URL = "https://gamma-api.polymarket.com/markets";

// Polling
const PAGE_LIMIT = 200;
const POLL_MS = 10_000; // near real-time

// Whale definition (monthly PnL)
const WHALE_PNL_MIN_USD = 1_000_000;

// Leaderboard paging constraints (docs)
const LB_LIMIT = 50;
const LB_MAX_OFFSET = 1000;

// Closed positions paging constraints (docs: limit <= 50)
const CLOSED_LIMIT = 50;
const CLOSED_MAX_PAGES = 200; // safety cap (10k positions max)

// Convergence (multi-whale same position)
const CONVERGENCE_WINDOW_SEC = 10 * 60;
const CONVERGENCE_MIN_TOTAL_USD = 250_000;
const CONVERGENCE_ALERT_COOLDOWN_MS = 15 * 60 * 1000;

// Seen-id gating (prevents “new=200” reshuffle spam)
const seenIds = new Set();
const SEEN_MAX = 12000;

// In-memory cooldowns
const convergenceCooldown = new Map();

// In-memory whales + stats cache
let whaleSet = new Set();
let lastWhaleRefreshMs = 0;

// Market cache (liquidity/bid-ask/volume) to avoid hammering Gamma
const marketCache = new Map(); // marketId -> { tsMs, data }
const MARKET_CACHE_TTL_MS = 60_000;

// Whale stats cache to avoid querying DB each alert
const whaleStatsCache = new Map(); // wallet -> { tsMs, stats }
const WHALE_STATS_CACHE_TTL_MS = 60_000;

// ===================== TELEGRAM =====================

async function sendTelegram(text) {
  const res = await fetchFn(`https://api.telegram.org/bot${TELEGRAM_TOKEN}/sendMessage`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ chat_id: TELEGRAM_CHAT_ID, text }),
  });
  if (!res.ok) {
    const t = await res.text().catch(() => "");
    console.error("❌ Telegram error:", res.status, t);
  }
}

// ===================== UTIL =====================

function nowMs() {
  return Date.now();
}

function remember(id) {
  seenIds.add(id);
  if (seenIds.size > SEEN_MAX) {
    const keep = Array.from(seenIds).slice(-Math.floor(SEEN_MAX * 0.8));
    seenIds.clear();
    for (const x of keep) seenIds.add(x);
  }
}

function shouldCooldown(map, key, cooldownMs) {
  const n = nowMs();
  const last = map.get(key);
  if (last && n - last < cooldownMs) return true;
  map.set(key, n);
  return false;
}

function clamp(n, lo, hi) {
  return Math.max(lo, Math.min(hi, n));
}

function pct(n) {
  if (!Number.isFinite(n)) return "—";
  return `${Math.round(n * 100)}%`;
}

function fmtUsd(n) {
  if (!Number.isFinite(n)) return "—";
  if (Math.abs(n) >= 1_000_000) return `$${(n / 1_000_000).toFixed(2)}M`;
  if (Math.abs(n) >= 1_000) return `$${Math.round(n).toLocaleString()}`;
  return `$${n.toFixed(2)}`;
}

// ===================== DB BOOTSTRAP =====================

async function ensureTables() {
  // Stores lifetime/alpha stats for whales
  await db.query(`
    CREATE TABLE IF NOT EXISTS whale_stats (
      wallet TEXT PRIMARY KEY,
      raw_wins INT NOT NULL DEFAULT 0,
      raw_losses INT NOT NULL DEFAULT 0,
      raw_neutral INT NOT NULL DEFAULT 0,
      raw_win_rate DOUBLE PRECISION,
      alpha_wins INT NOT NULL DEFAULT 0,
      alpha_losses INT NOT NULL DEFAULT 0,
      alpha_neutral INT NOT NULL DEFAULT 0,
      alpha_win_rate DOUBLE PRECISION,
      parking_share DOUBLE PRECISION,
      lifetime_realized_pnl DOUBLE PRECISION,
      updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    );
  `);

  // Your existing project already has trades_processed/whale_watchlist/whale_market_activity
  // If not, create minimally safe versions:
  await db.query(`
    CREATE TABLE IF NOT EXISTS trades_processed (
      id TEXT PRIMARY KEY,
      timestamp BIGINT
    );
  `);

  await db.query(`
    CREATE TABLE IF NOT EXISTS whale_watchlist (
      wallet TEXT PRIMARY KEY,
      realized_30d_profit DOUBLE PRECISION
    );
  `);

  await db.query(`
    CREATE TABLE IF NOT EXISTS whale_market_activity (
      id BIGSERIAL PRIMARY KEY,
      wallet TEXT NOT NULL,
      market_id TEXT NOT NULL,
      outcome TEXT NOT NULL,
      size DOUBLE PRECISION NOT NULL,
      price DOUBLE PRECISION NOT NULL,
      timestamp BIGINT NOT NULL
    );
  `);
}

// ===================== NORMALIZE TRADES =====================

function normalizeTrades(json) {
  if (!Array.isArray(json)) return [];

  return json
    .map((t) => {
      const tx = t.transactionHash || "no_tx";
      const wallet = t.proxyWallet || t.user || "unknown_wallet";
      const ts = Number(t.timestamp);

      // Stable-ish id: no size/price to avoid formatting jitter
      const id = `${tx}_${wallet}_${ts}_${t.conditionId}_${t.outcomeIndex}_${t.side}`;

      return {
        id,
        trader: wallet,
        side: t.side, // BUY | SELL
        marketId: t.conditionId,
        marketTitle: t.title || "",
        outcomeIndex: String(t.outcomeIndex),
        outcomeLabel: t.outcome || "",
        sizeTokens: Number(t.size),
        price: Number(t.price),
        timestamp: ts,
      };
    })
    .filter((x) => x.trader !== "unknown_wallet" && x.marketId && x.side && x.timestamp);
}

// ===================== FETCH: LIVE TRADES =====================

async function fetchRecentTrades() {
  const url = `${DATA_API_TRADES_BASE}?limit=${PAGE_LIMIT}&takerOnly=true&_t=${Date.now()}`;
  const res = await fetchFn(url);
  const json = await res.json();

  if (!Array.isArray(json)) {
    console.error("❌ No trade data returned:", json);
    return [];
  }
  return normalizeTrades(json);
}

// ===================== WHALES: SEED + REFRESH =====================

async function refreshWhaleSet(force = false) {
  const n = nowMs();
  if (!force && n - lastWhaleRefreshMs < 60_000) return;
  const r = await db.query(`SELECT wallet FROM whale_watchlist`);
  whaleSet = new Set(r.rows.map((x) => x.wallet));
  lastWhaleRefreshMs = n;
}

async function seedWhalesFromLeaderboard() {
  console.log("🐋 Seeding whales (MONTH PnL >= $1M) from leaderboard…");
  await sendTelegram("🐋 Seeding whales (MONTH PnL >= $1M) from leaderboard…");

  const whales = new Map(); // wallet -> pnl

  for (let offset = 0; offset <= LB_MAX_OFFSET; offset += LB_LIMIT) {
    const url =
      `${LEADERBOARD_URL}?timePeriod=MONTH&orderBy=PNL&category=OVERALL&limit=${LB_LIMIT}&offset=${offset}`;
    const res = await fetchFn(url);
    if (!res.ok) {
      const txt = await res.text().catch(() => "");
      console.error("❌ Leaderboard fetch failed:", res.status, txt);
      break;
    }
    const json = await res.json();
    if (!Array.isArray(json) || json.length === 0) break;

    for (const row of json) {
      const wallet = row.proxyWallet;
      const pnl = Number(row.pnl || 0);
      if (wallet && pnl >= WHALE_PNL_MIN_USD) whales.set(wallet, pnl);
    }
  }

  // Replace watchlist with current whales (keeps it ~10 whales)
  await db.query("BEGIN");
  try {
    await db.query("TRUNCATE whale_watchlist");
    for (const [wallet, pnl] of whales.entries()) {
      await db.query(
        `INSERT INTO whale_watchlist (wallet, realized_30d_profit)
         VALUES ($1,$2)
         ON CONFLICT (wallet) DO UPDATE SET realized_30d_profit=$2`,
        [wallet, pnl]
      );
    }
    await db.query("COMMIT");
  } catch (e) {
    await db.query("ROLLBACK");
    throw e;
  }

  await refreshWhaleSet(true);

  console.log(`✅ Whale watchlist now: ${whaleSet.size}`);
  await sendTelegram(`✅ Whale seed complete. Watching ${whaleSet.size} whales (MONTH PnL >= $1M).`);

  return Array.from(whaleSet);
}

// ===================== WHALE LIFETIME STATS =====================
// Uses closed positions; win = realizedPnl > 0, loss = realizedPnl < 0. :contentReference[oaicite:4]{index=4}
// "Parking" heuristic for lifetime alpha stats: avgPrice >= 0.90 (low-edge / obvious).
// Alpha win rate excludes parking positions.

function classifyClosedPositionForAlpha(cp) {
  const p = Number(cp.avgPrice);
  if (!Number.isFinite(p)) return { isParking: false };

  const isParking = p >= 0.90; // “95¢ buys” / carry-like
  return { isParking };
}

async function fetchAllClosedPositions(wallet) {
  const out = [];
  for (let page = 0; page < CLOSED_MAX_PAGES; page++) {
    const offset = page * CLOSED_LIMIT;
    const url = `${CLOSED_POSITIONS_URL}?user=${wallet}&limit=${CLOSED_LIMIT}&offset=${offset}&sortBy=TIMESTAMP&sortDirection=DESC`;
    const res = await fetchFn(url);
    const json = await res.json();

    if (!Array.isArray(json)) {
      console.error("❌ closed-positions returned non-array for", wallet, json);
      break;
    }
    if (json.length === 0) break;

    out.push(...json);
    if (json.length < CLOSED_LIMIT) break;
  }
  return out;
}

async function computeAndStoreWhaleStats(wallet) {
  const cps = await fetchAllClosedPositions(wallet);

  let rawW = 0, rawL = 0, rawN = 0;
  let alphaW = 0, alphaL = 0, alphaN = 0;
  let parkingCount = 0;
  let lifetimePnl = 0;

  for (const cp of cps) {
    const pnl = Number(cp.realizedPnl);
    if (Number.isFinite(pnl)) lifetimePnl += pnl;

    // raw
    if (pnl > 0) rawW++;
    else if (pnl < 0) rawL++;
    else rawN++;

    // alpha filter
    const { isParking } = classifyClosedPositionForAlpha(cp);
    if (isParking) parkingCount++;

    if (!isParking) {
      if (pnl > 0) alphaW++;
      else if (pnl < 0) alphaL++;
      else alphaN++;
    }
  }

  const rawDen = rawW + rawL;
  const alphaDen = alphaW + alphaL;
  const rawWR = rawDen > 0 ? rawW / rawDen : null;
  const alphaWR = alphaDen > 0 ? alphaW / alphaDen : null;
  const parkingShare = cps.length > 0 ? parkingCount / cps.length : null;

  await db.query(
    `
    INSERT INTO whale_stats (
      wallet,
      raw_wins, raw_losses, raw_neutral, raw_win_rate,
      alpha_wins, alpha_losses, alpha_neutral, alpha_win_rate,
      parking_share,
      lifetime_realized_pnl,
      updated_at
    )
    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,NOW())
    ON CONFLICT (wallet) DO UPDATE SET
      raw_wins=EXCLUDED.raw_wins,
      raw_losses=EXCLUDED.raw_losses,
      raw_neutral=EXCLUDED.raw_neutral,
      raw_win_rate=EXCLUDED.raw_win_rate,
      alpha_wins=EXCLUDED.alpha_wins,
      alpha_losses=EXCLUDED.alpha_losses,
      alpha_neutral=EXCLUDED.alpha_neutral,
      alpha_win_rate=EXCLUDED.alpha_win_rate,
      parking_share=EXCLUDED.parking_share,
      lifetime_realized_pnl=EXCLUDED.lifetime_realized_pnl,
      updated_at=NOW()
    `,
    [
      wallet,
      rawW, rawL, rawN, rawWR,
      alphaW, alphaL, alphaN, alphaWR,
      parkingShare,
      lifetimePnl,
    ]
  );

  whaleStatsCache.set(wallet, {
    tsMs: nowMs(),
    stats: {
      rawW, rawL, rawWR,
      alphaW, alphaL, alphaWR,
      parkingShare,
      lifetimePnl,
      positions: cps.length,
    },
  });
}

async function refreshAllWhaleStats(whales) {
  console.log(`📊 Computing lifetime stats for ${whales.length} whales…`);
  await sendTelegram(`📊 Computing lifetime stats for ${whales.length} whales…`);
  for (const w of whales) {
    try {
      await computeAndStoreWhaleStats(w);
    } catch (e) {
      console.error("❌ compute whale stats failed for", w, e);
    }
  }
  await sendTelegram("✅ Whale lifetime stats updated.");
}

async function getWhaleStats(wallet) {
  const cached = whaleStatsCache.get(wallet);
  if (cached && nowMs() - cached.tsMs < WHALE_STATS_CACHE_TTL_MS) return cached.stats;

  const r = await db.query(`SELECT * FROM whale_stats WHERE wallet=$1`, [wallet]);
  if (r.rows.length === 0) return null;

  const row = r.rows[0];
  const stats = {
    rawW: row.raw_wins,
    rawL: row.raw_losses,
    rawWR: row.raw_win_rate,
    alphaW: row.alpha_wins,
    alphaL: row.alpha_losses,
    alphaWR: row.alpha_win_rate,
    parkingShare: row.parking_share,
    lifetimePnl: row.lifetime_realized_pnl,
  };

  whaleStatsCache.set(wallet, { tsMs: nowMs(), stats });
  return stats;
}

// ===================== MARKET METADATA (LIQUIDITY / BID-ASK) =====================
// Gamma supports filtering markets by condition_ids. :contentReference[oaicite:5]{index=5}

async function getMarketMeta(marketId) {
  const cached = marketCache.get(marketId);
  if (cached && nowMs() - cached.tsMs < MARKET_CACHE_TTL_MS) return cached.data;

  const url = `${GAMMA_MARKETS_URL}?condition_ids=${marketId}&limit=1`;
  const res = await fetchFn(url);
  const json = await res.json();

  if (!Array.isArray(json) || json.length === 0) {
    marketCache.set(marketId, { tsMs: nowMs(), data: null });
    return null;
  }

  const m = json[0];

  // useful fields include liquidityNum, volume24hr, bestBid, bestAsk, outcomePrices. :contentReference[oaicite:6]{index=6}
  const data = {
    liquidityNum: Number(m.liquidityNum ?? m.liquidity_num ?? m.liquidityNum),
    volume24hr: Number(m.volume24hr ?? m.volume24hr),
    bestBid: Number(m.bestBid),
    bestAsk: Number(m.bestAsk),
    outcomePrices: m.outcomePrices, // often JSON-ish string
    question: m.question || m.title || "",
    endDate: m.endDateIso || m.endDate || "",
  };

  marketCache.set(marketId, { tsMs: nowMs(), data });
  return data;
}

// ===================== TRADE TYPE + FRONT-RUN SCORE =====================
//
// Goal: keep alerts for every whale trade,
// but label “PARKING / LOW-ALPHA” and cap its score.
// “Informational” = has room + impact + not extreme pricing.

function tradeMaxUpside(trade) {
  // For YES/NO tokens priced [0,1], upside-to-1 for a BUY is (1 - p),
  // for a SELL (closing / shorting) the analogous “room” is p.
  const p = trade.price;
  if (!Number.isFinite(p)) return 0;
  if (trade.side === "BUY") return 1 - p;
  return p;
}

function classifyTrade(trade) {
  const p = trade.price;
  const upside = tradeMaxUpside(trade);

  // Parking rules (best-practice defaults)
  // - Buying at >= 0.90 is usually “obvious / carry / low edge”
  // - Selling at <= 0.10 is similarly low-edge
  // - Very small upside (< 0.07) = low copy-trade value
  const isParking =
    (trade.side === "BUY" && p >= 0.90) ||
    (trade.side === "SELL" && p <= 0.10) ||
    upside < 0.07;

  return { isParking, upside };
}

function computeFrontRunScore({ trade, marketMeta, convergenceHint }) {
  // convergenceHint: { whalesInWindow, combinedUsd } or null
  const p = trade.price;
  const notional = trade.sizeTokens * trade.price;
  const { isParking, upside } = classifyTrade(trade);

  // Liquidity impact ratio (if available)
  const liq = marketMeta?.liquidityNum;
  const impactRatio = Number.isFinite(liq) && liq > 0 ? notional / liq : null;

  // ----- Components -----
  // Price zone (0-25)
  let pricePts = 0;
  if (!Number.isFinite(p)) pricePts = 0;
  else if (p >= 0.35 && p <= 0.65) pricePts = 25;
  else if ((p >= 0.25 && p < 0.35) || (p > 0.65 && p <= 0.75)) pricePts = 18;
  else if ((p >= 0.15 && p < 0.25) || (p > 0.75 && p <= 0.85)) pricePts = 10;
  else pricePts = 2;

  // Room / upside (0-15)
  let upsidePts = 0;
  if (upside >= 0.30) upsidePts = 15;
  else if (upside >= 0.20) upsidePts = 12;
  else if (upside >= 0.12) upsidePts = 8;
  else if (upside >= 0.07) upsidePts = 4;
  else upsidePts = 0;

  // Size vs liquidity (0-25)
  let impactPts = 10; // default if liquidity unknown
  if (impactRatio == null) {
    // fallback: size buckets
    if (notional >= 250_000) impactPts = 20;
    else if (notional >= 100_000) impactPts = 16;
    else if (notional >= 50_000) impactPts = 12;
    else impactPts = 8;
  } else {
    if (impactRatio >= 0.05) impactPts = 25;
    else if (impactRatio >= 0.02) impactPts = 20;
    else if (impactRatio >= 0.01) impactPts = 15;
    else if (impactRatio >= 0.005) impactPts = 10;
    else impactPts = 6;
  }

  // Multi-whale confirmation (0-20)
  let multiPts = 0;
  if (convergenceHint?.whalesInWindow >= 3) multiPts = 20;
  else if (convergenceHint?.whalesInWindow === 2) multiPts = 12;

  // Microstructure sanity (0-15)
  // Favor tighter markets with known bid/ask; penalize huge spreads
  let microPts = 8;
  if (Number.isFinite(marketMeta?.bestBid) && Number.isFinite(marketMeta?.bestAsk)) {
    const spread = marketMeta.bestAsk - marketMeta.bestBid;
    if (spread <= 0.01) microPts = 15;
    else if (spread <= 0.02) microPts = 12;
    else if (spread <= 0.04) microPts = 8;
    else microPts = 4;
  }

  let score = pricePts + upsidePts + impactPts + multiPts + microPts;

  // Trade-type adjustments
  const reasons = [];

  reasons.push(`Price zone pts: ${pricePts}`);
  reasons.push(`Upside pts: ${upsidePts} (room=${upside.toFixed(2)})`);
  if (impactRatio != null) reasons.push(`Impact pts: ${impactPts} (notional/liquidity=${impactRatio.toFixed(3)})`);
  else reasons.push(`Impact pts: ${impactPts} (liq unknown, notional=${fmtUsd(notional)})`);
  if (multiPts > 0) reasons.push(`Multi-whale pts: ${multiPts} (whales=${convergenceHint.whalesInWindow})`);
  reasons.push(`Micro pts: ${microPts}`);

  // PARKING cap
  if (isParking) {
    score = Math.min(score, 30);
    reasons.push("CAPPED: Parking/low-alpha pattern");
  }

  score = clamp(Math.round(score), 0, 100);

  // Determine label
  let label = "NORMAL";
  if (isParking) label = "PARKING / LOW-ALPHA";
  else {
    // informational: mid price + enough room + enough impact or multi-whale
    const midPrice = p >= 0.25 && p <= 0.75;
    const enoughRoom = upside >= 0.20;
    const enoughImpact = (impactRatio != null ? impactRatio >= 0.01 : notional >= 100_000);
    const confirmed = (convergenceHint?.whalesInWindow ?? 0) >= 2;

    if (midPrice && enoughRoom && (enoughImpact || confirmed)) label = "INFORMATIONAL";
  }

  return { label, score, reasons, notional, upside, impactRatio };
}

// ===================== DEDUPE =====================

async function tryMarkProcessed(tradeId, timestamp) {
  const r = await db.query(
    `INSERT INTO trades_processed (id, timestamp)
     VALUES ($1,$2)
     ON CONFLICT (id) DO NOTHING
     RETURNING id`,
    [tradeId, timestamp]
  );
  return r.rows.length > 0;
}

// ===================== CONVERGENCE =====================

async function recordWhaleActivity(wallet, marketId, outcomeIndex, sizeUsd, price, timestamp) {
  await db.query(
    `INSERT INTO whale_market_activity (wallet, market_id, outcome, size, price, timestamp)
     VALUES ($1,$2,$3,$4,$5,$6)`,
    [wallet, marketId, outcomeIndex, sizeUsd, price, timestamp]
  );
}

async function getConvergenceHint(marketId, outcomeIndex, timestamp) {
  const since = timestamp - CONVERGENCE_WINDOW_SEC;

  const r = await db.query(
    `
    SELECT a.wallet, SUM(a.size) AS total_size
    FROM whale_market_activity a
    JOIN whale_watchlist w ON a.wallet = w.wallet
    WHERE a.market_id=$1 AND a.outcome=$2 AND a.timestamp > $3
    GROUP BY a.wallet
    `,
    [marketId, outcomeIndex, since]
  );

  const whalesInWindow = r.rows.length;
  const combinedUsd = r.rows.reduce((sum, row) => sum + Number(row.total_size), 0);

  return { whalesInWindow, combinedUsd };
}

async function detectConvergenceAndAlert(marketId, outcomeIndex, timestamp, marketTitle, outcomeLabel) {
  const hint = await getConvergenceHint(marketId, outcomeIndex, timestamp);

  if (hint.whalesInWindow < 2) return null;
  if (hint.combinedUsd < CONVERGENCE_MIN_TOTAL_USD) return hint;

  const key = `${marketId}_${outcomeIndex}`;
  if (shouldCooldown(convergenceCooldown, key, CONVERGENCE_ALERT_COOLDOWN_MS)) return hint;

  const titleLine = marketTitle ? `\nTitle: ${marketTitle}` : "";
  const outLine = outcomeLabel ? `\nOutcome: ${outcomeLabel}` : "";

  await sendTelegram(
    `🐋🐋 MULTI-WHALE SAME POSITION${titleLine}
Market: ${marketId}${outLine}
Outcome Index: ${outcomeIndex}

Whales in window: ${hint.whalesInWindow}
Combined notional(approx): ${fmtUsd(hint.combinedUsd)}
Window: 10 min`
  );

  return hint;
}

// ===================== PROCESS TRADE =====================

async function processTrade(trade) {
  await refreshWhaleSet(false);
  if (!whaleSet.has(trade.trader)) return;

  // seen gating
  if (seenIds.has(trade.id)) return;
  remember(trade.id);

  // DB dedupe
  const inserted = await tryMarkProcessed(trade.id, trade.timestamp);
  if (!inserted) return;

  const wallet = trade.trader;
  const ts = trade.timestamp;
  const sizeUsd = trade.sizeTokens * trade.price;

  // record activity first so convergence hint includes this trade
  await db.query("BEGIN");
  try {
    await recordWhaleActivity(wallet, trade.marketId, trade.outcomeIndex, sizeUsd, trade.price, ts);
    await db.query("COMMIT");
  } catch (e) {
    await db.query("ROLLBACK");
    console.error("❌ recordWhaleActivity error:", e);
  }

  // compute convergence hint and maybe alert multi-whale
  const convergenceHint = await detectConvergenceAndAlert(
    trade.marketId,
    trade.outcomeIndex,
    ts,
    trade.marketTitle,
    trade.outcomeLabel
  );

  // market metadata for liquidity/spread scoring
  const marketMeta = await getMarketMeta(trade.marketId);

  // compute trade label + score
  const { label, score, reasons, notional, impactRatio, upside } = computeFrontRunScore({
    trade,
    marketMeta,
    convergenceHint,
  });

  // whale lifetime stats
  const stats = await getWhaleStats(wallet);

  // Compose Telegram output
  const titleLine = trade.marketTitle ? `\nTitle: ${trade.marketTitle}` : "";
  const outLine = trade.outcomeLabel ? `\nOutcome: ${trade.outcomeLabel}` : "";

  const liqLine =
    Number.isFinite(marketMeta?.liquidityNum) ? `Liquidity: ${fmtUsd(marketMeta.liquidityNum)}` : "Liquidity: —";
  const spreadLine =
    Number.isFinite(marketMeta?.bestBid) && Number.isFinite(marketMeta?.bestAsk)
      ? `Bid/Ask: ${marketMeta.bestBid.toFixed(2)} / ${marketMeta.bestAsk.toFixed(2)}`
      : "Bid/Ask: —";

  const impactLine =
    impactRatio != null ? `Impact (notional/liquidity): ${(impactRatio * 100).toFixed(2)}%` : "Impact: —";

  const statsBlock = stats
    ? `Whale lifetime stats:
• Raw WR: ${pct(stats.rawWR)} (W/L ${stats.rawW}/${stats.rawL})
• Alpha WR: ${pct(stats.alphaWR)} (W/L ${stats.alphaW}/${stats.alphaL})
• Parking share: ${pct(stats.parkingShare)}
• Lifetime realized PnL: ${fmtUsd(stats.lifetimePnl)}`
    : `Whale lifetime stats: (not ready yet)`;

  const drivers = reasons.slice(0, 5).map((x) => `• ${x}`).join("\n");

  await sendTelegram(
    `🐋 Whale trade (${trade.side})${titleLine}
Trade Type: ${label}
Front-run score: ${score}/100

Wallet: ${wallet}
Market: ${trade.marketId}${outLine}
Outcome Index: ${trade.outcomeIndex}

Tokens: ${trade.sizeTokens}
Price: ${trade.price}
Notional(approx): ${fmtUsd(notional)}
Room (max upside): ${upside.toFixed(2)}

Market context:
${liqLine}
${spreadLine}
${impactLine}

Score drivers:
${drivers}

${statsBlock}`
  );
}

// ===================== LIVE LOOP =====================

async function startLive() {
  console.log("🟢 Live mode started.");
  await sendTelegram("🟢 Live mode started (every whale trade + labels + score + whale stats).");

  setInterval(async () => {
    try {
      const trades = await fetchRecentTrades();
      trades.sort((a, b) => a.timestamp - b.timestamp);

      let whaleNew = 0;
      for (const t of trades) {
        const before = seenIds.has(t.id);
        await processTrade(t);
        const after = seenIds.has(t.id);
        if (!before && after) whaleNew += 1;
      }

      console.log(`Checked trades... total=${trades.length} whale_new=${whaleNew} whales=${whaleSet.size}`);
    } catch (err) {
      console.error("❌ live loop error:", err);
    }
  }, POLL_MS);
}

// ===================== MAIN =====================

async function main() {
  await db.connect();
  console.log("✅ Connected to DB");
  await ensureTables();

  // Seed whales
  const whales = await seedWhalesFromLeaderboard();

  // Compute lifetime stats once at startup
  await refreshAllWhaleStats(whales);

  // Reseed whales + refresh stats periodically
  setInterval(async () => {
    try {
      const w = await seedWhalesFromLeaderboard();
      await refreshAllWhaleStats(w);
    } catch (e) {
      console.error("❌ reseed/stats error:", e);
    }
  }, 6 * 60 * 60 * 1000); // every 6 hours

  await startLive();
}

main().catch((e) => {
  console.error("Fatal:", e);
  process.exit(1);
});
