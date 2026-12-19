
/* ================== SERVER (Node.js 18+, no dependencies) ================== */
const fs = require("fs"), path = require("path"), http = require("http"), crypto = require("crypto");
const VERSION = "3.3";
const DIR = __dirname, CFG = path.join(DIR, "config.json"), STATE = path.join(DIR, "state.json");
const SERVER_DEFAULTS = { port: 8080, password: "", telegramToken: "", telegramChat: "" };
const STRAT_KEYS = Object.keys(DEFAULTS);

function readJson(f, d){ try { return JSON.parse(fs.readFileSync(f, "utf8")); } catch(e){ return d; } }
function writeJson(f, v){ const tmp = f + ".tmp"; fs.writeFileSync(tmp, JSON.stringify(v, null, 2), { mode: 0o600 }); fs.renameSync(tmp, f); }

let C = Object.assign({}, SERVER_DEFAULTS, DEFAULTS, readJson(CFG, {}));
if (!C.password){ C.password = crypto.randomBytes(9).toString("base64url"); }
writeJson(CFG, C);
let S = C; // strategy settings live in the same object

function freshLive(){ return { balance: S.wallet, start: S.wallet, open: {}, closed: [], last: {}, log: [], started: Date.now() }; }
let L = readJson(STATE, null) || freshLive();
const saveLive = () => { try { writeJson(STATE, L); } catch(e){ console.error("save failed", e.message); } };
let lastPrices = {}, busy = false, lastOk = null, lastErr = null;

function log(msg, notify){
  const line = `${new Date().toLocaleString("ru-RU", { timeZone: "Asia/Jerusalem" })}  ${msg}`;
  console.log(line);
  L.log.unshift(line); L.log = L.log.slice(0, 3000); saveLive();
  if (notify) telegram(msg);
}
async function telegram(text){
  if (!C.telegramToken || !C.telegramChat) return;
  try {
    await fetch(`https://api.telegram.org/bot${C.telegramToken}/sendMessage`, {
      method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ chat_id: C.telegramChat, text: "🤖 " + text })
    });
  } catch(e){ console.error("telegram failed", e.message); }
}

const API = "https://fapi.binance.com/fapi/v1/klines";
async function fetchKlines(symbol, interval, startTime, limit){
  let url = `${API}?symbol=${symbol}&interval=${interval}&limit=${limit || 1500}`;
  if (startTime != null) url += `&startTime=${startTime}`;
  const ac = new AbortController(), to = setTimeout(() => ac.abort(), 20000);
  let res;
  try { res = await fetch(url, { signal: ac.signal }); }
  catch(e){ throw new Error("Нет связи с Binance: " + e.message); }
  finally { clearTimeout(to); }
  if (!res.ok){
    let msg = res.status; try { const j = await res.json(); msg += " " + (j.msg || ""); } catch(e){}
    if (res.status === 451 || res.status === 403) throw new Error("Binance блокирует регион этого сервера (" + msg + ")");
    throw new Error(`Ошибка Binance для ${symbol}: ${msg}`);
  }
  return (await res.json()).map(k => ({ t:k[0], o:+k[1], h:+k[2], l:+k[3], c:+k[4], v:+k[5], ct:k[6] }));
}

function liveClose(p, price, reason, s){
  const pos = L.open[p], r = profitRatio(pos, price, s), pnl = pos.stake*r;
  L.balance += pnl; delete L.open[p];
  L.closed.unshift({ pair:p, side:pos.side, openT:pos.openT, closeT:Date.now(), entry:pos.entry, exit:price, ratio:r, pnl, reason });
  L.closed = L.closed.slice(0, 2000);
  if (pos.live && C.liveTestnet){ C.demoStats.trades++; C.demoStats.pnl += pnl; try { writeJson(CFG, C); } catch(e){} }
  log(`ЗАКРЫТ ${pos.side === "L" ? "лонг" : "шорт"} ${p} по ${num(price)} (${reason})  ${sign(pnl)}${fmt(pnl)} USDT (${sign(r)}${(r*100).toFixed(2)}%). Баланс ${fmt(L.balance)}`, true);
  saveLive();
}

async function tick(){
  if (busy) return; busy = true;
  const s = Object.assign({}, S), roi = parseRoi(s.roi);
  try {
    for (const p of s.pairs){
      const kl = await fetchKlines(p, s.tf, null, Math.min(1500, lookback(s) + 80));
      const now = Date.now();
      const forming = kl[kl.length-1], closed = kl.filter(k => k.ct < now);
      const price = forming.c, t = now;
      lastPrices[p] = price;
      const pos = L.open[p];
      if (pos && pos.live){
        let amt = null;
        try { amt = await livePositionAmt(p); } catch(e){ console.error("positionRisk", e.message); }
        if (amt === 0){
          try { await bx("DELETE", "/fapi/v1/algoOrder", { symbol: p, algoId: String(pos.live.algoId) }); } catch(e){}
          liveClose(p, price, `закрыта на бирже (стоп ${num(pos.live.stop)} или вручную), цена выхода примерная`, s);
          continue;
        }
      }
      if (pos){
        const hit = checkCandle(pos, { o:price, h:price, l:price, c:price }, t, s, roi);
        if (hit){ await closePos(p, pos.live ? price : hit.price, hit.reason, s); continue; }
      }
      const lastClosed = closed[closed.length-1];
      const lk = `${s.tf}|${s.strategy}`;
      if (!lastClosed || (L.last[p] === lastClosed.t && L.lastKey === lk)) continue;
      L.last[p] = lastClosed.t;
      const ind = indicators(closed, s), sig = signalAt(ind, closed.length-1, s);
      log(describe(p, ind, closed.length-1, s, sig, L.open[p], price));
      if (L.open[p]){
        const ps = L.open[p];
        if ((ps.side === "L" && sig.exitLong) || (ps.side === "S" && sig.exitShort)) await closePos(p, price, "сигнал выхода", s);
      } else if (sig.enterLong || sig.enterShort){
        const n = Object.keys(L.open).length;
        if (n >= s.maxOpen){ log(`${p}: сигнал ${sig.enterLong ? "лонг" : "шорт"} пропущен, все ${s.maxOpen} слота заняты`); continue; }
        const locked = Object.values(L.open).reduce((a,x) => a + x.stake, 0);
        const stake = (L.balance - locked) / (s.maxOpen - n) * 0.99;
        if (stake <= 1){ log(`${p}: недостаточно свободного баланса`); continue; }
        const side = sig.enterLong ? "L" : "S";
        if (C.live){
          if (C.liveHalted){ log(`${p}: сигнал ${side === "L" ? "лонг" : "шорт"} пропущен — реальная торговля на паузе: ${C.liveHalted}`); continue; }
          const realStake = Math.min(stake, Number(C.liveMaxStake) || 0);
          let r;
          try { r = await liveOpen(p, side, realStake, s, price); }
          catch(e){ liveHalt(e.message); continue; }
          if (r.skip){ log(`${p}: вход пропущен — ${r.skip}`, true); continue; }
          L.open[p] = { side, entry: r.entry, openT: t, stake: realStake, peak: r.entry, trailOn: false, live: { qty: r.qty, algoId: r.algoId, stop: r.stop } };
          log(`РЕАЛЬНО ОТКРЫТ ${side === "L" ? "ЛОНГ" : "ШОРТ"} ${p} на ${liveName()}: ${r.qty} по ${num(r.entry)}, маржа ${fmt(realStake)} USDT, плечо ${s.lev}x, стоп на бирже ${num(r.stop)}`, true);
          saveLive(); continue;
        }
        L.open[p] = { side, entry: price, openT: t, stake, peak: price, trailOn: false };
        log(`ОТКРЫТ ${side === "L" ? "ЛОНГ" : "ШОРТ"} ${p} по ${num(price)}  ставка ${fmt(stake)} USDT, плечо ${s.lev}x`, true);
      }
      saveLive();
    }
    L.lastKey = `${s.tf}|${s.strategy}`; saveLive();
    if (lastErr) log("Связь с Binance восстановлена", true);
    lastOk = Date.now(); lastErr = null;
  } catch(e){
    if (!lastErr) log("Ошибка: " + e.message, true); else console.error(e.message);
    lastErr = e.message;
  }
  busy = false;
}


/* ---------- real trading: Binance USDⓈ-M futures (OFF by default) ----------
   Entries: MARKET order, then an exchange-side STOP_MARKET (closePosition) at the strategy stop via the Algo API.
   If the stop cannot be placed, the position is closed at once. Trailing, ROI and signal exits are sent by the bot
   as reduce-only MARKET orders. Any exchange error halts NEW entries until the owner clears it in the panel. */
const LIVE_DEFAULTS = { live: false, liveTestnet: true, apiKey: "", apiSecret: "", liveMaxStake: 20, liveHalted: "", demoStats: { trades: 0, pnl: 0 } };
const MAIN_MIN_TRADES = 20;
const mainUnlocked = () => C.demoStats.trades >= MAIN_MIN_TRADES && C.demoStats.pnl > 0;
for (const k of Object.keys(LIVE_DEFAULTS)) if (C[k] === undefined) C[k] = LIVE_DEFAULTS[k];
const liveBase = () => C.liveTestnet ? "https://demo-fapi.binance.com" : "https://fapi.binance.com";
const liveName = () => C.liveTestnet ? "демо-счёт Binance" : "ОСНОВНОЙ счёт Binance (реальные деньги)";
async function bx(method, pth, params){
  if (!C.apiKey || !C.apiSecret) throw new Error("API-ключи не заданы");
  const q = new URLSearchParams(Object.assign({}, params || {}, { recvWindow: "10000", timestamp: String(Date.now()) })).toString();
  const sig = crypto.createHmac("sha256", C.apiSecret).update(q).digest("hex");
  const ac = new AbortController(), to = setTimeout(() => ac.abort(), 15000);
  let res;
  try { res = await fetch(`${liveBase()}${pth}?${q}&signature=${sig}`, { method, headers: { "X-MBX-APIKEY": C.apiKey }, signal: ac.signal }); }
  catch(e){ throw new Error(`нет связи с биржей (${pth}): ${e.message}`); }
  finally { clearTimeout(to); }
  const t = await res.text(); let j; try { j = JSON.parse(t); } catch(e){ j = { msg: t.slice(0, 200) }; }
  if (!res.ok || (j && typeof j.code === "number" && j.code < 0)) throw new Error(`Binance ${pth}: ${j.code || res.status} ${j.msg || ""}`.trim());
  return j;
}
const FILTERS = {};
const decs = str => { const v = String(str); return v.includes(".") ? v.replace(/0+$/, "").split(".")[1].length : 0; };
async function symFilters(sym){
  if (FILTERS[sym]) return FILTERS[sym];
  const r = await fetch(`${liveBase()}/fapi/v1/exchangeInfo`); const j = await r.json();
  for (const x of j.symbols || []){
    const f = { step: 0, qDec: 0, minQty: 0, tick: 0, pDec: 0, minNotional: 5 };
    for (const ft of x.filters || []){
      if (ft.filterType === "LOT_SIZE"){ f.step = +ft.stepSize; f.qDec = decs(ft.stepSize); f.minQty = +ft.minQty; }
      if (ft.filterType === "MARKET_LOT_SIZE" && +ft.stepSize > f.step){ f.step = +ft.stepSize; f.qDec = decs(ft.stepSize); f.minQty = Math.max(f.minQty, +ft.minQty); }
      if (ft.filterType === "PRICE_FILTER"){ f.tick = +ft.tickSize; f.pDec = decs(ft.tickSize); }
      if (ft.filterType === "MIN_NOTIONAL") f.minNotional = +ft.notional;
    }
    FILTERS[x.symbol] = f;
  }
  if (!FILTERS[sym]) throw new Error(`${sym} не найден на бирже`);
  return FILTERS[sym];
}
function floorStep(x, step, d){ return (Math.floor(x / step + 1e-9) * step).toFixed(d); }
// stop trigger rounded TOWARD the entry side so the exchange stop is never looser than the strategy stop
function stopTick(px, f, side){ const n = px / f.tick; return ((side === "L" ? Math.ceil(n - 1e-9) : Math.floor(n + 1e-9)) * f.tick).toFixed(f.pDec); }
function liveHalt(msg){
  if (C.liveHalted === msg) return;
  C.liveHalted = msg; writeJson(CFG, C);
  log(`РЕАЛЬНАЯ ТОРГОВЛЯ: новые входы остановлены — ${msg}`, true);
}
async function liveOpen(p, side, stake, s, price){
  const f = await symFilters(p);
  const dual = await bx("GET", "/fapi/v1/positionSide/dual", {});
  if (dual.dualSidePosition) throw new Error("на бирже включён режим хеджирования; переключи фьючерсы на одностороннюю позицию (One-way)");
  await bx("POST", "/fapi/v1/leverage", { symbol: p, leverage: String(s.lev) });
  const qty = floorStep(stake * s.lev / price, f.step, f.qDec);
  if (!(+qty >= f.minQty) || +qty * price < f.minNotional)
    return { skip: `объём ${qty} слишком мал: биржа требует позицию от ${f.minNotional} USDT (сейчас ${fmt(+qty * price)})` };
  const o = await bx("POST", "/fapi/v1/order", { symbol: p, side: side === "L" ? "BUY" : "SELL", type: "MARKET", quantity: qty, newOrderRespType: "RESULT" });
  const filled = String(o.executedQty || "0"), entry = +o.avgPrice || price;
  if (!(+filled > 0)) throw new Error(`рыночный ордер ${p} не исполнился (статус ${o.status})`);
  const sp = stopTick(stopPrice({ side, entry, peak: entry, trailOn: false }, s), f, side);
  try {
    const a = await bx("POST", "/fapi/v1/algoOrder", { algoType: "CONDITIONAL", symbol: p, side: side === "L" ? "SELL" : "BUY",
      type: "STOP_MARKET", triggerPrice: sp, closePosition: "true", workingType: "MARK_PRICE", priceProtect: "true" });
    return { entry, qty: filled, algoId: a.algoId, stop: +sp };
  } catch(e){
    try { await bx("POST", "/fapi/v1/order", { symbol: p, side: side === "L" ? "SELL" : "BUY", type: "MARKET", quantity: filled, reduceOnly: "true" }); }
    catch(e2){ throw new Error(`СТОП НЕ ПОСТАВЛЕН и позицию ${p} закрыть не удалось (${e2.message}). Закрой её вручную на Binance!`); }
    throw new Error(`стоп для ${p} не поставлен (${e.message}); позиция сразу закрыта по рынку`);
  }
}
async function liveExitOrder(p, pos){
  const o = await bx("POST", "/fapi/v1/order", { symbol: p, side: pos.side === "L" ? "SELL" : "BUY", type: "MARKET",
    quantity: pos.live.qty, reduceOnly: "true", newOrderRespType: "RESULT" });
  try { await bx("DELETE", "/fapi/v1/algoOrder", { symbol: p, algoId: String(pos.live.algoId) }); }
  catch(e){ log(`${p}: не удалось снять стоп на бирже (${e.message}) — проверь открытые условные ордера`, true); }
  return +o.avgPrice || null;
}
async function livePositionAmt(p){
  const r = await bx("GET", "/fapi/v2/positionRisk", { symbol: p });
  const row = (Array.isArray(r) ? r : []).find(x => x.symbol === p);
  return row ? Math.abs(+row.positionAmt) : 0;
}
// close a position in the book; for a real position send the exit order first. Returns false if it stays open.
async function closePos(p, price, reason, s){
  const pos = L.open[p];
  if (pos && pos.live){
    try { const px = await liveExitOrder(p, pos); if (px) price = px; }
    catch(e){
      let amt = null; try { amt = await livePositionAmt(p); } catch(e2){}
      if (amt !== 0){ liveHalt(`не удалось закрыть ${p}: ${e.message}`); return false; }
      reason += " (позиция уже была закрыта на бирже)";
    }
  }
  liveClose(p, price, reason, s);
  return true;
}


/* ---------- scalper: paper, Bybit DEMO, or Bybit MAIN (only after a profitable demo) ---------- */
const SC_DATA = "/opt/scalper/data", SC_MODE = SC_DATA + "/mode.json", SC_SET = SC_DATA + "/settings.json", SC_STATS = SC_DATA + "/demo-stats.json";
const SC_KEYF = { demo: SC_DATA + "/demo-keys.json", live: SC_DATA + "/live-keys.json" };
const SC_HOST = { demo: "https://api-demo.bybit.com", live: "https://api.bybit.com" };
const SC_NAME = { paper: "бумага", demo: "демо-счёт Bybit", live: "ОСНОВНОЙ счёт Bybit (реальные деньги)" };
const SC_MIN_TRADES = 20;
// key, label, type, min, max, default, hint. Limits mirror the bot's own validation (risk ≤1%, leverage ≤2).
const SC_FIELDS = [
  ["allocated_capital", "Депозит бота, USDT", "num", 10, 1e7, 10000, "Сумма, от которой бот считает риск. На основном счёте баланс должен быть примерно равен ей (±5%)"],
  ["symbol", "Пара", "sel", ["BTCUSDT", "ETHUSDT"], null, "BTCUSDT", "У каждой пары своя история сделок. Настройки подобраны под BTC — ETH сначала проверь на бумаге или демо"],
  ["direction", "Направление", "sel", ["both", "long", "short"], null, "both", "both = лонг и шорт, long = только лонг, short = только шорт"],
  ["risk_pct", "Риск на сделку, доля", "num", 0.0001, 0.01, 0.001, "0.001 = 0,1% депозита теряется при срабатывании стопа"],
  ["daily_loss_pct", "Дневной лимит убытка, доля", "num", 0.001, 0.01, 0.01, "После него бот не входит до следующего дня"],
  ["max_consecutive_losses", "Убытков подряд до паузы", "int", 1, 20, 4, ""],
  ["pause_after_losses_sec", "Пауза после серии, сек", "int", 60, 86400, 1800, ""],
  ["max_leverage", "Макс. плечо", "num", 0.5, 2, 2, "Не выше 2"],
  ["ema_fast", "EMA быстрая (5m)", "int", 3, 100, 20, "Определяет тренд"],
  ["ema_slow", "EMA медленная (5m)", "int", 5, 300, 50, "Больше быстрой"],
  ["rise_lookback_5m", "Свечей для наклона EMA", "int", 1, 20, 3, ""],
  ["atr_period", "Период ATR", "int", 3, 100, 14, ""],
  ["atr_min_pct", "Мин. волатильность (ATR/цена)", "num", 0.00001, 0.01, 0.00005, "Ниже — рынок спит, вход запрещён"],
  ["atr_max_pct", "Макс. волатильность (ATR/цена)", "num", 0.001, 0.1, 0.015, "Выше — слишком дёргано"],
  ["pullback_atr_below", "Откат ниже EMA, в ATR", "num", 0, 3, 0.5, "Больше = чаще входы"],
  ["pullback_atr_above", "Откат выше EMA, в ATR", "num", 0, 3, 0.25, ""],
  ["stop_atr_buffer", "Запас стопа, в ATR", "num", 0, 3, 0.2, "Больше = стоп дальше"],
  ["reward_multiple", "Цель / риск", "num", 0.3, 5, 1, "1 = цель равна стопу"],
  ["swing_max_age", "Макс. возраст свинга, свечей", "int", 3, 200, 30, ""],
  ["max_hold_sec", "Макс. время в сделке, сек", "int", 30, 86400, 300, ""],
  ["entry_timeout_sec", "Ожидание лимитного входа, сек", "int", 1, 60, 3, ""],
  ["max_spread_bps", "Макс. спред, б.п.", "num", 0.5, 50, 8, ""],
  ["min_depth_qty", "Мин. глубина стакана, в монетах", "num", 0.001, 100, 0.01, ""],
  ["slippage_bps", "Проскальзывание в расчёте, б.п.", "num", 0, 20, 1, ""],
  ["entry_fee_assumption", "Комиссия входа в расчёте", "sel", ["maker", "taker"], null, "maker", "taker = строже, меньше сделок"]
];
const SC_PRESETS = {
  careful: { label: "Осторожный", v: { direction: "both", risk_pct: 0.0005, daily_loss_pct: 0.005, max_consecutive_losses: 3, max_leverage: 1, atr_min_pct: 0.0001, pullback_atr_below: 0.4, pullback_atr_above: 0.2, stop_atr_buffer: 0.25, reward_multiple: 1.5, max_spread_bps: 5, entry_fee_assumption: "taker" } },
  base: { label: "Базовый", v: {} },
  active: { label: "Активный", v: { risk_pct: 0.002, daily_loss_pct: 0.01, max_consecutive_losses: 5, pause_after_losses_sec: 900, atr_min_pct: 0.00003, pullback_atr_below: 0.8, pullback_atr_above: 0.4, stop_atr_buffer: 0.15, reward_multiple: 0.8, swing_max_age: 45, max_spread_bps: 10 } }
};
for (const p of Object.values(SC_PRESETS)){ const full = {}; for (const f of SC_FIELDS) full[f[0]] = f[5]; p.v = Object.assign(full, p.v); delete p.v.allocated_capital; delete p.v.symbol; }
const rj = (f, d) => { try { return JSON.parse(fs.readFileSync(f, "utf8")); } catch(e){ return d; } };
function wj(f, obj, mode){ fs.mkdirSync(SC_DATA, { recursive: true }); const tmp = f + ".tmp"; fs.writeFileSync(tmp, JSON.stringify(obj), { mode: mode || 0o644 }); fs.renameSync(tmp, f); }
const readScalperKeys = net => { const k = rj(SC_KEYF[net], {}); return { apiKey: k.apiKey || "", apiSecret: k.apiSecret || "" }; };
const writeScalperKeys = (net, k) => wj(SC_KEYF[net], { apiKey: k.apiKey, apiSecret: k.apiSecret }, 0o600);
const writeScalperMode = m => wj(SC_MODE, { mode: ["demo", "live"].includes(m) ? m : "paper" });
function scDemoStats(){ const s = rj(SC_STATS, {}); return { trades: Number(s.trades) || 0, pnl: Number(s.pnl) || 0, need: SC_MIN_TRADES }; }
const scUnlocked = () => { const s = scDemoStats(); return s.trades >= SC_MIN_TRADES && s.pnl > 0; };
function scSettings(){
  const u = rj(SC_SET, {}), out = {};
  for (const f of SC_FIELDS) out[f[0]] = u[f[0]] !== undefined ? u[f[0]] : f[5];
  return out;
}
function scValidate(x){
  const out = {}, errs = [];
  for (const [k, label, type, min, max] of SC_FIELDS){
    if (x[k] === undefined) continue;
    if (type === "sel"){ if (min.includes(x[k])) out[k] = x[k]; else errs.push(label); continue; }
    const n = Number(x[k]);
    if (!Number.isFinite(n) || n < min || n > max || (type === "int" && !Number.isInteger(n))) { errs.push(`${label} (${min}…${max})`); continue; }
    out[k] = n;
  }
  const m = Object.assign(scSettings(), out);
  if (m.ema_fast >= m.ema_slow) errs.push("EMA быстрая должна быть меньше медленной");
  if (m.atr_min_pct >= m.atr_max_pct) errs.push("мин. волатильность должна быть меньше макс.");
  return { out, errs };
}
function scalperModeInfo(){
  let mode = rj(SC_MODE, {}).mode; if (!["demo", "live"].includes(mode)) mode = "paper";
  const keys = {};
  for (const net of ["demo", "live"]){ const k = readScalperKeys(net); keys[net] = { hasKeys: !!(k.apiKey && k.apiSecret), keyHint: k.apiKey ? "…" + k.apiKey.slice(-4) : "" }; }
  return { mode, name: SC_NAME[mode], hasKeys: keys.demo.hasKeys, keyHint: keys.demo.keyHint, keys, demo: scDemoStats(), mainUnlocked: scUnlocked() };
}
async function bybitPriv(net, keys, pth, query){
  const ts = String(Date.now()), rw = "10000", qs = new URLSearchParams(query || {}).toString();
  const sign = crypto.createHmac("sha256", keys.apiSecret).update(ts + keys.apiKey + rw + qs).digest("hex");
  const ac = new AbortController(), to = setTimeout(() => ac.abort(), 15000);
  let r;
  try { r = await fetch(`${SC_HOST[net]}${pth}?${qs}`, { headers: { "X-BAPI-API-KEY": keys.apiKey, "X-BAPI-TIMESTAMP": ts, "X-BAPI-RECV-WINDOW": rw, "X-BAPI-SIGN": sign }, signal: ac.signal }); }
  catch(e){ throw new Error(`нет связи с ${SC_HOST[net]}: ${e.message}`); }
  finally { clearTimeout(to); }
  const t = await r.text(); let j; try { j = JSON.parse(t); } catch(e){ throw new Error(`ответ ${r.status}: ${t.slice(0, 120)}`); }
  if (j.retCode !== 0) throw new Error(`${j.retCode} ${j.retMsg || ""}`.trim());
  return j.result || {};
}
// The bot itself refuses to trade unless: cross margin, one-way mode, BTCUSDT leverage 1–2x, positive equity;
// on the main account also balance ≈ deposit (a dedicated subaccount) and no withdrawal permission on the key.
async function bybitCheck(net, keys){
  const where = net === "live" ? "основном счёте" : "демо-счёте";
  const bal = await bybitPriv(net, keys, "/v5/account/wallet-balance", { accountType: "UNIFIED" });
  const row = (bal.list || [])[0] || {};
  const info = await bybitPriv(net, keys, "/v5/account/info", {});
  const sym = scSettings().symbol;
  const pos = await bybitPriv(net, keys, "/v5/position/list", { category: "linear", symbol: sym });
  const p0 = (pos.list || [])[0] || {};
  const problems = [];
  const equity = Number(row.totalEquity || 0), lev = Number(p0.leverage || 0);
  if (!(equity > 0)) problems.push(`на ${where} нет средств`);
  if (info.marginMode && info.marginMode !== "REGULAR_MARGIN") problems.push("режим маржи должен быть Cross (кросс), сейчас " + info.marginMode);
  if ((pos.list || []).some(q => Number(q.positionIdx) === 1 || Number(q.positionIdx) === 2)) problems.push("режим позиций должен быть One-Way (односторонний), включён Hedge");
  if (!(lev > 0 && lev <= 2)) problems.push(`плечо ${sym} должно быть 1x или 2x, сейчас ${lev || "не задано"}x`);
  if (Number(p0.tradeMode || 0) !== 0) problems.push(`для ${sym} включена изолированная маржа — нужна кросс`);
  if (net === "live"){
    const dep = Number(scSettings().allocated_capital);
    if (equity > 0 && (dep > equity || equity > dep * 1.05)) problems.push(`на счёте ${equity.toFixed(2)} USDT, а депозит бота в настройках ${dep} — они должны совпадать (±5%). Заведи субсчёт с нужной суммой или поменяй депозит`);
    try {
      const q = await bybitPriv(net, keys, "/v5/user/query-api", {});
      const perm = q.permissions || {};
      if ((perm.Wallet || []).some(p => /withdraw/i.test(p))) problems.push("у ключа включён вывод средств — создай ключ без вывода");
      if (!q.ips || !q.ips.length || q.ips.includes("*")) problems.push("ключ не привязан к IP — укажи IP сервера 78.141.210.201");
    } catch(e){ problems.push("не удалось проверить права ключа: " + e.message); }
  }
  return { equity, marginMode: info.marginMode || "", leverage: lev, problems };
}

/* ---------- status page ---------- */
function page(){
  const openArr = Object.entries(L.open); let unreal = 0;
  const openRows = openArr.map(([p,pos]) => {
    const px = lastPrices[p], r = px ? profitRatio(pos, px, S) : null, pnl = r != null ? pos.stake*r : null;
    if (pnl != null) unreal += pnl;
    return `<tr><td>${p}</td><td><span class="pill ${pos.side}">${pos.side === "L" ? "ЛОНГ" : "ШОРТ"}</span></td><td>${dt(pos.openT)}</td><td>${num(pos.entry)}</td><td>${px ? num(px) : "—"}</td><td>${fmt(pos.stake)}</td><td>${num(stopPrice(pos, S))}</td><td class="${cls(pnl||0)}">${pnl != null ? sign(pnl)+fmt(pnl)+` (${sign(r)}${(r*100).toFixed(2)}%)` : "—"}</td></tr>`;
  }).join("") || `<tr><td colspan="8" class="mut">Нет открытых позиций</td></tr>`;
  const real = L.balance - L.start, wins = L.closed.filter(x => x.pnl > 0).length;
  const stats = [
    ["Баланс", fmt(L.balance) + " USDT"],
    ["Закрытая прибыль", `<span class="${cls(real)}">${sign(real)}${fmt(real)} (${sign(real)}${(real/L.start*100).toFixed(2)}%)</span>`],
    ["Плавающая", `<span class="${cls(unreal)}">${sign(unreal)}${fmt(unreal)}</span>`],
    ["Позиций", `${openArr.length} из ${S.maxOpen}`],
    ["Сделок", L.closed.length],
    ["Прибыльных", L.closed.length ? (wins/L.closed.length*100).toFixed(0) + "%" : "—"],
    ["Счёт открыт", dt(L.started)]
  ].map(([a,b]) => `<div class="stat"><span>${a}</span><b>${b}</b></div>`).join("");
  const status = lastErr ? `<span class="dn">● Ошибка: ${esc(lastErr)}</span>`
    : lastOk ? `<span class="up">● Работает</span> · последняя проверка ${new Date(lastOk).toLocaleTimeString("ru-RU", { timeZone: "Asia/Jerusalem" })}`
    : `<span class="mut">● Запускается…</span>`;
  const strat = {}; for (const k of STRAT_KEYS) strat[k] = S[k];
  return `<!DOCTYPE html><html lang="ru"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="refresh" content="60"><title>Крипто-бот · сервер</title><style>
body{margin:0;font:14px/1.45 -apple-system,Segoe UI,Roboto,Arial,sans-serif;background:#0f1115;color:#e6e8ec}
main{max-width:1100px;margin:0 auto;padding:16px}h1{font-size:18px;margin:4px 0 2px}
.card{background:#171a21;border:1px solid #262a33;border-radius:12px;padding:14px 16px;margin:12px 0}
h2{font-size:13px;margin:0 0 10px;color:#8b93a1;text-transform:uppercase;letter-spacing:.04em}
.stats{display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:8px}
.stat{background:#0c0e12;border:1px solid #262a33;border-radius:10px;padding:8px 10px}.stat>span{font-size:12px;color:#8b93a1}.stat b{display:block;font-size:17px}
.up{color:#22c55e}.dn{color:#ef4444}.mut{color:#8b93a1}
.scroll{overflow:auto;max-height:420px}table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums}
th,td{text-align:right;padding:5px 7px;border-bottom:1px solid #262a33;white-space:nowrap}th:first-child,td:first-child{text-align:left}th{color:#8b93a1;font-weight:500;font-size:12px}
.pill{font-size:11px;padding:2px 7px;border-radius:6px;font-weight:600}.pill.L{background:#123524;color:#22c55e}.pill.S{background:#3a1616;color:#ef4444}
pre{font:12px/1.5 ui-monospace,Consolas,monospace;white-space:pre-wrap;margin:0;color:#c8ccd4}
textarea{width:100%;min-height:200px;background:#0c0e12;color:#e6e8ec;border:1px solid #262a33;border-radius:8px;font:12px ui-monospace,Consolas,monospace;padding:8px;box-sizing:border-box}
button{background:#4f8cff;color:#fff;border:0;border-radius:8px;padding:8px 14px;font:inherit;font-weight:600;cursor:pointer;margin-top:8px}button.red{background:#ef4444}
</style></head><body><main>
<h1>Крипто-бот · сервер</h1><div class="mut">Фьючерсы Binance · виртуальные деньги · ${STRAT_NAMES[S.strategy]} (${paramText(S)}), ${S.tf}, ${exitText(S)}</div>
<div style="margin-top:6px">${status}</div>
<div class="card"><h2>Счёт</h2><div class="stats">${stats}</div></div>
<div class="card"><h2>Открытые позиции</h2><div class="scroll"><table><tr><th>Пара</th><th>Сторона</th><th>Открыта</th><th>Вход</th><th>Сейчас</th><th>Ставка</th><th>Стоп</th><th>Прибыль</th></tr>${openRows}</table></div></div>
<div class="card"><h2>Закрытые сделки</h2><div class="scroll"><table>${tradeHeader()}${L.closed.slice(0,200).map(tradeRow).join("") || `<tr><td colspan="8" class="mut">Сделок пока нет</td></tr>`}</table></div></div>
<div class="card"><h2>Журнал</h2><div class="scroll"><pre>${esc(L.log.slice(0,400).join("\n"))}</pre></div></div>
<div class="card"><h2>Настройки стратегии</h2>
<form method="post" action="/settings"><textarea name="settings">${esc(JSON.stringify(strat, null, 2))}</textarea>
<button>Сохранить настройки</button></form>
<p class="mut" style="font-size:12.5px">Сюда можно вставить настройки из файла crypto-bot.html: вкладка «Настройки», кнопка «Скопировать для сервера». Новая стратегия начнёт работать со следующей проверки.</p>
<form method="post" action="/reset" onsubmit="return confirm('Сбросить виртуальный счёт и все сделки?')"><button class="red">Сбросить счёт</button></form></div>
</main></body></html>`;
}
function tradeHeader(){ return `<tr><th>Пара</th><th>Сторона</th><th>Открыта</th><th>Закрыта</th><th>Вход</th><th>Выход</th><th>Причина</th><th>Прибыль</th></tr>`; }
function tradeRow(x){ return `<tr><td>${x.pair}</td><td><span class="pill ${x.side}">${x.side === "L" ? "ЛОНГ" : "ШОРТ"}</span></td><td>${dt(x.openT)}</td><td>${dt(x.closeT)}</td><td>${num(x.entry)}</td><td>${num(x.exit)}</td><td class="mut">${x.reason}</td><td class="${cls(x.pnl)}">${sign(x.pnl)}${fmt(x.pnl)} (${sign(x.ratio)}${(x.ratio*100).toFixed(2)}%)</td></tr>`; }
function fmt(v){ return Math.abs(v) >= 1000 ? Math.round(v).toLocaleString("ru-RU") : v.toFixed(2); }
function num(v){ return v >= 100 ? v.toFixed(2) : v >= 1 ? v.toFixed(4) : v.toPrecision(5); }
function sign(v){ return v > 0 ? "+" : ""; }
function cls(v){ return v > 0 ? "up" : v < 0 ? "dn" : ""; }
function dt(t){ return new Date(t).toLocaleString("ru-RU", { day:"2-digit", month:"2-digit", hour:"2-digit", minute:"2-digit", timeZone:"Asia/Jerusalem" }); }
function esc(s){ return String(s).replace(/[&<>"]/g, c => ({ "&":"&amp;", "<":"&lt;", ">":"&gt;", '"':"&quot;" }[c])); }

function validSettings(x){
  if (!x || typeof x !== "object") return "не JSON-объект";
  const s = Object.assign({}, S);
  for (const k of STRAT_KEYS) if (k in x) s[k] = x[k];
  if (!Array.isArray(s.pairs) || !s.pairs.length || !s.pairs.every(p => /^[A-Z0-9]{3,20}$/.test(p))) return "неверный список пар";
  if (!TF_MS[s.tf]) return "таймфрейм должен быть 15m, 1h или 4h";
  if (!STRAT_NAMES[s.strategy]) return "неизвестная стратегия";
  for (const k of ["wallet","maxOpen","lev","fee","sl"]) if (!(Number(s[k]) >= 0)) return `неверное поле ${k}`;
  if (s.strategy === "ema" && !(s.fast < s.slow)) return "быстрая EMA должна быть меньше медленной";
  return s;
}
function authed(req){
  const h = req.headers.authorization || "";
  if (!h.startsWith("Basic ")) return false;
  const pass = Buffer.from(h.slice(6), "base64").toString().split(":").slice(1).join(":");
  const a = Buffer.from(pass), b = Buffer.from(C.password);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}
function body(req){ return new Promise((res, rej) => { let d = ""; req.on("data", c => { d += c; if (d.length > 1e5) req.destroy(); }); req.on("end", () => res(d)); req.on("error", rej); }); }
const HTML = path.join(DIR, "crypto-bot.html");
function appPage(){
  let h; try { h = fs.readFileSync(HTML, "utf8"); } catch(e){ return null; }
  return h.replace("<script>", "<script>window.CB_SERVER = true;</script>\n<script>");
}
function FILTERS_RESET(){ for (const k of Object.keys(FILTERS)) delete FILTERS[k]; }
function liveInfo(){
  return { live: !!C.live, testnet: !!C.liveTestnet, hasKeys: !!(C.apiKey && C.apiSecret), keyHint: C.apiKey ? "…" + C.apiKey.slice(-4) : "",
    maxStake: C.liveMaxStake, halted: C.liveHalted || "", openReal: Object.values(L.open).filter(q => q.live).length,
    demo: { trades: C.demoStats.trades, pnl: C.demoStats.pnl, need: MAIN_MIN_TRADES }, mainUnlocked: mainUnlocked() };
}
function json(res, code, obj){ res.writeHead(code, { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" }); res.end(JSON.stringify(obj)); }
function stratOnly(){ const o = {}; for (const k of STRAT_KEYS) o[k] = S[k]; return o; }
const server = http.createServer(async (req, res) => {
  if (req.url === "/health"){ res.writeHead(200, { "content-type": "text/plain" }); return res.end(lastErr ? "error: " + lastErr : "ok"); }
  if (!authed(req)){ res.writeHead(401, { "WWW-Authenticate": 'Basic realm="crypto-bot", charset="UTF-8"' }); return res.end("Нужен логин и пароль"); }
  try {
    if (req.method === "GET" && req.url === "/"){
      const a = appPage();
      res.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" });
      return res.end(a || page());
    }
    if (req.method === "GET" && req.url === "/status"){ res.writeHead(200, { "content-type": "text/html; charset=utf-8" }); return res.end(page()); }
    if (req.method === "GET" && req.url === "/api/state"){
      return json(res, 200, { settings: stratOnly(), prices: lastPrices, lastOk, lastErr, version: VERSION, real: liveInfo(),
        live: { balance: L.balance, start: L.start, started: L.started, open: L.open, closed: L.closed.slice(0, 300), log: L.log.slice(0, 500), last: {} } });
    }
    if (req.method === "POST" && req.url === "/api/settings"){
      let parsed; try { parsed = JSON.parse(await body(req)); } catch(e){ parsed = null; }
      const v = validSettings(parsed);
      if (typeof v === "string") return json(res, 400, { error: v });
      Object.assign(C, v); S = C; writeJson(CFG, C);
      log(`Новые настройки: ${STRAT_NAMES[S.strategy]} (${paramText(S)}), ${S.tf}, ${exitText(S)}`, true);
      setTimeout(tick, 500);
      return json(res, 200, { ok: true, settings: stratOnly() });
    }
    if (req.method === "GET" && req.url === "/api/scalper"){
      const SC = "/opt/scalper", LOG = "/var/log/scalper.log";
      const out = { installed: fs.existsSync(SC + "/src/bybit_scalper"), log: [], report: "", logAgeSec: null };
      try {
        const st = fs.statSync(LOG); out.logAgeSec = (Date.now() - st.mtimeMs) / 1000;
        const fd = fs.openSync(LOG, "r"), len = Math.min(st.size, 200000), buf = Buffer.alloc(len);
        fs.readSync(fd, buf, 0, len, st.size - len); fs.closeSync(fd);
        out.log = buf.toString("utf8").split("\n").filter(Boolean).slice(-400);
      } catch(e){}
      try { out.report = fs.readFileSync(SC + "/data/last_report.txt", "utf8").slice(0, 20000); } catch(e){}
      out.mode = scalperModeInfo();
      return json(res, 200, out);
    }
    if (req.method === "POST" && req.url === "/api/scalper/mode"){
      let x; try { x = JSON.parse(await body(req)); } catch(e){ return json(res, 400, { error: "не JSON" }); }
      const net = x.net === "live" || x.mode === "live" ? "live" : "demo";
      const keys = readScalperKeys(net);
      if (typeof x.apiKey === "string" && x.apiKey.trim()) keys.apiKey = x.apiKey.trim();
      if (typeof x.apiSecret === "string" && x.apiSecret.trim()) keys.apiSecret = x.apiSecret.trim();
      if (x.mode === "live" && !scUnlocked()){ const d = scDemoStats(); return json(res, 400, { error: `основной счёт откроется после ${SC_MIN_TRADES} сделок на демо с итогом в плюс (сейчас ${d.trades}, итог ${d.pnl.toFixed(2)} USDT)`, mode: scalperModeInfo() }); }
      if (x.check || x.mode === "demo" || x.mode === "live"){
        if (!keys.apiKey || !keys.apiSecret) return json(res, 400, { error: `введи API Key и Secret от ${net === "live" ? "основного" : "демо"}-счёта Bybit` });
        let chk;
        try { chk = await bybitCheck(net, keys); }
        catch(e){ return json(res, 400, { error: "проверка ключей не прошла: " + e.message, mode: scalperModeInfo() }); }
        writeScalperKeys(net, keys);
        if (x.mode === "demo" || x.mode === "live"){
          if (chk.problems.length) return json(res, 400, { error: "сначала поправь на Bybit: " + chk.problems.join("; "), check: chk, mode: scalperModeInfo() });
          writeScalperMode(x.mode);
          log(`Скальпер переключён: ${SC_NAME[x.mode]}. Перезапуск бота в течение минуты.`, true);
        }
        return json(res, 200, { ok: true, check: chk, mode: scalperModeInfo() });
      }
      if (x.mode === "paper"){
        writeScalperMode("paper");
        log("Скальпер переключён обратно на бумажный счёт. Перезапуск бота в течение минуты.", true);
        return json(res, 200, { ok: true, mode: scalperModeInfo() });
      }
      if (keys.apiKey && keys.apiSecret) writeScalperKeys(net, keys);
      return json(res, 200, { ok: true, mode: scalperModeInfo() });
    }
    if (req.method === "GET" && req.url === "/api/scalper/settings"){
      return json(res, 200, { fields: SC_FIELDS, presets: SC_PRESETS, values: scSettings() });
    }
    if (req.method === "POST" && req.url === "/api/scalper/settings"){
      let x; try { x = JSON.parse(await body(req)); } catch(e){ return json(res, 400, { error: "не JSON" }); }
      const v = scValidate(x.values || {});
      if (v.errs.length) return json(res, 400, { error: "проверь: " + v.errs.join("; ") });
      if (scalperModeInfo().mode === "live" && v.out.symbol !== undefined && v.out.symbol !== scSettings().symbol)
        return json(res, 400, { error: "на основном счёте пара меняется только через «Вернуть на бумагу» — иначе открытая позиция останется без присмотра бота" });
      if (scalperModeInfo().mode === "live" && v.out.allocated_capital !== undefined && v.out.allocated_capital !== scSettings().allocated_capital)
        return json(res, 400, { error: "на основном счёте депозит меняется только через «Вернуть на бумагу» → новая проверка ключей" });
      wj(SC_SET, Object.assign(rj(SC_SET, {}), v.out));
      log("Настройки скальпера изменены. Бот перезапустится с ними в течение минуты.", true);
      return json(res, 200, { ok: true, values: scSettings() });
    }
    if (req.method === "GET" && req.url === "/api/live"){ return json(res, 200, liveInfo()); }
    if (req.method === "POST" && req.url === "/api/live"){
      let x; try { x = JSON.parse(await body(req)); } catch(e){ return json(res, 400, { error: "не JSON" }); }
      const liveOpenCount = Object.values(L.open).filter(q => q.live).length;
      if (typeof x.apiKey === "string" && x.apiKey.trim()){
        if (liveOpenCount) return json(res, 400, { error: "нельзя менять ключи, пока открыты реальные позиции" });
        C.apiKey = x.apiKey.trim(); FILTERS_RESET();
      }
      if (typeof x.apiSecret === "string" && x.apiSecret.trim()) C.apiSecret = x.apiSecret.trim();
      if (typeof x.liveTestnet === "boolean" && x.liveTestnet !== C.liveTestnet){
        if (C.live || liveOpenCount) return json(res, 400, { error: "сначала выключи реальную торговлю и дождись закрытия реальных позиций" });
        if (!x.liveTestnet && !mainUnlocked()) return json(res, 400, { error: `основной счёт откроется после ${MAIN_MIN_TRADES} сделок на демо-счёте с итогом в плюс (сейчас ${C.demoStats.trades} сделок, итог ${fmt(C.demoStats.pnl)} USDT)`, info: liveInfo() });
        C.liveTestnet = x.liveTestnet; FILTERS_RESET();
      }
      if (x.liveMaxStake !== undefined){
        const m = Number(x.liveMaxStake);
        if (!(m >= 1 && m <= 100000)) return json(res, 400, { error: "максимальная маржа на позицию: от 1 до 100000 USDT" });
        C.liveMaxStake = m;
      }
      if (x.clearHalt){ C.liveHalted = ""; log("Пауза реальной торговли снята владельцем", true); }
      if (x.check || x.live === true){
        try {
          const bal = await bx("GET", "/fapi/v2/balance", {});
          const usdt = (bal.find(b => b.asset === "USDT") || {}).availableBalance;
          const dual = await bx("GET", "/fapi/v1/positionSide/dual", {});
          if (dual.dualSidePosition){ writeJson(CFG, C); return json(res, 400, { error: "на бирже включён режим хеджирования; переключи фьючерсы на одностороннюю позицию (One-way)", info: liveInfo() }); }
          if (x.live === true && C.live){ writeJson(CFG, C); return json(res, 200, { ok: true, available: usdt, info: liveInfo() }); }
          if (x.live === true){
            if (!C.liveTestnet && !mainUnlocked()){ writeJson(CFG, C); return json(res, 400, { error: `основной счёт ещё закрыт: нужно ${MAIN_MIN_TRADES} сделок на демо в плюс`, info: liveInfo() }); }
            if (liveOpenCount){ writeJson(CFG, C); return json(res, 400, { error: "реальные позиции ещё сопровождаются — дождись их закрытия", info: liveInfo() }); }
            if (!(Number(usdt) >= C.liveMaxStake)){ writeJson(CFG, C); return json(res, 400, { error: `на фьючерсном счёте ${usdt || 0} USDT — меньше маржи на одну позицию (${C.liveMaxStake})`, info: liveInfo() }); }
            const paper = Object.keys(L.open);
            if (paper.length) log(`Виртуальные позиции ${paper.join(", ")} сняты с учёта при переходе на реальную торговлю`, true);
            C.live = true; C.liveHalted = "";
            const alloc = C.liveMaxStake * S.maxOpen;
            L = freshLive(); L.balance = L.start = alloc; L.realMode = C.liveTestnet ? "demo" : "main"; saveLive();
            log(`РЕАЛЬНАЯ ТОРГОВЛЯ ВКЛЮЧЕНА: ${liveName()}. Доступно ${usdt} USDT, маржа на позицию до ${fmt(C.liveMaxStake)} USDT, до ${S.maxOpen} позиций, плечо ${S.lev}x`, true);
          }
          writeJson(CFG, C);
          return json(res, 200, { ok: true, available: usdt, info: liveInfo() });
        } catch(e){ writeJson(CFG, C); return json(res, 400, { error: "проверка ключей не прошла: " + e.message, info: liveInfo() }); }
      }
      if (x.live === false && C.live){
        C.live = false;
        log(`Реальная торговля выключена: новых реальных входов не будет${liveOpenCount ? `; ${liveOpenCount} реальных позиций сопровождаются до закрытия` : ""}`, true);
      }
      writeJson(CFG, C);
      return json(res, 200, { ok: true, info: liveInfo() });
    }
    if (req.method === "POST" && req.url === "/api/reset"){
      if (Object.values(L.open).some(q => q.live)) return json(res, 400, { error: "есть открытые реальные позиции — сброс запрещён" });
      if (C.live) return json(res, 400, { error: "сначала выключи реальную торговлю" });
      L = freshLive(); saveLive(); log(`Новый счёт: ${fmt(S.wallet)} USDT`, true); setTimeout(tick, 500);
      return json(res, 200, { ok: true });
    }
    if (req.method === "POST" && req.url === "/settings"){
      const raw = new URLSearchParams(await body(req)).get("settings") || "";
      let parsed; try { parsed = JSON.parse(raw); } catch(e){ parsed = null; }
      const v = validSettings(parsed);
      if (typeof v === "string"){ res.writeHead(400, { "content-type": "text/plain; charset=utf-8" }); return res.end("Настройки не сохранены: " + v); }
      Object.assign(C, v); S = C; writeJson(CFG, C);
      log(`Новые настройки: ${STRAT_NAMES[S.strategy]} (${paramText(S)}), ${S.tf}, ${exitText(S)}`, true);
      res.writeHead(303, { location: "/" }); return res.end();
    }
    if (req.method === "POST" && req.url === "/reset"){
      if (C.live || Object.values(L.open).some(q => q.live)){ res.writeHead(400, { "content-type": "text/plain; charset=utf-8" }); return res.end("Сброс запрещён: включена реальная торговля или открыты реальные позиции"); }
      L = freshLive(); saveLive(); lastPrices = {}; log(`Новый счёт: ${fmt(S.wallet)} USDT`, true);
      res.writeHead(303, { location: "/" }); return res.end();
    }
    res.writeHead(404); res.end("Not found");
  } catch(e){ res.writeHead(500); res.end("Ошибка: " + e.message); }
});
server.listen(C.port, "0.0.0.0", () => console.log(`Status page on port ${C.port}`));

log(`Бот запущен на сервере: ${STRAT_NAMES[S.strategy]} (${paramText(S)}), ${S.tf}, ${exitText(S)}, пары ${S.pairs.join(", ")}, плечо ${S.lev}x`, true);
L.lastKey = null; // fresh report on start
tick();
setInterval(tick, 60000);
process.on("SIGTERM", () => { saveLive(); process.exit(0); });
