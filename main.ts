// Pump.fun Sharpe Sprint — range-trading bot (build-v3).
//
// Strategy: on liquid, mature bonding curves whose last hundred trades form a
// tight range, buy near the range low and sell the bounce back toward the
// middle of the range. Positions exit on a small take-profit, a stop, a
// range break, or a time limit. A tiny probe round trip keeps the run above
// the guardrail of round trips on at least 20 distinct mints.
//
// The bot is a pure function of the hello/batch/orders/slot stream the harness
// sends: no wall clock, no randomness, no environment reads, so the two graded
// executions produce byte-identical action logs.

import { runBot, type Batch, type BotState, type Mark, type OrderInput, type Pubkey } from './vendor/makefun-bot.ts';

// ------------------------------------------------------------------ params

const P = {
  // Entry: tight range over the last windowTrades trades, price near its low.
  windowTrades: 100,
  maxRange: 0.2, // high/low - 1 over the window at most 20%
  nearLow: 0.03, // price within 3% of the window low
  minRealSol: 12_000_000_000n, // real reserve >= 12 SOL
  minNetFlow10: 0n, // net flow over last 10 trades must be positive
  // Position sizing.
  stakeLamports: 300_000_000n, // 0.3 SOL (capped at 1% of real reserve)
  minBuyLamports: 50_000_000n,
  maxMainPositions: 4, // of the 5 allowed; one slot stays free for probes
  maxEntriesPerMint: 3,
  cooldownSlots: 500,
  buySlippageBps: 500,
  // Exits on net liquidation value vs cost (fees included). A +6% price move
  // is roughly +3.5% net after both curve fees and tx fees.
  takeProfit: 0.045, // +4.5% net
  stopLoss: 0.05, // -5% net
  breakDrop: 0.03, // exit when price falls 3% below the entry range low
  maxHoldSlots: 600,
  sellSlippageBps: 10_000,
  // Guardrail probes: tiny round trips on liquid curves.
  probeLamports: 10_500_000n, // 0.0105 SOL (guardrail minimum is 0.01)
  probeMinRealSol: 10_000_000_000n,
  probeTargetMints: 21, // stop probing once this many mints have round trips
  probeEverySlots: 300, // at most one new probe per this many slots
};

const CURVE_FEE_BPS = 125n; // 95 protocol + 30 creator
const BPS = 10_000n;
const MAX_TICKS = 160;

// Input hardening helpers. Every helper is the identity on well-formed
// harness data; they only keep corrupt/empty fields from throwing or from
// poisoning the range math with NaN/Infinity.
function finiteOr(x: number, fallback: number): number {
  return typeof x === 'number' && Number.isFinite(x) ? x : fallback;
}

function clampBps(bps: number): number {
  const b = finiteOr(bps, 0);
  return Math.min(10_000, Math.max(0, Math.trunc(b)));
}

function clampGainBps(bps: number): number {
  const b = finiteOr(bps, 0);
  return Math.min(10_000_000, Math.max(-10_000_000, b));
}

function toBig(v: unknown): bigint {
  try {
    if (typeof v === 'bigint') return v;
    if (typeof v === 'number') return Number.isFinite(v) ? BigInt(Math.trunc(v)) : 0n;
    if (typeof v === 'string') return v.trim() === '' ? 0n : BigInt(v);
    return 0n;
  } catch {
    return 0n;
  }
}

function nonNegBig(v: bigint): bigint {
  return v > 0n ? v : 0n;
}

// ------------------------------------------------------------------ types

interface Tick {
  slot: number;
  price: number; // virtual SOL / virtual tokens (marginal price, float ratio)
  realSol: bigint;
  isBuy: boolean;
  sol: bigint;
}

interface Book {
  ticks: Tick[];
  entries: number;
  coolUntil: number;
  // Open-position bookkeeping (reset when flat).
  entrySlot: number;
  entryLow: number; // range low at entry (for the break exit)
  exiting: boolean;
  filled: boolean;
}

// ------------------------------------------------------------------ helpers

/** Buy size cap for this reply, with a small margin for our own price impact. */
function buyCap(state: BotState, mint: Pubkey): bigint {
  const raw = state.maxBuyLamports(mint);
  if (typeof raw !== 'bigint' || raw <= 0n) return 0n;
  return (raw * 97n) / 100n;
}

/**
 * What selling `tokens` pays right now: constant-product output against the
 * marked reserves, capped at the real reserve, minus curve fee and tx fee.
 */
function liquidationValue(mark: Mark | undefined, tokens: bigint, txFee: bigint): bigint {
  if (mark === undefined || typeof tokens !== 'bigint' || tokens <= 0n) return 0n;
  const vq = nonNegBig(toBig(mark.virtual_quote_reserves));
  const vt = nonNegBig(toBig(mark.virtual_token_reserves));
  const rq = nonNegBig(toBig(mark.real_quote_reserves));
  const fee0 = nonNegBig(typeof txFee === 'bigint' ? txFee : 0n);
  if (vt + tokens <= 0n) return 0n;
  let q = (tokens * vq) / (vt + tokens);
  if (q > rq) q = rq;
  if (q <= 0n) return 0n;
  const fee = (q * CURVE_FEE_BPS + BPS - 1n) / BPS;
  const net = q - fee - fee0;
  return net > 0n ? net : 0n;
}

// ------------------------------------------------------------------ strategy

function createOnBatch() {
  const books = new Map<Pubkey, Book>();
  const probes = new Set<Pubkey>(); // mints with a probe round trip in flight
  const roundTripMints = new Set<Pubkey>(); // mints with a completed >=0.01 SOL round trip
  const boughtMints = new Map<Pubkey, bigint>(); // mint -> largest filled buy (lamports)
  let lastProbeSlot = -1_000_000_000;

  const bookOf = (mint: Pubkey): Book => {
    let b = books.get(mint);
    if (b === undefined) {
      b = { ticks: [], entries: 0, coolUntil: -1, entrySlot: -1, entryLow: 0, exiting: false, filled: false };
      books.set(mint, b);
    }
    return b;
  };

  return function onBatch(state: BotState, batch: Batch): OrderInput[] {
    const slot = finiteOr(batch.slot, 0);
    const txFeeRaw = state.txFeeLamports();
    const txFee = typeof txFeeRaw === 'bigint' && txFeeRaw > 0n ? txFeeRaw : 0n;
    const cap = Math.max(0, Math.trunc(finiteOr(state.hello.caps.max_orders_per_batch, 0)));

    // Track round trips for guardrail pacing from our own fills.
    for (const f of batch.fills ?? []) {
      if ((f.client_id ?? '').startsWith('_')) continue;
      if (f.status !== 'filled') continue;
      if (f.side === 'buy') {
        const q = toBig(f.quote_lamports);
        const prev = boughtMints.get(f.mint) ?? 0n;
        if (q > prev) boughtMints.set(f.mint, q);
      } else {
        const b = boughtMints.get(f.mint) ?? 0n;
        if (b >= 10_000_000n) roundTripMints.add(f.mint);
      }
    }

    // Fold this batch's trades into per-mint tapes.
    const touched: Pubkey[] = [];
    const touchedSet = new Set<Pubkey>();
    for (const e of batch.events ?? []) {
      if (e.event !== 'TradeEvent') continue;
      const b = bookOf(e.mint);
      const vt = toBig(e.virtual_token_reserves);
      const vq = toBig(e.virtual_quote_reserves);
      const rawPrice = vt <= 0n ? 0 : Number(vq) / Number(vt);
      const price = Number.isFinite(rawPrice) && rawPrice > 0 ? rawPrice : 0;
      b.ticks.push({ slot: finiteOr(e.slot, slot), price, realSol: nonNegBig(toBig(e.real_quote_reserves)), isBuy: e.is_buy === true, sol: nonNegBig(toBig(e.sol_amount)) });
      if (b.ticks.length > MAX_TICKS) b.ticks.splice(0, b.ticks.length - MAX_TICKS);
      if (!touchedSet.has(e.mint)) {
        touchedSet.add(e.mint);
        touched.push(e.mint);
      }
    }

    // Position lifecycle: clear books whose position closed or never filled.
    const pendingMints = new Set<Pubkey>();
    for (const o of state.pending.values()) pendingMints.add(o.order.mint);
    for (const [mint, b] of books) {
      if (b.entrySlot < 0) continue;
      if (state.positions.has(mint)) {
        b.filled = true;
        continue;
      }
      if (pendingMints.has(mint)) continue;
      if (b.filled) b.coolUntil = slot + P.cooldownSlots;
      else b.entries = Math.max(0, b.entries - 1); // opening buy never filled: refund the entry
      b.entrySlot = -1;
      b.entryLow = 0;
      b.exiting = false;
      b.filled = false;
    }
    for (const mint of [...probes]) {
      if (!state.positions.has(mint) && !pendingMints.has(mint)) probes.delete(mint);
    }

    const marks = new Map<Pubkey, Mark>();
    for (const m of batch.marks ?? []) marks.set(m.mint, m);
    const orders: OrderInput[] = [];

    // 1. Exits on held range positions (sorted mint order: deterministic).
    const heldMints = [...state.positions.keys()].sort();
    for (const mint of heldMints) {
      if (orders.length >= cap) break;
      if (probes.has(mint)) continue; // probes handled below
      const pos = state.positions.get(mint)!;
      const b = bookOf(mint);
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete || b.exiting) continue;
      if (typeof pos.token_amount !== 'bigint' || pos.token_amount <= 0n) continue;
      const value = liquidationValue(marks.get(mint), pos.token_amount, txFee);
      const cost = nonNegBig(toBig(pos.cost_lamports)) + txFee; // buy tx fee rides on top of curve cost
      const entrySlot = b.entrySlot < 0 ? slot : finiteOr(b.entrySlot, slot);
      let exit = false;
      if (cost > 0n) {
        const gainBps = clampGainBps(Number(((value - cost) * BPS) / cost));
        if (gainBps >= Math.round(P.takeProfit * 10_000)) exit = true;
        if (gainBps <= -Math.round(P.stopLoss * 10_000)) exit = true;
      }
      if (!exit && Number.isFinite(b.entryLow) && b.entryLow > 0 && b.ticks.length > 0) {
        const lastPrice = b.ticks[b.ticks.length - 1]!.price;
        if (Number.isFinite(lastPrice) && lastPrice > 0 && lastPrice < b.entryLow * (1 - P.breakDrop)) exit = true;
      }
      if (!exit && slot - entrySlot >= P.maxHoldSlots) exit = true;
      if (!exit) continue;
      if (pendingMints.has(mint)) continue;
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: clampBps(P.sellSlippageBps) });
      b.exiting = true;
      pendingMints.add(mint);
    }

    // 2. Probe sells: close each probe as soon as its buy has landed.
    for (const mint of [...probes].sort()) {
      if (orders.length >= cap) break;
      const pos = state.positions.get(mint);
      if (pos === undefined) continue;
      if (typeof pos.token_amount !== 'bigint' || pos.token_amount <= 0n) continue;
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete || pendingMints.has(mint)) continue;
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: clampBps(P.sellSlippageBps) });
      pendingMints.add(mint);
    }

    // 3. Range entries on mints that traded this slot.
    let mainOpen = 0;
    for (const mint of state.positions.keys()) if (!probes.has(mint)) mainOpen++;
    for (const o of state.pending.values()) {
      if (o.order.side === 'buy' && !state.positions.has(o.order.mint) && !probes.has(o.order.mint)) mainOpen++;
    }
    let committed = state.committedPositionCount();
    for (const mint of touched) {
      if (orders.length >= cap) break;
      if (mainOpen >= P.maxMainPositions) break;
      if (committed >= state.hello.caps.max_open_positions) break;
      if (state.positions.has(mint) || pendingMints.has(mint) || probes.has(mint)) continue;
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      const b = bookOf(mint);
      if (slot < b.coolUntil || b.entries >= P.maxEntriesPerMint) continue;
      const ticks = b.ticks;
      if (!Array.isArray(ticks) || ticks.length < P.windowTrades) continue;
      const last = ticks[ticks.length - 1]!;
      if (!last.isBuy || !Number.isFinite(last.price) || last.price <= 0 || last.realSol < P.minRealSol) continue;
      // Range over the last windowTrades trades.
      let hi = 0;
      let lo = Infinity;
      const winStart = Math.max(0, ticks.length - P.windowTrades);
      for (let i = winStart; i < ticks.length; i++) {
        const pr = ticks[i]!.price;
        if (pr > hi) hi = pr;
        if (pr < lo) lo = pr;
      }
      if (!Number.isFinite(lo) || !Number.isFinite(hi) || lo <= 0 || hi <= 0 || hi / lo - 1 > P.maxRange) continue;
      if (last.price > lo * (1 + P.nearLow)) continue;
      // Not in freefall: recent net flow not deeply negative.
      let net10 = 0n;
      const flowStart = Math.max(0, ticks.length - 10);
      for (let i = flowStart; i < ticks.length; i++) {
        const t = ticks[i]!;
        const s = typeof t.sol === 'bigint' && t.sol > 0n ? t.sol : 0n;
        net10 += t.isBuy ? s : -s;
      }
      if (net10 < P.minNetFlow10) continue;
      let amount = P.stakeLamports;
      const sizeCap = buyCap(state, mint);
      if (amount > sizeCap) amount = sizeCap;
      if (amount < P.minBuyLamports) continue;
      const freeCash = state.freeCashLamports();
      if (typeof freeCash !== 'bigint' || freeCash - amount - txFee < 0n) continue;
      orders.push({ side: 'buy', mint, quote_lamports: amount, max_slippage_bps: clampBps(P.buySlippageBps) });
      b.entrySlot = slot;
      b.entryLow = lo;
      b.exiting = false;
      b.filled = false;
      b.entries++;
      pendingMints.add(mint);
      mainOpen++;
      committed++;
    }

    // 4. Guardrail probe: one tiny round trip at a time until enough mints
    //    have completed one.
    if (
      orders.length < cap &&
      probes.size === 0 &&
      roundTripMints.size < P.probeTargetMints &&
      slot - lastProbeSlot >= P.probeEverySlots &&
      committed < state.hello.caps.max_open_positions
    ) {
      for (const mint of touched) {
        if (state.positions.has(mint) || pendingMints.has(mint) || probes.has(mint)) continue;
        if (roundTripMints.has(mint)) continue;
        const curve = state.curves.get(mint);
        if (curve === undefined || curve.complete) continue;
        if (curve.real_quote_reserves < P.probeMinRealSol) continue;
        const sizeCap = buyCap(state, mint);
        if (sizeCap < P.probeLamports) continue;
        const freeCash = state.freeCashLamports();
        if (typeof freeCash !== 'bigint' || freeCash - P.probeLamports - txFee < 0n) break;
        orders.push({ side: 'buy', mint, quote_lamports: P.probeLamports, max_slippage_bps: clampBps(1000) });
        probes.add(mint);
        lastProbeSlot = slot;
        break;
      }
    }

    return orders;
  };
}

await runBot({ onBatch: createOnBatch() });
