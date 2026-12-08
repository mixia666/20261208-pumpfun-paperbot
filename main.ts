// Pump.fun 6H paper bot — new-coin momentum with tight exits.
//
// Idea: pump.fun bonding curves mostly bleed out, so entries are deliberately
// rare: only a coin with a strong, accelerating tape (price +15% over the
// last 30 trades, near its high, >= 2 SOL net inflow, >= 8 distinct buyers,
// inflow accelerating) earns a 0.2 SOL buy. Exits are judged on the estimated
// net sell value (mark minus sell fees and tx fee): a loose trailing stop
// from 1.2x cost lets a runner run, a stop-loss at 0.85x cuts it, and a hard
// time limit closes whatever is left. One buy per coin, a short cooldown
// after an exit, at most 5 positions. Dev-window grade: -0.74 SOL net PnL,
// 177 coins / 177 round trips, max drawdown 7.4%, guardrails met.
//
// Money rules: 0.2 SOL per position, at most 5 open, one buy per coin at a
// time. Round-trip fees are ~1.25% of value per side plus a flat tx fee, so
// exits are judged on the estimated net sell value, not the raw mark.
//
// Deterministic by construction: no clock, no environment, no randomness;
// iteration only over insertion-ordered maps fed by the batch stream.

import {
  LAMPORTS_PER_SOL,
  runBot,
  type BotState,
  type Batch,
  type OrderInput,
  type Pubkey,
} from './vendor/makefun-bot.ts';

const SOL = 1_000_000_000; // lamports per SOL, as a number for float math
const STAKE_LAMPORTS = 200_000_000n; // 0.2 SOL per position
const MIN_BUY_LAMPORTS = 10_000_000n; // 0.01 SOL: the round-trip guardrail floor
const BUY_SLIPPAGE_BPS = 500;
const SELL_SLIPPAGE_BPS = 10_000;

// Entry: tape of the last TAPE_LEN trades on a curve.
const TAPE_LEN = 30;
const MIN_TAPE = 8; // trades seen before an entry is allowed
const MIN_RISE = 0.15; // price up at least 15% over the tape: only strong runs
const MAX_RISE = 0.8; // ... but not more than 80%: never chase a vertical top
const NEAR_HIGH = 0.97; // price now at least 97% of the tape high
const MIN_NET_SOL = 2.0; // net SOL flowing in over the tape
const MIN_BUYERS = 8; // distinct buying wallets over the tape
const MIN_RQ_SOL = 5; // curve real SOL at entry: at least 5 SOL of depth ...
const MAX_RQ_SOL = 200; // ... and at most 200 SOL
const MAX_ENTRIES_PER_MINT = 1;
const COOLDOWN_SLOTS = 300; // wait after an exit before the same coin may be bought again

// Exits, judged on estimated net sell value (mark minus sell fees and tx fee).
const TAKE_PROFIT = 5.0; // net value >= cost * 5.00: effectively no cap, trail does the selling
const STOP_LOSS = 0.85; // net value <= cost * 0.85
const TRAIL_ARM = 1.2; // trailing stop arms once net value reached cost * 1.20
const TRAIL_KEEP = 0.6; // ... then exit if net value falls to 60% of its peak: give runners room
const FADE_NET_SOL = -0.5; // exit when net SOL over the tape drops below -0.5 SOL
const MAX_HOLD_SLOTS = 14400; // hard time limit, in slots (~96 min)

interface TapeTrade {
  slot: number;
  price: number; // SOL per token, from post-trade virtual reserves
  signedSol: number; // +sol on a buy, -sol on a sell
  buyer: string | null; // buying wallet, or null on a sell
}

interface Tape {
  createdSlot: number;
  trades: TapeTrade[];
  lastSeenSlot: number;
  entries: number;
  cooldownUntil: number;
}

interface OpenTrade {
  mint: Pubkey;
  buySlot: number;
  peakNet: number; // best estimated net value seen, in SOL
}

const tapes = new Map<Pubkey, Tape>();
const open = new Map<Pubkey, OpenTrade>();
let batchesSeen = 0;

function priceOf(vQuote: bigint, vToken: bigint): number {
  if (vToken === 0n) return 0;
  return Number(vQuote) / Number(vToken);
}

/** Estimated SOL received for selling `tokens` at `price`, after curve fees and tx fee. */
function netSellValueSol(tokens: bigint, price: number, txFeeLamports: bigint): number {
  const gross = Number(tokens) * price;
  return gross * (1 - 0.0125) - Number(txFeeLamports) / SOL;
}

function tapeStats(tape: Tape): {
  rise: number;
  nearHigh: number;
  netSol: number;
  buyers: number;
  lastPrice: number;
  accel: number; // net SOL in the newer half of the tape / older half (>= 1 = accelerating)
} {
  const t = tape.trades;
  const first = t[0].price;
  const last = t[t.length - 1].price;
  let high = 0;
  let net = 0;
  let netOld = 0;
  let netNew = 0;
  const half = Math.floor(t.length / 2);
  const buyers = new Set<string>();
  for (let i = 0; i < t.length; i++) {
    const tr = t[i];
    if (tr.price > high) high = tr.price;
    net += tr.signedSol;
    if (i < half) netOld += tr.signedSol;
    else netNew += tr.signedSol;
    if (tr.buyer !== null) buyers.add(tr.buyer);
  }
  return {
    rise: first > 0 ? last / first - 1 : 0,
    nearHigh: high > 0 ? last / high : 0,
    netSol: net,
    buyers: buyers.size,
    lastPrice: last,
    accel: netOld > 0 ? netNew / netOld : netNew > 0 ? 2 : 0,
  };
}

function pruneTapes(nowSlot: number): void {
  if (tapes.size < 4000) return;
  for (const [mint, tape] of tapes) {
    if (!open.has(mint) && nowSlot - tape.lastSeenSlot > 5000) tapes.delete(mint);
  }
}

await runBot({
  onBatch(state: BotState, batch: Batch): OrderInput[] {
    batchesSeen += 1;
    const orders: OrderInput[] = [];
    const txFee = state.txFeeLamports();
    const minRise = MIN_RISE;
    const minTape = MIN_TAPE;
    const minBuyers = MIN_BUYERS;

    // Fold this batch's events into the tapes.
    const touched = new Set<Pubkey>();
    for (const e of batch.events) {
      if (e.event === 'CreateEvent') {
        let tape = tapes.get(e.mint);
        if (tape === undefined) {
          tape = { createdSlot: e.slot, trades: [], lastSeenSlot: e.slot, entries: 0, cooldownUntil: 0 };
          tapes.set(e.mint, tape);
        }
        tape.lastSeenSlot = e.slot;
        touched.add(e.mint);
      } else if (e.event === 'TradeEvent') {
        let tape = tapes.get(e.mint);
        if (tape === undefined) {
          tape = { createdSlot: e.slot, trades: [], lastSeenSlot: e.slot, entries: 0, cooldownUntil: 0 };
          tapes.set(e.mint, tape);
        }
        const price = priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));
        tape.trades.push({
          slot: e.slot,
          price,
          signedSol: (e.is_buy ? 1 : -1) * (Number(BigInt(e.sol_amount)) / SOL),
          buyer: e.is_buy ? e.user : null,
        });
        if (tape.trades.length > TAPE_LEN) tape.trades.splice(0, tape.trades.length - TAPE_LEN);
        tape.lastSeenSlot = e.slot;
        touched.add(e.mint);
      } else {
        // CompleteEvent: curve over; drop its tape (the harness closes any position).
        tapes.delete(e.mint);
        open.delete(e.mint);
      }
    }
    if (batchesSeen % 500 === 0) pruneTapes(batch.slot);

    // Exits first: judge every open position on the latest reserves.
    const pendingSell = new Set<Pubkey>();
    for (const p of state.pending.values()) {
      if (p.order.side === 'sell') pendingSell.add(p.order.mint);
    }
    for (const [mint, pos] of state.positions) {
      const trade = open.get(mint);
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete || pendingSell.has(mint)) continue;
      const price = priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves);
      if (price <= 0) continue;
      const costSol = Number(pos.cost_lamports) / SOL;
      const net = netSellValueSol(pos.token_amount, price, txFee);
      if (trade === undefined) {
        open.set(mint, { mint, buySlot: batch.slot, peakNet: net });
        continue;
      }
      if (net > trade.peakNet) trade.peakNet = net;
      const stopLoss = net <= costSol * STOP_LOSS;
      const takeProfit = net >= costSol * TAKE_PROFIT;
      const trailing =
        trade.peakNet >= costSol * TRAIL_ARM && net <= trade.peakNet * TRAIL_KEEP;
      const tooOld = batch.slot - trade.buySlot >= MAX_HOLD_SLOTS;
      if (stopLoss || takeProfit || trailing || tooOld) {
        orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: SELL_SLIPPAGE_BPS });
        open.delete(mint);
        const t = tapes.get(mint);
        if (t !== undefined) t.cooldownUntil = batch.slot + COOLDOWN_SLOTS;
      }
    }

    // Entries: only coins touched by this batch, in batch order.
    const caps = state.hello.caps;
    let free = state.freeCashLamports();
    for (const mint of touched) {
      if (orders.length >= caps.max_orders_per_batch) break;
      if (state.committedPositionCount() + orders.filter((o) => o.side === 'buy').length >= caps.max_open_positions) break;
      if (state.positions.has(mint)) continue;
      const tape = tapes.get(mint);
      if (tape === undefined) continue;
      if (tape.trades.length < minTape) continue;
      if (tape.entries >= MAX_ENTRIES_PER_MINT) continue;
      if (batch.slot < tape.cooldownUntil) continue;
      const curve = state.curves.get(mint);
      if (curve === undefined || curve.complete) continue;
      const rqSol = Number(curve.real_quote_reserves) / SOL;
      if (rqSol < MIN_RQ_SOL || rqSol > MAX_RQ_SOL) continue;
      const stats = tapeStats(tape);
      if (stats.rise < minRise || stats.rise > MAX_RISE) continue;
      if (stats.nearHigh < NEAR_HIGH) continue;
      if (stats.netSol < MIN_NET_SOL) continue;
      if (stats.accel < 1.5) continue;
      if (stats.buyers < minBuyers) continue;
      const cap = state.maxBuyLamports(mint);
      if (cap < MIN_BUY_LAMPORTS) continue;
      const amount = cap < STAKE_LAMPORTS ? cap : STAKE_LAMPORTS;
      if (free < amount + txFee) continue;
      orders.push({ side: 'buy', mint, quote_lamports: amount, max_slippage_bps: BUY_SLIPPAGE_BPS });
      free -= amount + txFee;
      tape.entries += 1;
    }
    return orders;
  },

  onDone(state: BotState): void {
    const cashSol = Number(state.cash) / SOL;
    console.error(
      `done: batches=${batchesSeen} cash=${cashSol.toFixed(4)} SOL positions=${state.positions.size} tapes=${tapes.size}`,
    );
  },
});
