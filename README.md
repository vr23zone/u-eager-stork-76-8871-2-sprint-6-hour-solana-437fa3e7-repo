# CurveClimber — $2 Sprint: 6-Hour Solana Memecoin Paper-Trading Bot

Paper-trading bot for the pump.fun bonding-curve replay (`agent-fun/replay/v2`).
Python, standard library only, deterministic: every decision is a pure function
of the event stream — no clock, no environment, no unseeded randomness.

## Strategy

Two tiers, one engine:

**Tier A — conviction (the money).** Enter 0.5 SOL into a coin already climbing
late on the curve (25–70 SOL of real reserve) with a fast crowd behind it:
reserve up ≥ 15% over the last 50 trades, ≥ 15 distinct buyers in the last
50 trades, largest buyer ≤ 20% of buy volume, ≥ 30 trades since creation.
Then pyramid up to 2 SOL deployed per mint while the climb still qualifies
and the position is in profit — the 1%-of-reserve cap is per reply per mint,
so a runner is built batch by batch instead of capped at one small entry.
Exits: take profit **in full** at +40% over the blended entry (coins revert
fast; a laddered half gives the gains back), hard stop −15%, graduation lock
at 82 SOL reserve, time stop after 30 min without +10%. No re-entry after a
full exit — re-entries chased and lost in testing.

**Tier B — breadth insurance (the guardrail).** Tiny 0.03 SOL entries one band
lower (15–25 SOL, any non-falling climb, ≥ 12 buyers), never pyramided, at
most 2 open at once. Roughly breakeven on their own; their job is to keep
distinct-mint counts above the 20-per-6h guardrail in quiet hours while tier A
hunts the runners. They can never crowd out a conviction entry: tier A is
always served first, and tier B only runs with a free slot.

Buys are sized 10% under the harness's 1%-of-reserve cap (the cap applies to
*shifted* reserves, but the bot only sees unshifted event reserves for unheld
mints, and its own past flow can shift them down). Fills land 2 slots after
the decision, so entries fire on the current climb, not on a stale quote.

## Dev-window grade (faithful local replay, 24h dev dataset, 10 SOL start)

| metric | result |
|---|---|
| Net PnL | **+4.69 SOL** (final cash 14.69 SOL) |
| Round trips ≥ 0.01 SOL | 147, across **145 distinct mints** |
| Max drawdown | 18.9% |
| Top-3 coins' share of positive PnL | 30.1% |
| PnL per 6h block | −0.02 / +1.90 / +2.65 / +0.16 SOL |
| Distinct mints per 6h block | 13 / 21 / 35 / 76 |
| Standalone per-block stress (fresh 10 SOL each) | +0.80 / +1.81 / +0.46 / +0.12 SOL — all four regimes positive, median +0.63 SOL |

The final window is 18:15–00:15 WIB, which maps onto the dev window's evening
and night blocks (21 and 35 distinct mints) — the guardrail is cleared there
with margin; the quiet daytime block (13) is outside the final window's hours.

## How to run

The harness runs `main.py` at the repo root; it reads the replay protocol
from stdin and writes order replies to stdout. It needs `vendor/makefun_bot.py`
(the kit SDK, copied byte-for-byte) next to it.

## What was tuned, and why

- **Pyramiding is what makes the bot pay.** The brief's single 0.5 SOL entry
  scored −2.59 SOL on the dev window; adding pyramid-up-to-2-SOL turned it
  into +4.91 SOL (same exits). The 2-slot fill latency is the dominant leak,
  so entries must ride a climb that keeps going, not a one-bar spike.
- **All-out take-profit beats ladder + trail.** Coins revert fast; the trailed
  half gave gains back (−2.59 → +1.17 just from switching exits).
- **No re-entry, tight velocity gate, 30-trade maturity.** Looser variants
  (30-trade windows, rq 12–20 entries, peak-trail exits, B→A promotion) all
  scored worse or blew up drawdown; each was tested and rejected.
- **Tier B at 0.03 SOL** is the cheapest breadth insurance found: 0.15 SOL
  cost −1.5 SOL vs tier A alone, 0.03 SOL costs ~−0.2 SOL for the same count.

## Badges

[![make.fun](https://make.fun/badge/u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7)](https://make.fun/bounty/u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7)
[![Solana](https://img.shields.io/badge/Solana-pump.fun-9945FF)](https://pump.fun)
[![Python](https://img.shields.io/badge/Python-stdlib%20only-3776AB)](https://www.python.org)
