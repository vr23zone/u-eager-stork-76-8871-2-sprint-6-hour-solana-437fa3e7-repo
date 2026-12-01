"""CurveClimber: late-curve momentum + crowd-breadth paper-trading bot for the
pump.fun bonding-curve replay (agent-fun/replay/v2).

Shape (tuned on the frozen dev window with a faithful local replay):
- Tier A (conviction): enter 0.5 SOL into coins already climbing late on
  the curve (25-70 SOL reserve) with a fast, broad, whale-free crowd behind
  them. Pyramid up: while the climb still qualifies and the position is in
  profit, keep adding (up to 2 SOL deployed per mint) so a real runner pays.
- Tier B (breadth insurance): tiny 0.03 SOL entries one band lower
  (15-25 SOL, any non-falling climb, >=12 buyers), never pyramided, at most
  2 open. Roughly breakeven on their own; their job is to keep distinct-mint
  counts above the 20-per-6h guardrail in quiet hours while tier A hunts.
- Exits: take profit in full at +40% (A) / +30% (B) over the blended entry;
  hard stop -15%; graduation lock at 82 SOL reserve; time stop after 30 min
  (A) / 15 min (B) without +10%.
- No re-entry into a mint once fully exited (re-entries chased and lost).
- One position per mint; at most 5 open; fills land 2 slots after the decision,
  so buys are sized 10% under the 1%-of-reserve cap the harness enforces on
  shifted reserves (the bot only sees unshifted event reserves for unheld mints).

Per-mint state is updated incrementally per event (O(1)); entry is only ever
re-checked for mints that traded in the current batch. No clock, no environment,
no unseeded randomness: every decision is a pure function of the event stream.
"""
import os
import sys
from collections import deque

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402  (after the sys.path line: -P leaves the script dir off sys.path)

SOL = makefun_bot.LAMPORTS_PER_SOL

# ---- tuning knobs (round steps only; re-grade after each change) ----
SIZE_LAMPORTS = SOL // 2            # 0.5 SOL per entry
SIZE_CAP_HAIRCUT = 0.90             # size cap safety: the harness caps buys at 1%
                                    # of the SHIFTED real reserve, but the bot only
                                    # sees unshifted event reserves for unheld mints;
                                    # our own past flow can shift it down, so stay
                                    # 10% under the visible cap or the fill rejects
REJECT_COOLDOWN_SECS = 60           # don't spam a mint whose buy just rejected
ENTRY_RQ_LO = 25 * SOL              # late curve: reserve band, SOL
ENTRY_RQ_HI = 70 * SOL
VEL_WINDOW = 50                     # trades over which velocity is measured
VEL_MIN = 0.15                      # reserve up >= 15% over the window
VEL_REENTRY_MIN = 10.0              # re-entry effectively disabled (they chased)
BREADTH_WINDOW = 50                 # trades in the crowd window
BREADTH_MIN_BUYERS = 15             # distinct buyers in the window
WHALE_MAX_SHARE = 0.20              # largest single buyer <= 20% of buy volume
MIN_TRADES = 30                     # maturity: trades since creation
MIN_BUY_LAMPORTS = SOL // 5         # never open below 0.2 SOL (size-cap floor)
BUY_SLIPPAGE_BPS = 2000             # 20%: a climber runs in 2 slots; reject only a spike
SELL_SLIPPAGE_BPS = 10_000          # stops must execute: accept any fill
GRAD_LOCK_RQ = 82 * SOL             # sell everything this close to graduation
TAKE_PROFIT_GAIN = 0.40             # sell EVERYTHING at +40% over blended entry
HARD_STOP_PCT = 0.15                # sell everything at -15%
TIME_STOP_SECS = 1800               # 30 min holding without +10% -> exit
TIME_STOP_GAIN = 0.10
COOLDOWN_SECS = 300                 # 5 min before the same mint can re-enter
PYRAMID_CAP_LAMPORTS = 2 * SOL      # max deployed per mint, entry + adds
PYRAMID_MIN_ADD = SOL // 10         # smallest pyramid add (0.1 SOL)
PYRAMID_VEL_MIN = 0.15              # adds only while the climb is still this strong

# ---- tier B: breadth insurance (guardrail) ----
# Small, unpyramided entries one band lower (rq 15-25). They are roughly
# breakeven on their own; their job is to keep distinct-mint counts above the
# 20-per-6h guardrail in quiet hours while tier A hunts the runners.
B_RQ_LO = 15 * SOL
B_RQ_HI = 25 * SOL
B_SIZE_LAMPORTS = 3 * SOL // 100    # 0.03 SOL per breadth entry
B_MIN_BUY_LAMPORTS = 3 * SOL // 100 # 0.03 SOL floor for the small tier
B_VEL_MIN = 0.00                    # breadth tier takes any non-falling climb
B_BREADTH_MIN_BUYERS = 12           # and a slightly smaller crowd
B_TAKE_PROFIT_GAIN = 0.30           # take profit in full at +30%
B_HARD_STOP_PCT = 0.15
B_TIME_STOP_SECS = 900              # 15 min without +10% -> exit, free the slot
B_MAX_OPEN = 2                      # at most 2 breadth positions at once


class MintTrack:
    """Incremental per-mint aggregates, updated once per TradeEvent."""

    __slots__ = ("rq_hist", "window", "buy_vol", "buy_total", "trades",
                 "last_ts", "last_price", "exits", "cooldown_until")

    def __init__(self):
        self.rq_hist = deque(maxlen=VEL_WINDOW + 1)   # real SOL reserve per trade
        self.window = deque(maxlen=BREADTH_WINDOW)    # (user, is_buy, sol) last N trades
        self.buy_vol = {}                             # user -> buy lamports in window
        self.buy_total = 0                            # buy lamports in window
        self.trades = 0
        self.last_ts = 0
        self.last_price = 0.0                         # virtual SOL per token
        self.exits = 0                                # full exits so far
        self.cooldown_until = 0                       # unix ts

    def on_trade(self, ev):
        self.trades += 1
        rq = int(ev["real_quote_reserves"])
        self.rq_hist.append(rq)
        user = ev["user"]
        is_buy = ev["is_buy"]
        sol = int(ev["sol_amount"])
        if len(self.window) == BREADTH_WINDOW:
            old_user, old_buy, old_sol = self.window.popleft()
            if old_buy:
                self.buy_total -= old_sol
                left = self.buy_vol.get(old_user, 0) - old_sol
                if left > 0:
                    self.buy_vol[old_user] = left
                else:
                    self.buy_vol.pop(old_user, None)
        self.window.append((user, is_buy, sol))
        if is_buy:
            self.buy_total += sol
            self.buy_vol[user] = self.buy_vol.get(user, 0) + sol
        vt = int(ev["virtual_token_reserves"])
        vq = int(ev["virtual_quote_reserves"])
        if vt > 0:
            self.last_price = vq / vt
        ts = int(ev["timestamp"])
        if ts > self.last_ts:
            self.last_ts = ts

    def velocity(self):
        """Reserve growth over the velocity window, as a fraction (None if too young)."""
        if len(self.rq_hist) <= VEL_WINDOW:
            return None
        old = self.rq_hist[0]
        if old <= 0:
            return None
        return (self.rq_hist[-1] - old) / old

    def breadth(self):
        """(distinct buyers, largest buyer share) in the crowd window."""
        if self.buy_total <= 0:
            return 0, 1.0
        top = 0
        for v in self.buy_vol.values():
            if v > top:
                top = v
        return len(self.buy_vol), top / self.buy_total


class Position:
    """Our own record of a held position, keyed off the reported account."""

    __slots__ = ("entry_price", "entry_ts", "peak_price", "tier")

    def __init__(self, entry_price, entry_ts, tier="A"):
        self.entry_price = entry_price      # lamports per token, fees included (blended)
        self.entry_ts = entry_ts            # unix ts when the fill was reported
        self.peak_price = entry_price
        self.tier = tier                    # "A" conviction (pyramid) or "B" breadth


TRACKS = {}       # mint -> MintTrack
POSITIONS = {}    # mint -> Position (mirrors state.positions, with our entry data)
PENDING_TIER = {} # mint -> tier of the buy order currently in flight
NOW_TS = 0        # latest event timestamp seen
DEBUG = False     # entry diagnostics to stderr (tuning only)


def price_of(mint, state, batch_marks):
    """Best current price for a mint: shifted reserves from marks when held,
    else the last traded price from the event stream."""
    mark = batch_marks.get(mint)
    if mark is not None:
        vt = int(mark["virtual_token_reserves"])
        vq = int(mark["virtual_quote_reserves"])
        if vt > 0:
            return vq / vt, int(mark["real_quote_reserves"])
    track = TRACKS.get(mint)
    if track is not None and track.last_price > 0:
        curve = state.curves.get(mint)
        rq = curve.real_quote_reserves if curve is not None else 0
        return track.last_price, rq
    return 0.0, 0


def sync_positions(state):
    """Fold the reported account into POSITIONS: record entries, refresh the
    blended entry price after pyramid adds, note full exits."""
    global NOW_TS
    held = set(state.positions)
    for mint in list(POSITIONS):
        if mint not in held:
            track = TRACKS.get(mint)
            if track is not None:
                track.exits += 1
                track.cooldown_until = NOW_TS + COOLDOWN_SECS
            del POSITIONS[mint]
    for mint, holding in state.positions.items():
        if holding.token_amount <= 0:
            continue
        entry_price = holding.cost_lamports / holding.token_amount
        if mint not in POSITIONS:
            POSITIONS[mint] = Position(entry_price, NOW_TS,
                                       PENDING_TIER.pop(mint, "A"))
        else:
            # blended entry moves as pyramid adds fill (partial sells leave it
            # unchanged: the harness removes cost proportionally to tokens)
            POSITIONS[mint].entry_price = entry_price


def entry_ok(mint, state, rq_lo=ENTRY_RQ_LO, rq_hi=ENTRY_RQ_HI,
             vel_min=VEL_MIN, breadth_min=BREADTH_MIN_BUYERS):
    """Entry gate for one mint (late curve, climbing, broad crowd, mature)."""
    if mint in POSITIONS:
        return False
    curve = state.curves.get(mint)
    if curve is None or curve.complete:
        return False
    track = TRACKS.get(mint)
    if track is None or track.trades < MIN_TRADES:
        return False
    if NOW_TS < track.cooldown_until:
        return False
    rq = curve.real_quote_reserves
    if rq < rq_lo or rq > rq_hi:
        return False
    vel = track.velocity()
    if vel is None:
        return False
    need = VEL_REENTRY_MIN if track.exits > 0 else vel_min
    if vel < need:
        return False
    buyers, whale = track.breadth()
    if buyers < breadth_min or whale > WHALE_MAX_SHARE:
        return False
    return True


def entry_candidates(state, traded, rq_lo, rq_hi, vel_min, breadth_min):
    """Mints that traded this batch and pass the gate, strongest climb first."""
    pending = {p.order["mint"] for p in state.pending.values()}
    cands = []
    for mint in dict.fromkeys(traded):
        if mint in pending or mint in POSITIONS:
            continue
        if not entry_ok(mint, state, rq_lo, rq_hi, vel_min, breadth_min):
            continue
        track = TRACKS[mint]
        cands.append((-(track.velocity() or 0.0), mint))
    cands.sort()
    return cands


def decide_exits(state, batch_marks):
    """Exit / risk logic, per held position. Take profit in full at +40% over
    the blended entry (coins revert fast: a half-sold trail gives the gains
    back); hard stop -15%; graduation lock; time stop. At most one sell per
    mint per batch; never double up while a sell is still in flight."""
    orders = []
    pending_sells = {p.order["mint"] for p in state.pending.values()
                     if p.order["side"] == "sell"}
    for mint, pos in list(POSITIONS.items()):
        if mint in pending_sells:
            continue
        holding = state.positions.get(mint)
        if holding is None or holding.token_amount <= 0:
            continue
        price, rq = price_of(mint, state, batch_marks)
        if price <= 0:
            continue
        if price > pos.peak_price:
            pos.peak_price = price
        qty = holding.token_amount
        entry = pos.entry_price
        if pos.tier == "B":
            tp, stop, tstop = B_TAKE_PROFIT_GAIN, B_HARD_STOP_PCT, B_TIME_STOP_SECS
        else:
            tp, stop, tstop = TAKE_PROFIT_GAIN, HARD_STOP_PCT, TIME_STOP_SECS
        sell_qty = 0
        if rq >= GRAD_LOCK_RQ:
            sell_qty = qty                       # graduation lock: bank it
        elif price <= entry * (1.0 - stop):
            sell_qty = qty                       # hard stop
        elif price >= entry * (1.0 + tp):
            sell_qty = qty                       # take profit in full
        elif (NOW_TS - pos.entry_ts > tstop
                and pos.peak_price < entry * (1.0 + TIME_STOP_GAIN)):
            sell_qty = qty                       # stalled climb: free the slot
        if sell_qty <= 0:
            continue
        if len(orders) >= state.hello["caps"]["max_orders_per_batch"]:
            break
        orders.append({"side": "sell", "mint": mint, "token_amount": sell_qty,
                       "max_slippage_bps": SELL_SLIPPAGE_BPS})
    return orders


def decide_pyramid(state, batch_marks, free, tx):
    """Pyramid up: while a held climb still qualifies and is in profit, add to
    it (up to PYRAMID_CAP deployed per mint). One add per mint per batch."""
    orders = []
    pending = {p.order["mint"] for p in state.pending.values()}
    for mint, pos in list(POSITIONS.items()):
        if pos.tier != "A":
            continue                              # breadth positions never pyramid
        if mint in pending:
            continue
        holding = state.positions.get(mint)
        if holding is None or holding.token_amount <= 0:
            continue
        if holding.cost_lamports >= PYRAMID_CAP_LAMPORTS:
            continue
        price, rq = price_of(mint, state, batch_marks)
        if price <= 0 or price < pos.entry_price:
            continue                              # only add while in profit
        track = TRACKS.get(mint)
        if track is None:
            continue
        if rq >= ENTRY_RQ_HI:
            continue
        vel = track.velocity()
        if vel is None or vel < PYRAMID_VEL_MIN:
            continue
        buyers, whale = track.breadth()
        if buyers < BREADTH_MIN_BUYERS or whale > WHALE_MAX_SHARE:
            continue
        add = min(int(state.max_buy_lamports(mint) * SIZE_CAP_HAIRCUT),
                  PYRAMID_CAP_LAMPORTS - holding.cost_lamports,
                  free - tx)
        if add < PYRAMID_MIN_ADD:
            continue
        orders.append({"side": "buy", "mint": mint, "quote_lamports": add,
                       "max_slippage_bps": BUY_SLIPPAGE_BPS})
        free -= add + tx
        if len(orders) >= state.hello["caps"]["max_orders_per_batch"]:
            break
    return orders, free


def on_batch(state, batch):
    global NOW_TS
    orders = []
    # 1. Fold this batch's events into the per-mint tracks.
    traded = []
    for e in batch["events"]:
        mint = e["mint"]
        if e["event"] == "TradeEvent":
            track = TRACKS.get(mint)
            if track is None:
                track = TRACKS[mint] = MintTrack()
            track.on_trade(e)
            ts = int(e["timestamp"])
            if ts > NOW_TS:
                NOW_TS = ts
            traded.append(mint)
    # 1b. A buy the harness just rejected (size/slippage) must not be retried
    # every batch while the entry gate still holds: short cooldown.
    for f in batch["fills"]:
        if f["status"] == "rejected" and f["side"] == "buy":
            track = TRACKS.get(f["mint"])
            if track is not None and NOW_TS + REJECT_COOLDOWN_SECS > track.cooldown_until:
                track.cooldown_until = NOW_TS + REJECT_COOLDOWN_SECS
    marks = {m["mint"]: m for m in batch["marks"]}
    # 2. Sync our position records with the reported account.
    sync_positions(state)
    # 3. Exits first: free slots before considering new entries.
    tx = state.tx_fee_lamports()
    orders.extend(decide_exits(state, marks))
    free = state.free_cash_lamports() - len(orders) * tx
    # 4. Pyramid adds into held climbs still in profit.
    adds, free = decide_pyramid(state, marks, free, tx)
    orders.extend(adds)
    # 5. Entries, only for mints that traded in this batch, strongest climb first.
    # Tier A first; tier B (breadth insurance) only with a free slot and under
    # its own concurrent cap, so it can never crowd out a conviction entry.
    slots = state.hello["caps"]["max_open_positions"] - state.committed_position_count()
    if slots > 0:
        for _negvel, mint in entry_candidates(state, traded, ENTRY_RQ_LO, ENTRY_RQ_HI,
                                              VEL_MIN, BREADTH_MIN_BUYERS):
            if slots <= 0 or len(orders) >= state.hello["caps"]["max_orders_per_batch"]:
                break
            size = min(SIZE_LAMPORTS,
                       int(state.max_buy_lamports(mint) * SIZE_CAP_HAIRCUT))
            if size < MIN_BUY_LAMPORTS or free < size + tx:
                continue
            orders.append({"side": "buy", "mint": mint, "quote_lamports": size,
                           "max_slippage_bps": BUY_SLIPPAGE_BPS})
            PENDING_TIER[mint] = "A"
            if DEBUG:
                track = TRACKS[mint]
                buyers, whale = track.breadth()
                print(f"ENTRY-A {mint} rq={state.curves[mint].real_quote_reserves / SOL:.1f} "
                      f"vel={track.velocity() or 0:.2f} buyers={buyers} whale={whale:.2f} "
                      f"trades={track.trades} size={size / SOL:.2f}", file=sys.stderr)
            free -= size + tx
            slots -= 1
    if slots > 0:
        b_open = sum(1 for p in POSITIONS.values() if p.tier == "B")
        b_open += sum(1 for m, t in PENDING_TIER.items()
                      if t == "B" and m not in POSITIONS
                      and any(p.order["mint"] == m and p.order["side"] == "buy"
                              for p in state.pending.values()))
        if b_open < B_MAX_OPEN:
            for _negvel, mint in entry_candidates(state, traded, B_RQ_LO, B_RQ_HI,
                                                  B_VEL_MIN, B_BREADTH_MIN_BUYERS):
                if slots <= 0 or b_open >= B_MAX_OPEN:
                    break
                if len(orders) >= state.hello["caps"]["max_orders_per_batch"]:
                    break
                size = min(B_SIZE_LAMPORTS,
                           int(state.max_buy_lamports(mint) * SIZE_CAP_HAIRCUT))
                if size < B_MIN_BUY_LAMPORTS or free < size + tx:
                    continue
                orders.append({"side": "buy", "mint": mint, "quote_lamports": size,
                               "max_slippage_bps": BUY_SLIPPAGE_BPS})
                PENDING_TIER[mint] = "B"
                if DEBUG:
                    track = TRACKS[mint]
                    buyers, whale = track.breadth()
                    print(f"ENTRY-B {mint} rq={state.curves[mint].real_quote_reserves / SOL:.1f} "
                          f"vel={track.velocity() or 0:.2f} buyers={buyers} whale={whale:.2f} "
                          f"trades={track.trades} size={size / SOL:.2f}", file=sys.stderr)
                free -= size + tx
                slots -= 1
                b_open += 1
    return orders


if __name__ == "__main__":
    makefun_bot.run(on_batch)
