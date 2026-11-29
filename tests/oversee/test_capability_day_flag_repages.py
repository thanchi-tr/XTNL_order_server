"""2026-11-30 (oversee-rules.md §10 accepted deviation, owner request: too much rubbish email).

Seen live 2026-11-23..29: 93 "still FLAG max_daily_loss" re-pages, one every 30 min all day and all weekend.
`MaxDailyLossRule._flags` adds the FLAG `transfers_unverified` whenever the adapter has no transfer source (StoneX), so
it cannot clear before the day roll. A per-day (`account_day`) state at FLAG or below whose reason is
`transfers_unverified` / `pnl_unverified` is no longer re-paged (`sweep._adapter_capability_day_flag`); its activation
and its `day_end` resolve alerts still go out, any other FLAG reason re-pages as before, and every SOFT / HARD re-page
is unchanged. Clock injected; in-memory store."""
from __future__ import annotations

from datetime import datetime

from src.oversee.dayroll import NEW_YORK
from src.oversee.snapshot import StreamHealthRow
from src.oversee.sweep import _adapter_capability_day_flag
from src.oversee.types import BreachState, Cap, Level
from tests.oversee.helpers import ACCT, AD, T0, account, live, position
from tests.oversee.test_stage72 import ESC, repages, with_dispatcher
from tests.oversee.test_sweep import Env, day_state, losing_day

DAY = "max_daily_loss"
NEXT_ROLL = int(datetime(2026, 11, 11, 17, tzinfo=NEW_YORK).timestamp() * 1000)
OPEN = (position("P", stop="1.09"),)


def day(level: Level, reason: str, subject_type: str = "account_day") -> BreachState:
    return BreachState(DAY, subject_type, f"{ACCT}:2026-11-12", ACCT, level=level, reason=reason,  # type: ignore[arg-type]
                       active_since=T0, activation_id=3)


def exposed_stonex_day() -> Env:
    """An exposed account (a position open) on an adapter without a transfer source."""
    return Env(transfer_source=False, account_live=live("0"), positions=OPEN)


def day_rows(env: Env) -> list[str]:
    return [r.title for r in env.db.t.outbox if DAY in r.title]


# ---------------------------------------------------------------- the pure predicate
def test_only_a_per_day_flag_reporting_a_missing_adapter_source_is_a_capability_flag() -> None:
    assert _adapter_capability_day_flag(day(Level.FLAG, "transfers_unverified"))
    assert _adapter_capability_day_flag(day(Level.FLAG, "pnl_unverified"))
    assert not _adapter_capability_day_flag(day(Level.FLAG, "unexplained_balance_delta"))
    assert not _adapter_capability_day_flag(day(Level.FLAG, "equity_divergence"))
    assert not _adapter_capability_day_flag(day(Level.SOFT_HALT, "transfers_unverified"))
    assert not _adapter_capability_day_flag(day(Level.HARD_HALT, "daily_loss"))
    assert not _adapter_capability_day_flag(day(Level.FLAG, "transfers_unverified", "account"))


# ---------------------------------------------------------------- through the RiskSweep
async def test_an_exposed_day_at_flag_transfers_unverified_is_never_repaged() -> None:
    env = exposed_stonex_day()
    with_dispatcher(env)
    await env.every(T0, T0 + 2_000)
    s = day_state(env)
    assert s.level is Level.FLAG and s.reason == "transfers_unverified" and s.cap is Cap.NONE
    assert len([t for t in day_rows(env) if t.startswith("FLAG")]) == 1             # the activation still alerts
    for n in range(1, 9):                                                            # two hours of the cadence
        await env.at(T0 + 1_000 + n * ESC)
        assert day_state(env).active
    assert repages(env, DAY) == []


async def test_the_day_roll_resolve_and_the_new_days_activation_still_alert() -> None:
    env = exposed_stonex_day()
    with_dispatcher(env)
    await env.every(T0, T0 + 2_000)
    old = day_state(env)
    await env.at(T0 + 1_000 + ESC)
    env.kw.update(sod=None)
    await env.every(NEXT_ROLL + 1_000, NEXT_ROLL + 3_000)
    assert env.db.t.breaches[old.key].resolved_by == "day_end"
    titles = day_rows(env)
    assert len([t for t in titles if t.startswith("FLAG")]) == 2 and any(t.startswith("resolved") for t in titles)
    assert repages(env, DAY) == []


async def test_a_mid_day_unexplained_balance_delta_repages_on_the_next_due_pass() -> None:
    env = exposed_stonex_day()
    with_dispatcher(env)
    await env.every(T0, T0 + 2_000)
    await env.at(T0 + 1_000 + ESC)
    assert repages(env, DAY) == []
    t = T0 + 1_000 + ESC + 60_000
    await env.at(t, account=account("101000"))                     # an unexplained balance increase: takes flags[0]
    s = day_state(env)
    assert s.level is Level.FLAG and s.reason == "unexplained_balance_delta"
    assert repages(env, DAY) == ["info"]
    await env.at(t + ESC - 1_000)
    assert repages(env, DAY) == ["info"]                           # once per cadence
    await env.at(t + ESC + 60_000)
    assert repages(env, DAY) == ["info", "info"]


async def test_a_hard_daily_loss_without_a_transfer_source_still_repages() -> None:
    env = losing_day(transfer_source=False)
    with_dispatcher(env)
    await env.every(T0, T0 + 1_000)
    assert day_state(env).level is Level.HARD_HALT
    await env.at(T0 + 1_000 + ESC)
    assert repages(env, DAY) == ["critical"]


async def test_a_capped_soft_daily_loss_without_a_transfer_source_still_repages() -> None:
    lost = (StreamHealthRow(AD, "account", T0 - 11_000),)
    env = losing_day(transfer_source=False, stream_health=lost)
    with_dispatcher(env)
    await env.every(T0, T0 + 2_000)
    s = day_state(env)
    assert s.level is Level.SOFT_HALT and s.cap is Cap.SOFT and s.reason.startswith("daily_loss")
    await env.at(T0 + 1_000 + ESC)
    assert repages(env, DAY) == ["high"]
