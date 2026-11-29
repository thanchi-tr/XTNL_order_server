"""Stale-price re-page floor (owner request 2026-11-30: too much rubbish email).

The 30 s stale-price trigger, the calendar mute and the once-per-episode semantics are unchanged
(adapter-isolation.md §5, operations.md §10); a new episode's page goes through a per-(adapter, symbol)
throttle of `STALE_PRICE_REPAGE_MS` (15 min, the oversee-rules.md §10 per-episode cadence), so a sparse but
alive feed that opens and clears the episode on every tick gap pages at most once per 15 min, and the next
page carries the count suppressed in between.
"""
from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest

from src.pubsub.orchestrator import STALE_PRICE_MS, STALE_PRICE_REPAGE_MS
from tests.pubsub.conftest import ManualClock, account, ev, order, price
from tests.pubsub.test_ingestion_52 import Page, paged, spec
from tests.pubsub.test_orchestrator import Env, K, ready, to_streaming

TITLE = "stale price: mock:EURUSD"
KEY = "stale_price:mock:EURUSD"
GAP_MS = STALE_PRICE_MS + 1_000          # one tick gap just over the 30 s trigger


@pytest.fixture(autouse=True)
def _sandbox(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("BROKER_ENV", "sandbox")


def stale(pages: list[Page]) -> list[Page]:
    return [p for p in pages if p[1] == TITLE]


async def streaming(tmp_path: Path, clock: ManualClock,
                    muted: Callable[[str, str], bool] | None = None) -> tuple[Env, list[Page]]:
    """One held symbol (EURUSD) subscribed while SM4 is STREAMING."""
    env, pages = paged(tmp_path, clock, price_staleness_suppressed=muted)
    env.adapter.instruments = [spec("EURUSD")]
    env.adapter.accounts = [account()]
    await ready(env)
    to_streaming(env)
    env.item("orders", order("O-EURUSD", t=clock.ms, symbol="EURUSD"))
    assert await env.orch.flush_pending_symbols("mock") == ["EURUSD"]
    env.item("account", ev(K.HEARTBEAT, "account"))
    return env, pages


def first_page(env: Env, clock: ManualClock, pages: list[Page]) -> int:
    """A tick, then a gap over 30 s: the first stale-price page goes out at once. Returns its time."""
    env.item("prices", price("EURUSD"))
    env.orch.check_liveness("mock")
    clock.ms += GAP_MS
    env.orch.check_liveness("mock")
    assert stale(pages) == [("high", TITLE, "no tick for 31 s")]
    return clock.ms


def flap(env: Env, clock: ManualClock) -> None:
    """A sparse but alive feed: one tick (clears the episode), then a gap over 30 s (opens a new one)."""
    env.item("prices", price("EURUSD"))
    env.orch.check_liveness("mock")
    clock.ms += GAP_MS
    env.orch.check_liveness("mock")


def test_the_floor_is_the_per_episode_cadence() -> None:
    assert STALE_PRICE_REPAGE_MS == 900_000 and STALE_PRICE_MS == 30_000


async def test_a_new_gap_inside_the_floor_sends_no_second_page(tmp_path: Path, clock: ManualClock) -> None:
    env, pages = await streaming(tmp_path, clock)
    first_page(env, clock, pages)
    flap(env, clock)
    assert len(stale(pages)) == 1
    assert env.orch._stale_episodes.is_open(KEY)       # the episode itself still opened (semantics unchanged)


async def test_after_the_floor_a_new_gap_pages_with_the_suppressed_count(tmp_path: Path,
                                                                        clock: ManualClock) -> None:
    env, pages = await streaming(tmp_path, clock)
    t1 = first_page(env, clock, pages)
    for _ in range(29):                                # 29 x 31 s = 899 s: all inside the floor
        flap(env, clock)
    assert len(stale(pages)) == 1 and clock.ms - t1 < STALE_PRICE_REPAGE_MS
    flap(env, clock)                                   # 930 s after the first page
    assert len(stale(pages)) == 2
    sev, _, body = stale(pages)[1]
    assert sev == "high" and body == "no tick for 31 s (+29 more since the last page)"


async def test_a_30_min_flapping_feed_sends_two_pages(tmp_path: Path, clock: ManualClock) -> None:
    env, pages = await streaming(tmp_path, clock)
    t1 = first_page(env, clock, pages)
    while clock.ms + GAP_MS - t1 <= 30 * 60_000:
        flap(env, clock)
    assert len(stale(pages)) == 2                      # before the fix: one page per gap (58 here)


async def test_a_continuous_outage_is_one_page(tmp_path: Path, clock: ManualClock) -> None:
    env, pages = await streaming(tmp_path, clock)
    first_page(env, clock, pages)
    for _ in range(120):                               # one hour without a tick
        clock.ms += 30_000
        env.orch.check_liveness("mock")
    assert len(stale(pages)) == 1


async def test_the_rollover_mute_still_clears_the_episode(tmp_path: Path, clock: ManualClock) -> None:
    muted: set[str] = set()
    env, pages = await streaming(tmp_path, clock, muted=lambda a, s: s in muted)
    t1 = first_page(env, clock, pages)
    clock.ms = t1 + STALE_PRICE_REPAGE_MS + 100_000    # one continuous outage: still one page
    env.orch.check_liveness("mock")
    assert len(stale(pages)) == 1 and env.orch._stale_episodes.is_open(KEY)
    muted.add("EURUSD")                                # ROLLOVER: the calendar mutes price staleness
    env.orch.check_liveness("mock")
    assert not env.orch._stale_episodes.is_open(KEY) and len(stale(pages)) == 1
    clock.ms += 5 * 60_000
    env.orch.check_liveness("mock")
    assert len(stale(pages)) == 1                      # no page while muted
    muted.clear()
    env.orch.check_liveness("mock")                    # the grace restarts at the unmute
    assert len(stale(pages)) == 1
    clock.ms += GAP_MS
    env.orch.check_liveness("mock")                    # still no tick after the roll: a new episode pages
    assert len(stale(pages)) == 2 and stale(pages)[1][2].startswith("no tick for ")
    assert "more since the last page" not in stale(pages)[1][2]


async def test_the_mute_inside_the_floor_holds_the_re_page(tmp_path: Path, clock: ManualClock) -> None:
    muted: set[str] = set()
    env, pages = await streaming(tmp_path, clock, muted=lambda a, s: s in muted)
    first_page(env, clock, pages)
    muted.add("EURUSD")
    env.orch.check_liveness("mock")
    muted.clear()
    env.orch.check_liveness("mock")
    clock.ms += GAP_MS
    env.orch.check_liveness("mock")
    assert len(stale(pages)) == 1 and env.orch._stale_episodes.is_open(KEY)
    # the held page of the still-open episode goes out once the floor has passed, carrying the count, then once
    clock.ms += STALE_PRICE_REPAGE_MS
    env.orch.check_liveness("mock")
    assert len(stale(pages)) == 2 and "(+1 more since the last page)" in stale(pages)[1][2]
    for _ in range(20):
        clock.ms += 30_000
        env.orch.check_liveness("mock")
    assert len(stale(pages)) == 2


async def test_an_outage_that_starts_inside_the_floor_still_pages_once_the_floor_passes(
        tmp_path: Path, clock: ManualClock) -> None:
    """Review fix: a flap page, one tick, then a continuous outage with the market open. The outage's page is held by
    the floor and must go out when the floor expires (never silent for the whole outage), and only once."""
    env, pages = await streaming(tmp_path, clock)
    t1 = first_page(env, clock, pages)
    env.item("prices", price("EURUSD"))
    env.orch.check_liveness("mock")                    # the episode clears
    clock.ms += GAP_MS                                 # then nothing, for hours
    env.orch.check_liveness("mock")
    assert len(stale(pages)) == 1                      # held: inside the floor
    while clock.ms - t1 < STALE_PRICE_REPAGE_MS:
        clock.ms += 30_000
        env.orch.check_liveness("mock")
    assert len(stale(pages)) == 2 and "(+1 more since the last page)" in stale(pages)[1][2]
    for _ in range(4 * 120):                           # four more hours of outage: no further page
        clock.ms += 30_000
        env.orch.check_liveness("mock")
    assert len(stale(pages)) == 2


async def test_a_hard_outage_more_than_15_min_after_the_last_page_pages_again(tmp_path: Path,
                                                                              clock: ManualClock) -> None:
    env, pages = await streaming(tmp_path, clock)
    t1 = first_page(env, clock, pages)
    while clock.ms - t1 < STALE_PRICE_REPAGE_MS + 5 * 60_000:     # a healthy feed for 20 min
        env.item("prices", price("EURUSD"))
        clock.ms += 10_000
        env.orch.check_liveness("mock")
    assert len(stale(pages)) == 1
    env.item("prices", price("EURUSD"))
    env.orch.check_liveness("mock")
    clock.ms += GAP_MS                                 # the feed stops
    env.orch.check_liveness("mock")
    assert stale(pages)[1:] == [("high", TITLE, "no tick for 31 s")]   # at once, nothing suppressed
    for _ in range(20):                                # and the outage goes on: still that one page
        clock.ms += 30_000
        env.orch.check_liveness("mock")
    assert len(stale(pages)) == 2
