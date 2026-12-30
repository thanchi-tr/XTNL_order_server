"""HttpEtcdClient endpoint list and per-try budget (chaos F4). No network: httpx.MockTransport.

Live 2026-12-31: the single PC lists its one etcd endpoint three times (the config requires three), so a keepalive's
2.0 s budget was split into 0.9 + 0.9 + ~0.2 s tries against the same server; a slow answer at 1 s failed twice."""
from __future__ import annotations

import httpx
import pytest

from src.runtime.etcd import EtcdError, HttpEtcdClient
from tests.runtime.test_etcd_http import Gateway


class Timed(Gateway):
    """Records the read timeout httpx was given for each try."""

    def __init__(self, dead: set[str] | None = None) -> None:
        super().__init__(dead)
        self.timeouts: list[float] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.timeouts.append(float(request.extensions["timeout"]["read"]))
        return super().__call__(request)


def test_duplicate_endpoints_are_removed_in_order() -> None:
    c = HttpEtcdClient(["http://e1:2379", "http://e1:2379/", "http://e2:2379", "http://e1:2379"],
                       transport=httpx.MockTransport(Timed()))
    assert c._endpoints == ["http://e1:2379", "http://e2:2379"]
    assert c.current_endpoint == "http://e1:2379"


def test_one_distinct_endpoint_gets_the_whole_budget_in_one_try() -> None:
    gw = Timed()
    c = HttpEtcdClient(["http://127.0.0.1:2379"] * 3, transport=httpx.MockTransport(gw))
    assert c.lease_keepalive(7587, timeout_s=2.0) == 15
    assert len(gw.timeouts) == 1 and gw.timeouts[0] == pytest.approx(2.0, abs=0.05)   # not a 0.9 s slice


def test_one_distinct_endpoint_down_is_tried_once() -> None:
    gw = Timed(dead={"127.0.0.1"})
    c = HttpEtcdClient(["http://127.0.0.1:2379"] * 3, transport=httpx.MockTransport(gw))
    with pytest.raises(EtcdError):
        c.lease_keepalive(7587, timeout_s=2.0)
    assert len(gw.requests) == 1                        # not three tries against the same server


def test_three_distinct_members_keep_their_per_try_slices() -> None:
    """AWS (3 members): unchanged, 0.9 s per try, failing over at once."""
    gw = Timed(dead={"e1"})
    c = HttpEtcdClient(["http://e1:2379", "http://e2:2379", "http://e3:2379"], transport=httpx.MockTransport(gw))
    assert c.lease_keepalive(7587, timeout_s=2.0) == 15
    assert [r[0] for r in gw.requests] == ["e1", "e2"]
    assert gw.timeouts == [pytest.approx(0.9), pytest.approx(0.9)]
