"""S31 (RT-M13, PR5, §B14): the full parse of the optional services' settings inside `optional-bootstrap`."""
from __future__ import annotations

import pytest

from src.runtime.optional_settings import (
    MAX_TICK_SYMBOLS_PER_ADAPTER,
    TICK_SYMBOLS_VAR,
    OptionalFlags,
    OptionalSettings,
    arm_channel_problems,
    arm_channels_in_use,
    arm_push_misconfigured,
    arm_push_unused_reason,
    check_tick_symbols,
    parse_optional_settings,
    parse_tick_symbols,
)

KEY = "0123456789abcdef" * 4
MD = {"XTNL_MD_REDIS_URL": "redis://u:secretpw@127.0.0.1:1/0", "XTNL_MD_HMAC_KEY": KEY, "XTNL_MD_HMAC_KEY_ID": "3"}
ADAPTERS = ("mock", "stonex")


def test_tick_symbols_parse() -> None:
    assert parse_tick_symbols(None, ADAPTERS) == {}
    assert parse_tick_symbols("  ", ADAPTERS) == {}
    assert parse_tick_symbols("mock:SYN1, mock:SYN2,stonex:SYN3,mock:SYN1", ADAPTERS) == {
        "mock": ("SYN1", "SYN2"), "stonex": ("SYN3",)}


@pytest.mark.parametrize("raw", ["SYN1", "mock:", ":SYN1", "mock:SYN 1", "other:SYN1"])
def test_bad_tick_symbols_are_problems(raw: str) -> None:
    got = parse_tick_symbols(raw, ADAPTERS)
    assert isinstance(got, list) and got and all(TICK_SYMBOLS_VAR in p for p in got)


def test_at_most_eight_tick_symbols_per_adapter() -> None:
    ok = ",".join(f"mock:S{i}" for i in range(MAX_TICK_SYMBOLS_PER_ADAPTER))
    assert isinstance(parse_tick_symbols(ok, ADAPTERS), dict)
    got = parse_tick_symbols(ok + ",mock:S99", ADAPTERS)
    assert isinstance(got, list) and "at most 8" in got[0]


def test_instrument_check_keeps_unloaded_adapters_and_drops_unknown_symbols() -> None:
    known = {"mock": frozenset({"SYN1"}), "stonex": frozenset()}
    kept, unknown = check_tick_symbols({"mock": ("SYN1", "SYN2"), "stonex": ("SYN3",)}, known.__getitem__)
    assert kept == {"mock": ("SYN1",), "stonex": ("SYN3",)} and unknown == [("mock", "SYN2")]


def test_full_parse_md_only() -> None:
    got = parse_optional_settings({**MD, TICK_SYMBOLS_VAR: "mock:SYN1"}, OptionalFlags(md_enabled=True), ADAPTERS)
    assert isinstance(got, OptionalSettings) and got.arm is None and got.tick_pairs == (("mock", "SYN1"),)
    assert "secretpw" not in repr(got) and KEY not in repr(got)


def test_full_parse_with_the_arm_and_an_out_of_bounds_fail_value() -> None:
    flags = OptionalFlags(md_enabled=True, arm_enabled=True)
    good = parse_optional_settings({**MD}, flags, ADAPTERS)
    assert isinstance(good, OptionalSettings) and good.arm is not None
    bad = parse_optional_settings({**MD, "XTNL_ARM_FAIL_REPING_H": "99"}, flags, ADAPTERS)
    assert isinstance(bad, list) and any("XTNL_ARM_FAIL_REPING_H" in p for p in bad)


def test_problems_never_carry_a_secret() -> None:
    env = {"XTNL_MD_REDIS_URL": "http://u:topsecret@h/0", "XTNL_MD_HMAC_KEY": "zz" + KEY[2:],
           "XTNL_MD_HMAC_KEY_ID": "999", TICK_SYMBOLS_VAR: "nope"}
    got = parse_optional_settings(env, OptionalFlags(md_enabled=True), ADAPTERS)
    assert isinstance(got, list) and len(got) >= 3
    text = " ".join(got)
    assert "topsecret" not in text and KEY[2:] not in text


def test_arm_email_is_required_and_push_is_optional() -> None:
    """Design section B14 as changed 2026-11-30 (user: "Yes, email only"): the ARM starts on email alone; push is used
    only when configured and, for ntfy, with a token (PR4)."""
    both = {"XTNL_ARM_SMTP_HOST": "smtp.example.test", "XTNL_ARM_SMTP_FROM": "arm@example.test",
            "XTNL_ARM_ALERT_EMAIL_TO": "ops@example.test", "XTNL_ARM_PUSH_PROVIDER": "ntfy",
            "XTNL_ARM_PUSH_URL": "https://ntfy.example.test/arm", "XTNL_ARM_PUSH_TOKEN": "tok-secret-1"}
    assert arm_channel_problems(both) == []
    assert arm_channels_in_use(both) == ("arm_email", "arm_push") and arm_push_unused_reason(both) is None
    # email only: no problem, push not in use
    email_only = {k: v for k, v in both.items() if "PUSH" not in k}
    assert arm_channel_problems(email_only) == []
    assert arm_channels_in_use(email_only) == ("arm_email",)
    assert "not configured" in (arm_push_unused_reason(email_only) or "")
    # design PR4: a token-less ntfy topic is never used (no problem: the ARM runs on email), named, no value
    no_token = {k: v for k, v in both.items() if k != "XTNL_ARM_PUSH_TOKEN"}
    assert arm_channel_problems(no_token) == []
    assert arm_channels_in_use(no_token) == ("arm_email",)
    why = arm_push_unused_reason(no_token) or ""
    assert "XTNL_ARM_PUSH_TOKEN" in why and "ntfy.example.test" not in why and "/arm" not in why
    pushover = {**no_token, "XTNL_ARM_PUSH_PROVIDER": "pushover", "XTNL_ARM_PUSH_URL": "",
                "XTNL_ARM_PUSH_TOKEN": "tok-secret-1", "XTNL_ARM_PUSH_USER": "user-1"}
    assert arm_channel_problems(pushover) == [] and arm_channels_in_use(pushover) == ("arm_email", "arm_push")
    # no email: one problem, named, never a value
    no_email = {**both, "XTNL_ARM_SMTP_HOST": ""}
    got = arm_channel_problems(no_email)
    assert len(got) == 1 and "email" in got[0] and not any("tok-secret-1" in p for p in got)
    assert len(arm_channel_problems({})) == 1
    # the Oversee channels never count for the ARM
    oversee = {"XTNL_SMTP_HOST": "smtp.example.test", "XTNL_SMTP_FROM": "x@example.test",
               "XTNL_ALERT_EMAIL_TO": "ops@example.test", "XTNL_PUSH_PROVIDER": "ntfy",
               "XTNL_PUSH_URL": "https://ntfy.example.test/o"}
    assert len(arm_channel_problems(oversee)) == 1 and arm_channels_in_use(oversee) == ("arm_email",)


def test_a_push_set_up_but_unusable_is_told_apart_from_an_email_only_setup() -> None:
    email = {"XTNL_ARM_SMTP_HOST": "smtp.example.test", "XTNL_ARM_SMTP_FROM": "arm@example.test",
             "XTNL_ARM_ALERT_EMAIL_TO": "ops@example.test"}
    assert not arm_push_misconfigured(email)                                  # email only, as intended (D8)
    assert arm_push_misconfigured({**email, "XTNL_ARM_PUSH_PROVIDER": "ntfy",
                                   "XTNL_ARM_PUSH_URL": "https://ntfy.example.test/arm"})   # token-less (PR4)
    assert arm_push_misconfigured({**email, "XTNL_ARM_PUSH_PROVIDER": "pushover"})          # no token / user
    assert not arm_push_misconfigured({**email, "XTNL_ARM_PUSH_PROVIDER": "ntfy", "XTNL_ARM_PUSH_TOKEN": "t",
                                       "XTNL_ARM_PUSH_URL": "https://ntfy.example.test/arm"})
