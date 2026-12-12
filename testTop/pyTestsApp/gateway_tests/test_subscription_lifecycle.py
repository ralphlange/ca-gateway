"""
Upstream subscriptions follow downstream demand:

- a UDP search alone creates nothing upstream (no channel, no subscription);
- a downstream monitor with the common DBE_VALUE|DBE_ALARM mask shares the gateway's own data
  subscription instead of adding a second one with the same payload;
- once no downstream client uses a channel any more, its upstream subscriptions are
  cancelled after the unsubscribe delay (gateSetUnsubscribeDelay), and claiming it again
  brings fresh data.

Upstream activity is observed through the gateway's gwtest:upstreamEventRate statistic
(refreshed every 2 s), against a record that updates at 10 Hz.
"""

import socket
import struct
import time

import pytest
from epics import ca, dbr

from . import config, conftest

FAST_DB = """
record(calc, "ioc:fast:cnt") {
  field(SCAN, ".1 second")
  field(CALC, "A+1")
  field(INPA, "ioc:fast:cnt")
}
"""
FAST_RATE = 10.0  # Hz

PVLIST = """\
EVALUATION ORDER ALLOW, DENY
gateway:\\(.*\\)  ALIAS ioc:\\1
ioc:.*          DENY
gwtest:.*       ALLOW
"""

ACCESS = """\
ASG(DEFAULT) {
   RULE(1,WRITE)
}
"""

# Two rate-statistics ticks: the first one may straddle the change being observed.
RATE_SETTLE = 4.5


def upstream_event_rate() -> float:
    chid = ca.create_channel("gwtest:upstreamEventRate")
    try:
        assert ca.connect_channel(chid, timeout=5.0)
        return ca.get(chid, timeout=5.0)
    finally:
        ca.clear_channel(chid)


def wait_for_rate(predicate, timeout: float) -> float:
    deadline = time.monotonic() + timeout
    rate = upstream_event_rate()
    while not predicate(rate) and time.monotonic() < deadline:
        time.sleep(0.5)
        rate = upstream_event_rate()
    return rate


def udp_search(pvname: str, port: int, timeout: float = 3.0) -> bool:
    """Sends one CA UDP search for ``pvname`` and reports whether the server replied."""
    cid = 0x1234
    name = pvname.encode() + b"\0"
    name += b"\0" * (-len(name) % 8)
    msg = struct.pack(">HHHHII", 0, 0, 0, 13, 0, 0)  # CA_PROTO_VERSION
    msg += struct.pack(">HHHHII", 6, len(name), 10, 13, cid, cid)  # CA_PROTO_SEARCH, DO_REPLY
    msg += name
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(timeout)
        sock.sendto(msg, ("127.0.0.1", port))
        try:
            data, _ = sock.recvfrom(4096)
        except socket.timeout:
            return False
    while len(data) >= 16:
        cmd, size, _, _, _, p2 = struct.unpack(">HHHHII", data[:16])
        if cmd == 6 and p2 == cid:
            return True
        data = data[16 + size:]
    return False


def lifecycle_env(*gateway_commands: str):
    return conftest.custom_environment(
        access_contents=ACCESS,
        pvlist_contents=PVLIST,
        db_contents=FAST_DB,
        gateway_commands=list(gateway_commands),
    )


def test_search_creates_nothing_upstream():
    with lifecycle_env():
        assert udp_search("gateway:fast:cnt", config.default_gateway_port)
        time.sleep(RATE_SETTLE)
        stats = conftest.GatewayStats()
        assert stats.pvtotal == 0
        assert stats.connected == 0
        assert upstream_event_rate() == pytest.approx(0.0, abs=0.5)


def test_value_alarm_monitor_shares_data_subscription():
    received = []

    def on_change(value=None, **kws):
        received.append(value)

    with lifecycle_env():
        chid = ca.create_channel("gateway:fast:cnt")
        assert ca.connect_channel(chid, timeout=5.0)
        sub = ca.create_subscription(
            chid, mask=dbr.DBE_VALUE | dbr.DBE_ALARM, callback=on_change
        )
        time.sleep(RATE_SETTLE)
        rate = upstream_event_rate()
        # One upstream subscription at 10 Hz; a second one would double it.
        assert 0.5 * FAST_RATE < rate < 1.5 * FAST_RATE
        assert len(received) > 10
        del sub
        ca.clear_channel(chid)


def test_unused_subscriptions_are_cancelled_and_restored():
    received = []

    def on_change(value=None, **kws):
        received.append(value)

    with lifecycle_env("gateSetUnsubscribeDelay 1"):
        chid = ca.create_channel("gateway:fast:cnt")
        assert ca.connect_channel(chid, timeout=5.0)
        # DBE_VALUE alone: a second upstream subscription besides the data subscription,
        # which must be cancelled too.
        sub = ca.create_subscription(chid, mask=dbr.DBE_VALUE, callback=on_change)
        rate = wait_for_rate(lambda r: r > 1.5 * FAST_RATE, timeout=10.0)
        assert rate > 1.5 * FAST_RATE
        ca.clear_subscription(sub[2])
        ca.clear_channel(chid)

        rate = wait_for_rate(lambda r: r < 0.5, timeout=15.0)
        assert rate == pytest.approx(0.0, abs=0.5)
        stats = conftest.GatewayStats()
        assert stats.connected == 1
        assert stats.inactive == 1
        last_seen = max(received)

        # Claiming it again: fresh data, and the updates flow again.
        time.sleep(0.5)
        chid = ca.create_channel("gateway:fast:cnt")
        assert ca.connect_channel(chid, timeout=5.0)
        value = ca.get(chid, timeout=5.0)
        assert value is not None and value > last_seen
        rate = wait_for_rate(lambda r: r > 0.5 * FAST_RATE, timeout=10.0)
        assert rate > 0.5 * FAST_RATE
        ca.clear_channel(chid)
