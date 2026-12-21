"""
Upstream subscriptions follow downstream demand:

- a UDP search starts the upstream connection, but subscribes to nothing, and is only
  answered once that connection is up (so a name no IOC has is never answered); a channel
  nobody claims is removed after the unsubscribe delay, one that never connects after the
  dead timeout (gateSetDeadTimeout);
- a downstream monitor with the common DBE_VALUE|DBE_ALARM mask shares the gateway's own data
  subscription instead of adding a second one with the same payload;
- a claim subscribes to the gateway's data subscription only through a server answering gets
  from its cache ("getcache"); through one forwarding gets (the default), only a monitor
  subscribes, and its first update already has the metadata; gateSetGetMode moves existing
  claims over;
- once no downstream client uses a channel any more, its upstream subscriptions are
  cancelled after the unsubscribe delay (gateSetUnsubscribeDelay), and claiming it again
  brings fresh data.

Upstream activity is observed through the gateway's gwtest:upstreamEventRate statistic
(refreshed every 2 s), against a record that updates at 10 Hz.
"""

import contextlib
import socket
import struct
import tempfile
import time

import pytest
from epics import ca, dbr

from . import config, conftest

FAST_DB = """
record(calc, "ioc:fast:cnt") {
  field(SCAN, ".1 second")
  field(CALC, "A+1")
  field(INPA, "ioc:fast:cnt")
  field(EGU, "cnt")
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


def search_until_answered(pvname: str, timeout: float = 5.0) -> bool:
    """The first search only starts the upstream connection; a later one gets the answer."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if udp_search(pvname, config.default_gateway_port, timeout=0.5):
            return True
    return False


def test_search_connects_but_does_not_subscribe():
    with lifecycle_env():
        assert search_until_answered("gateway:fast:cnt")
        assert not udp_search("gateway:no:such:pv", config.default_gateway_port)
        assert not udp_search("ioc:fast:cnt", config.default_gateway_port)  # DENY
        time.sleep(RATE_SETTLE)
        stats = conftest.GatewayStats()
        assert stats.pvtotal == 2  # ioc:fast:cnt (connected), ioc:no:such:pv (searching)
        assert stats.connected == 1
        assert stats.active == 0
        assert upstream_event_rate() == pytest.approx(0.0, abs=0.5)


def test_unclaimed_search_channels_are_removed():
    with lifecycle_env("gateSetUnsubscribeDelay 1"):
        assert search_until_answered("gateway:fast:cnt")
        stats = conftest.GatewayStats()
        assert stats.pvtotal == 1
        deadline = time.monotonic() + 10.0
        while stats.pvtotal and time.monotonic() < deadline:
            time.sleep(0.5)
            stats.update()
        assert stats.pvtotal == 0
        # And found again on the next search.
        assert search_until_answered("gateway:fast:cnt")


def test_dead_channels_are_removed():
    """A searched-for name no IOC serves is kept for gateSetDeadTimeout, then removed."""
    with lifecycle_env("gateSetUnsubscribeDelay 0", "gateSetDeadTimeout 5"):
        assert not udp_search("gateway:no:such:pv", config.default_gateway_port, timeout=0.5)
        stats = conftest.GatewayStats()
        assert stats.pvtotal == 1
        time.sleep(1.5)  # well past the unsubscribe delay: still there
        stats.update()
        assert stats.pvtotal == 1
        deadline = time.monotonic() + 10.0
        while stats.pvtotal and time.monotonic() < deadline:
            time.sleep(0.5)
            stats.update()
        assert stats.pvtotal == 0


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


GET_MODES = {"getcache": "gateSetGetMode gw cache 0", "forwarded": "gateSetGetMode gw upstream 0"}


@pytest.mark.parametrize("mode", GET_MODES)
def test_unused_subscriptions_are_cancelled_and_restored(mode: str):
    received = []

    def on_change(value=None, **kws):
        received.append(value)

    getcache = mode == "getcache"
    with lifecycle_env("gateSetUnsubscribeDelay 1", GET_MODES[mode]):
        chid = ca.create_channel("gateway:fast:cnt")
        assert ca.connect_channel(chid, timeout=5.0)
        # DBE_VALUE alone: an upstream subscription of its own, which must be cancelled too;
        # with getcache, besides the data subscription.
        sub = ca.create_subscription(chid, mask=dbr.DBE_VALUE, callback=on_change)
        if getcache:
            rate = wait_for_rate(lambda r: r > 1.5 * FAST_RATE, timeout=10.0)
            assert rate > 1.5 * FAST_RATE
        else:
            time.sleep(RATE_SETTLE)
            assert 0.5 * FAST_RATE < upstream_event_rate() < 1.5 * FAST_RATE
        ca.clear_subscription(sub[2])
        ca.clear_channel(chid)

        rate = wait_for_rate(lambda r: r < 0.5, timeout=15.0)
        assert rate == pytest.approx(0.0, abs=0.5)
        stats = conftest.GatewayStats()
        assert stats.connected == 1
        assert stats.inactive == 1
        last_seen = max(received)

        # Claiming it again: fresh data, and with getcache the updates flow again.
        time.sleep(0.5)
        chid = ca.create_channel("gateway:fast:cnt")
        assert ca.connect_channel(chid, timeout=5.0)
        value = ca.get(chid, timeout=5.0)
        assert value is not None and value > last_seen
        if getcache:
            rate = wait_for_rate(lambda r: r > 0.5 * FAST_RATE, timeout=10.0)
            assert rate > 0.5 * FAST_RATE
        else:
            time.sleep(RATE_SETTLE)
            assert upstream_event_rate() == pytest.approx(0.0, abs=0.5)
        ca.clear_channel(chid)


def test_forwarding_claim_subscribes_on_monitor():
    """Through a server forwarding gets, a claim subscribes to nothing; the first monitor does."""
    with lifecycle_env(GET_MODES["forwarded"]):
        chid = ca.create_channel("gateway:fast:cnt")
        assert ca.connect_channel(chid, timeout=5.0)
        first = ca.get(chid, timeout=5.0)
        time.sleep(RATE_SETTLE)
        assert upstream_event_rate() == pytest.approx(0.0, abs=0.5)
        assert ca.get(chid, timeout=5.0) > first  # forwarded: the IOC's current value
        updates = []
        # Keep pyepics' callback reference alive while subscribed.
        sub = ca.create_subscription(chid, mask=dbr.DBE_VALUE | dbr.DBE_ALARM, use_ctrl=True,
                                     callback=lambda **kw: updates.append(kw.get("units")))
        rate = wait_for_rate(lambda r: r > 0.5 * FAST_RATE, timeout=10.0)
        assert 0.5 * FAST_RATE < rate < 1.5 * FAST_RATE
        # The property watcher made for the monitor comes first: the first update has units.
        assert updates and updates[0] == "cnt"
        ca.clear_subscription(sub[2])


@contextlib.contextmanager
def gateway_with_stdin(*commands: str):
    with tempfile.NamedTemporaryFile(mode="wt", suffix=".db") as db:
        db.write(FAST_DB)
        db.flush()
        with (
            conftest.run_ioc(db_file=db.name),
            conftest.run_gateway(extra_commands=list(commands)) as gateway,
            conftest.gateway_channel_access_env(),
        ):
            yield gateway


def send(gateway, line: str):
    gateway.stdin.write((line + "\n").encode())
    gateway.stdin.flush()


def test_get_mode_change_moves_claims():
    with gateway_with_stdin("gateSetUnsubscribeDelay 1", GET_MODES["forwarded"]) as gateway:
        chid = ca.create_channel("gateway:fast:cnt")
        assert ca.connect_channel(chid, timeout=5.0)
        time.sleep(RATE_SETTLE)
        assert upstream_event_rate() == pytest.approx(0.0, abs=0.5)
        # To the cache: the existing claim gets the data subscription.
        send(gateway, GET_MODES["getcache"])
        rate = wait_for_rate(lambda r: r > 0.5 * FAST_RATE, timeout=10.0)
        assert 0.5 * FAST_RATE < rate < 1.5 * FAST_RATE
        assert ca.get(chid, timeout=5.0) is not None  # from the cache
        assert ca.get_ctrlvars(chid, timeout=5.0)["units"] == "cnt"
        # Back to forwarding: cancelled after the unsubscribe delay.
        send(gateway, GET_MODES["forwarded"])
        rate = wait_for_rate(lambda r: r < 0.5, timeout=15.0)
        assert rate == pytest.approx(0.0, abs=0.5)
        ca.clear_channel(chid)
