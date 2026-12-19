#!/usr/bin/env python
"""
The statistics PVs' DESC and EGU fields and the search rate.

Each statistics PV has ``<name>.DESC`` and ``<name>.EGU`` companions, read-only strings,
as a record's fields (the classic Gateway had DESC). ``searchRate`` counts the searches
the gateway gets, found or not, as the classic Gateway's ``existTestRate`` did.
"""
import socket
import struct
import time

import pytest
from epics import ca, dbr

from . import config, conftest

PVLIST = """\
EVALUATION ORDER ALLOW, DENY
ioc:.*          ALLOW
denied:.*       DENY
gwtest:.*       ALLOW
"""

ACCESS = """\
ASG(DEFAULT) {
   RULE(1,WRITE)
}
"""

DESCRIPTIONS = {
    "vctotal": "Total VCs",
    "pvtotal": "Total PVs",
    "connected": "Connected PVs",
    "active": "Active PVs",
    "inactive": "Inactive PVs",
    "upstreamEventRate": "Upstream Event Rate",
    "downstreamEventRate": "Downstream Event Rate",
    "upstreamVolumeRate": "Upstream Volume Rate",
    "downstreamVolumeRate": "Downstream Volume Rate",
    "searchRate": "Search Rate",
    "queueDepth": "Queued Updates",
    "queueBytes": "Queued Bytes",
    "queueMaxDepth": "Max. Queued Updates",
    "queueMaxBytes": "Max. Queued Bytes",
    "queueDropped": "Dropped Updates",
}

UNITS = dict.fromkeys(DESCRIPTIONS, "")
UNITS.update({
    "upstreamEventRate": "Hz",
    "downstreamEventRate": "Hz",
    "upstreamVolumeRate": "B/s",
    "downstreamVolumeRate": "B/s",
    "searchRate": "Hz",
    "queueBytes": "B",
    "queueMaxBytes": "B",
})

# Two rate-statistics ticks: the first one may straddle the change being observed.
RATE_SETTLE = 4.5


def stats_env():
    return conftest.custom_environment(access_contents=ACCESS, pvlist_contents=PVLIST)


def connect(pvname: str) -> int:
    chid = ca.create_channel(pvname)
    assert ca.connect_channel(chid, timeout=5.0), f"{pvname} doesn't connect"
    return chid


def send_searches(pvname: str, rate: float, duration: float) -> int:
    """Sends CA UDP searches for ``pvname`` (no reply asked for) at ``rate`` Hz."""
    name = pvname.encode() + b"\0"
    name += b"\0" * (-len(name) % 8)
    msg = struct.pack(">HHHHII", 0, 0, 0, 13, 0, 0)  # CA_PROTO_VERSION
    msg += struct.pack(">HHHHII", 6, len(name), 5, 13, 1, 1)  # CA_PROTO_SEARCH, DONT_REPLY
    msg += name
    sent = 0
    start = time.monotonic()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        while time.monotonic() - start < duration:
            sock.sendto(msg, ("127.0.0.1", config.default_gateway_port))
            sent += 1
            time.sleep(max(0.0, start + sent / rate - time.monotonic()))
    return sent


@pytest.mark.parametrize("name", sorted(DESCRIPTIONS))
def test_desc_fields(name):
    with stats_env():
        chid = connect(f"gwtest:{name}.DESC")
        assert ca.field_type(chid) == dbr.STRING
        assert ca.element_count(chid) == 1
        assert ca.get(chid, timeout=5.0) == DESCRIPTIONS[name]
        assert ca.read_access(chid)
        assert not ca.write_access(chid)
        # The value PV itself is still there, with its own type.
        value = connect(f"gwtest:{name}")
        assert ca.field_type(value) in (dbr.LONG, dbr.DOUBLE)


@pytest.mark.parametrize("name", sorted(UNITS))
def test_egu_fields(name):
    with stats_env():
        chid = connect(f"gwtest:{name}.EGU")
        assert ca.field_type(chid) == dbr.STRING
        assert ca.get(chid, timeout=5.0) == UNITS[name]
        assert ca.read_access(chid)
        assert not ca.write_access(chid)
        # The same units as in the value PV's own DBR_CTRL reply.
        value = connect(f"gwtest:{name}")
        assert ca.get_ctrlvars(value, timeout=5.0)["units"] == UNITS[name]


def test_desc_field_monitor():
    """A monitor on a DESC field gets its value once."""
    with stats_env():
        chid = connect("gwtest:pvtotal.DESC")
        values = []
        # Keep the subscription: pyepics frees its callback with it.
        sub = ca.create_subscription(chid, callback=lambda value=None, **_: values.append(value))
        time.sleep(1.0)
        assert values == ["Total PVs"]
        ca.clear_subscription(sub[2])


def test_search_rate():
    """Every search counts, also for names the gateway denies or doesn't find."""
    with stats_env():
        rate = connect("gwtest:searchRate")
        time.sleep(RATE_SETTLE)
        idle = ca.get(rate, timeout=5.0)
        assert idle < 5.0

        send_searches("denied:pv", rate=50.0, duration=RATE_SETTLE)
        busy = ca.get(rate, timeout=5.0)
        assert 35.0 < busy < 65.0

        send_searches("ioc:no:such:pv", rate=50.0, duration=RATE_SETTLE)
        busy = ca.get(rate, timeout=5.0)
        assert 35.0 < busy < 65.0

        time.sleep(RATE_SETTLE)
        assert ca.get(rate, timeout=5.0) < 5.0
