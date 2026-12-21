"""
Monitors with every combination of event mask bits (DBE_VALUE, DBE_LOG, DBE_ALARM,
DBE_PROPERTY), all on the same PV at the same time, through the gateway and directly on the
IOC: each must get the same updates as the IOC sends it directly, whatever the other monitors
ask for (each mask is an upstream subscription of its own), in both get modes.

A mask an IOC refuses (0, or above 255: Base's db_add_event()) is refused the same way:
ECA_ALLOCMEM, and the circuit is closed.
"""

import functools
import struct
import threading
import time
from typing import Dict, List, Tuple

import pytest
from epics import ca, dbr

from . import config, conftest
from .test_error_replies import CA_PROTO_ERROR, DBR_DOUBLE, RawCaClient

CA_PROTO_EVENT_ADD = 1

# MDEL 1 and ADEL 5 separate DBE_VALUE from DBE_LOG, HIGH/HSV make alarms, and puts to HIGH and
# EGU post DBE_PROPERTY.
DB = """
record(ai, "ioc:mk:val") {
    field(PINI, "YES")
    field(MDEL, "1")
    field(ADEL, "5")
    field(HIGH, "50")
    field(HSV, "MINOR")
    field(EGU, "mm")
    field(PREC, "1")
}
"""

PVLIST = r"""
EVALUATION ORDER ALLOW, DENY
gateway:\(.*\)  ALIAS ioc:\1
ioc:.*          DENY
gwtest:.*       ALLOW
"""

ACCESS = """\
ASG(DEFAULT) {
   RULE(1,WRITE)
}
"""

BITS = [(dbr.DBE_VALUE, "VALUE"), (dbr.DBE_LOG, "LOG"), (dbr.DBE_ALARM, "ALARM"),
        (dbr.DBE_PROPERTY, "PROPERTY")]
MASKS = list(range(1, 16))

# (field, value): within MDEL, VALUE, VALUE+LOG, within MDEL, into alarm, VALUE only,
# out of alarm, two property changes, into alarm again.
STEPS = [("", 0.5), ("", 2.0), ("", 6.0), ("", 6.5), ("", 55.0), ("", 54.0), ("", 20.0),
         (".HIGH", 60.0), (".EGU", "cm"), ("", 70.0)]

GET_MODES = {"forwarded": "gateSetGetMode gw upstream 0", "getcache": "gateSetGetMode gw cache 0"}


def mask_name(mask: int) -> str:
    return "|".join(name for bit, name in BITS if mask & bit)


def connect(pvname: str) -> int:
    chid = ca.create_channel(pvname)
    assert ca.connect_channel(chid, timeout=10.0), f"{pvname} doesn't connect"
    return chid


def summary(event: dict) -> Tuple:
    return (event["value"], event["severity"], event["units"])


@pytest.mark.parametrize("mode", GET_MODES)
def test_all_mask_combinations_at_once(mode: str):
    events: Dict[Tuple[str, int], List[dict]] = {
        (side, mask): [] for side in ("ioc", "gateway") for mask in MASKS
    }
    cond = threading.Condition()

    def on_change(side: str, mask: int, **kwargs):
        with cond:
            events[(side, mask)].append(kwargs)
            cond.notify_all()

    def quiet():
        """Until no update has come for 0.5 s."""
        with cond:
            while cond.wait(timeout=0.5):
                pass

    with conftest.custom_environment(ACCESS, PVLIST, db_contents=DB,
                                     gateway_commands=[GET_MODES[mode]]):
        chids = {"ioc": connect("ioc:mk:val"), "gateway": connect("gateway:mk:val")}
        # Keep pyepics' callback references alive while subscribed.
        subscriptions = [
            ca.create_subscription(chids[side], mask=mask, use_ctrl=True,
                                   callback=functools.partial(on_change, side, mask))
            for mask in MASKS for side in chids
        ]
        with cond:
            assert cond.wait_for(lambda: all(events.values()), timeout=15.0), \
                "not every monitor got its initial update"
        quiet()

        for field, value in STEPS:
            ca.put(connect("ioc:mk:val" + field), value, wait=True, timeout=5.0)
            quiet()

        mismatches = []
        for mask in MASKS:
            ioc = [summary(e) for e in events[("ioc", mask)]]
            gateway = [summary(e) for e in events[("gateway", mask)]]
            if gateway != ioc:
                mismatches.append(f"{mask_name(mask)}: IOC {ioc}, gateway {gateway}")
        for subscription in subscriptions:
            ca.clear_subscription(subscription[2])
        assert not mismatches, "\n".join(mismatches)
        # Each mask got what it asked for: the IOC isn't sending everything to everyone.
        assert len(events[("ioc", dbr.DBE_PROPERTY)]) < len(events[("ioc", dbr.DBE_VALUE)])


@pytest.mark.parametrize("mask", [0, 256])
def test_refused_mask(mask: int):
    """A mask Base refuses: the same error from the gateway as from the IOC, then no circuit."""
    replies = {}
    with conftest.custom_environment(ACCESS, PVLIST, db_contents=DB):
        connect("gateway:mk:val")  # a raw claim needs the upstream channel connected
        for side, port, name in (("ioc", config.default_ioc_port, "ioc:mk:val"),
                                 ("gateway", config.default_gateway_port, "gateway:mk:val")):
            with RawCaClient(port) as client:
                sid = client.create_channel(name)
                payload = struct.pack(">fffHH", 0.0, 0.0, 0.0, mask, 0)
                client.send(CA_PROTO_EVENT_ADD, payload, dtype=DBR_DOUBLE, count=1, p1=sid, p2=1)
                header, _ = client.receive(CA_PROTO_ERROR)
                replies[side] = header[5]
                with pytest.raises(ConnectionError):
                    client.sock.settimeout(5.0)
                    client.receive_any()  # closed, as by an IOC
        assert replies["gateway"] == replies["ioc"]
        # The gateway still serves.
        assert ca.get(connect("gateway:mk:val"), timeout=5.0) is not None
