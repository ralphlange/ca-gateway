"""
Alarm acknowledgement through the gateway, as the Alarm Handler uses it:

- DBR_STSACK_STRING (status, severity, ackt, acks): a get is forwarded to the IOC, also by a
  server answering other gets from its cache; a monitor has its own upstream subscription of
  that type, created on demand, as with the classic Gateway;
- puts of DBR_PUT_ACKS (acknowledge) and DBR_PUT_ACKT (transient acknowledgement), with and
  without completion callback, reach the IOC.
"""

import contextlib
import tempfile
import threading
import time
from typing import Any, Generator, List

import pytest
from caproto import ChannelType
from caproto.threading.client import Context

from . import config, conftest

# In MINOR alarm from start-up (HIGH), unacknowledged: ACKS = MINOR, ACKT = YES.
DB = """
record(ai, "ioc:ack:val") {
    field(PINI, "YES")
    field(VAL, "10")
    field(HIGH, "5")
    field(HSV, "MINOR")
}
"""


@contextlib.contextmanager
def ack_env(**server_options: Any) -> Generator[Context, None, None]:
    with tempfile.NamedTemporaryFile(mode="wt", suffix=".db") as db:
        db.write(DB)
        db.flush()
        with (
            conftest.run_ioc(db_file=db.name),
            conftest.run_gateway(server_options=server_options),
        ):
            ctx = Context()
            try:
                yield ctx
            finally:
                ctx.disconnect()


def pv_on(ctx: Context, name: str, port: int):
    """A PV of the IOC or of the gateway: caproto searches where the environment says."""
    with (
        conftest.context_set_env("EPICS_CA_AUTO_ADDR_LIST", "NO"),
        conftest.context_set_env("EPICS_CA_ADDR_LIST", f"localhost:{port}"),
    ):
        pv, = ctx.get_pvs(name, timeout=5.0)
        pv.wait_for_connection(timeout=10.0)
    return pv


def stsack(pv) -> tuple:
    """Status, severity, ackt, acks, value (caproto has the value in the metadata)."""
    r = pv.read(data_type=ChannelType.STSACK_STRING, timeout=5.0)
    md = r.metadata
    return (md.status, md.severity, md.ackt, md.acks, md.value)


def ioc_field(ctx: Context, field: str):
    pv = pv_on(ctx, f"ioc:ack:val.{field}", config.default_ioc_port)
    return pv.read(timeout=5.0).data[0]


@pytest.mark.parametrize("getcache", [False, True])
def test_stsack_get(getcache):
    """DBR_STSACK_STRING through the gateway is the IOC's, whatever the server's get mode."""
    with ack_env(getcache=getcache) as ctx:
        direct = pv_on(ctx, "ioc:ack:val", config.default_ioc_port)
        gateway = pv_on(ctx, "gateway:ack:val", config.default_gateway_port)
        expected = stsack(direct)
        assert expected[1:4] == (1, 1, 1)  # MINOR, unacknowledged
        assert stsack(gateway) == expected
        # And DBR_CLASS_NAME, which the cache can't serve either.
        r = gateway.read(data_type=ChannelType.CLASS_NAME, timeout=5.0)
        assert r.metadata.value == b"ai"


def test_stsack_monitor_and_acks_put():
    """A DBR_STSACK_STRING monitor gets the state, and the change once a DBR_PUT_ACKS put
    (with completion callback) through the gateway has acknowledged the alarm."""
    with ack_env() as ctx:
        gateway = pv_on(ctx, "gateway:ack:val", config.default_gateway_port)
        updates: List[tuple] = []
        got = threading.Event()

        def on_update(sub, response):
            md = response.metadata
            updates.append((md.status, md.severity, md.ackt, md.acks))
            got.set()

        sub = gateway.subscribe(data_type=ChannelType.STSACK_STRING, mask=4)  # DBE_ALARM
        sub.add_callback(on_update)
        assert got.wait(10.0), "no initial DBR_STSACK_STRING update"
        assert updates[0][1:] == (1, 1, 1)
        got.clear()

        gateway.write([1], data_type=ChannelType.PUT_ACKS, wait=True, timeout=5.0)
        deadline = time.monotonic() + 10.0
        while (not updates or updates[-1][3] != 0) and time.monotonic() < deadline:
            got.wait(0.5)
        assert updates[-1] == (updates[0][0], 1, 1, 0), updates  # acknowledged: ACKS = NO_ALARM
        assert ioc_field(ctx, "ACKS") == 0
        sub.clear()


def test_ackt_put():
    """DBR_PUT_ACKT (without completion callback) through the gateway reaches the IOC."""
    with ack_env() as ctx:
        gateway = pv_on(ctx, "gateway:ack:val", config.default_gateway_port)
        assert ioc_field(ctx, "ACKT") == 1
        gateway.write([0], data_type=ChannelType.PUT_ACKT, wait=False)
        deadline = time.monotonic() + 5.0
        while ioc_field(ctx, "ACKT") != 0 and time.monotonic() < deadline:
            time.sleep(0.2)
        assert ioc_field(ctx, "ACKT") == 0
        assert stsack(gateway)[2] == 0
