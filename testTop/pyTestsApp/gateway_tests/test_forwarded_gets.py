"""
Gets forwarded to the IOC (the default, as in p4p's gateway), or answered from the cache
("getcache", as by the classic Gateway without -no_cache).

A record posts a value change to its monitors -- the gateway's own subscription included --
only beyond its monitor deadband (MDEL), so within it the cache keeps the last posted value
while the IOC's value has moved on: a get forwarded to the IOC returns the IOC's value, one
from the cache the stale one. "getholdoff" delays a get sent sooner than that after the
previous one; a client going away while its get waits mustn't upset the gateway.
"""

import contextlib
import os
import signal
import subprocess
import sys
import tempfile
import textwrap
import time
from typing import Any, Dict, Generator

import pytest
from epics import ca

from . import config, conftest

# PINI: processed at start-up, so the first put doesn't end an undefined-value alarm (which
# would post the new value with DBE_ALARM, deadband or not).
DB = """
record(ao, "ioc:gt:val") {
    field(PINI, "YES")
    field(MDEL, "10")
    field(PREC, "1")
    field(EGU, "mm")
}
"""


@contextlib.contextmanager
def gets_env(**server_options: Any) -> Generator[Any, None, None]:
    with tempfile.NamedTemporaryFile(mode="wt", suffix=".db") as db:
        db.write(DB)
        db.flush()
        with (
            conftest.run_ioc(db_file=db.name),
            conftest.run_gateway(server_options=server_options) as gateway,
            conftest.gateway_channel_access_env(),
        ):
            yield gateway


def connect(pvname: str) -> int:
    chid = ca.create_channel(pvname)
    assert ca.connect_channel(chid, timeout=10.0), f"{pvname} doesn't connect"
    return chid


def command(gateway, line: str):
    gateway.stdin.write((line + "\n").encode())
    gateway.stdin.flush()


def test_get_within_deadband_from_ioc():
    """By default, a get returns the IOC's value, also within the monitor deadband."""
    with gets_env(getcache=False):
        chid = connect("gateway:gt:val")
        assert ca.get(chid, timeout=5.0) == 0.0
        ca.put(chid, 3.0, wait=True, timeout=5.0)  # within MDEL: no monitor update
        assert ca.get(chid, timeout=5.0) == 3.0
        ctrl = ca.get_ctrlvars(chid, timeout=5.0)
        assert ctrl["units"] == "mm" and ctrl["precision"] == 1
        timed = ca.get_with_metadata(chid, ftype=ca.promote_type(chid, use_time=True), timeout=5.0)
        assert timed["value"] == 3.0


def test_get_within_deadband_from_cache():
    """With "getcache", a get returns the last value the IOC posted: stale within the deadband.
    gateSetGetMode switches at run time."""
    with gets_env(getcache=True) as gateway:
        chid = connect("gateway:gt:val")
        assert ca.get(chid, timeout=5.0) == 0.0
        ca.put(chid, 3.0, wait=True, timeout=5.0)
        time.sleep(0.5)
        assert ca.get(chid, timeout=5.0) == 0.0  # the cache's, not the IOC's

        command(gateway, "gateSetGetMode gw upstream 0")
        deadline = time.monotonic() + 5.0
        while ca.get(chid, timeout=5.0) != 3.0 and time.monotonic() < deadline:
            time.sleep(0.2)
        assert ca.get(chid, timeout=5.0) == 3.0

        command(gateway, "gateSetGetMode gw cache 0")
        ca.put(chid, 4.0, wait=True, timeout=5.0)
        time.sleep(1.0)
        assert ca.get(chid, timeout=5.0) == 0.0


def test_getholdoff():
    """A get sooner than getholdoff after the previous one waits, then gets the IOC's value."""
    holdoff = 2.0
    with gets_env(getcache=False, getholdoff=holdoff):
        chid = connect("gateway:gt:val")
        start = time.monotonic()
        assert ca.get(chid, timeout=5.0) == 0.0
        assert time.monotonic() - start < holdoff / 2
        ca.put(chid, 5.0, wait=True, timeout=5.0)
        assert ca.get(chid, timeout=5.0) == 5.0
        assert time.monotonic() - start >= holdoff - 0.2


CLIENT = textwrap.dedent(
    """\
    import os, sys
    from epics import ca
    chid = ca.create_channel(sys.argv[1])
    assert ca.connect_channel(chid, timeout=10.0)
    ca.get(chid, timeout=5.0)
    ca.get(chid, wait=False)  # held off: pending in the gateway
    ca.poll(0.2)
    print("pending", flush=True)
    if sys.argv[2] == "clear":
        ca.clear_channel(chid)
        ca.poll(0.5)
        print("cleared", flush=True)
    os._exit(0)  # the circuit goes away, any get still pending
    """
)


@pytest.mark.parametrize("how", ["clear", "exit"])
def test_client_gone_while_get_pending(how):
    """A channel cleared, or a client gone, while its get waits for getholdoff: the gateway
    drops the get and goes on serving."""
    with gets_env(getcache=False, getholdoff=3.0) as gateway:
        env = dict(os.environ)
        proc = subprocess.run(
            [sys.executable, "-c", CLIENT, "gateway:gt:val", how],
            env=env, capture_output=True, timeout=30.0,
        )
        assert b"pending" in proc.stdout, proc.stderr.decode(errors="replace")
        time.sleep(4.0)  # past the hold-off time: the dropped get's reply would come now
        assert gateway.poll() is None, "gateway died"
        chid = connect("gateway:gt:val")
        assert ca.get(chid, timeout=10.0) == 0.0
        assert conftest.pyepics_caget("gwtest:pvtotal") is not None
