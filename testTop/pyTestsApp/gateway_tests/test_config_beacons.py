"""
A configuration change while serving -- a route command, gateLoadPVList, gateLoadAccess --
sends a beacon anomaly, as the classic Gateway did after rereading its pvlist and access file:
clients still searching for names that were hidden find them at once. The reconnect inhibit
time (gateSetReconnectInhibit) applies, as to the anomalies for upstream reconnects.
"""

import contextlib
import os
import tempfile
import time
from typing import Generator, List

import pytest

from . import config, conftest
from .test_upstream_disconnect import BeaconListener

ACCESS = "ASG(DEFAULT) {\n    RULE(1,READ)\n    RULE(1,WRITE)\n}\n"


@contextlib.contextmanager
def beacon_env(monkeypatch, inhibit: float) -> Generator[tuple, None, None]:
    # Short steady-state beacon period, inherited by the gateway: a burst stands out at once.
    monkeypatch.setenv("EPICS_CAS_BEACON_PERIOD", "2.0")
    listener = BeaconListener()
    try:
        with conftest.run_gateway(
            beacon_addrlist=f"127.0.0.1:{listener.port}",
            extra_commands=[f"gateSetReconnectInhibit {inhibit}"],
        ) as gateway:
            listener.wait_until_quiet()
            yield gateway, listener
    finally:
        listener.close()


def command(gateway, line: str):
    gateway.stdin.write((line + "\n").encode())
    gateway.stdin.flush()


def burst_after(listener: BeaconListener, mark: float, timeout: float = 5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        t = listener.burst_since(mark)
        if t is not None:
            return t
        time.sleep(0.2)
    return None


def change_commands(tmp: str) -> List[str]:
    acf = os.path.join(tmp, "new.acf")
    with open(acf, "w") as f:
        f.write(ACCESS)
    pvlist = os.path.join(tmp, "new.pvlist")
    with open(pvlist, "w") as f:
        f.write("newer:.* ALLOW\n")
    return [
        'gateAddPV gw "new:.*" "" DEFAULT 0 ""',
        'gateAddDeny gw "secret:.*" ""',
        f"gateLoadPVList gw {pvlist}",
        "gateClearRoutes gw",
        f"gateLoadAccess {acf}",
    ]


@pytest.mark.parametrize("which", range(5))
def test_config_change_sends_beacon_anomaly(monkeypatch, which):
    with tempfile.TemporaryDirectory() as tmp, beacon_env(monkeypatch, inhibit=0) as (gateway, listener):
        mark = time.monotonic()
        time.sleep(3.0)
        assert listener.burst_since(mark) is None, "beacon anomaly without a change"
        mark = time.monotonic()
        command(gateway, change_commands(tmp)[which])
        assert burst_after(listener, mark) is not None, "no beacon anomaly after the change"


def test_reconnect_inhibit_applies(monkeypatch):
    """Within the inhibit time, a second change's anomaly waits until it has passed."""
    inhibit = 12.0
    with tempfile.TemporaryDirectory() as tmp, beacon_env(monkeypatch, inhibit=inhibit) as (gateway, listener):
        cmds = change_commands(tmp)
        mark = time.monotonic()
        command(gateway, cmds[0])
        first = burst_after(listener, mark)
        assert first is not None, "no beacon anomaly after the first change"
        listener.wait_until_quiet()
        mark = time.monotonic()
        command(gateway, cmds[1])
        time.sleep(4.0)
        assert listener.burst_since(mark) is None, "beacon anomaly within the inhibit time"
        deferred = burst_after(listener, mark, timeout=inhibit + 5.0)
        assert deferred is not None, "no beacon anomaly once the inhibit time had passed"
        assert deferred - first >= inhibit - 0.5
