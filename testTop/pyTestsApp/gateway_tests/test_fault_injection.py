"""
libca requests that fail to be sent, made to happen by `gateInjectFault <site> <count>` in a
gateway built with -DGATE_FAULT_INJECT (CI's coverage and ASan jobs; skipped otherwise): the
error paths no IOC can reach. Upstream is the scripted IOC (`scripted_ioc.py`).

- subscribe: a data subscription isn't made -- the gateway's own (the claim waits for data in
  vain) or a client's monitor's (it gets no updates); the sweep retries about once a second.
- prop-subscribe: the property watcher isn't made, so claims don't wait for metadata (there
  is none); the sweep retries it.
- meta-get: the metadata refresh after a DBE_PROPERTY event can't be sent; the event is
  delivered anyway.
- get / put / put-callback: the client gets a failure; the next request works.
"""

import contextlib
import struct
import time
from typing import Generator

import pytest
from epics import ca

from . import config, conftest
from .test_error_replies import (CA_PROTO_ERROR, CA_PROTO_WRITE, DBR_DOUBLE, ECA_PUTFAIL,
                                 RawCaClient)
from .test_queue_limits import command, wait_for_output

CA_PROTO_WRITE_NOTIFY = 19
ECA_NORMAL = 1
PVS = ["sc:a", "sc:b", "sc:c", "sc:d"]
CLAIM_WAIT = 10.0


@pytest.fixture(scope="module")
def fault_injection_supported() -> bool:
    """Was the gateway built with -DGATE_FAULT_INJECT? Only then is the command registered."""
    with open(config.gateway_executable, "rb") as fp:
        return b"gateInjectFault" in fp.read()


@pytest.fixture(autouse=True)
def needs_fault_injection(fault_injection_supported: bool):
    if not fault_injection_supported:
        pytest.skip("gateway built without -DGATE_FAULT_INJECT")


@contextlib.contextmanager
def faults_env(getcache: bool) -> Generator[tuple, None, None]:
    with (
        conftest.run_scripted_ioc(*PVS) as ioc,
        conftest.run_gateway(access="", pvlist="", server_options={"getcache": getcache})
        as gateway,
        conftest.gateway_channel_access_env(),
    ):
        yield ioc, gateway


def inject(gateway, site: str, count: int = 1):
    mark = command(gateway, f"gateInjectFault {site} {count}")
    wait_for_output(gateway, rf"gateInjectFault: '{site}' fails", mark)


def connect(pvname: str):
    t0 = time.monotonic()
    chid = ca.create_channel(pvname)
    assert ca.connect_channel(chid, timeout=CLAIM_WAIT + 5.0), f"{pvname} doesn't connect"
    return chid, time.monotonic() - t0


def get_fails(chid: int, **kwargs) -> bool:
    try:
        ca.get(chid, timeout=5.0, **kwargs)
    except ca.ChannelAccessGetFailure:
        return True
    return False


def test_unknown_site():
    with faults_env(False) as (_, gateway):
        mark = command(gateway, "gateInjectFault nonsense 1")
        wait_for_output(gateway, r"unknown site 'nonsense' \(sites: subscribe, prop-subscribe", mark)
        mark = command(gateway, "gateInjectFault get -1")
        wait_for_output(gateway, r"'get' fails always", mark)
        mark = command(gateway, "gateInjectFault get 0")
        wait_for_output(gateway, r"'get' fails never", mark)


def wait_until(condition, what: str, timeout: float = 5.0):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, what
        time.sleep(0.1)


def test_data_subscription_retried():
    with faults_env(True) as (ioc, gateway):
        inject(gateway, "subscribe", -1)
        chid, took = connect("sc:a")
        assert took >= CLAIM_WAIT - 1.0  # waited for data in vain
        assert get_fails(chid)  # nothing cached
        ioc.command("put sc:a 3")
        inject(gateway, "subscribe", 0)
        # The sweep retries about once a second.
        wait_until(lambda: not get_fails(chid), "the data subscription wasn't retried")
        assert ca.get(chid, timeout=5.0) == 3.0


def test_claim_gets_retried_data_subscription():
    """A claim waiting for data gets it from the retry, not only after its 10 s."""
    with faults_env(True) as (_, gateway):
        # Twice: a claim creates the data subscription, then (re)subscribes every one that has
        # no upstream subscription yet, which retries a single failure at once.
        inject(gateway, "subscribe", 2)
        chid, took = connect("sc:a")
        assert took < CLAIM_WAIT / 2
        assert ca.get(chid, timeout=5.0) == 0.0


def test_property_watcher_retried():
    with faults_env(True) as (_, gateway):
        inject(gateway, "prop-subscribe", -1)
        chid, took = connect("sc:b")
        assert took < CLAIM_WAIT / 2  # no metadata to wait for
        assert ca.get(chid, timeout=5.0) == 0.0
        assert ca.get_ctrlvars(chid, timeout=5.0)["units"] == ""  # none cached
        inject(gateway, "prop-subscribe", 0)
        wait_until(lambda: ca.get_ctrlvars(chid, timeout=5.0)["units"] == "mm",
                   "the property watcher wasn't retried")


def test_monitor_subscription_retried():
    """A client's monitor (a mask of its own: its own upstream subscription) gets its updates."""
    with faults_env(False) as (ioc, gateway):
        chid, _ = connect("sc:a")
        inject(gateway, "subscribe", -1)
        values = []
        # Keep pyepics' callback reference alive while subscribed.
        subscription = ca.create_subscription(chid, mask=ca.dbr.DBE_VALUE,
                                              callback=lambda **kw: values.append(kw["value"]))
        ioc.command("put sc:a 1")
        time.sleep(1.5)
        assert values == []  # no upstream subscription, no updates
        inject(gateway, "subscribe", 0)
        wait_until(lambda: values == [1.0], "the monitor's subscription wasn't retried")
        ioc.command("put sc:a 2")
        wait_until(lambda: values == [1.0, 2.0], "no update after the retry")
        ca.clear_subscription(subscription[2])


def test_property_event_delivered_without_refresh():
    with faults_env(False) as (ioc, gateway):
        chid, _ = connect("sc:c")
        units = []
        # Keep pyepics' callback reference alive while subscribed.
        subscription = ca.create_subscription(chid, mask=ca.dbr.DBE_PROPERTY, use_ctrl=True,
                                              callback=lambda **kw: units.append(kw["units"]))
        deadline = time.monotonic() + 5.0
        while not units and time.monotonic() < deadline:
            time.sleep(0.05)
        inject(gateway, "meta-get")
        ioc.command("units sc:c cm")
        deadline = time.monotonic() + 5.0
        while len(units) < 2 and time.monotonic() < deadline:
            time.sleep(0.05)
        assert len(units) == 2, "the property event wasn't delivered"
        # The metadata comes from the property watcher's own event, whichever arrives first.
        deadline = time.monotonic() + 5.0
        while ca.get_ctrlvars(chid, timeout=5.0)["units"] != "cm":
            assert time.monotonic() < deadline
            time.sleep(0.1)
        ca.clear_subscription(subscription[2])


def test_forwarded_get_fails_once():
    with faults_env(False) as (_, gateway):
        chid, _ = connect("sc:d")
        inject(gateway, "get")
        assert get_fails(chid)
        assert ca.get(chid, timeout=5.0) == 0.0


def test_put_fails_once():
    with faults_env(False) as (_, gateway):
        chid, _ = connect("sc:d")
        with RawCaClient() as client:
            sid = client.create_channel("sc:d")
            inject(gateway, "put")
            client.send(CA_PROTO_WRITE, struct.pack(">d", 7.0), dtype=DBR_DOUBLE, count=1, p1=sid)
            header, _ = client.receive(CA_PROTO_ERROR)
            assert header[5] == ECA_PUTFAIL
            assert ca.get(chid, timeout=5.0) == 0.0
            client.send(CA_PROTO_WRITE, struct.pack(">d", 8.0), dtype=DBR_DOUBLE, count=1, p1=sid)
            deadline = time.monotonic() + 5.0
            while ca.get(chid, timeout=5.0) != 8.0:
                assert time.monotonic() < deadline, "the next put didn't arrive"
                time.sleep(0.1)


def test_put_callback_fails_once():
    with faults_env(False) as (_, gateway):
        chid, _ = connect("sc:d")
        with RawCaClient() as client:
            sid = client.create_channel("sc:d")
            inject(gateway, "put-callback")
            statuses = []
            for ioid, value in ((1, 5.0), (2, 6.0)):
                client.send(CA_PROTO_WRITE_NOTIFY, struct.pack(">d", value), dtype=DBR_DOUBLE,
                            count=1, p1=sid, p2=ioid)
                header, _ = client.receive(CA_PROTO_WRITE_NOTIFY)
                assert header[5] == ioid
                statuses.append(header[4])
            assert statuses[0] != ECA_NORMAL and statuses[1] == ECA_NORMAL
        assert ca.get(chid, timeout=5.0) == 6.0
