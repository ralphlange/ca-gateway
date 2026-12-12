"""
Each upstream client (``gateCreateClient``) has its own CA client context, configured with
its own address list, auto-address-list flag and port -- independent of the other clients
and of the gateway process's own environment.
"""

import contextlib
import tempfile
import time
from typing import Generator, List

import epics
import pytest

from . import config, conftest

IOC_A_PORT = config.default_ioc_port
IOC_B_PORT = config.default_ioc_port + 10

IOC_A_DB = """
record(ao, "mcA:val") { field(VAL, "1") }
record(ao, "mcA:other") { field(VAL, "11") }
"""

IOC_B_DB = """
record(ao, "mcB:val") { field(VAL, "2") }
record(ao, "mcB:other") { field(VAL, "22") }
"""

# How long an upstream search gets to (wrongly) succeed. Searches to localhost resolve within
# milliseconds when the address list is right.
UNREACHABLE_WAIT = 3.0


@contextlib.contextmanager
def ioc_with_db(db_text: str, port: int) -> Generator[None, None, None]:
    with tempfile.NamedTemporaryFile(mode="wt", suffix=".db") as db_fp:
        db_fp.write(db_text)
        db_fp.flush()
        with conftest.run_ioc(db_file=db_fp.name, ioc_port=port):
            yield


@contextlib.contextmanager
def two_iocs_and_gateway(gateway_commands: List[str]) -> Generator[None, None, None]:
    """
    IOC A and IOC B on different ports, and a gateway whose server ("gw") has no pvlist:
    only the routes the test adds with ``gateAddPV gw ...``.
    """
    with (
        ioc_with_db(IOC_A_DB, IOC_A_PORT),
        ioc_with_db(IOC_B_DB, IOC_B_PORT),
        conftest.run_gateway(
            access="", pvlist="", ioc_port=IOC_A_PORT, extra_commands=gateway_commands
        ),
        conftest.gateway_channel_access_env(),
    ):
        yield


def get_value(pvname: str):
    return conftest.pyepics_caget(pvname, form="native")["value"]


def assert_upstream_unreachable(pvname: str):
    """
    No value for ``pvname`` must come through the gateway. (The gateway only answers a
    search once the upstream channel is connected, so the downstream connect normally just
    times out.)
    """
    chid = epics.ca.create_channel(pvname)
    try:
        if epics.ca.connect_channel(chid, timeout=UNREACHABLE_WAIT):
            try:
                value = epics.ca.get(chid, timeout=2.0)
            except epics.ca.ChannelAccessException:
                value = None
            assert value is None, f"{pvname} reached an IOC it shouldn't see: {value!r}"
    finally:
        epics.ca.clear_channel(chid)


def assert_upstream_connected_count(expected: int):
    """
    The gateway's own count of upstream-connected channels (the server's statistics PVs).
    """
    chid = epics.ca.create_channel("gwtest:connected")
    try:
        assert epics.ca.connect_channel(chid, timeout=15.0)
        assert epics.ca.get(chid, timeout=5.0) == expected
    finally:
        epics.ca.clear_channel(chid)


def test_clients_on_different_ports():
    """Each client reaches its own IOC, and only its own IOC."""
    with two_iocs_and_gateway(
        [
            f"gateCreateClient clientA localhost 0 {IOC_A_PORT}",
            f"gateCreateClient clientB localhost 0 {IOC_B_PORT}",
            'gateAddPV gw "^mcA:val$" clientA DEFAULT 0 ""',
            'gateAddPV gw "^mcB:val$" clientB DEFAULT 0 ""',
            # Crossed routes: each name lives only on the *other* client's IOC.
            'gateAddPV gw "^mcB:other$" clientA DEFAULT 0 ""',
            'gateAddPV gw "^mcA:other$" clientB DEFAULT 0 ""',
        ]
    ):
        assert get_value("mcA:val") == 1
        assert get_value("mcB:val") == 2
        assert_upstream_unreachable("mcB:other")
        assert_upstream_unreachable("mcA:other")
        assert_upstream_connected_count(2)


def test_client_definition_order_irrelevant():
    """A later client's address list must not replace an earlier one's."""
    with two_iocs_and_gateway(
        [
            f"gateCreateClient clientB localhost 0 {IOC_B_PORT}",
            'gateAddPV gw "^mcB:val$" clientB DEFAULT 0 ""',
            f"gateCreateClient clientA localhost 0 {IOC_A_PORT}",
            'gateAddPV gw "^mcA:val$" clientA DEFAULT 0 ""',
        ]
    ):
        assert get_value("mcB:val") == 2
        assert get_value("mcA:val") == 1


def test_empty_addr_list_ignores_process_env(monkeypatch: pytest.MonkeyPatch):
    """
    A client with an empty address list and auto_addr=0 searches nowhere, even when the
    gateway process itself was started with an EPICS_CA_ADDR_LIST that reaches an IOC.
    """
    # Inherited by the gateway process (run_gateway copies os.environ).
    monkeypatch.setenv("EPICS_CA_ADDR_LIST", f"localhost:{IOC_A_PORT}")
    monkeypatch.setenv("EPICS_CA_AUTO_ADDR_LIST", "NO")
    with two_iocs_and_gateway(
        [
            f"gateCreateClient explicit localhost 0 {IOC_A_PORT}",
            'gateCreateClient empty "" 0 0',
            'gateAddPV gw "^mcA:val$" explicit DEFAULT 0 ""',
            'gateAddPV gw "^mcA:other$" empty DEFAULT 0 ""',
        ]
    ):
        assert get_value("mcA:val") == 1
        assert_upstream_unreachable("mcA:other")
        assert_upstream_connected_count(1)
