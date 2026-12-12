"""
Several downstream servers in one gateway, each on its own interface address with its own
upstream clients, routes and statistics PVs (the p4p-style "servers" configuration), and a
route without a client searching all of its server's clients.

The standard server "gw" (127.0.0.1) has no pvlist and only the "default" client (IOC A).
A second server "gw2" on 127.0.0.2 -- part of 127.0.0.0/8, so reachable on Linux without
any setup -- has both IOCs' clients and routes of its own. A third server "gw3" shares
gw's address, on the next port up, with routes of its own.
"""

import contextlib
import tempfile
from typing import Generator

import epics
import pytest

from . import config, conftest

IOC_A_PORT = config.default_ioc_port
IOC_B_PORT = config.default_ioc_port + 10
SERVER2 = "127.0.0.2"
SERVER3_PORT = config.default_gateway_port + 1

IOC_A_DB = """
record(ao, "mcA:val") { field(VAL, "1") }
record(ao, "mcA:other") { field(VAL, "11") }
record(ao, "mcA:third") { field(VAL, "3") }
"""

IOC_B_DB = """
record(ao, "mcB:val") { field(VAL, "2") }
"""

# How long a name that must not be reachable gets to connect anyway.
UNREACHABLE_WAIT = 3.0

GATEWAY_COMMANDS = [
    f"gateCreateClient clientB localhost 0 {IOC_B_PORT}",
    f'gateCreateServer gw2 {SERVER2} "default clientB" "" 0 {config.default_gateway_port}',
    'gateInitStats gw2 "gw2:" ""',
    # No client: searched on both of gw2's clients, the first to connect wins.
    'gateAddPV gw2 "mc.*" "" DEFAULT 0 ""',
    'gateAddDeny gw2 "mcA:other" ""',
    'gateAddPV gw2 "b:(.*)" clientB DEFAULT 0 "mcB:$1"',
    f'gateCreateServer gw3 127.0.0.1 "default" "" 0 {SERVER3_PORT}',
    'gateInitStats gw3 "gw3:" ""',
    'gateAddPV gw3 "mcA:other" "" DEFAULT 0 ""',
]


@contextlib.contextmanager
def ioc_with_db(db_text: str, port: int) -> Generator[None, None, None]:
    with tempfile.NamedTemporaryFile(mode="wt", suffix=".db") as db_fp:
        db_fp.write(db_text)
        db_fp.flush()
        with conftest.run_ioc(db_file=db_fp.name, ioc_port=port):
            yield


@contextlib.contextmanager
def server_env(host: str, port: int = config.default_gateway_port) -> Generator[None, None, None]:
    """Channel Access to one of the gateway's servers only."""
    with (
        conftest.context_set_env("EPICS_CA_AUTO_ADDR_LIST", "NO"),
        conftest.context_set_env("EPICS_CA_ADDR_LIST", f"{host}:{port}"),
    ):
        conftest.reset_libca()
        yield


@pytest.fixture(scope="module")
def two_servers() -> Generator[None, None, None]:
    with (
        ioc_with_db(IOC_A_DB, IOC_A_PORT),
        ioc_with_db(IOC_B_DB, IOC_B_PORT),
        conftest.run_gateway(
            access="", pvlist="", ioc_port=IOC_A_PORT, extra_commands=GATEWAY_COMMANDS
        ),
    ):
        yield


def get_value(pvname: str):
    return conftest.pyepics_caget(pvname, form="native")["value"]


def assert_not_found(pvname: str):
    chid = epics.ca.create_channel(pvname)
    try:
        assert not epics.ca.connect_channel(chid, timeout=UNREACHABLE_WAIT), (
            f"{pvname} is reachable through this server"
        )
    finally:
        epics.ca.clear_channel(chid)


def test_first_server(two_servers):
    """gw: no pvlist, so everything its one client (IOC A) has; its own statistics only."""
    with server_env("127.0.0.1"):
        assert get_value("mcA:val") == 1
        assert get_value("mcA:other") == 11
        assert_not_found("mcB:val")  # not on gw's only client
        assert_not_found("b:val")
        assert_not_found("gw2:pvtotal")
        assert get_value("gwtest:pvtotal") >= 1


def test_second_server(two_servers):
    """gw2: its own routes, both clients, its own statistics only."""
    with server_env(SERVER2):
        assert get_value("mcA:val") == 1  # found through "default"
        assert get_value("mcB:val") == 2  # found through "clientB"
        assert get_value("b:val") == 2  # ALIAS with an explicit client
        assert_not_found("mcA:other")  # DENY on gw2 only
        assert_not_found("other:name")  # no route matches
        assert_not_found("gwtest:pvtotal")
        assert get_value("gw2:connected") >= 2


def test_shared_upstream_channel(two_servers):
    """Both servers serve mcA:val from the same upstream channel."""
    with server_env("127.0.0.1"):
        assert get_value("mcA:val") == 1
        before = get_value("gwtest:connected")
    with server_env(SERVER2):
        assert get_value("mcA:val") == 1
        # The statistics count the whole gateway, on every server: a second upstream
        # connection for mcA:val would show up here. (The search through clientB creates a
        # channel too, but that one never connects.)
        assert get_value("gw2:connected") == before


def test_same_address_other_port(two_servers):
    """gw3 shares gw's address on its own port: its own routes and statistics only."""
    with server_env("127.0.0.1", SERVER3_PORT):
        assert get_value("mcA:other") == 11
        assert_not_found("mcA:val")  # gw serves it, gw3 has no route for it
        assert_not_found("gwtest:pvtotal")
        assert get_value("gw3:pvtotal") >= 1
    with server_env("127.0.0.1"):
        assert_not_found("gw3:pvtotal")


def test_losing_candidates_are_cleared(two_servers):
    """
    gw2 searches mcA:third on both of its clients; once a claim has bound IOC A's channel,
    clientB's (which can never connect) is cleared, so one upstream channel is left, and
    later searches don't bring it back.
    """
    with server_env(SERVER2):
        before = get_value("gw2:pvtotal")
        assert get_value("mcA:third") == 3
        assert get_value("gw2:pvtotal") == before + 1
        # Later searches for it (a new channel each time) use the connected channel and
        # don't recreate clientB's.
        for _ in range(3):
            assert get_value("mcA:third") == 3
        assert get_value("gw2:pvtotal") == before + 1
