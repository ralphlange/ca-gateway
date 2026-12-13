"""
Claims (channel creation by a downstream client):

- one whose upstream channel doesn't connect within the claim's wait is refused
  (CA_PROTO_CREATE_CH_FAIL), so the client searches again, rather than granted as a scalar
  DBR_DOUBLE it would stay for good;
- an access security file loaded for the first time while channels exist applies to them:
  they keep working, with their new rights (which their clients are told), and new claims of
  the same PVs work. (Their asLib members and clients didn't exist, as access security was
  inactive when they were made: existing channels crashed the gateway, new claims failed.)
"""

import tempfile
import time

from epics import ca

from . import config, conftest
from .test_error_replies import (CA_PROTO_CREATE_CH_FAIL, CA_PROTO_CREATE_CHAN, CA_MINOR_VERSION,
                                 RawCaClient, pad, raw_client)

READ_ONLY_ACCESS = """\
ASG(DEFAULT) {
   RULE(1,READ)
}
"""


def raw_create(client: RawCaClient, name: str, timeout: float = 20.0):
    """Creates a channel without searching first; returns the reply's header."""
    client.send(CA_PROTO_CREATE_CHAN, pad(name.encode() + b"\0"), p1=1, p2=CA_MINOR_VERSION)
    deadline = time.monotonic() + timeout
    while True:
        client.sock.settimeout(max(0.1, deadline - time.monotonic()))
        header, _ = client.receive_any()
        if header[0] in (CA_PROTO_CREATE_CHAN, CA_PROTO_CREATE_CH_FAIL):
            return header


def test_unconnected_claim_is_refused():
    with conftest.run_ioc(), conftest.run_gateway():
        with raw_client() as client:
            header = raw_create(client, "gateway:no:such:pv")
            assert header[0] == CA_PROTO_CREATE_CH_FAIL, f"claim granted: {header}"
        # A real waveform, claimed the same way, gets the IOC's own type and count.
        with raw_client() as gw, RawCaClient(config.default_ioc_port) as ioc:
            via_gateway = raw_create(gw, "gateway:bigpassivewaveform")
            direct = raw_create(ioc, "ioc:bigpassivewaveform")
            assert via_gateway[0] == direct[0] == CA_PROTO_CREATE_CHAN
            assert (via_gateway[2], via_gateway[3]) == (direct[2], direct[3])


def test_access_security_activated_at_run_time():
    with (
        tempfile.NamedTemporaryFile(mode="wt", suffix=".acf") as acf,
        conftest.run_ioc(),
        conftest.run_gateway(access="") as gateway,
        conftest.gateway_channel_access_env(),
    ):
        acf.write(READ_ONLY_ACCESS)
        acf.flush()
        chid = ca.create_channel("gateway:passive0")
        stat = ca.create_channel("gwtest:pvtotal")
        assert ca.connect_channel(chid, timeout=10.0) and ca.connect_channel(stat, timeout=10.0)
        assert ca.write_access(chid)
        ca.get(chid, timeout=5.0)

        gateway.stdin.write(f"gateLoadAccess {acf.name}\n".encode())
        gateway.stdin.flush()

        # The existing channel learns its new rights, and still works.
        deadline = time.monotonic() + 10.0
        while ca.write_access(chid) and time.monotonic() < deadline:
            ca.poll(0.1)
        assert not ca.write_access(chid), "existing channel kept its write access"
        assert ca.read_access(chid)
        assert ca.get(chid, timeout=5.0) is not None
        assert ca.get(stat, timeout=5.0) is not None
        # A new claim of the same PV works (on its own circuit).
        with raw_client() as client:
            assert raw_create(client, "gateway:passive0")[0] == CA_PROTO_CREATE_CHAN
