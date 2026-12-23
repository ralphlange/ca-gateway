"""
gateStart when it can't use its interfaces: a GW Server whose port is taken is named and the
others are served; without any interface left the gateway exits with an error (it used to stay,
suspended, serving nothing and with a dead console), so that procServ or systemd notices.
"""

import contextlib
import os
import socket
import subprocess
import tempfile

import pytest

from . import config, conftest
from .test_config_errors import cfg, run, server
from .test_error_replies import RawCaClient
from .test_procserv import gateway_with_script

PORT = config.default_gateway_port
RUNNING = "gateStart: CA server running"


@contextlib.contextmanager
def port_taken(address: str, port: int = PORT):
    with socket.socket() as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((address, port))
        sock.listen(1)
        yield


def test_no_interface_left():
    """The gateway ends, with status 1 and its messages printed, though stdin stays open."""
    with tempfile.TemporaryDirectory() as tmp, port_taken("127.0.0.1"):
        with open(os.path.join(tmp, "gw.json"), "w") as f:
            f.write(cfg())
        script = os.path.join(tmp, "st.cmd")
        with open(script, "w") as f:
            f.write("gateLoadConfig gw.json\ngateStart\n")
        with gateway_with_script(script) as proc:
            try:
                status = proc.wait(timeout=15.0)
            except subprocess.TimeoutExpired:
                pytest.fail("the gateway is still there")
            out = proc.stdout.read().decode(errors="replace")
        assert status == 1, out
        assert f"can't bind 127.0.0.1:{PORT}" in out, out
        assert "gateStart: can't serve on any interface, exiting" in out, out
        assert RUNNING not in out, out


def test_one_server_skipped():
    """The GW Server on the taken address is named; the other one is served."""
    with port_taken("127.0.0.2"), conftest.run_gateway(extra_commands=[
        f"gateCreateServer gw2 127.0.0.2 default '' 0 {PORT}",
    ]) as gateway:
        with RawCaClient() as client:
            client.read(client.create_channel("gwtest:pvtotal"))
        out = b"".join(gateway.output).decode(errors="replace")
        assert f"gateStart: error: server 'gw2' is not served on 127.0.0.2:{PORT}" in out, out
        assert "server 'gw' is not served" not in out, out
        assert f"{RUNNING}, but without 1 of its interfaces" in out, out


def test_default_port_moves():
    """A GW Server on rsrv's default port gets another TCP port instead, as an IOC does: that is
    served, so not reported."""
    with port_taken("127.0.0.1"), conftest.context_set_env("EPICS_CAS_SERVER_PORT", str(PORT)):
        out = run(["gateLoadConfig {dir}/gw.json", "gateStart"], {"gw.json": cfg()})
    assert "Configured TCP port was unavailable" in out, out
    assert "is not served" not in out, out
    assert RUNNING in out and "but without" not in out, out


def test_all_served():
    out = run(["gateLoadConfig {dir}/gw.json", "gateStart", "gateStart"], {
        "gw.json": cfg(servers=[server(), server(name="gw2", serverport=PORT + 1)])})
    assert "is not served" not in out and "but without" not in out, out
    assert out.count(RUNNING) == 1 and "gateStart: already started" in out, out
