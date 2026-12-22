"""
"EPICS_CA*" keys in the configuration file, as p4p's "EPICS_PVA*" keys:

- a client's EPICS_CA_* keys are set for its own CA context only, overriding its other keys;
- a server's EPICS_CAS_* keys for its interfaces override its keys of the same meaning;
- its keys for all of the CA server (e.g. EPICS_CAS_BEACON_PERIOD) are set at gateStart, and
  servers giving different values are refused;
- keys with no effect are reported and ignored.
"""

import contextlib
import json
import os
import subprocess
import tempfile
import threading
import time
from typing import Any, Dict, Generator, List

import epics

from . import config, conftest
from .test_upstream_disconnect import BeaconListener

IOC_PORT = config.default_ioc_port
GATEWAY_PORT = config.default_gateway_port


class Gateway:
    """The gateway on a configuration file, its output collected."""

    def __init__(self, cfg: Dict[str, Any], directory: str):
        path = os.path.join(directory, "gw.json")
        with open(path, "w") as f:
            json.dump(cfg, f, indent=2)
        script = os.path.join(directory, "st.cmd")
        with open(script, "w") as f:
            f.write(f"gateLoadConfig {path}\ngateStart\n")
        self.proc = subprocess.Popen(
            [config.gateway_executable, script], stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, cwd=directory)
        self.lines: List[str] = []
        self.thread = threading.Thread(target=self._read, daemon=True)
        self.thread.start()

    def _read(self):
        for raw in self.proc.stdout:
            self.lines.append(raw.decode(errors="replace").rstrip())

    @property
    def output(self) -> str:
        return "\n".join(self.lines)

    def wait_for(self, text: str, timeout: float = 15.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if text in self.output:
                return True
            if self.proc.poll() is not None:
                break
            time.sleep(0.1)
        return text in self.output

    def close(self):
        if self.proc.poll() is None:
            self.proc.stdin.close()  # EOF: the shell ends, and with it the gateway
            try:
                self.proc.wait(timeout=10.0)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.thread.join()


@contextlib.contextmanager
def gateway(cfg: Dict[str, Any]) -> Generator[Gateway, None, None]:
    with tempfile.TemporaryDirectory() as tmp:
        gw = Gateway(cfg, tmp)
        try:
            yield gw
        finally:
            gw.close()


def server(**keys) -> Dict[str, Any]:
    s = {"name": "gw", "clients": ["good"], "interface": ["127.0.0.1"],
         "serverport": GATEWAY_PORT, "statusprefix": "gwtest:",
         "addrlist": "127.0.0.1:9", "autoaddrlist": False}  # beacons: the discard port
    s.update(keys)
    return s


def get(pvname: str, timeout: float = 5.0):
    chid = epics.ca.create_channel(pvname)
    try:
        if not epics.ca.connect_channel(chid, timeout=timeout):
            return None
        return epics.ca.get(chid, timeout=5.0)
    finally:
        epics.ca.clear_channel(chid)


def test_client_keys():
    """A client's EPICS_CA_ADDR_LIST overrides its addrlist/serverport, for it alone."""
    cfg = {
        "version": 2,
        "clients": [
            # Wrong port: finds nothing, unless EPICS_CA_ADDR_LIST overrides the address list.
            {"name": "good", "addrlist": "127.0.0.1", "autoaddrlist": False, "serverport": 9,
             "EPICS_CA_ADDR_LIST": f"127.0.0.1:{IOC_PORT}", "EPICS_CA_CONN_TMO": 30,
             "EPICS_CA_BEACON_PERIOD": "5"},
            {"name": "plain", "addrlist": "127.0.0.1", "autoaddrlist": False, "serverport": 9},
        ],
        "servers": [server(clients=["good", "plain"], pvs=[
            {"pattern": "good:(.*)", "client": "good", "target": "ioc:$1"},
            {"pattern": "plain:(.*)", "client": "plain", "target": "ioc:$1"},
            {"pattern": "gwtest:.*"},
        ])],
    }
    with conftest.run_ioc(), conftest.gateway_channel_access_env(), gateway(cfg) as gw:
        assert gw.wait_for("gateStart: CA server running"), gw.output
        assert get("good:passive0", timeout=10.0) is not None, gw.output
        assert get("plain:passive0", timeout=3.0) is None
        assert (f"client 'good' created (addrlist='127.0.0.1' autoaddrlist=0 serverport=9 "
                f"EPICS_CA_ADDR_LIST='127.0.0.1:{IOC_PORT}' EPICS_CA_CONN_TMO='30')") in gw.output
        assert ('"EPICS_CA_BEACON_PERIOD" ignored: the CA client library doesn\'t read it'
                in gw.output)


def test_server_keys():
    """A server's EPICS_CAS_SERVER_PORT overrides its serverport; EPICS_CAS_BEACON_PERIOD is
    set for the CA server; EPICS_CA_ADDR_LIST has no effect and is reported."""
    cfg = {
        "version": 2,
        "clients": [{"name": "good", "addrlist": "127.0.0.1", "autoaddrlist": False,
                     "serverport": IOC_PORT}],
        "servers": [],
    }
    listener = BeaconListener()
    try:
        cfg["servers"] = [server(serverport=9, addrlist=f"127.0.0.1:{listener.port}",
                                 EPICS_CAS_SERVER_PORT=str(GATEWAY_PORT),
                                 EPICS_CAS_BEACON_PERIOD=1.0, EPICS_CA_ADDR_LIST="10.0.0.1")]
        with conftest.run_ioc(), conftest.gateway_channel_access_env(), gateway(cfg) as gw:
            assert gw.wait_for("gateStart: CA server running"), gw.output
            assert "gateStart: EPICS_CAS_BEACON_PERIOD=1" in gw.output
            assert ('"EPICS_CA_ADDR_LIST" ignored: not a setting of the gateway\'s CA server '
                    '(beacons: "addrlist", "autoaddrlist")') in gw.output
            assert get("gwtest:pvtotal", timeout=10.0) is not None  # on GATEWAY_PORT
            # After the start-up sequence, beacons come every second (default: 15 s).
            time.sleep(4.0)
            mark = time.monotonic()
            time.sleep(4.5)
            beacons = listener.since(mark)
            assert len(beacons) >= 3, beacons
            assert all(b - a < 1.5 for a, b in zip(beacons, beacons[1:])), beacons
    finally:
        listener.close()


def test_servers_disagreeing():
    """Servers with different values for the whole CA server: the file isn't loaded."""
    cfg = {
        "version": 2,
        "clients": [{"name": "good", "addrlist": "127.0.0.1", "autoaddrlist": False,
                     "serverport": IOC_PORT}],
        "servers": [
            server(EPICS_CAS_BEACON_PERIOD="2"),
            server(name="gw2", serverport=GATEWAY_PORT + 1, EPICS_CAS_BEACON_PERIOD="3",
                   statusprefix="gwtest2:"),
        ],
    }
    with gateway(cfg) as gw:
        assert gw.wait_for("not loaded"), gw.output
        assert ("server 'gw2' and server 'gw': different EPICS_CAS_BEACON_PERIOD ('3', '2'), "
                "which the CA server has once for all servers") in gw.output
        assert gw.wait_for("gateStart: no servers defined"), gw.output


def test_bad_values():
    cfg = {
        "version": 2,
        "clients": [{"name": "good", "EPICS_CA_MAX_ARRAY_BYTES": {"a": 1}}],
        "servers": [server(EPICS_CAS_SERVER_PORT="http")],
    }
    with gateway(cfg) as gw:
        assert gw.wait_for("not loaded"), gw.output
        assert ('"EPICS_CA_MAX_ARRAY_BYTES" must be a string, a number, true/false or a list '
                'of strings') in gw.output
        assert '"EPICS_CAS_SERVER_PORT" must be a port number' in gw.output


def server_config(**keys) -> Dict[str, Any]:
    return {
        "version": 2,
        "clients": [{"name": "good", "addrlist": "127.0.0.1", "autoaddrlist": False,
                     "serverport": IOC_PORT}],
        "servers": [server(**keys)],
    }


def test_server_interface_and_beacon_keys():
    """EPICS_CAS_INTF_ADDR_LIST (here as a list) overrides interface,
    EPICS_CAS_BEACON_ADDR_LIST overrides addrlist."""
    listener = BeaconListener()
    try:
        cfg = server_config(EPICS_CAS_INTF_ADDR_LIST=["127.0.0.2", "127.0.0.3"],
                            EPICS_CAS_BEACON_ADDR_LIST=f"127.0.0.1:{listener.port}",
                            EPICS_CAS_AUTO_BEACON_ADDR_LIST=False)
        with gateway(cfg) as gw:
            assert gw.wait_for("gateStart: CA server running"), gw.output
            assert (f"starting the CA server on 127.0.0.2:{GATEWAY_PORT} "
                    f"127.0.0.3:{GATEWAY_PORT}") in gw.output, gw.output
            deadline = time.monotonic() + 5.0
            while not listener.since(0) and time.monotonic() < deadline:
                time.sleep(0.1)
            assert listener.since(0), "no beacons at EPICS_CAS_BEACON_ADDR_LIST"
            for address, served in (("127.0.0.3", True), ("127.0.0.1", False)):
                with conftest.context_set_env("EPICS_CA_AUTO_ADDR_LIST", "NO"), \
                        conftest.context_set_env("EPICS_CA_ADDR_LIST",
                                                 f"{address}:{GATEWAY_PORT}"):
                    conftest.reset_libca()
                    value = get("gwtest:pvtotal", timeout=5.0 if served else 2.0)
                    assert (value is not None) == served, (address, gw.output)
    finally:
        listener.close()


def beacon_destinations(**keys) -> List[str]:
    """Where the CA server sends its beacons, from its report ("casr")."""
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "gw.json")
        with open(path, "w") as f:
            json.dump(server_config(**keys), f)
        script = os.path.join(tmp, "st.cmd")
        with open(script, "w") as f:
            f.write(f"gateLoadConfig {path}\ngateStart\ncasr 1\n")
        out = subprocess.run([config.gateway_executable, script], stdin=subprocess.DEVNULL,
                             capture_output=True, timeout=30.0, cwd=tmp).stdout.decode()
    lines = out.splitlines()
    start = [i for i, line in enumerate(lines) if line.startswith("Sending CAS-beacons to")]
    assert len(start) == 1, out
    count = int(lines[start[0]].split()[3])
    return [line.strip() for line in lines[start[0] + 1:start[0] + 1 + count]]


def test_server_auto_beacon_key():
    """EPICS_CAS_AUTO_BEACON_ADDR_LIST overrides autoaddrlist, both ways: beacons go only to
    the address list, or to the interface's own destination as well."""
    only_listed = beacon_destinations(autoaddrlist=True, EPICS_CAS_AUTO_BEACON_ADDR_LIST="no")
    assert only_listed == ["127.0.0.1:9"]
    both = beacon_destinations(autoaddrlist=False, EPICS_CAS_AUTO_BEACON_ADDR_LIST="YES")
    assert "127.0.0.1:9" in both and len(both) > 1


def test_server_ignore_key():
    """EPICS_CAS_IGNORE_ADDR_LIST overrides ignoreaddr: searches from there go unanswered."""
    for ignored, override, served in (("192.0.2.1", "127.0.0.1", False),
                                      ("127.0.0.1", "192.0.2.1 192.0.2.2", True)):
        cfg = server_config(ignoreaddr=[ignored], EPICS_CAS_IGNORE_ADDR_LIST=override)
        with conftest.gateway_channel_access_env(), gateway(cfg) as gw:
            assert gw.wait_for("gateStart: CA server running"), gw.output
            value = get("gwtest:pvtotal", timeout=5.0 if served else 2.0)
            assert (value is not None) == served, (override, gw.output)


def test_server_ignored_keys():
    """EPICS_CA_* keys that aren't the CA server's: reported, naming the one to use."""
    cfg = server_config(EPICS_CA_SERVER_PORT=9, EPICS_CA_BEACON_PERIOD=1,
                        EPICS_CA_REPEATER_PORT=9, EPICS_CA_CONN_TMO=30)
    with gateway(cfg) as gw:
        assert gw.wait_for("gateStart: CA server running"), gw.output
        assert f"starting the CA server on 127.0.0.1:{GATEWAY_PORT}" in gw.output
        for name, hint in (("EPICS_CA_SERVER_PORT", ' ("serverport")'),
                           ("EPICS_CA_BEACON_PERIOD", " (EPICS_CAS_BEACON_PERIOD)"),
                           ("EPICS_CA_REPEATER_PORT", " (EPICS_CAS_BEACON_PORT)"),
                           ("EPICS_CA_CONN_TMO", "")):
            assert (f'"{name}" ignored: not a setting of the gateway\'s CA server{hint}\n'
                    in gw.output + "\n"), gw.output


def test_list_of_non_strings():
    with gateway(server_config(EPICS_CAS_INTF_ADDR_LIST=["127.0.0.1", 2])) as gw:
        assert gw.wait_for("not loaded"), gw.output
        assert '"EPICS_CAS_INTF_ADDR_LIST" must contain strings' in gw.output
