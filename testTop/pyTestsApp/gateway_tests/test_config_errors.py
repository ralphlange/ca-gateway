"""
gateLoadConfig with broken configuration files: each is refused with a message naming the
problem, and nothing of it is applied (the whole file is checked first). Keys that are only
warned about don't stop the rest from loading. No IOC needed: a gateway on a startup script.
"""

import json
import os
import subprocess
import tempfile
from typing import Any, Dict, List, Optional

import pytest

from . import config

PORT = config.default_gateway_port


def run(commands: List[str], files: Dict[str, str], timeout: float = 30.0) -> str:
    """Runs the gateway on a startup script of `commands` (files written first; "{dir}" in a
    command is the directory), and returns its output once its shell has read everything."""
    with tempfile.TemporaryDirectory() as tmp:
        for name, text in files.items():
            with open(os.path.join(tmp, name), "w") as f:
                f.write(text)
        script = os.path.join(tmp, "st.cmd")
        with open(script, "w") as f:
            f.write("\n".join(c.format(dir=tmp) for c in commands) + "\n")
        proc = subprocess.run([config.gateway_executable, script], stdin=subprocess.DEVNULL,
                              capture_output=True, timeout=timeout, cwd=tmp)
        return proc.stdout.decode(errors="replace") + proc.stderr.decode(errors="replace")


def client(**keys) -> Dict[str, Any]:
    c = {"name": "up", "addrlist": "127.0.0.1", "autoaddrlist": False}
    c.update(keys)
    return c


def server(**keys) -> Dict[str, Any]:
    s = {"name": "gw", "clients": ["up"], "interface": ["127.0.0.1"], "serverport": PORT}
    s.update(keys)
    return s


def cfg(clients: Optional[List] = None, servers: Optional[List] = None, **top) -> str:
    d: Dict[str, Any] = {"version": 2}
    d.update(top)
    d["clients"] = [client()] if clients is None else clients
    d["servers"] = [server()] if servers is None else servers
    return json.dumps(d)


def report_servers(out: str) -> List[str]:
    """The servers gateRouteReport lists (its lines, not the log's, start with "server '")."""
    return [line.split("'")[1] for line in out.splitlines() if line.startswith("server '")]


def refused(text: str, expected: str, files: Optional[Dict[str, str]] = None):
    files = dict(files or {})
    files["gw.json"] = text
    out = run(["gateLoadConfig {dir}/gw.json", "gateRouteReport"], files)
    assert expected in out, out
    # A file that doesn't parse as JSON at all gets "failed to parse" instead.
    assert "not loaded" in out or "failed to parse" in out, out
    assert "no servers" in out, f"something was applied:\n{out}"


ACF = "ASG(DEFAULT) {\n    RULE(1,READ)\n}\n"

CASES = {
    # the file itself
    "not JSON": ('{"version": 2, "servers": [', "failed to parse", {}),
    "clients not a list": ('{"clients": {}, "servers": []}', '"clients" must be a list', {}),
    "servers not a list": ('{"clients": [], "servers": 3}', '"servers" must be a list', {}),
    "readOnly not a boolean": (cfg(readOnly="yes"), '"readOnly" must be true or false', {}),
    # clients
    "client not an object": (cfg(clients=[1]), "not an object", {}),
    "client without name": (cfg(clients=[{"addrlist": "x"}]), '"name" missing', {}),
    "client twice": (cfg(clients=[client(), client()]), "defined twice", {}),
    "client provider": (cfg(clients=[client(provider="pva")]), '"provider" must be "ca"', {}),
    "client addrlist type": (cfg(clients=[client(addrlist=5)]),
                             '"addrlist" must be a string or a list of strings', {}),
    "client addrlist items": (cfg(clients=[client(addrlist=["a", 5])]), '"addrlist" must contain strings', {}),
    "client autoaddrlist type": (cfg(clients=[client(autoaddrlist="no")]),
                                 '"autoaddrlist" must be true or false', {}),
    "client serverport type": (cfg(clients=[client(serverport="5064")]), '"serverport" must be an integer', {}),
    # servers
    "server without name": (cfg(servers=[{"clients": ["up"]}]), '"name" missing', {}),
    "server twice": (cfg(servers=[server(), server(serverport=PORT + 1)]), "defined twice", {}),
    "unknown client": (cfg(servers=[server(clients=["nope"])]), "unknown client 'nope'", {}),
    "statusprefix type": (cfg(servers=[server(statusprefix=1)]), '"statusprefix" must be a string', {}),
    "getcache type": (cfg(servers=[server(getcache="yes")]), '"getcache" must be true or false', {}),
    "getholdoff type": (cfg(servers=[server(getholdoff="1")]), '"getholdoff" must be a number', {}),
    "getholdoff negative": (cfg(servers=[server(getholdoff=-1)]), '"getholdoff" can\'t be negative', {}),
    "interface unresolvable": (cfg(servers=[server(interface=["no.such.host.invalid"])]),
                               "can't resolve interface", {}),
    "wildcard and other interface": (cfg(servers=[server(interface=["0.0.0.0", "127.0.0.1"])]),
                                     "can't be combined with others", {}),
    "wildcard next to another server": (
        cfg(servers=[server(interface=["0.0.0.0"]), server(name="gw2", serverport=PORT + 1)]),
        "must be the only server", {}),
    "same address and port": (cfg(servers=[server(), server(name="gw2")]), "is already used by server", {}),
    # access security
    "access unreadable": (cfg(servers=[server(access="missing.acf")]), "can't read access security file", {}),
    "access differs": (cfg(servers=[server(access="a.acf"), server(name="gw2", serverport=PORT + 1, access="b.acf")]),
                       "differs from another server's", {"a.acf": ACF, "b.acf": ACF}),
    "access doesn't parse": (cfg(servers=[server(access="bad.acf")]), "not loaded (access security file)",
                             {"bad.acf": "ASG(DEFAULT) {\n    RULE(1,FROBNICATE)\n"}),
    # pvlist
    "pvlist unreadable": (cfg(servers=[server(pvlist="missing.pvlist")]), "can't read pvlist", {}),
    "pvlist missing command": (cfg(servers=[server(pvlist="p")]), "missing command after pattern", {"p": "a:.*\n"}),
    "pvlist unknown command": (cfg(servers=[server(pvlist="p")]), "unknown command 'PERMIT'", {"p": "a:.* PERMIT\n"}),
    "pvlist capture group": (cfg(servers=[server(pvlist="p")]), "capture groups not permitted with ALLOW",
                             {"p": "a:(.*) ALLOW\n"}),
    "pvlist alias without name": (cfg(servers=[server(pvlist="p")]), "ALIAS without a PV name", {"p": "a:(.*) ALIAS\n"}),
    "pvlist out of range group": (cfg(servers=[server(pvlist="p")]), "out of range substitution \\2",
                                  {"p": "a:(.*) ALIAS b:\\2\n"}),
    "pvlist bad level": (cfg(servers=[server(pvlist="p")]), "access security level 'x' is not a number",
                         {"p": "a:.* ALLOW DEFAULT x\n"}),
    "pvlist evaluation order": (cfg(servers=[server(pvlist="p")]), "invalid evaluation order",
                                {"p": "EVALUATION ORDER ALLOW\n"}),
    "pvlist bad regex": (cfg(servers=[server(pvlist="p")]), "p:1:", {"p": "a:(.* ALLOW\n"}),
    # pvs
    "pvs not a list": (cfg(servers=[server(pvs={})]), '"pvs" must be a list', {}),
    "pvs without pattern": (cfg(servers=[server(pvs=[{"action": "allow"}])]), '"pattern" missing', {}),
    "pvs bad action": (cfg(servers=[server(pvs=[{"pattern": "a", "action": "permit"}])]),
                       '"action" must be "allow" or "deny"', {}),
    "pvs hosts with allow": (cfg(servers=[server(pvs=[{"pattern": "a", "hosts": ["h"]}])]),
                             '"hosts" is only valid with "action":"deny"', {}),
    "pvs client with deny": (cfg(servers=[server(pvs=[{"pattern": "a", "action": "deny", "client": "up"}])]),
                             'is not valid with "action":"deny"', {}),
    "pvs unknown client": (cfg(servers=[server(pvs=[{"pattern": "a", "client": "nope"}])]),
                           "uses unknown client 'nope'", {}),
    "pvs unresolvable host": (cfg(servers=[server(pvs=[{"pattern": "a", "action": "deny",
                                                         "hosts": ["no.such.host.invalid"]}])]),
                              "can't resolve host", {}),
    "pvs target group": (cfg(servers=[server(pvs=[{"pattern": "a:(.*)", "target": "b:$2"}])]),
                         "pvs[0]: bad target 'b:$2' for pattern 'a:(.*)'", {}),
    "pvs target syntax": (cfg(servers=[server(pvs=[{"pattern": "a:(.*)", "target": "b:${1"}])]),
                          "pvs[0]: bad target 'b:${1' for pattern 'a:(.*)'", {}),
    "pvs bad regex": (cfg(servers=[server(pvs=[{"pattern": "a(", "action": "allow"}])]), "a(", {}),
}


@pytest.mark.parametrize("case", sorted(CASES))
def test_refused(case):
    text, expected, files = CASES[case]
    refused(text, expected, files)


def test_missing_file():
    out = run(["gateLoadConfig {dir}/nothing.json", "gateRouteReport"], {})
    assert "could not open" in out and "no servers" in out, out


@pytest.mark.parametrize("text, warning", [
    (cfg(frobnicate=1), 'unknown key "frobnicate" ignored'),
    (cfg(version=3), 'unsupported "version", reading it as version 2'),
    (cfg(statsdb="x"), '"statsdb" ignored'),
    (cfg(clients=[client(bcastport=5076)]), '"bcastport" ignored'),
    (cfg(servers=[server(acf_client="up")]), '"acf_client" ignored'),
    (cfg(clients=[client(EPICS_CA_BEACON_PERIOD="5")]), '"EPICS_CA_BEACON_PERIOD" ignored'),
])
def test_warned_but_loaded(text, warning):
    out = run(["gateLoadConfig {dir}/gw.json", "gateRouteReport"], {"gw.json": text})
    assert warning in out, out
    assert "' loaded" in out and "server 'gw'" in out, out


def test_later_files_checked_against_loaded_ones():
    """A second file is checked against what the first one created; servers can't come after
    gateStart; a refused file changes nothing."""
    first = cfg()
    again = cfg(clients=[], servers=[server(name="gw2")])  # gw's address and port
    dup_client = cfg(clients=[client()], servers=[])
    late = cfg(clients=[], servers=[server(name="gw3", serverport=PORT + 1)])
    out = run([
        "gateLoadConfig {dir}/first.json",
        "gateLoadConfig {dir}/again.json",
        "gateLoadConfig {dir}/dup.json",
        "gateStart",
        "gateLoadConfig {dir}/late.json",
        "gateRouteReport",
    ], {"first.json": first, "again.json": again, "dup.json": dup_client, "late.json": late})
    assert "is already used by server 'gw'" in out, out
    assert "client 'up': already exists" in out, out
    assert "servers can't be added after gateStart" in out, out
    assert report_servers(out) == ["gw"], out
