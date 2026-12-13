"""
gateAsTest <server> <pv> <user> <peer> <roles>: the route and access a client would get, like
p4p's <statusprefix>asTest. Runs the gateway with a startup script of such commands (no IOC
or gateStart needed: only routes and access security are evaluated).
"""

import os
import re
import subprocess
import tempfile
import textwrap
from typing import Dict, List, Tuple

import pytest

from . import config

ACF = """\
UAG(ops) { alice }
HAG(cr) { ws1 }
ASG(DEFAULT) { RULE(1, READ) }
ASG(OPS) {
    RULE(1, READ)
    RULE(1, WRITE) { UAG(ops) HAG(cr) }
}
ASG(LVL) {
    RULE(1, READ)
    RULE(0, WRITE) { UAG(ops) }
}
"""

ROUTES = """\
gateAddPV gw "ops:.*" "" OPS 0 ""
gateAddPV gw "lvl0:.*" "" LVL 0 ""
gateAddPV gw "lvl1:.*" "" LVL 1 ""
gateAddPV gw "pub:.*" "" DEFAULT 0 ""
gateAddPV gw "alias:(.*)" "" DEFAULT 0 "pub:$1"
gateAddDeny gw "secret:.*" ""
gateAddDeny gw "pub:x" "192.0.2.1"
"""

# (pv, user, peer, expected access, expected text in the route line)
CASES = [
    ("ops:a", "alice", "ws1", "READ WRITE", "as_group 'OPS', asl 0"),
    ("ops:a", "bob", "ws1", "READ", "as_group 'OPS'"),       # not in UAG(ops)
    ("ops:a", "alice", "ws2", "READ", "as_group 'OPS'"),     # not in HAG(cr)
    ("lvl0:a", "alice", "ws1", "READ WRITE", "asl 0"),
    ("lvl1:a", "alice", "ws1", "READ", "asl 1"),             # RULE(0, ...) needs asl 0
    ("pub:a", "anybody", "127.0.0.1", "READ", "as_group 'DEFAULT'"),
    ("alias:a", "anybody", "127.0.0.1", "READ", "upstream 'pub:a'"),
    ("pub:x", "anybody", "127.0.0.1", "READ", "upstream 'pub:x'"),
    ("pub:x", "anybody", "192.0.2.1", "NONE", "denied"),     # DENY FROM
    ("secret:a", "alice", "ws1", "NONE", "denied"),
    ("unrouted", "alice", "ws1", "NONE", "denied"),
    ("gwtest:pvtotal", "alice", "ws1", "READ", "statistics PV"),
]


def run_script(body: str) -> str:
    with tempfile.TemporaryDirectory() as tmp:
        acf = os.path.join(tmp, "test.acf")
        with open(acf, "wt") as fp:
            fp.write(ACF)
        script = os.path.join(tmp, "st.cmd")
        with open(script, "wt") as fp:
            fp.write(body.replace("@ACF@", acf))
        out = subprocess.run(
            [config.gateway_executable, script],
            input=b"exit\n", stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=30,
        ).stdout.decode(errors="replace")
    return re.sub(r"\x1b\[[0-9;]*m", "", out)


def results(out: str) -> List[Tuple[str, str, str]]:
    """(header, route line, access line) per gateAsTest answer, in order."""
    blocks = []
    for block in out.split("gateAsTest: server ")[1:]:
        lines = block.splitlines()
        route = next((l for l in lines if l.strip().startswith(("route:", "statistics PV"))), "")
        access = next((l for l in lines if l.strip().startswith("access:")), "")
        blocks.append((lines[0], route.strip(), access.strip()))
    return blocks


def script(setup: str, cases: List[Tuple[str, str, str]], roles: str = '""') -> str:
    commands = "".join(f'gateAsTest gw "{pv}" "{user}" "{peer}" {roles}\n' for pv, user, peer in cases)
    return textwrap.dedent(
        """\
        gateCreateClient default localhost 0 0
        gateCreateServer gw 127.0.0.1 default "" 0 0
        """
    ) + setup + commands


def test_route_and_access():
    out = run_script(script("gateLoadAccess @ACF@\ngateInitStats gw gwtest:\n" + ROUTES,
                            [c[:3] for c in CASES]))
    got = results(out)
    assert len(got) == len(CASES), out
    for (pv, user, peer, access, route), (header, route_line, access_line) in zip(CASES, got):
        assert f"'{pv}'" in header and f"'{user}'" in header, header
        assert route in route_line, f"{pv}/{user}/{peer}: {route_line}"
        assert access_line.split(" (")[0] == f"access: {access}", f"{pv}/{user}/{peer}: {access_line}"


def test_without_access_security():
    out = run_script(script(ROUTES, [("ops:a", "bob", "ws2")]))
    (_, _, access_line), = results(out)
    assert access_line == "access: READ WRITE (no access security file loaded)"


def test_read_only_configuration():
    with tempfile.NamedTemporaryFile(mode="wt", suffix=".json", delete=False) as cfg:
        cfg.write('{"version": 2, "readOnly": true, "clients": [{"name": "c", "addrlist": "",'
                  ' "autoaddrlist": false}], "servers": [{"name": "gw", "clients": ["c"],'
                  ' "interface": ["127.0.0.1"], "serverport": 0}]}')
    try:
        out = run_script(f"gateLoadConfig {cfg.name}\ngateAsTest gw anything alice ws1 \"\"\n")
    finally:
        os.unlink(cfg.name)
    (_, _, access_line), = results(out)
    assert access_line == "access: READ (the configuration is readOnly)"


def test_roles_are_ignored():
    out = run_script(script("gateLoadAccess @ACF@\n" + ROUTES, [("ops:a", "bob", "ws1")],
                            roles='"operators,staff"'))
    assert "roles 'operators,staff' ignored" in out
    (_, _, access_line), = results(out)
    assert access_line == "access: READ"


def test_unknown_server():
    out = run_script('gateAsTest nosuch pv user host ""\n')
    assert "gateAsTest: no server 'nosuch'" in out
