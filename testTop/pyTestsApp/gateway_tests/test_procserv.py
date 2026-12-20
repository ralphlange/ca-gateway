"""
Running the gateway like a soft IOC, e.g. under procServ:

- ``gateway st.cmd`` runs the startup script, then reads commands from stdin;
- SIGTERM ends it in an orderly way, as ``exit`` does (status 0, logs flushed);
- under procServ, the console works, and procServ's kill command (with --killsig 15) and
  ``exit`` restart the gateway.

The procServ test is skipped if procServ isn't installed.
"""

import contextlib
import os
import shutil
import signal
import socket
import subprocess
import tempfile
import textwrap
import time
from typing import Generator, Optional

import epics
import pytest

from . import config, conftest

GATEWAY_PORT = config.default_gateway_port
PROCSERV_PORT = config.default_gateway_port + 40

ACCESS = """\
ASG(DEFAULT) {
    RULE(1,READ)
    RULE(1,WRITE,TRAPWRITE)
}
"""


def startup_script(directory: str, extra: str = "") -> str:
    """A startup script configuring a server "gw" for the test IOC, and starting it."""
    acf = os.path.join(directory, "gateway.acf")
    with open(acf, "wt") as fp:
        fp.write(ACCESS)
    path = os.path.join(directory, "st.cmd")
    with open(path, "wt") as fp:
        fp.write(
            textwrap.dedent(
                f"""\
                #!{config.gateway_executable}
                gateLoadAccess {acf}
                gateCreateClient default localhost 0 {config.default_ioc_port}
                gateCreateServer gw 127.0.0.1 default 127.0.0.1 0 {GATEWAY_PORT}
                gateInitStats gw gwtest:
                {extra}
                gateStart
                """
            )
        )
    os.chmod(path, 0o755)
    return path


def get(pvname: str, timeout: float = 10.0):
    chid = epics.ca.create_channel(pvname)
    try:
        if not epics.ca.connect_channel(chid, timeout=timeout):
            return None
        return epics.ca.get(chid, timeout=5.0)
    finally:
        epics.ca.clear_channel(chid)


def wait_for_gateway(timeout: float = 15.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if get("gwtest:pvtotal", timeout=1.0) is not None:
            return True
        time.sleep(0.2)
    return False


@contextlib.contextmanager
def gateway_with_script(script: str, env: Optional[dict] = None) -> Generator[subprocess.Popen, None, None]:
    """``gateway <script>``, with stdin kept open (EOF would end it)."""
    proc = subprocess.Popen(
        [config.gateway_executable, script],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        cwd=os.path.dirname(script),
        env=env,
    )
    try:
        yield proc
    finally:
        if proc.poll() is None:
            proc.kill()
        proc.wait()


def test_startup_script_argument():
    """``gateway st.cmd`` runs the script, then takes commands from stdin."""
    with (
        tempfile.TemporaryDirectory() as tmp,
        conftest.run_ioc(),
        conftest.gateway_channel_access_env(),
    ):
        with gateway_with_script(startup_script(tmp)) as proc:
            assert wait_for_gateway(), "gateway didn't start from its startup script"
            assert get("ioc:passive0") is not None
            out, _ = proc.communicate(b"exit\n", timeout=10.0)
            assert proc.returncode == 0
            assert b"gateStart: CA server running" in out


def test_sigterm_exits_cleanly(caputlog_supported: bool):
    """
    SIGTERM ends the gateway like ``exit`` (status 0), with put-logging working until then --
    also with stdin still open, as under procServ, while the shell waits for input with Base's
    own command line library (IOCSH_HISTEDIT_DISABLE: as in a Base built without readline),
    which holds stdin's lock while it waits: the orderly exit used to hang there.
    """
    if not caputlog_supported:
        pytest.skip("gateway built without caPutLog support")
    with (
        tempfile.TemporaryDirectory() as tmp,
        conftest.run_ioc(),
        conftest.gateway_channel_access_env(),
    ):
        putlog = os.path.join(tmp, "putlog")
        script = startup_script(tmp, f"gateLoadPutLogFile {putlog}")
        env = dict(os.environ, IOCSH_HISTEDIT_DISABLE="1")
        with gateway_with_script(script, env) as proc:
            assert wait_for_gateway()
            chid = epics.ca.create_channel("ioc:passive0")
            assert epics.ca.connect_channel(chid, timeout=10.0)
            epics.ca.put(chid, 1234, wait=True, timeout=10.0)
            epics.ca.clear_channel(chid)
            proc.send_signal(signal.SIGTERM)
            proc.wait(timeout=10.0)  # stdin stays open: communicate() would close it
            out = proc.stdout.read()
            assert proc.returncode == 0, out.decode(errors="replace")
            assert b"signal 15, exiting" in out
        with open(putlog) as fp:
            log = fp.read()
        assert "ioc:passive0" in log and "1234" in log, f"put-log file incomplete: {log!r}"


class ProcServConsole:
    """A control connection to procServ (telnet protocol; negotiation is just ignored)."""

    def __init__(self, port: int):
        deadline = time.monotonic() + 10.0
        while True:
            try:
                self.sock = socket.create_connection(("127.0.0.1", port), timeout=1.0)
                break
            except OSError:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.2)
        self.output = b""

    def close(self):
        self.sock.close()

    def send(self, data: bytes):
        self.sock.sendall(data)

    def expect(self, pattern: bytes, timeout: float = 20.0, since: int = 0) -> int:
        """Waits for ``pattern`` in the output after offset ``since``; returns where it ends."""
        deadline = time.monotonic() + timeout
        while True:
            pos = self.output.find(pattern, since)
            if pos >= 0:
                return pos + len(pattern)
            left = deadline - time.monotonic()
            if left <= 0:
                raise AssertionError(
                    f"{pattern!r} not in procServ console output:\n"
                    + self.output[since:].decode(errors="replace")
                )
            self.sock.settimeout(min(left, 0.5))
            try:
                data = self.sock.recv(4096)
            except socket.timeout:
                continue
            if not data:
                raise AssertionError("procServ closed the console connection")
            self.output += data


@pytest.mark.skipif(shutil.which("procServ") is None, reason="procServ not installed")
def test_under_procserv():
    """
    procServ runs the gateway from its startup script; on the console, commands work, and
    the kill command (SIGTERM: an orderly exit) and ``exit`` restart it.
    """
    with (
        tempfile.TemporaryDirectory() as tmp,
        conftest.run_ioc(),
        conftest.gateway_channel_access_env(),
    ):
        script = startup_script(tmp)
        procserv = subprocess.Popen(
            [
                "procServ", "--foreground", "--quiet", "--name=gateway",
                "--ignore=^D^C", "--killsig=15", "--holdoff=1",
                f"--logfile={os.path.join(tmp, 'console.log')}",
                str(PROCSERV_PORT), script,
            ],
            cwd=tmp,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        console: Optional[ProcServConsole] = None
        try:
            console = ProcServConsole(PROCSERV_PORT)
            assert wait_for_gateway(), "gateway didn't start under procServ"
            assert get("ioc:passive0") is not None

            pos = len(console.output)
            console.send(b"gateRouteReport\r")
            pos = console.expect(b"gets: from the IOCs", since=pos)  # the report's own output

            # Kill command: SIGTERM, an orderly exit (status 0: the exit watchdog would give 1),
            # and a restart. procServ reports the status; the gateway's own last words
            # ("signal 15, exiting") can be lost, as procServ stops relaying output once the
            # child is gone.
            console.send(b"\x18")
            pos = console.expect(b"Normal exit status = 0", since=pos)
            pos = console.expect(b"gateStart: CA server running", since=pos)
            assert wait_for_gateway(), "gateway didn't come back after the kill command"

            # ^C and ^D are ignored, not delivered (they would end it).
            console.send(b"\x03\x04")
            time.sleep(1.0)
            assert b"exiting" not in console.output[pos:]

            # exit: restarted too.
            console.send(b"exit\r")
            pos = console.expect(b"gateStart: CA server running", since=pos)
            assert wait_for_gateway(), "gateway didn't come back after exit"
            assert get("ioc:passive0") is not None

            # Shut down: no auto-restart (^T), exit, quit procServ (^Q).
            console.send(b"\x14")
            console.send(b"exit\r")
            time.sleep(1.0)
            console.send(b"\x11")
            procserv.wait(timeout=10.0)
        finally:
            if console:
                console.close()
            if procserv.poll() is None:
                procserv.terminate()
                procserv.wait(timeout=10.0)
