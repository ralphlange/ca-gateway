"""
Requests to rsrv that current clients rarely or never send, but which reach the gateway's
database shim (gateShim.c): the plain read of pre-3.14 clients, circuit priorities, access
rights that change under a monitor, overlapping or refused put-callbacks, searches over TCP
(EPICS_CA_NAME_SERVERS), and rsrv's own reports. The answers are compared with the
IOC's, where an IOC gives any.
"""

import os
import socket
import struct
import subprocess
import tempfile
import time
from typing import List, Optional, Tuple

import pytest

from . import config, conftest
from .test_error_replies import (CA_MINOR_VERSION, CA_PROTO_READ, CA_PROTO_VERSION,
                                 CA_PROTO_WRITE, DBR_DOUBLE,
                                 ECA_NOWTACCESS, RawCaClient, pad)
from .test_queue_limits import CA_PROTO_EVENT_ADD, Subscriber, command, wait_for_output

CA_PROTO_SEARCH = 6
CA_PROTO_CLEAR_CHANNEL = 12
CA_PROTO_WRITE_NOTIFY = 19
DONT_REPLY = 5  # to a search for an unknown name
DO_REPLY = 10
ECA_NORMAL = 0 << 3 | 1
ECA_NORDACCESS = 46 << 3 | 0
ECA_PUTCBINPROG = 45 << 3 | 2
DBR_STRING = 0
DBR_CTRL_DOUBLE = 34

READ_WRITE = "ASG(DEFAULT) {\n    RULE(1,WRITE)\n}\n"
READ_ONLY = "ASG(DEFAULT) {\n    RULE(1,READ)\n}\n"
NO_ACCESS = "ASG(DEFAULT) {\n    RULE(1,NONE)\n}\n"


def tcp_port(pvname: str, port: int) -> int:
    """The TCP port of the server answering a search for `pvname` on UDP port `port`: another one
    if that was still taken when it started (e.g. by a circuit an earlier IOC has closed)."""
    name = pad(pvname.encode() + b"\0")
    request = (struct.pack(">HHHHII", CA_PROTO_VERSION, 0, 0, CA_MINOR_VERSION, 0, 0) +
               struct.pack(">HHHHII", CA_PROTO_SEARCH, len(name), 5, CA_MINOR_VERSION, 1, 1) + name)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(0.5)
        for _ in range(20):
            sock.sendto(request, ("127.0.0.1", port))
            try:
                reply = sock.recv(1024)
            except TimeoutError:
                continue
            while len(reply) >= 16:
                cmd, size, dtype = struct.unpack(">HHH", reply[:6])
                if cmd == CA_PROTO_SEARCH:
                    return dtype
                reply = reply[16 + size:]
    raise AssertionError(f"{pvname} not found on port {port}")


def plain_read(client: RawCaClient, sid: int, dtype: int, count: int = 1) -> Tuple[Tuple, bytes]:
    """CA_PROTO_READ: the reply's type, count and request ID, and its payload."""
    client.send(CA_PROTO_READ, dtype=dtype, count=count, p1=sid, p2=77)
    header, payload = client.receive(CA_PROTO_READ)
    return (header[2], header[3], header[5]), payload


def compare_plain_reads(pv: str, count: int):
    # From the cache: this read isn't forwarded, and without "getcache" or a monitor there is
    # nothing in it.
    with conftest.run_ioc(), conftest.run_gateway(server_options={"getcache": True}):
        with RawCaClient() as gw, \
                RawCaClient(tcp_port("ioc:" + pv, config.default_ioc_port)) as ioc:
            via_gateway = gw.create_channel("gateway:" + pv)
            direct = ioc.create_channel("ioc:" + pv)
            for dtype in (DBR_DOUBLE, DBR_STRING, DBR_CTRL_DOUBLE):
                assert plain_read(gw, via_gateway, dtype, count) == \
                    plain_read(ioc, direct, dtype, count), (pv, dtype)


def test_plain_read():
    """The old synchronous read gives the IOC's answer, metadata included."""
    compare_plain_reads("HUGO:AI", 1)


def test_plain_read_beyond_current_length():
    """Reading more elements than the array has now: the rest is zero."""
    compare_plain_reads("bigpassivewaveform", 5)


def test_circuit_priority():
    """A client may ask for a priority (0..99) for its circuit, also changing it; the gateway
    then serves it as any other. An invalid priority closes the circuit, as on an IOC."""
    with conftest.run_ioc(), conftest.run_gateway():
        for port, pv in ((config.default_ioc_port, "ioc:passive0"),
                         (config.default_gateway_port, "gateway:passive0")):
            with RawCaClient(tcp_port(pv, port)) as client:
                sid = client.create_channel(pv)
                for priority in (99, 10, 0):
                    client.send(CA_PROTO_VERSION, dtype=priority, count=CA_MINOR_VERSION)
                    header, payload = client.read(sid)
                    assert header[4] == ECA_NORMAL
                    assert struct.unpack(">d", payload[:8])[0] == 0.0
                client.send(CA_PROTO_VERSION, dtype=100, count=CA_MINOR_VERSION)
                with pytest.raises(ConnectionError):
                    client.read(sid)


def updates(client: Subscriber, wait: float = 1.0) -> List[Tuple[int, Optional[float]]]:
    """The monitor updates arriving within `wait`: (status, value if there is one)."""
    out: List[Tuple[int, Optional[float]]] = []
    deadline = time.monotonic() + wait
    while (left := deadline - time.monotonic()) > 0:
        client.sock.settimeout(left)
        try:
            header, payload = client.receive_any()
        except TimeoutError:
            break
        if header[0] == CA_PROTO_EVENT_ADD:
            ok = header[4] == ECA_NORMAL
            out.append((header[4], struct.unpack(">d", payload[:8])[0] if ok else None))
    return out


@pytest.fixture
def changing_access():
    """Monitors on the same PV through the gateway and on the IOC, while the access security
    file of both is replaced; yields what each got after each step."""
    with (
        tempfile.NamedTemporaryFile(mode="wt", suffix=".acf") as allow,
        tempfile.NamedTemporaryFile(mode="wt", suffix=".acf") as refuse,
    ):
        for f, text in ((allow, READ_WRITE), (refuse, NO_ACCESS)):
            f.write(text)
            f.flush()
        # Two IOCs: the gateway's own must keep giving the gateway access.
        other_port = config.default_ioc_port + 10
        with (
            conftest.run_ioc() as ioc,
            conftest.run_ioc("-a", allow.name, ioc_port=other_port) as other,
            conftest.run_gateway(access=allow.name) as gateway,
            Subscriber() as via_gateway, Subscriber(tcp_port("ioc:passive0", other_port)) as direct,
        ):
            via_gateway.subscribe(via_gateway.create_channel("gateway:passive0"))
            direct.subscribe(direct.create_channel("ioc:passive0"))

            def load(acf: str):
                command(gateway, f"gateLoadAccess {acf}")
                command(other, f"asSetFilename {acf}")
                command(other, "asInit")

            def put(value: int):
                for proc in (ioc, other):
                    command(proc, f"dbpf ioc:passive0 {value}")

            steps = {}
            for name, action in (("subscribed", lambda: None),
                                 ("revoked", lambda: load(refuse.name)),
                                 ("put while revoked", lambda: put(5)),
                                 ("restored", lambda: load(allow.name)),
                                 ("put after", lambda: put(6))):
                action()
                steps[name] = (updates(via_gateway), updates(direct))
            yield steps


def test_monitor_without_read_access(changing_access):
    """No value reaches a client that lost its read access, and updates continue once it has
    it again."""
    steps = changing_access
    assert steps["subscribed"] == ([(ECA_NORMAL, 0.0)],) * 2, steps
    for name in ("revoked", "put while revoked"):
        assert all(value is None for _, value in steps[name][0]), steps
    assert steps["put after"] == ([(ECA_NORMAL, 6.0)],) * 2, steps


def test_monitor_told_of_access_changes(changing_access):
    """As on an IOC, a monitor is told at once: ECA_NORDACCESS when read access is revoked, and
    the current value when it's back."""
    steps = changing_access
    for name in ("revoked", "put while revoked", "restored"):
        via_gateway, direct = steps[name]
        assert via_gateway == direct, (name, steps)


def test_statistics_monitor_told_of_access_changes():
    """The same for a statistics PV's monitor."""
    with (
        tempfile.NamedTemporaryFile(mode="wt", suffix=".acf") as allow,
        tempfile.NamedTemporaryFile(mode="wt", suffix=".acf") as refuse,
    ):
        for f, text in ((allow, READ_WRITE), (refuse, NO_ACCESS)):
            f.write(text)
            f.flush()
        with conftest.run_ioc(), conftest.run_gateway(access=allow.name) as gateway, \
                Subscriber() as client, RawCaClient() as other:
            client.subscribe(client.create_channel("gwtest:pvtotal"))
            assert updates(client)[-1] == (ECA_NORMAL, 0.0)
            command(gateway, f"gateLoadAccess {refuse.name}")
            assert updates(client) == [(ECA_NORDACCESS, None)]
            other.create_channel("gateway:passive0")  # changes the value
            assert updates(client) == []
            command(gateway, f"gateLoadAccess {allow.name}")
            assert updates(client) == [(ECA_NORMAL, 1.0)]


def test_server_report():
    """rsrv's casr lists the clients' channels, at all levels."""
    with conftest.run_ioc(), conftest.run_gateway() as gateway:
        with Subscriber() as client:
            client.subscribe(client.create_channel("gateway:passive0"))
            client.events(1)
            for level in range(6):
                mark = command(gateway, f"casr {level}")
                wait_for_output(gateway, r"1 client.*connected|Channel Access Server", mark)
                if level >= 4:  # rsrv's per-channel level is 3 less
                    wait_for_output(gateway, r"# on eventq=1, access=rw", mark)
            assert updates(client, 0.2) == []  # still connected


def test_client_report():
    """rsrv's casmatch lists the clients with channels matching a pattern, at all levels."""
    with conftest.run_ioc(), conftest.run_gateway() as gateway, Subscriber() as client:
        client.subscribe(client.create_channel("gateway:passive0"))
        client.events(1)
        for level in range(6):
            mark = command(gateway, f"casmatch gateway:* {level}")
            wait_for_output(gateway, r"1 Matching Channel|1 client.*1 channel" if level else r"\b1\b", mark)
        assert updates(client, 0.2) == []  # still connected


def put_callback(client: RawCaClient, sid: int, value: float, ioid: int):
    client.send(CA_PROTO_WRITE_NOTIFY, struct.pack(">d", value), dtype=DBR_DOUBLE, count=1,
                p1=sid, p2=ioid)


SLOW_DB = """
record(calcout, "ioc:slowput") {
    field(CALC, "A")
    field(ODLY, "1")
}
"""


def test_overlapping_put_callbacks():
    """A put-callback on a channel whose previous one is still pending waits for that; both are
    answered, in order, as by an IOC."""
    with conftest.custom_environment(READ_WRITE, "gateway:\\(.*\\) ALIAS ioc:\\1\n", db_contents=SLOW_DB):
        for port, pv in ((config.default_ioc_port, "ioc:slowput.A"),
                         (config.default_gateway_port, "gateway:slowput.A")):
            with RawCaClient(tcp_port(pv, port)) as client:
                sid = client.create_channel(pv)
                start = time.monotonic()
                put_callback(client, sid, 1, 101)
                put_callback(client, sid, 2, 102)
                replies = []
                for n in (1, 2):
                    header, _ = client.receive(CA_PROTO_WRITE_NOTIFY)
                    replies.append((header[4], header[5]))
                    assert time.monotonic() - start > 0.9 * n, (pv, n)
                assert replies == [(ECA_NORMAL, 101), (ECA_NORMAL, 102)], pv


STUCK_DB = "".join(f"""
record(calcout, "ioc:stuck{n}") {{
    field(CALC, "A")
    field(ODLY, "66")
}}
""" for n in (1, 2))


def test_put_callback_timeout():
    """
    A put-callback waits at most 60 s (rsrv's limit) for the channel's previous one. That is
    then answered with ECA_PUTCBINPROG and cancelled, as by an IOC, and the new put is made.
    The first one's completion, arriving from the IOC after that, must not pass for the
    second's. Takes over a minute; the IOC is asked at the same time, on another record.
    """
    with conftest.custom_environment(READ_WRITE, "gateway:\\(.*\\) ALIAS ioc:\\1\n", db_contents=STUCK_DB):
        with RawCaClient(tcp_port("ioc:stuck1.A", config.default_ioc_port)) as ioc, \
                RawCaClient(tcp_port("gateway:stuck2.A", config.default_gateway_port)) as gw:
            clients = ((ioc, ioc.create_channel("ioc:stuck1.A")),
                       (gw, gw.create_channel("gateway:stuck2.A")))
            odly = [ioc.create_channel(f"ioc:stuck{n}.ODLY") for n in (1, 2)]
            start = time.monotonic()
            for client, sid in clients:
                put_callback(client, sid, 1, 101)
            time.sleep(1.0)  # both records are waiting now, for 66 s; the next time for 3 s
            for sid in odly:
                ioc.send(CA_PROTO_WRITE, struct.pack(">d", 3), dtype=DBR_DOUBLE, count=1, p1=sid, p2=1)
            for client, sid in clients:
                put_callback(client, sid, 2, 102)
            for client, sid in clients:
                header, _ = client.receive(CA_PROTO_WRITE_NOTIFY, timeout=70)
                assert (header[4], header[5]) == (ECA_PUTCBINPROG, 101)
                assert 60 < time.monotonic() - start < 65
            for client, sid in clients:
                header, _ = client.receive(CA_PROTO_WRITE_NOTIFY, timeout=20)
                assert (header[4], header[5]) == (ECA_NORMAL, 102)
                # Not at 66 s, when the first put completes, but after the second's own 3 s.
                assert time.monotonic() - start > 68
            for client, sid in clients:
                assert struct.unpack(">d", client.read(sid)[1][:8])[0] == 2.0


def test_put_callback_without_write_access():
    """Refused with ECA_NOWTACCESS (libca doesn't even send it); the circuit stays up."""
    with tempfile.NamedTemporaryFile(mode="wt", suffix=".acf") as acf:
        acf.write(READ_ONLY)
        acf.flush()
        with conftest.run_ioc(), conftest.run_gateway(access=acf.name):
            with RawCaClient(tcp_port("gateway:passive0", config.default_gateway_port)) as client:
                sid = client.create_channel("gateway:passive0")
                put_callback(client, sid, 5, 7)
                header, _ = client.receive(CA_PROTO_WRITE_NOTIFY)
                assert (header[4], header[5]) == (ECA_NOWTACCESS, 7)
                assert struct.unpack(">d", client.read(sid)[1][:8])[0] == 0.0


def test_clear_channel_with_monitor():
    """Clearing a channel that still has a monitor (libca cancels it first) ends that too."""
    with conftest.run_ioc() as ioc, conftest.run_gateway():
        for port, pv in ((config.default_ioc_port, "ioc:passive0"),
                         (config.default_gateway_port, "gateway:passive0")):
            with Subscriber(tcp_port(pv, port)) as client:
                sid = client.create_channel(pv)
                client.subscribe(sid)
                client.events(1)
                client.send(CA_PROTO_CLEAR_CHANNEL, p1=sid, p2=1)
                header, _ = client.receive(CA_PROTO_CLEAR_CHANNEL)
                assert header[5] == 1, pv
                command(ioc, f"dbpf ioc:passive0 {port}")
                assert updates(client) == [], pv
                assert client.create_channel(pv) >= 0  # the circuit is still up


def tcp_search(port: int, name: str, reply: int) -> List[Tuple]:
    """What a TCP search for `name` is answered with: (command, type, count, parameters)."""
    with RawCaClient(port) as client:
        client.send(CA_PROTO_SEARCH, pad(name.encode() + b"\0"), dtype=reply,
                    count=CA_MINOR_VERSION, p1=77, p2=77)
        answers = []
        client.sock.settimeout(1.0)
        try:
            while True:
                header, _ = client.receive_any()
                if header[0] != CA_PROTO_VERSION:
                    answers.append((header[0], *header[2:]))
        except TimeoutError:
            return answers


def test_tcp_search():
    """A search over TCP gets the IOC's answers, with the gateway's port; without a request for
    a negative reply, an unknown name gets none."""
    with conftest.run_ioc(), conftest.run_gateway():
        ioc = tcp_port("ioc:passive0", config.default_ioc_port)
        # This search also connects the PV upstream: the first one is not answered.
        gateway = tcp_port("gateway:passive0", config.default_gateway_port)
        for reply in (DONT_REPLY, DO_REPLY):
            found = tcp_search(gateway, "gateway:passive0", reply)
            assert [(a[0], a[1]) for a in found] == [(CA_PROTO_SEARCH, gateway)]
            direct = tcp_search(ioc, "ioc:passive0", reply)
            assert [(a[0], *a[2:]) for a in found] == [(a[0], *a[2:]) for a in direct]
            unknown = tcp_search(gateway, "gateway:nonesuch", reply)
            assert unknown == tcp_search(ioc, "ioc:nonesuch", reply)
            assert len(unknown) == (reply == DO_REPLY)


def test_name_server():
    """A client using the gateway as its name server (EPICS_CA_NAME_SERVERS, searches over TCP
    only) finds what it serves, on the GW Server with the port it asked, and nothing denied."""
    other_port = config.default_gateway_port + 1
    base = os.environ.get("IOC_EPICS_BASE", os.environ["EPICS_BASE"])

    def caget(port: int, pv: str, wait: str) -> str:
        env = dict(os.environ, EPICS_CA_AUTO_ADDR_LIST="NO", EPICS_CA_ADDR_LIST="",
                   EPICS_CA_NAME_SERVERS=f"127.0.0.1:{port}")
        return subprocess.run(
            [os.path.join(base, "bin", config.host_arch, "caget"), "-t", "-w", wait, pv],
            env=env, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=30,
        ).stdout.decode().strip()

    with conftest.run_ioc(), conftest.run_gateway(extra_commands=[
        "gateAddDeny gw 'gateway:passive1' 127.0.0.1",
        f"gateCreateServer gw2 127.0.0.1 default '' 0 {other_port}",
        "gateAddPV gw2 'two:(.*)' '' '' 0 'ioc:$1'",
    ]):
        assert caget(config.default_gateway_port, "gateway:passive0", "10") == "0"
        assert caget(other_port, "two:passive0", "10") == "0"
        assert caget(config.default_gateway_port, "gateway:passive1", "2") == ""
        assert caget(config.default_gateway_port, "two:passive0", "2") == ""
