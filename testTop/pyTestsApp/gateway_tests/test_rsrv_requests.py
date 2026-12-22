"""
Requests to rsrv that current clients rarely or never send, but which reach the gateway's
database shim (gateShim.c): the plain read of pre-3.14 clients, circuit priorities, access
rights that change under a monitor, and rsrv's own report. The answers are compared with the
IOC's, where an IOC gives any.
"""

import socket
import struct
import tempfile
import time
from typing import List, Optional, Tuple

import pytest

from . import config, conftest
from .test_error_replies import (CA_MINOR_VERSION, CA_PROTO_READ, CA_PROTO_VERSION, DBR_DOUBLE,
                                 RawCaClient, pad)
from .test_queue_limits import CA_PROTO_EVENT_ADD, Subscriber, command, wait_for_output

CA_PROTO_SEARCH = 6
ECA_NORMAL = 0 << 3 | 1
ECA_NORDACCESS = 46 << 3 | 0
DBR_STRING = 0
DBR_CTRL_DOUBLE = 34

READ_WRITE = "ASG(DEFAULT) {\n    RULE(1,WRITE)\n}\n"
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
