"""
The values in caPutLog messages: every native type, scalar and array, in all three sinks (text
and JSON over the network, local file), and the on-change filter's comparison of old and new.
Where the sinks have a counterpart in caPutLog, its behavior is the reference.
"""

import contextlib
import json
import math
import os
import re
import struct
import tempfile
import time
from typing import Any, Callable, List

import pytest
from epics import ca

from . import conftest
from .test_caputlog_network import ACCESS_WITH_TRAPWRITE, tcp_listener
from .test_error_replies import CA_PROTO_CLIENT_NAME, CA_PROTO_WRITE, RawCaClient, pad

DBR_LONG = 5

DB = "\n".join(
    [
        f'record(waveform, "ioc:{ftvl.lower()}{nelm}") '
        f'{{ field(FTVL, "{ftvl}") field(NELM, "{nelm}") }}'
        for ftvl in ("STRING", "UCHAR", "SHORT", "LONG", "FLOAT", "DOUBLE")
        for nelm in (1, 3)
    ]
    + ['record(mbbo, "ioc:enum1") { field(ZRST, "zero") field(ONST, "one") field(TWST, "two") }']
)


@pytest.fixture(autouse=True)
def _require_caputlog(caputlog_supported: bool):
    if not caputlog_supported:
        pytest.skip("caPutLog support not built in (CAPUTLOG not set in RELEASE.local)")


class Sinks:
    """The running gateway's three put-logs; each property is the complete lines so far."""

    def __init__(self, text: bytearray, json_: bytearray, filename: str):
        self._text, self._json, self._filename = text, json_, filename

    @staticmethod
    def _lines(raw: bytes) -> List[str]:
        return raw.decode("latin-1").split("\n")[:-1]

    @property
    def text(self) -> List[str]:
        return self._lines(bytes(self._text))

    @property
    def json(self) -> List[str]:
        return self._lines(bytes(self._json))

    @property
    def file(self) -> List[str]:
        with open(self._filename, "rb") as f:
            lines = self._lines(f.read())
        return lines[lines.index("Attempted Writes:") + 1:]


def wait_until(condition: Callable[[], bool], timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            return False
        time.sleep(0.05)
    return True


@contextlib.contextmanager
def put_logging(config: int):
    """Gateway and IOC, with all sinks; `config` is that of the network ones."""
    with tempfile.TemporaryDirectory() as tmp, tcp_listener() as (text_port, text), \
            tcp_listener() as (json_port, json_):
        acf, db, log = (os.path.join(tmp, n) for n in ("access.acf", "test.db", "put.log"))
        with open(acf, "w") as f:
            f.write(ACCESS_WITH_TRAPWRITE)
        with open(db, "w") as f:
            f.write(DB)
        with conftest.run_gateway(
            access=acf, put_log_file=log,
            put_log_text_addr=f"127.0.0.1:{text_port}", put_log_text_config=config,
            put_log_json_addr=f"127.0.0.1:{json_port}", put_log_json_config=config,
        ), conftest.run_ioc(db_file=db), conftest.gateway_channel_access_env():
            yield Sinks(text, json_, log)


def put(pv: str, *values: Any):
    """Puts the values, giving the gateway time to receive each update: a put's old value is
    the latest one the gateway received."""
    chid = ca.create_channel("gateway:" + pv)
    assert ca.connect_channel(chid, timeout=10.0)
    for value in values:
        ca.put(chid, value, wait=True, timeout=5.0)
        time.sleep(0.3)


# PV, two values, and how the first and second are logged: text, file (None: like text) and JSON.
VALUES = [
    ("string1", 'say "hi"', "back\\slash",
     (r'"say \"hi\""', r'"back\\slash"'), ('say "hi"', "back\\slash")),
    ("string3", ["a b", "", "c"], ['"', "d", "e"],
     (r'["a b", "", "c"]', r'["\"", "d", "e"]'), ("[a b, , c]", '[", d, e]')),
    ("uchar1", 200, 7, ("200", "7"), None),
    ("uchar3", [0, 127, 255], [1, 2, 3], ("[0, 127, 255]", "[1, 2, 3]"), None),
    ("short1", -32768, 32767, ("-32768", "32767"), None),
    ("short3", [-1, 0, 1], [4, 5, 6], ("[-1, 0, 1]", "[4, 5, 6]"), None),
    ("long1", -2147483648, 2147483647, ("-2147483648", "2147483647"), None),
    ("long3", [-70000, 0, 70000], [1, 2, 3], ("[-70000, 0, 70000]", "[1, 2, 3]"), None),
    ("float1", 0.1, -2.5, ("0.1", "-2.5"), None),
    ("float3", [0.5, 0.0, 1e20], [1.0, 2.0, 3.0], ("[0.5, 0, 1e+20]", "[1, 2, 3]"), None),
    ("double1", 1e-300, -2.5, ("1e-300", "-2.5"), None),
    ("double3", [0.5, 0.0, 1e200], [1.0, 2.0, 3.0], ("[0.5, 0, 1e+200]", "[1, 2, 3]"), None),
    ("enum1", 1, 2, ("1", "2"), None),
]


def test_values_logged():
    """The second put of each PV is logged with the right new and old value everywhere."""
    with put_logging(config=1) as sinks:
        for pv, first, second, _, _ in VALUES:
            put(pv, first, second)
        count = 2 * len(VALUES)
        wait_until(lambda: min(map(len, (sinks.text, sinks.json, sinks.file))) >= count)
        text, json_, file = sinks.text, sinks.json, sinks.file
    assert (len(text), len(json_), len(file)) == (count, count, count)

    for i, (pv, first, second, as_text, as_file) in enumerate(VALUES):
        n = 2 * i + 1
        assert text[n].endswith(f" gateway:{pv} new={as_text[1]} old={as_text[0]}")
        old, new = as_file or as_text
        assert file[n].endswith(f" gateway:{pv} {new} old={old}")
        msg = json.loads(json_[n])
        assert msg["pv"] == f"gateway:{pv}"
        if pv.startswith("float"):
            assert msg["old"] == pytest.approx(first, rel=1e-5)
        else:
            assert msg["old"] == first
        assert msg["new"] == second


def test_on_change_filter():
    """For every type, an unchanged value isn't logged on the network, and a changed one is,
    also if only the last element of an array changed. The file has every put."""
    cases = [
        ("string1", "one", "two"),
        ("uchar1", 200, 201), ("uchar3", [1, 2, 200], [1, 2, 201]),
        ("short1", 5, -5), ("short3", [1, 2, 3], [1, 2, -3]),
        ("long1", 5, -5), ("long3", [1, 2, 3], [1, 2, -3]),
        ("float1", 0.5, 0.25), ("float3", [1.0, 2.0, 3.0], [1.0, 2.0, 3.5]),
        ("double1", 0.5, 0.25), ("double3", [1.0, 2.0, 3.0], [1.0, 2.0, 3.5]),
        ("enum1", 1, 2),
    ]
    with put_logging(config=0) as sinks:
        # First give every PV a value, not checked here: what's logged as an empty array's old
        # value is test_empty_array_old_value's business.
        for pv, a, b in cases:
            put(pv, b)
        time.sleep(1.0)
        n_text, n_json, n_file = len(sinks.text), len(sinks.json), len(sinks.file)
        for pv, a, b in cases:
            put(pv, a, a, b, b)
        wait_until(lambda: min(len(sinks.text) - n_text,
                               len(sinks.json) - n_json) >= 2 * len(cases))
        time.sleep(0.5)  # anything logged too much
        text, json_, file = sinks.text[n_text:], sinks.json[n_json:], sinks.file[n_file:]
    expected = [("gateway:" + pv, value) for pv, a, b in cases for value in (a, b)]
    messages = [json.loads(line) for line in json_]
    assert [(m["pv"], m["new"]) for m in messages] == expected
    assert [re.search(r" (gateway:\S+) new=", line).group(1) for line in text] == \
        [pv for pv, _ in expected]
    assert len(file) == 4 * len(cases)


@pytest.mark.parametrize("pv, old, new", [
    ("string3", ["a", "b", "c"], ["a", "b", "x"]),
    ("long3", [1, 2, 3], [1, 2]),
], ids=["string-array-element", "shorter-array"])
def test_on_change_filter_array_changes(pv: str, old: List, new: List):
    """A change in a later string, or in length only, is a change (as in caPutLog's JSON
    logger, CaPutJsonLogTask::compareValues())."""
    with put_logging(config=0) as sinks:
        put(pv, old, new)
        wait_until(lambda: len(sinks.json) >= 2, timeout=2.0)
        logged = [json.loads(line)["new"] for line in sinks.json]
    assert logged == [old, new]


def test_empty_array_old_value():
    """The old value of a put to an array that was empty is an empty array."""
    with put_logging(config=1) as sinks:
        for pv, value in (("float3", [1.0, 2.0, 3.0]), ("long3", [1, 2, 3])):
            put(pv, value)
        wait_until(lambda: min(len(sinks.text), len(sinks.json), len(sinks.file)) >= 2)
        lines = sinks.text + sinks.file + sinks.json
    assert len(lines) == 6, lines
    assert all(line.endswith(" old=[]") for line in lines[:4]), lines
    assert all(line.endswith(',"old":[]}') for line in lines[4:]), lines


@pytest.mark.parametrize("pv, value, logged", [
    ("string1", "tab\there", "tab\there"),
    ("string1", "line\nbreak", "line\nbreak"),
    ("double1", math.nan, "Nan"),
    ("double1", math.inf, "Infinity"),
    ("double1", -math.inf, "-Infinity"),
], ids=["tab", "newline", "nan", "inf", "-inf"])
def test_json_is_valid(pv: str, value: Any, logged: str):
    """Values JSON can't hold as they are: control characters are escaped, NaN and infinity
    are strings, as in caPutLog's JSON logger."""
    with put_logging(config=1) as sinks:
        put(pv, value)
        wait_until(lambda: len(sinks.json) >= 1)
        lines = sinks.json
    assert len(lines) == 1, lines
    assert json.loads(lines[0])["new"] == logged


def test_json_client_strings():
    """The user and PV name in a message are the client's: escaped like a string value."""
    with put_logging(config=1) as sinks:
        with RawCaClient() as client:
            client.send(CA_PROTO_CLIENT_NAME, pad(b'a "b"\n\\c\0'))
            sid = client.create_channel("gateway:long1")
            client.send(CA_PROTO_WRITE, struct.pack(">ii", 5, 0), dtype=DBR_LONG, count=1, p1=sid)
            wait_until(lambda: len(sinks.json) >= 1)
        lines = sinks.json
    assert len(lines) == 1, lines
    message = json.loads(lines[0])
    assert (message["user"], message["new"]) == ('a "b"\n\\c', 5)
