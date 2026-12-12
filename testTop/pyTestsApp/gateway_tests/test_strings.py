"""
String values through the gateway: scalar and array DBF_STRING records in every request
form, string puts with and without callback, and numeric values requested as strings.
(Every string value used to come out empty: GateFormat handed Base's conversion routines a
dbAddr with field_size 0, and the string converters copy field_size characters.)
"""

import time

import epics
import pytest
from epics import ca, dbr

from . import conftest

DB = """
record(stringout, "ioc:str") { field(VAL, "initial") }
record(waveform, "ioc:strarr") {
  field(FTVL, "STRING")
  field(NELM, "3")
}
record(ao, "ioc:num") { field(VAL, "1.5") field(PREC, "2") }
"""

PVLIST = """\
EVALUATION ORDER ALLOW, DENY
gateway:\\(.*\\)  ALIAS ioc:\\1
gwtest:.*       ALLOW
"""

ACCESS = """\
ASG(DEFAULT) {
   RULE(1,WRITE)
}
"""


@pytest.fixture
def strings_env():
    with conftest.custom_environment(
        access_contents=ACCESS, pvlist_contents=PVLIST, db_contents=DB
    ):
        yield


def connect(pvname: str):
    chid = ca.create_channel(pvname)
    assert ca.connect_channel(chid, timeout=10.0)
    return chid


@pytest.mark.parametrize("form", ["native", "time", "ctrl"])
def test_scalar_string_get(strings_env, form: str):
    assert conftest.pyepics_caget("gateway:str", form=form)["value"] == "initial"


def test_scalar_string_put(strings_env):
    chid = connect("gateway:str")
    ca.put(chid, "plain put")
    ca.flush_io()
    time.sleep(0.5)
    assert ca.get(chid, timeout=5.0) == "plain put"
    ca.put(chid, "with callback", wait=True, timeout=5.0)
    assert ca.get(chid, timeout=5.0) == "with callback"


def test_scalar_string_monitor(strings_env):
    values = []
    pv = epics.PV("gateway:str", auto_monitor=True, callback=lambda value=None, **kw: values.append(value))
    assert pv.wait_for_connection(timeout=10.0)
    pv.get(timeout=5.0)
    pv.put("monitored", wait=True, timeout=5.0)
    deadline = time.monotonic() + 5.0
    while "monitored" not in values and time.monotonic() < deadline:
        ca.poll(0.1)
    assert values[0] == "initial"
    assert "monitored" in values
    pv.disconnect()


def test_string_array(strings_env):
    chid = connect("gateway:strarr")
    ca.put(chid, ["a", "bb", "ccc"], wait=True, timeout=5.0)
    assert list(ca.get(chid, timeout=5.0)) == ["a", "bb", "ccc"]


def test_numeric_as_string(strings_env):
    chid = connect("gateway:num")
    assert ca.get(chid, ftype=dbr.STRING, timeout=5.0) == "1.50"
