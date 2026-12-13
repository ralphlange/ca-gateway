"""
Value conversions the gateway does itself, compared with the IOC's answer to the same request:

- an enum requested as a string gives its state string (Base's converter needs record support,
  which there isn't behind a gateway channel: it used to give garbage);
- CA's DBR_CHAR is unsigned: UCHAR values above 127 requested as a wider type or a string
  used to come out negative.
"""

import epics
import pytest
from epics import ca, dbr

from . import conftest

DB = """
record(mbbi, "ioc:mbbi") {
  field(ZRST, "zero") field(ONST, "one") field(TWST, "two")
  field(VAL, "1") field(PINI, "YES")
}
record(mbbi, "ioc:mbbi:nostate") {
  field(ZRST, "zero") field(ONST, "one")
  field(VAL, "5") field(PINI, "YES")
}
record(bi, "ioc:bi") {
  field(ZNAM, "off") field(ONAM, "on")
  field(VAL, "1") field(PINI, "YES")
}
record(waveform, "ioc:uchar") {
  field(FTVL, "UCHAR")
  field(NELM, "5")
}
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

UCHAR_VALUES = [0, 127, 128, 200, 255]


@pytest.fixture
def conversions_env():
    with conftest.custom_environment(
        access_contents=ACCESS, pvlist_contents=PVLIST, db_contents=DB
    ):
        chid = ca.create_channel("ioc:uchar")
        assert ca.connect_channel(chid, timeout=10.0)
        ca.put(chid, UCHAR_VALUES, wait=True, timeout=5.0)
        ca.clear_channel(chid)
        yield


def get_both(name: str, ftype: int):
    """(IOC, gateway) answers to the same request."""
    values = []
    for prefix in ("ioc:", "gateway:"):
        chid = ca.create_channel(prefix + name)
        assert ca.connect_channel(chid, timeout=10.0)
        value = ca.get(chid, ftype=ftype, timeout=5.0)
        values.append(list(value) if hasattr(value, "__len__") and not isinstance(value, str) else value)
        ca.clear_channel(chid)
    return values


@pytest.mark.parametrize("name, expected", [("mbbi", "one"), ("mbbi:nostate", None), ("bi", "on")])
@pytest.mark.parametrize("ftype", [dbr.STRING, dbr.TIME_STRING], ids=["string", "time_string"])
def test_enum_as_string(conversions_env, name: str, expected, ftype: int):
    ioc, gateway = get_both(name, ftype)
    assert gateway == ioc
    if expected is not None:
        assert gateway == expected


@pytest.mark.parametrize("ftype", [dbr.LONG, dbr.DOUBLE, dbr.STRING, dbr.TIME_LONG],
                         ids=["long", "double", "string", "time_long"])
def test_uchar_is_unsigned(conversions_env, ftype: int):
    ioc, gateway = get_both("uchar", ftype)
    assert gateway == ioc
    if ftype != dbr.STRING:
        assert gateway == UCHAR_VALUES
