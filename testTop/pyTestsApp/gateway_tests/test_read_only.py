"""
"readOnly": true -- clients are told they have no write access, puts are refused and never
reach the IOC (or the put log). Statistics PVs are never writable.
"""

import tempfile

import epics
import pytest

from . import config, conftest

ACCESS = """\
ASG(DEFAULT) {
   RULE(1,WRITE,TRAPWRITE)
}
"""


@pytest.mark.parametrize("read_only", [False, True])
def test_read_only(read_only: bool, caputlog_supported: bool):
    with (
        tempfile.NamedTemporaryFile(mode="wt", suffix=".acf") as acf,
        tempfile.NamedTemporaryFile(mode="rt", suffix=".log") as putlog,
    ):
        acf.write(ACCESS)
        acf.flush()
        with (
            conftest.run_ioc(db_file=config.test_ioc_db),
            conftest.run_gateway(
                access=acf.name,
                read_only=read_only,
                put_log_file=putlog.name if caputlog_supported else None,
            ),
            conftest.gateway_channel_access_env(),
        ):
            chid = epics.ca.create_channel("gateway:HUGO:AI")
            assert epics.ca.connect_channel(chid, timeout=10.0)
            assert epics.ca.write_access(chid) == (not read_only)
            before = epics.ca.get(chid, timeout=5.0)
            new_value = before + 1.5
            try:
                epics.ca.put(chid, new_value, wait=True, timeout=5.0)
            except (epics.ca.ChannelAccessException, epics.ca.CASeverityException) as ex:
                assert read_only, f"put failed: {ex}"
            assert epics.ca.get(chid, timeout=5.0) == (before if read_only else new_value)

            stat = epics.ca.create_channel("gwtest:pvtotal")
            assert epics.ca.connect_channel(stat, timeout=10.0)
            assert not epics.ca.write_access(stat)

        if caputlog_supported:
            logged = "HUGO:AI" in putlog.read()
            assert logged == (not read_only)
