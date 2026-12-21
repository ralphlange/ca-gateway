"""
A scriptable upstream IOC for the gateway tests: a caproto server whose answers can be made
to fail, be delayed or be withheld, which a real softIoc never does. Run as a process (see
`conftest.run_scripted_ioc()`), on 127.0.0.1 and $EPICS_CA_SERVER_PORT, serving the double
PVs named on its command line (value 0, units "mm", precision 2).

Commands, one per line on stdin, each acknowledged with "scripted-ioc: ok <line>" once in
effect (or "scripted-ioc: error <line>"); EOF ends the server:

    fail read <pv> <class>          READ_NOTIFY requests of that class get ECA_GETFAIL
    fail event <pv> <class>         EVENT_ADD requests of that class get one ECA_GETFAIL
                                    update instead of a subscription
    delay event <pv> <class> <s>    EVENT_ADD requests of that class are only served (the
                                    initial update sent) <s> seconds later
    clear <pv>                      no more failures or delays for <pv>
    hide <pv> / show <pv>           <pv> doesn't exist (searches unanswered, CREATE_CHAN
                                    fails) / exists again
    put <pv> <value>                posts a new value
    units <pv> <text>               posts new units (a DBE_PROPERTY event)

<class> is the requested DBR type's class: plain, sts, time, gr, ctrl or any.
"""

import asyncio
import os
import sys
import threading
from typing import Dict, Set, Tuple

import caproto as ca
from caproto.asyncio.server import Context, VirtualCircuit

CLASSES = ("plain", "sts", "time", "gr", "ctrl")

# (kind, pv) -> (class, delay); kind is "read", "event" or "delay"
FAULTS: Dict[Tuple[str, str], Tuple[str, float]] = {}
HIDDEN: Set[str] = set()


def type_class(data_type: int) -> str:
    return CLASSES[data_type // 7] if data_type < 35 else "other"


def rule(kind: str, pv: str, data_type: int):
    entry = FAULTS.get((kind, pv))
    if entry and entry[0] in ("any", type_class(int(data_type))):
        return entry
    return None


class ScriptedCircuit(VirtualCircuit):
    async def _error_reply(self, command, chan, db_entry, event: bool):
        metadata, data = await db_entry.auth_read(
            self.client_hostname, self.client_username, command.data_type,
            user_address=self.circuit.address,
        )
        count = db_entry.calculate_length(data)
        if event:
            return [chan.subscribe(data=data, metadata=metadata, data_type=command.data_type,
                                   data_count=count, subscriptionid=command.subscriptionid,
                                   status=ca.CAStatus.ECA_GETFAIL)]
        return [chan.read(data=data, data_type=command.data_type, data_count=count,
                          status=ca.CAStatus.ECA_GETFAIL, ioid=command.ioid,
                          metadata=metadata, notify=True)]

    async def _process_command(self, command):
        if isinstance(command, ca.ReadNotifyRequest):
            chan, db_entry = self._get_db_entry_from_command(command)
            if rule("read", chan.name, command.data_type):
                return await self._error_reply(command, chan, db_entry, event=False)
        elif isinstance(command, ca.EventAddRequest):
            chan, db_entry = self._get_db_entry_from_command(command)
            if rule("event", chan.name, command.data_type):
                return await self._error_reply(command, chan, db_entry, event=True)
            delayed = rule("delay", chan.name, command.data_type)
            if delayed:
                async def later():
                    await asyncio.sleep(delayed[1])
                    await self.send(*(await super(ScriptedCircuit, self)._process_command(command)))
                asyncio.get_running_loop().create_task(later())
                return []
        return await super()._process_command(command)


class ScriptedContext(Context):
    CircuitClass = ScriptedCircuit

    def __getitem__(self, name):
        if name in HIDDEN:
            raise KeyError(name)
        return super().__getitem__(name)


async def execute(pvdb, line: str):
    words = line.split()
    cmd, args = words[0], words[1:]
    if cmd == "fail":
        kind, pv, cls = args
        assert kind in ("read", "event") and cls in CLASSES + ("any",)
        FAULTS[(kind, pv)] = (cls, 0.0)
    elif cmd == "delay":
        kind, pv, cls, seconds = args
        assert kind == "event" and cls in CLASSES + ("any",)
        FAULTS[("delay", pv)] = (cls, float(seconds))
    elif cmd == "clear":
        for key in [k for k in FAULTS if k[1] == args[0]]:
            del FAULTS[key]
    elif cmd == "hide":
        HIDDEN.add(args[0])
    elif cmd == "show":
        HIDDEN.discard(args[0])
    elif cmd == "put":
        await pvdb[args[0]].write(float(args[1]))
    elif cmd == "units":
        await pvdb[args[0]].write_metadata(units=args[1])
    else:
        raise ValueError(cmd)


def main():
    pvdb = {name: ca.ChannelDouble(value=0.0, units="mm", precision=2) for name in sys.argv[1:]}
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    done = asyncio.Event()

    def read_stdin():
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            future = asyncio.run_coroutine_threadsafe(execute(pvdb, line), loop)
            try:
                future.result(timeout=10)
                print(f"scripted-ioc: ok {line}", flush=True)
            except Exception as ex:
                print(f"scripted-ioc: error {line} ({ex!r})", flush=True)
        loop.call_soon_threadsafe(done.set)

    async def startup(async_lib):
        print("scripted-ioc: ready", flush=True)

    async def serve():
        ctx = ScriptedContext(pvdb, interfaces=["127.0.0.1"])
        server = loop.create_task(ctx.run(startup_hook=startup))
        threading.Thread(target=read_stdin, daemon=True).start()
        await done.wait()
        server.cancel()

    try:
        loop.run_until_complete(serve())
    except (asyncio.CancelledError, KeyboardInterrupt):
        pass
    os._exit(0)  # caproto's tasks don't all end on cancel


if __name__ == "__main__":
    main()
