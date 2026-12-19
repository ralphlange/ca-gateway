# Running the CA Gateway under procServ

The gateway is run like a soft IOC: `gateway st.cmd` runs the startup script `st.cmd` and then
reads commands from its console. [procServ](https://github.com/ralphlange/procServ) provides
that console over telnet (or a UNIX socket) and restarts the gateway whenever it exits.

| File              | Contents                                                     |
|-------------------|--------------------------------------------------------------|
| `st.cmd`          | Startup script (executable: `#!../../bin/linux-x86_64/gateway`) |
| `gateway.json`    | Configuration: upstream Gateway Clients, downstream Gateway Servers |
| `gateway.pvlist`  | Routes (pvlist file, p4p dialect)                            |
| `gateway.acf`     | Access security                                              |
| `gateway.service` | systemd unit running the gateway under procServ              |

## Interactive

From this directory:

    procServ -n gateway -i ^D^C --killsig=15 --holdoff=5 20000 ./st.cmd
    telnet localhost 20000

## As a system service

Copy `st.cmd` and the configuration files to a configuration directory (the unit uses
`/etc/epics/gateway`), adjust the paths in `gateway.service`, and

    cp gateway.service /etc/systemd/system/
    systemctl enable --now gateway

The console is then on the UNIX socket `/run/gateway/control`, e.g.

    socat -,raw,echo=0 UNIX-CONNECT:/run/gateway/control

and its output is logged, time-stamped, to `/var/log/gateway/console.log`. (procServUtils'
`manage-procs` can create a similar unit.)

## Behavior

- **Restart = reconfigure.** The configuration is read at startup, and the GW Servers can't be
  changed while running. To apply a changed `gateway.json`, restart the gateway: `exit` on the
  console, or procServ's kill command `^X`. procServ starts it again after its holdoff time
  (`--holdoff`, default 15 s). Routes (`gateAddPV`, `gateAddDeny`, `gateLoadPVList`,
  `gateClearRoutes`) and the access security file (`gateLoadAccess`) can be changed on the
  console without a restart.
- **`--killsig=15`.** The gateway exits in an orderly way on SIGTERM (also SIGHUP and SIGINT),
  as on `exit`: buffered messages (errlog, the network put-log clients) are flushed. procServ's
  default kill signal is SIGKILL, which loses them. If the orderly exit doesn't finish within
  5 s, the gateway ends anyway.
- **`-i ^D^C`.** `^D` (end of input) and `^C` (SIGINT) would end the gateway, i.e. restart it.
- **Clients notice a restart** like an IOC restart: their channels disconnect, and the
  gateway's beacons make them search again at once.

The console commands are listed by `help`; `help gate*` shows the gateway's own ones,
`gateRouteReport` shows the GW Servers, GW Clients and routes, `casr 1` the connected clients.
