Run the gateway as a service
============================

Like an IOC, the gateway runs the startup script given on its command line,
then reads commands from its console (standard input),
and ends when the console is closed.
Run it under `procServ <https://github.com/ralphlange/procServ>`_,
which gives it a console you can connect to and restarts it whenever it ends,
and let systemd start procServ.

``examples/procServ/`` in the source tree has all files of such a setup:
startup script, configuration, systemd unit.
(They use generic names, ``gateway.*`` in ``/etc/epics/gateway``;
this page sets up a gateway called ``office``.)

Write a startup script
----------------------

Put the commands into a file, for example ``/etc/gateway/office/st.cmd``:

.. code-block:: text

   #!/opt/epics/gateway/bin/linux-x86_64/gateway
   gateLoadConfig office.json
   gateStart

The gateway's shell has no ``epicsEnvSet``:
set environment variables such as ``EPICS_CA_MAX_ARRAY_BYTES`` in its environment
(below, in the systemd unit).
Relative paths are relative to the working directory,
paths in the configuration file relative to that file.
The first line makes the script executable, as for an IOC
(the shell skips it as a comment).
Try it:

.. code-block:: console

   $ cd /etc/gateway/office
   $ ./st.cmd
   ...
   gateStart: CA server running
   epics>

Run it under procServ
---------------------

.. code-block:: console

   $ cd /etc/gateway/office
   $ procServ -n office -i ^D^C --killsig=15 --holdoff=5 20000 ./st.cmd
   $ telnet localhost 20000

``-i ^D^C``
   Ignores ``^D`` and ``^C`` on the console:
   they would end the gateway.

``--killsig=15``
   procServ's kill command ``^X`` then sends SIGTERM,
   on which the gateway ends in the same orderly way as on ``exit``:
   buffered messages (the error log, put-logging to a log server) are sent first.
   procServ's default, SIGKILL, loses them.
   (The gateway also ends this way on SIGHUP and SIGINT.
   If the orderly exit takes longer than 5 seconds, it ends anyway.)

``--holdoff=5``
   procServ waits 5 seconds before restarting the gateway (default 15).

Start procServ with systemd
---------------------------

Create ``/etc/systemd/system/gateway-office.service``:

.. code-block:: ini

   [Unit]
   Description=EPICS CA Gateway (office)
   After=network-online.target
   Wants=network-online.target

   [Service]
   User=gateway
   WorkingDirectory=/etc/gateway/office
   RuntimeDirectory=gateway
   LogsDirectory=gateway
   Environment=EPICS_CA_MAX_ARRAY_BYTES=10000000
   ExecStart=/usr/bin/procServ --foreground --quiet --name=office \
       --ignore=^D^C --killsig=15 --holdoff=5 \
       --logfile=/var/log/gateway/office.log --logstamp \
       unix:/run/gateway/office \
       /opt/epics/gateway/bin/linux-x86_64/gateway st.cmd
   Restart=always

   [Install]
   WantedBy=multi-user.target

procServ runs in the foreground, as systemd expects,
restarts the gateway whenever it ends,
and writes everything on the console, time-stamped, to the log file.
Its console is a UNIX socket here, accessible to local users only:

.. code-block:: console

   $ sudo systemctl daemon-reload
   $ sudo systemctl enable --now gateway-office
   $ socat -,raw,echo=0 UNIX-CONNECT:/run/gateway/office

(procServUtils' ``manage-procs`` can create such units, too.)

Restart the gateway
-------------------

The gateway reads its configuration when it starts,
and a Gateway Server can't be changed while it runs.
To apply a changed configuration file, restart the gateway:
``exit`` on its console, or procServ's kill command ``^X``.
procServ starts it again after the holdoff time.
Routes (``gateAddPV``, ``gateAddDeny``, ``gateLoadPVList``, ``gateClearRoutes``)
and the access security file (``gateLoadAccess``)
can be changed on the console without a restart.

Clients notice a restart like that of an IOC:
their channels disconnect,
and they search for them again,
quickly at first, then less and less often,
down to once every ``EPICS_CA_MAX_SEARCH_PERIOD`` (300 seconds by default).
After a short restart, these searches find the gateway within seconds.
After a longer one, it's the restarted gateway's beacons
that make clients search again at once.
Beacons reach only the clients on the networks in the GW Server's beacon ``addrlist``
(or, with ``autoaddrlist``, on its interfaces' networks):
clients behind routers that don't pass them
can take up to ``EPICS_CA_MAX_SEARCH_PERIOD`` to reconnect.
So keep restarts short,
or add those clients' networks to the beacon ``addrlist``.

Raise the limits for a large gateway
------------------------------------

Each client connection takes a network socket (a file descriptor) and two threads:
one that reads its requests and one that sends its updates.
Each IOC connection takes a socket and two threads too,
for each GW Client that connects to that IOC.
A gateway with 800 clients and 300 IOCs
therefore needs more than 1100 file descriptors and 2200 threads.

systemd limits a service to 1024 open files by default
(the soft limit, which is the one that counts),
and its number of threads to a share of the system's maximum.
A gateway that reaches a limit can't accept more clients
or connect to more IOCs.
Raise the limits in the ``[Service]`` section of the unit:

.. code-block:: ini

   LimitNOFILE=65536
   TasksMax=infinity

procServ passes them on to the gateway.
Without systemd, raise the open files limit with ``ulimit -n`` before starting procServ.
Check the limits of a running gateway in ``/proc/<pid>/limits``.

Run several gateways on one host
--------------------------------

Give each its own procServ, service, console endpoint, configuration and startup script.
Gateways on one host must not use the same address and port for their GW Servers.
Often one gateway with several GW Servers is simpler:
see :doc:`serve-several-networks`.

Without procServ
----------------

The gateway ends when its standard input is closed,
right after the startup script if a service manager starts it with standard input closed
or connected to ``/dev/null``.
procServ provides a console that stays open.
