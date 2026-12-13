Run the gateway as a service
============================

The gateway reads its commands from standard input and ends when standard input is closed.
A service manager normally starts programs with standard input closed or connected to ``/dev/null``,
which would end the gateway at once.
So the startup commands must be fed in through a pipe that stays open.

Write a startup script
----------------------

Put the commands into a file, for example ``/etc/gateway/office.cmd``:

.. code-block:: text

   epicsEnvSet EPICS_CA_MAX_ARRAY_BYTES 10000000
   gateLoadConfig /etc/gateway/office.json
   gateStart

Run it with systemd
-------------------

Create ``/etc/systemd/system/gateway-office.service``:

.. code-block:: ini

   [Unit]
   Description=EPICS CA Gateway (office)
   After=network-online.target
   Wants=network-online.target

   [Service]
   User=gateway
   WorkingDirectory=/var/lib/gateway
   ExecStart=/bin/sh -c '{ cat /etc/gateway/office.cmd; exec sleep infinity; } | exec /opt/epics/gateway/bin/linux-x86_64/gateway'
   Restart=on-failure
   RestartSec=10

   [Install]
   WantedBy=multi-user.target

``sleep infinity`` keeps the pipe, and so the gateway's standard input, open.
The gateway's output goes to the journal:

.. code-block:: console

   $ sudo systemctl daemon-reload
   $ sudo systemctl enable --now gateway-office
   $ journalctl -u gateway-office -f

``Restart=on-failure`` restarts the gateway if it crashes,
which replaces the |v2|'s ``-server`` mode.

Run several gateways on one host
--------------------------------

Give each its own service, configuration and startup script.
Gateways on one host must not use the same address and port for their servers.
Often one gateway with several servers is simpler:
see :doc:`serve-several-networks`.

Limitations
-----------

A gateway started this way has no interactive shell:
you can't run commands such as ``gateRouteReport`` or ``gateAddPV`` while it runs.
Use the statistics PVs (:doc:`monitor-the-gateway`) to watch it,
and change routes by changing the files and restarting the service.

.. todo::

   Describe running under ``procServ`` with an interactive shell,
   once the gateway can read a startup script given on its command line.
