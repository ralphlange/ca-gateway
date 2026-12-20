.. _ref-v2:

Comparison with the classic Gateway
===================================

This page lists how the options and features of the |v2| (versions 1 and 2, based on the Portable Channel Access Server)
map to this gateway.
For a step-by-step conversion, see :doc:`../how-to/migrate-from-v2`.

Command line options
--------------------

This gateway's only command line argument is an optional startup script of shell commands,
as for an IOC.
Everything else is configured in the configuration file or with shell commands.
:doc:`gateway-v2` takes the |v2|'s command line and converts it as this table says.

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - |v2| option
     - Equivalent
   * - ``-pvlist <file>``
     - Gateway Server ``pvlist``, or ``gateLoadPVList``.
       See :ref:`ref-pvlist-v2` for the differences in the file format.
   * - ``-access <file>``
     - GW Server ``access``, or ``gateLoadAccess``.
   * - ``-putlog <file>``
     - ``gateLoadPutLogFile``.
   * - ``-caputlog <addr>``, ``-caputlogjson <addr>``
     - ``gateLoadPutLogText``, ``gateLoadPutLogJson``.
   * - ``-sip <addresses>``
     - GW Server ``interface``.
   * - ``-sport <port>``
     - GW Server ``serverport``.
   * - ``-signore <addresses>``
     - GW Server ``ignoreaddr``.
   * - ``-cip <addresses>``
     - Gateway Client ``addrlist``, with ``"autoaddrlist": false``.
   * - ``-cport <port>``
     - GW Client ``serverport``.
       Unlike ``-cport``, it doesn't change the GW Server's port.
   * - ``-prefix <prefix>``
     - GW Server ``statusprefix``.
       Include the separator:
       ``-prefix gw`` becomes ``"statusprefix": "gw:"``.
   * - ``-ro``
     - ``"readOnly": true``.
   * - ``-dead_timeout <s>``
     - ``gateSetDeadTimeout``.
   * - ``-inactive_timeout <s>``
     - ``gateSetInactiveTimeout``.
   * - ``-disconnect_timeout <s>``
     - ``gateSetDisconnectTimeout``.
   * - ``-reconnect_inhibit <s>``
     - ``gateSetReconnectInhibit``.
   * - ``-connect_timeout <s>``
     - None.
       A search is answered as soon as the PV connects.
   * - ``-mask <mask>``, ``-archive``
     - None needed:
       each client's own event mask is honoured.
   * - ``-no_cache``
     - The default:
       reads are forwarded to the IOC
       (GW Server ``getcache`` answers them from the cache, as the |v2| did without ``-no_cache``;
       ``getholdoff`` limits how often they reach the IOC).
   * - ``-command <file>``, ``-report <file>``
     - Shell commands (``gateRouteReport``, ``gateQueueReport``, ``casr``).
   * - ``-log <file>``
     - procServ's log file (``--logfile``).
   * - ``-server``
     - procServ, started by a service manager such as ``systemd``.
       See :doc:`../how-to/run-as-a-service`.
   * - ``-home <dir>``
     - The working directory;
       configuration paths are relative to the configuration file.
   * - ``-uid``, ``-gid``
     - The service manager.
   * - ``-debug <n>``
     - None.
   * - ``-no_scripts``
     - None:
       the gateway writes no helper scripts.

Features
--------

.. list-table::
   :header-rows: 1
   :widths: 30 35 35

   * - Feature
     - |v2|
     - This gateway
   * - Channel Access server
     - Portable Channel Access Server (PCAS)
     - EPICS Base's IOC server (``rsrv``)
   * - Network interfaces
     - One set of interfaces and one port
     - Several GW Servers, each with its own interfaces, port, GW Clients, routes and statistics
   * - Upstream networks
     - One client address list
     - Several GW Clients, each with its own address list and port
   * - PV name patterns
     - GNU basic regular expressions, or PCRE (build option)
     - PCRE2
   * - Evaluation order
     - ``ALLOW, DENY`` or ``DENY, ALLOW``
     - ``ALLOW, DENY`` only
   * - Aliases
     - Yes
     - Yes
   * - Access security (ACF)
     - Yes
     - Yes, one file for the whole gateway
   * - Changing routes at run time
     - Re-read the pvlist (``newAsFlag``)
     - Add and remove routes with commands
   * - Put logging
     - Local file; caPutLog text and JSON
     - The same three
   * - Statistics PVs
     - Yes
     - Yes, partly different;
       see :doc:`statistics-pvs`
   * - Control PVs (``commandFlag`` …)
     - Yes
     - No;
       use the shell
   * - Restarting after a crash
     - ``-server`` mode
     - procServ
   * - Reads
     - From the cache; with ``-no_cache`` from the IOC
     - From the IOC; with ``getcache`` from the cache.
       Within a monitor deadband, the cached value can differ from the IOC's;
       see :doc:`../explanation/architecture`
   * - Alarm acknowledgement state (``DBR_STSACK_STRING``)
     - Served (the Alarm Handler works)
     - Served (the Alarm Handler works):
       reads from the IOC,
       monitors from a subscription of that type created on demand
   * - Acknowledging alarms (``DBR_PUT_ACKT``, ``DBR_PUT_ACKS``)
     - Yes
     - Yes
   * - Record type (``DBR_CLASS_NAME``)
     - Not served
     - Reads from the IOC
   * - Beacon anomaly after a configuration change
     - After rereading the pvlist and access file
     - After a route change or loading an access file
   * - Updates to clients
     - Sent by the server's main loop
     - A queue and a sending thread for each client;
       see :doc:`../explanation/event-delivery`
