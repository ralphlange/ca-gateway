.. _ref-environment:

Environment variables
=====================

The gateway is configured through its configuration file and commands, not through the environment.
Some EPICS environment variables still matter, and some that you may know from the |v2| are ignored.

The variables that matter can also be set in the configuration file,
per Gateway Client (``EPICS_CA_*`` keys) and for the Gateway Servers (``EPICS_CAS_*`` and some ``EPICS_CA_*`` keys),
as in p4p's gateway;
see :ref:`ref-config`.
Values there override the environment.

Variables that are used
-----------------------

``EPICS_CA_MAX_ARRAY_BYTES``
   The largest array, in bytes, that the gateway receives from IOCs and sends to clients.
   Set it at least as high as on any IOC behind the gateway,
   and on the clients.
   With EPICS Base 7.0, ``EPICS_CA_AUTO_ARRAY_BYTES`` (default ``YES``) makes this unnecessary.

``EPICS_CAS_SERVER_PORT``, ``EPICS_CA_SERVER_PORT``
   The default port for Gateway Servers without ``serverport``:
   ``EPICS_CAS_SERVER_PORT`` if set, else ``EPICS_CA_SERVER_PORT``, else 5064.
   ``EPICS_CA_SERVER_PORT`` is also the default port for Gateway Clients without ``serverport``.

``EPICS_CAS_BEACON_PERIOD``, ``EPICS_CA_BEACON_PERIOD``
   The interval between the gateway's beacons, as for an IOC.

``EPICS_CA_CONN_TMO``, ``EPICS_CA_MAX_SEARCH_PERIOD``, ``EPICS_CA_REPEATER_PORT``
   Used by the gateway's upstream GW Clients, as by any Channel Access client.

``TZ``
   The time zone of the time stamps in the put logs.

Variables that are ignored or overwritten
-----------------------------------------

``EPICS_CA_ADDR_LIST``, ``EPICS_CA_AUTO_ADDR_LIST``
   Ignored.
   Each GW Client has its own ``addrlist`` and ``autoaddrlist``,
   and doesn't inherit the process's, even if its own list is empty.

``EPICS_CAS_INTF_ADDR_LIST``, ``EPICS_CAS_BEACON_ADDR_LIST``, ``EPICS_CAS_AUTO_BEACON_ADDR_LIST``, ``EPICS_CAS_IGNORE_ADDR_LIST``
   Overwritten by ``gateStart`` with the values of all GW Servers' ``interface``, ``addrlist``, ``autoaddrlist`` and ``ignoreaddr``.

Ports
-----

A gateway uses these ports:

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Port
     - Use
   * - each GW Server's ``serverport``, TCP and UDP
     - Searches and connections from clients
   * - each GW Client's ``serverport``, UDP (outgoing)
     - Searches for PVs on IOCs
   * - 5065 (``EPICS_CA_REPEATER_PORT``), UDP, local
     - The CA repeater, for the upstream GW Clients' beacons
   * - 5065 (``EPICS_CA_REPEATER_PORT``), UDP (outgoing)
     - The GW Servers' beacons to the clients' networks
   * - 7011 (default), TCP (outgoing)
     - Put logs to log servers
