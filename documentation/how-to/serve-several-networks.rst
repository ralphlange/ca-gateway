Serve several networks from one gateway
=======================================

One gateway process can have several servers,
each on its own interfaces and port, with its own upstream clients, routes and statistics PVs.
All servers share the gateway's upstream connections:
a PV used through two servers is connected to its IOC once.

Use this instead of running several gateway processes on one host.

Example: two experiment networks and the machine
------------------------------------------------

Two beamlines each have their own network.
Each beamline may read the machine PVs and read and write its own IOCs' PVs.

.. code-block:: json

   {
       "version": 2,
       "clients": [
           { "name": "machine", "addrlist": "10.0.255.255",    "autoaddrlist": false },
           { "name": "bl1",     "addrlist": "192.168.11.255",  "autoaddrlist": false },
           { "name": "bl2",     "addrlist": "192.168.12.255",  "autoaddrlist": false }
       ],
       "servers": [
           {
               "name": "bl1",
               "clients": ["machine"],
               "interface": ["192.168.11.5"],
               "addrlist": "192.168.11.255",
               "autoaddrlist": false,
               "statusprefix": "gw:bl1:",
               "access": "gateway.acf",
               "pvlist": "bl1.pvlist"
           },
           {
               "name": "bl2",
               "clients": ["machine"],
               "interface": ["192.168.12.5"],
               "addrlist": "192.168.12.255",
               "autoaddrlist": false,
               "statusprefix": "gw:bl2:",
               "access": "gateway.acf",
               "pvlist": "bl2.pvlist"
           },
           {
               "name": "machine",
               "clients": ["bl1", "bl2"],
               "interface": ["10.0.0.5"],
               "addrlist": "10.0.255.255",
               "autoaddrlist": false,
               "statusprefix": "gw:machine:",
               "access": "gateway.acf",
               "pvs": [
                   { "pattern": "BL1:.*", "client": "bl1", "as_group": "READONLY" },
                   { "pattern": "BL2:.*", "client": "bl2", "as_group": "READONLY" }
               ]
           }
       ]
   }

The ``machine`` server is a *reverse* gateway:
it shows each beamline's PVs on the machine network, read-only,
and naming the client in each route makes sure a beamline's names are looked for only on that beamline's network.

All servers name the same access security file:
there is one for the whole gateway.

Keep the routes of the servers apart.
The gateway's ``machine`` client searches the machine network,
where the gateway's own ``machine`` server answers for ``BL1:*`` and ``BL2:*``.
So ``bl1.pvlist`` and ``bl2.pvlist`` must allow only machine PV names,
for example ``SR:.*``, never ``BL1:.*`` or ``BL2:.*``:
otherwise the gateway would find those through itself.

Rules for addresses and ports
-----------------------------

* Each combination of address and port belongs to one server.
* Servers may share an address if they use different ports
  (``serverport``).
  Clients must then search the right port:
  ``EPICS_CA_ADDR_LIST=192.168.11.5:5070``.
* A server on ``0.0.0.0`` (all interfaces) must be the only server.
* Beacons of all servers go to the beacon addresses of all servers.
  If that is a problem, give the servers no beacon addresses
  (``"autoaddrlist": false`` and no ``addrlist``):
  clients then still find the servers, but notice a restarted gateway only through their own search retries.

Checking
--------

``gateRouteReport`` lists all servers with their interfaces, clients and routes.
Each server's statistics PVs are visible only on that server,
but count the whole gateway.
