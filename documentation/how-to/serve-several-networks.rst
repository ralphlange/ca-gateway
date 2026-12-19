Serve several networks from one gateway
=======================================

One gateway process can have several Gateway Servers,
each on its own interfaces and port, with its own upstream Gateway Clients, routes and statistics PVs.
All GW Servers share the gateway's upstream connections:
a PV used through two GW Servers is connected to its IOC once.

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

The ``machine`` GW Server is a *reverse* gateway:
it shows each beamline's PVs on the machine network, read-only,
and naming the GW Client in each route makes sure a beamline's names are looked for only on that beamline's network.

All GW Servers name the same access security file:
there is one for the whole gateway.

Keep the routes of the GW Servers apart.
The gateway's ``machine`` GW Client searches the machine network,
where the gateway's own ``machine`` GW Server answers for ``BL1:*`` and ``BL2:*``.
So ``bl1.pvlist`` and ``bl2.pvlist`` must allow only machine PV names,
for example ``SR:.*``, never ``BL1:.*`` or ``BL2:.*``:
otherwise the gateway would find those through itself.

Rules for addresses and ports
-----------------------------

* Each combination of address and port belongs to one GW Server.
* GW Servers may share an address if they use different ports
  (``serverport``).
  Clients must then search the right port:
  ``EPICS_CA_ADDR_LIST=192.168.11.5:5070``.
* A GW Server on ``0.0.0.0`` (all interfaces) must be the only GW Server.
* Beacons of all GW Servers go to the beacon addresses of all GW Servers.
  If that is a problem, give the GW Servers no beacon addresses
  (``"autoaddrlist": false`` and no ``addrlist``):
  clients then still find the GW Servers, but notice a restarted gateway only through their own search retries.

Checking
--------

``gateRouteReport`` lists all GW Servers with their interfaces, GW Clients and routes.
Each GW Server's statistics PVs are visible only on that GW Server,
but count the whole gateway.
