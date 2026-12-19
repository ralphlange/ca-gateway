Connect two networks
====================

This is the classic use of a gateway:
clients on one network (here an office network) reach PVs of IOCs on another (here a machine network),
which they can't reach directly.

The example host has two network interfaces:

.. list-table::
   :header-rows: 1

   * - Network
     - Subnet
     - Gateway host address
   * - Machine (the IOCs)
     - 10.0.0.0/16
     - 10.0.0.5
   * - Office (the clients)
     - 192.168.10.0/24
     - 192.168.10.5

.. graph:: gwnet
   :caption: Example: a multi-homed host for a gateway

   rankdir="LR";
   serv [shape=box,label="EPICS IOC\n10.0.2.17"];
   cli  [shape=box,label="CA client\n192.168.10.78"];
   subgraph clustergw {
       label="Gateway\nHost";
       nic2 [shape=cds,label="NIC 192.168.10.5",orientation=180];
       nic1 [shape=cds,label="NIC 10.0.0.5"];
   }
   cli -- nic2;
   nic1 -- serv;

Configure the gateway
---------------------

Create ``office.json``:

.. code-block:: json

   {
       "version": 2,
       "clients": [
           {
               "name": "machine",
               "addrlist": "10.0.255.255",
               "autoaddrlist": false
           }
       ],
       "servers": [
           {
               "name": "office",
               "clients": ["machine"],
               "interface": ["192.168.10.5"],
               "addrlist": "192.168.10.255",
               "autoaddrlist": false,
               "statusprefix": "gw:office:",
               "access": "gateway.acf",
               "pvlist": "office.pvlist"
           }
       ]
   }

* The Gateway Client searches for PVs only on the machine network's broadcast address.
  Switching ``autoaddrlist`` off keeps it from searching the office network too.
* The Gateway Server listens only on the office interface,
  so IOCs and clients on the machine network don't see it.
  Don't use the default ``0.0.0.0`` here:
  the gateway would then answer searches from the machine network too,
  offering the machine network's own PVs there a second time.
* The GW Server sends beacons only to the office network.

Write ``office.pvlist`` and ``gateway.acf`` as described in :doc:`restrict-access`.
For a start, to let the office read everything:

.. code-block:: text
   :caption: office.pvlist

   .* ALLOW READONLY

.. code-block:: text
   :caption: gateway.acf

   ASG(DEFAULT) { RULE(1, READ) }
   ASG(READONLY) { RULE(1, READ) }

Start the gateway with ``gateLoadConfig office.json`` and ``gateStart``,
or as a service (:doc:`run-as-a-service`).

Open the firewall
-----------------

On the gateway host, allow on the office interface:

* incoming UDP and TCP to port 5064 (searches and connections),
* outgoing UDP to port 5065 (the gateway's beacons, which tell clients it is there),

and on the machine interface:

* outgoing UDP to port 5064 (searches) and incoming UDP replies,
* outgoing TCP to the IOCs' ports (5064, or the IOCs' own),
* incoming UDP beacons to port 5065 (the CA repeater).

.. _how-to-two-networks-clients:

Configure the clients
---------------------

Clients on the office subnet find the gateway by broadcast, with the default Channel Access settings.
Clients elsewhere, or behind routers that don't pass broadcasts, need the gateway's address:

.. code-block:: console

   $ export EPICS_CA_ADDR_LIST=192.168.10.5

If there are IOCs on the office network too, and the gateway could find PVs of the same names,
clients would find those PVs twice.
Either keep such names out of the gateway's pvlist,
or set ``EPICS_CA_AUTO_ADDR_LIST=NO`` on the clients that should use only the gateway.

Check it
--------

From an office client:

.. code-block:: console

   $ caget gw:office:connected
   $ caget <some machine PV>

If a PV isn't found, see :doc:`troubleshoot`.
