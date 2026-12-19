How the gateway is built
========================

The idea
--------

An IOC already contains a complete, well-tested Channel Access server:
``rsrv``, part of EPICS Base.
``rsrv`` serves the records of the IOC's database.
It finds them by name, reads and writes them, and subscribes to their changes,
through the database access functions of Base.

The gateway takes ``rsrv`` as it is,
and gives it, instead of a database, a cache of PVs from other IOCs.
When ``rsrv`` asks for a record, the gateway connects to the PV upstream;
when ``rsrv`` reads it, the gateway answers from the latest value it received;
when ``rsrv`` writes it, the gateway writes upstream.

The |v2| was built on the Portable Channel Access Server (PCAS),
a second implementation of the server side of the protocol, written for programs like the gateway.
PCAS is no longer part of EPICS Base:
since Base 3.16 it is a separate module.
Building on ``rsrv`` means that the gateway speaks Channel Access exactly as an IOC does,
and benefits from the maintenance of the IOC's server.

The layers
----------

.. graph:: layers
   :caption: The layers of the gateway

   rankdir="TB";
   node [shape=box,width=4];
   clients [shape=plaintext,label="Channel Access clients"];
   rsrv [label="rsrv (copy of EPICS Base's server)\nprotocol, connections, access security"];
   shim [label="database shim\nwhat rsrv calls \"the database\""];
   logic [label="gateway logic\nGW Servers, routes, channels, cache, queues"];
   libca [label="Channel Access client library (libca)\none context per GW Client"];
   iocs [shape=plaintext,label="IOCs"];
   clients -- rsrv -- shim -- logic -- libca -- iocs;

rsrv
   A copy of the server of EPICS Base 7.0,
   compiled into the gateway so that it works with both Base 3.15 and 7.0.
   It is changed in a few places, each marked ``GATEWAY PATCH`` in the source:

   * each network interface can have its own port,
     which allows several Gateway Servers on one host;
   * it can disconnect a client's channel when the PV disconnects at the IOC
     (an IOC's server never needs to);
   * it can restart its fast beacon sequence (a beacon anomaly)
     when PVs come back;
   * its error messages name the channel, as there is no record behind it;
   * an access security file loaded for the first time while it runs
     applies to the channels already open.

Database shim
   Implements the functions ``rsrv`` uses to find, read, write and monitor records,
   and passes each call to the gateway logic.

Gateway logic
   Knows the configured GW Servers, Gateway Clients and routes,
   holds a channel for each upstream PV,
   caches its value and properties,
   and delivers updates to clients.

Client library
   Each configured GW Client is a separate Channel Access client context,
   with its own address list and port.

One server, several Gateway Servers
-----------------------------------

Inside the process there is only one ``rsrv``.
The configured GW Servers are views of it:
``rsrv`` listens on all GW Servers' interfaces,
and for each request the gateway looks up through which interface and port it came in,
and so which GW Server's routes and GW Clients apply.
That is why some settings, such as beacon destinations and the ignore list, are shared by all GW Servers,
and why a GW Server on ``0.0.0.0`` must be the only one.

The cache
---------

For each upstream PV, the gateway subscribes to its value, alarm status and time stamp,
and separately to its properties
(units, limits, precision, enum strings).
Clients' reads are answered from this cache,
in whatever format they ask for:
a client asking for ``DBR_CTRL_DOUBLE`` gets the units and limits of the cached properties
together with the cached value.

Two request types are not answered:
``DBR_STSACK_STRING``, which carries a PV's alarm acknowledgement state,
and ``DBR_CLASS_NAME``, its record type.
The cache has neither.
So an alarm handler such as ALH can't show acknowledgement state through this gateway,
unlike through the |v2|, which subscribed to ``DBR_STSACK_STRING`` at the IOC for that.

.. todo::

   Serve ``DBR_STSACK_STRING``, as the |v2| did,
   from an upstream subscription of that type, so that the Alarm Handler works through the gateway.

The cache is always up to date,
because the gateway keeps its subscription while any client uses the PV.
That's why the |v2|'s ``-no_cache`` option isn't needed:
reads never return stale values.
See :doc:`channel-lifecycle` for when subscriptions start and end.

Data types
----------

The gateway converts the cached value to the type a client asks for, as an IOC does,
with a few points of its own:

* An enum asked for as a string gives its state string from the cached properties,
  an empty string for a state without one, and ``Illegal Value`` beyond the last possible state.
* A float or double asked for as a string is formatted with the precision (``PREC``) of the PV.
* ``DBR_CHAR`` values are unsigned, as Channel Access defines them,
  also when asked for as a wider type or a string, and in the put logs.
  (A record's signed ``CHAR`` field, which an IOC itself converts as signed,
  therefore reads as unsigned through the gateway.)

Threads
-------

``rsrv`` has a thread for each client connection,
and the client library has threads for each IOC connection.
The gateway adds one thread per client to send it its updates
(see :doc:`event-delivery`)
and one thread that, once a second, cleans up unused channels and subscriptions,
passes disconnects of PVs on to the clients,
and sends a beacon anomaly that had to wait for the reconnect inhibit time.
A timer computes the rate statistics,
and a thread handles the signals that end the gateway.
