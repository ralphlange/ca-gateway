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

.. code-block:: text

                    Channel Access clients
                              |
   +--------------------------+---------------------------+
   | rsrv (copy of EPICS Base's server)                   |  protocol, connections,
   |                                                      |  access security
   +------------------------------------------------------+
   | database shim                                        |  what rsrv calls "the database"
   +------------------------------------------------------+
   | gateway logic                                        |  servers, routes, channels,
   |                                                      |  cache, queues
   +------------------------------------------------------+
   | Channel Access client library (libca)                |  one context per client
   +--------------------------+---------------------------+
                              |
                            IOCs

rsrv
   A copy of the server of EPICS Base 7.0,
   compiled into the gateway so that it works with both Base 3.15 and 7.0.
   It is changed in one respect only:
   each network interface can have its own port,
   which allows several gateway servers on one host.

Database shim
   Implements the functions ``rsrv`` uses to find, read, write and monitor records,
   and passes each call to the gateway logic.

Gateway logic
   Knows the configured servers, clients and routes,
   holds a channel for each upstream PV,
   caches its value and properties,
   and delivers updates to clients.

Client library
   Each configured client is a separate Channel Access client context,
   with its own address list and port.

One server, several servers
---------------------------

Inside the process there is only one ``rsrv``.
The configured servers are views of it:
``rsrv`` listens on all servers' interfaces,
and for each request the gateway looks up through which interface and port it came in,
and so which server's routes and clients apply.
That is why some settings, such as beacon destinations and the ignore list, are shared by all servers,
and why a server on ``0.0.0.0`` must be the only one.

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
So an alarm handler such as ALH can't show acknowledgement state through the gateway,
as through the |v2|.

The cache is always up to date,
because the gateway keeps its subscription while any client uses the PV.
That's why the |v2|'s ``-no_cache`` option isn't needed:
reads never return stale values.
See :doc:`channel-lifecycle` for when subscriptions start and end.

Threads
-------

``rsrv`` has a thread for each client connection,
and the client library has threads for each IOC connection.
The gateway adds one thread per client to send it its updates
(see :doc:`event-delivery`)
and one thread that cleans up unused channels and subscriptions once a second.
