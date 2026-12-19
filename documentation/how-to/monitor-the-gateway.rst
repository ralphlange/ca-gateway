Monitor the gateway
===================

Switch on the statistics PVs
----------------------------

Give each Gateway Server a ``statusprefix`` in the configuration file:

.. code-block:: json

   "statusprefix": "gw:office:"

or use the command:

.. code-block:: text

   gateInitStats office gw:office: READONLY

The PVs are listed in :doc:`../reference/statistics-pvs`.
They are visible on that GW Server only, whatever its routes say.
To make them visible on the IOC side too, give the GW Server on that side its own prefix.

What to watch
-------------

``pvtotal``, ``connected``
   The gateway's size.
   A ``pvtotal`` much larger than ``connected`` means that clients search for many names that no IOC has:
   look for misconfigured clients.

``active``, ``vctotal``
   How much the gateway is used:
   the number of PVs in use, and the number of client channels.

``upstreamEventRate``, ``downstreamEventRate``, and the volume rates
   The load.
   Compare them with the gateway host's network capacity.

``searchRate``
   The search traffic the gateway gets.
   A high rate that doesn't go down means that clients keep searching for names nobody serves:
   look for misconfigured clients, as for a large ``pvtotal``.

``queueDepth``, ``queueDropped``
   Whether all clients keep up.
   ``queueDropped`` should not grow.
   If it does, ``gateQueueReport 1`` in the gateway's shell shows whether a single client's queue is behind
   (it lists queues, not clients; ``casr 1`` lists the clients).

Archive these PVs with your archiver to see trends,
and add alarms to them as you would for an IOC's health PVs.

Reports in the shell
--------------------

If the gateway runs with an interactive shell:

``gateRouteReport``
   The GW Servers, their Gateway Clients and routes.

``gateQueueReport 1``
   The queue of each client.

``casr 2``
   The connected clients and their channels, as on an IOC.
