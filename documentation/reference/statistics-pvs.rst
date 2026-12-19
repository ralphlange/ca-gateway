.. _ref-stats:

Statistics PVs
==============

The gateway serves PVs with statistics about itself.
They are created per Gateway Server,
by the GW Server's ``statusprefix`` in the :doc:`configuration file <configuration-file>`
or by the ``gateInitStats`` command,
and are named by the prefix followed by the names below.
With prefix ``gw:``, for example, the PV names are ``gw:pvtotal``, ``gw:connected`` and so on.

Properties
----------

* They are visible only on the GW Servers they were created for.
  Several GW Servers may use the same prefix.
* They don't go through the routes:
  ``DENY`` routes don't hide them, and they need no ``ALLOW`` route.
* They belong to the access security group given to ``gateInitStats``
  (``DEFAULT`` when created through ``statusprefix``).
* They are read-only.
* Their values are always about the whole gateway,
  whichever GW Server they are read through.
* Values are computed when read.
  Rates are computed every 2 seconds.
  Monitors get an update whenever a value changes.
* Each has a description and engineering units,
  ``DBF_STRING`` PVs named by appending ``.DESC`` and ``.EGU``,
  as an IOC's records have:
  ``gw:pvtotal.DESC`` reads ``Total PVs``,
  ``gw:searchRate.EGU`` reads ``Hz``.
  Tools such as strip charts and PV info dialogs show them.
  ``.EGU`` is empty for counts of PVs and updates,
  and the same as the units in the PV's ``DBR_GR`` and ``DBR_CTRL`` replies.

Counts
------

All counts are of type ``DBF_LONG``.
"Channel" here means one upstream PV, held through one Gateway Client:
however many Channel Access clients and names (aliases) use it.

``pvtotal``
   Channels the gateway holds, connected or not.

``connected``
   Channels connected to an IOC.

``active``
   Connected channels in use by at least one client.

``inactive``
   Connected channels in use by no client.
   ``connected`` = ``active`` + ``inactive``.

``vctotal``
   Client channels:
   one for each client and each PV it has connected to through the gateway.
   Larger than ``active`` when several clients use the same PV.
   Connections to the statistics PVs are not counted.

Rates
-----

All rates are of type ``DBF_DOUBLE``.

``upstreamEventRate`` (Hz)
   Updates received from IOCs.

``downstreamEventRate`` (Hz)
   Updates sent to clients.
   With several clients monitoring a PV, each update counts once for each client.

``upstreamVolumeRate`` (B/s)
   Bytes of data received in updates from IOCs.

``downstreamVolumeRate`` (B/s)
   Bytes of data sent in updates to clients.

``searchRate`` (Hz)
   Searches received from clients, for any name,
   also those that the gateway doesn't find or that its routes deny.
   It shows the Channel Access search traffic on the networks of the GW Servers.

The two directions can differ for more reasons than the number of clients:
a client monitoring with an event mask other than the gateway's own (value and alarm)
causes a second subscription at the IOC,
and updates dropped from full queues are not sent.

Queues
------

Updates for each client wait in a queue until they are sent,
see :doc:`../explanation/event-delivery`.
All of these are of type ``DBF_LONG`` and sum over all clients' queues.

``queueDepth``
   Updates waiting now.

``queueBytes``
   Bytes of data waiting now.

``queueMaxDepth``
   The highest ``queueDepth`` since the gateway started.

``queueMaxBytes``
   The highest ``queueBytes`` since the gateway started.

``queueDropped``
   Updates dropped because a queue was full, since the gateway started.

A ``queueDepth`` that stays above zero, or a growing ``queueDropped``,
means that a client doesn't read its updates fast enough.
``gateQueueReport 1`` shows whether it's one client's queue
(by queue, not by client), ``casr 1`` lists the clients.

Compared to the |v2|
--------------------

``vctotal``, ``pvtotal``, ``connected``, ``active`` and ``inactive`` mean what they meant in the |v2|.
Their ``.DESC`` PVs have the |v2|'s descriptions.
The other |v2| PVs map as follows:

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - |v2|
     - Here
   * - ``unconnected``
     - ``pvtotal`` minus ``connected``
   * - ``connecting``, ``disconnected``, ``dead``
     - not distinguished
   * - ``clientEventRate``
     - ``upstreamEventRate``
   * - ``clientPostRate``, ``serverPostRate``
     - ``downstreamEventRate`` comes closest
   * - ``existTestRate``
     - ``searchRate``
   * - ``serverEventRate``, ``loopRate``, ``cpuFract``, ``load``, ``fd``
     - none
   * - ``commandFlag``, ``report1Flag`` … ``report3Flag``, ``newAsFlag``, ``quitFlag``, ``quitServerFlag``
     - none: use the gateway's shell
   * - ``heartbeat``
     - none
