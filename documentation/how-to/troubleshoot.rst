Troubleshoot
============

The gateway ends right after starting
-------------------------------------

Its standard input was closed:
the gateway ends when its shell ends.
Run it under procServ, which keeps its console open,
as described in :doc:`run-as-a-service`.

The gateway runs but serves nothing
-----------------------------------

The startup script failed, for example because a file is missing:
the gateway reports the error, keeps running, and has only what came before it.
Look for the error in its output (under procServ, in the console log).
Note that the gateway's shell has no ``epicsEnvSet``;
set environment variables before starting it.

``gateLoadConfig`` reports errors
---------------------------------

The file was not loaded at all.
Each error names the file, and the Gateway Server, Gateway Client or pvlist line.
Fix them all and load the file again.

``servers can't be added after gateStart``:
GW Servers must be created before ``gateStart``.
Restart the gateway.

``already exists``:
a GW Client or GW Server of that name was created before,
for example by loading the same file twice.

A PV is not found through the gateway
-------------------------------------

``gateAsTest <server> <name> <user> <host> ""`` on the gateway's console shows at once
whether the GW Server's routes allow the name, and where it goes upstream.
Otherwise work through these from the client towards the IOC:

#. **The client doesn't search the gateway.**
   Check the client's ``EPICS_CA_ADDR_LIST`` and, if the GW Server has its own port, the port in it.
   ``caget`` of one of the GW Server's statistics PVs tests the path to the gateway without involving any IOC.
#. **The GW Server's routes hide the name.**
   ``gateRouteReport <server>`` lists the routes in order.
   Remember that a matching ``DENY`` always wins,
   that patterns must match the whole name,
   and that a name matching no ``ALLOW`` is hidden.
#. **The gateway can't find the PV upstream.**
   Check the GW Client's ``addrlist`` and ``serverport`` in the configuration,
   or in the ``client '...' created`` line the gateway prints when it creates the GW Client.
   Try ``caget`` on the gateway host with the same address list:

   .. code-block:: console

      $ EPICS_CA_ADDR_LIST=10.0.255.255 EPICS_CA_AUTO_ADDR_LIST=NO caget <name>

   For an ``ALIAS``, try the target name.
#. **The firewall** of the gateway host blocks searches, replies or connections;
   see :doc:`connect-two-networks`.

The first search for a name usually goes unanswered:
it starts the gateway's own search,
and the client's next search finds the PV.
This takes a fraction of a second and is normal.

A write is refused
------------------

``gateAsTest <server> <name> <user> <host> ""`` shows the access the gateway grants that user and host.

* ``"readOnly": true`` in the configuration makes every PV read-only.
* The access security file:
  check the group of the route (``gateRouteReport``, ``gateAsTest``) and the rules of that group.
  User and host names are those the client reports.
  User names are case sensitive, host names are not.
* The IOC's own access security applies to the gateway's user and host, not the client's.
  A plain write (without callback) that the IOC refuses fails for the client with ``ECA_PUTFAIL``.

Clients report the same PV on two servers
-----------------------------------------

The client finds the PV both through the gateway and directly,
or through two gateways.
See :doc:`prevent-loops`, and :ref:`the clients section <how-to-two-networks-clients>` of connecting two networks.

A client gets updates late or misses some
------------------------------------------

Look at ``queueDepth`` and ``queueDropped``, and run ``gateQueueReport 1``
(it lists queues, not clients; ``casr 1`` lists the clients).
If one client's queue is full, that client (or its network) is too slow for its subscriptions;
the other clients are not affected.
See :doc:`handle-large-arrays`.

The gateway can't use its port
------------------------------

``gateStart`` reports an error for an interface whose port is taken,
and skips it:

.. code-block:: text

   gateStart: error: server 'office' is not served on 10.1.0.5:5064
   gateStart: CA server running, but without 1 of its interfaces

If that leaves no interface at all, the gateway exits with status 1
(under procServ, it is restarted until the port is free).
Another gateway or a soft IOC on the same host may use the address and port.
A GW Server without its own ``serverport`` instead moves its TCP port to a random one, as an IOC does.
Clients still find it, because the reply to their search names the port.
