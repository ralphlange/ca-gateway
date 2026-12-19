.. _tutorial-watching:

Watching the gateway
====================

A gateway in production runs for months.
You want to know how many PVs it holds, how many clients use them, and how much data flows.
In this lesson you switch on the gateway's statistics PVs and watch them change as clients come and go.

Switch on the statistics
------------------------

Add a ``statusprefix`` to the Gateway Server in ``gw.json``:

.. code-block:: json
   :emphasize-lines: 10

   "servers": [
       {
           "name": "gw",
           "clients": ["ioc"],
           "interface": ["127.0.0.1"],
           "serverport": 5070,
           "autoaddrlist": false,
           "pvlist": "gw.pvlist",
           "access": "gw.acf",
           "statusprefix": "gw:"
       }
   ]

(If you skipped the previous lesson, leave out ``pvlist`` and ``access``.)
Restart the gateway as before.
It now serves PVs whose names start with ``gw:``.
They don't need a line in the pvlist:
the statistics PVs are the gateway's own and are always visible on the GW Server they belong to.

The counts
----------

In the client terminal, start a monitor on the counts and leave it running:

.. code-block:: console

   $ camonitor gw:pvtotal gw:connected gw:active gw:inactive gw:vctotal
   gw:pvtotal                     <date> 0
   gw:connected                   <date> 0
   gw:active                      <date> 0
   gw:inactive                    <date> 0
   gw:vctotal                     <date> 0

The gateway holds no PVs yet.
In a fourth terminal (set ``EPICS_CA_ADDR_LIST`` and ``EPICS_CA_AUTO_ADDR_LIST`` as before), monitor a PV through the gateway:

.. code-block:: console

   $ camonitor tut:setpoint

The counts change:
``pvtotal``, ``connected`` and ``active`` become 1, and so does ``vctotal``.
Open a second ``camonitor tut:setpoint`` in another terminal:
``vctotal`` becomes 2, while the others stay at 1.
The gateway still has one connection to the IOC for this PV, now shared by two clients.

* ``pvtotal`` counts the PVs the gateway holds a channel for,
* ``connected`` counts those that are connected to an IOC,
* ``active`` counts the connected ones that some client uses,
* ``inactive`` counts the connected ones that no client uses,
* ``vctotal`` counts client channels, one per client and PV.

Stop both monitors.
``active`` drops to 0 and ``inactive`` rises to 1:
the gateway keeps the connection to the IOC, so the next client finds the PV at once.

The rates
---------

Monitor the event rates:

.. code-block:: console

   $ camonitor gw:upstreamEventRate gw:downstreamEventRate

Both are 0.
Start ``camonitor tut:counter`` in another terminal.
After a few seconds the upstream rate is about 1 Hz, the counter's rate, and so is the downstream rate.
Start a second monitor on ``tut:counter``:
the downstream rate doubles, the upstream rate stays the same.
The gateway receives each update once and sends it to every client.

Stop both counter monitors.
The downstream rate drops to 0 at once.
The upstream rate drops to 0 too, but only after about 30 seconds:
the gateway cancels its subscription at the IOC only when nobody has used it for that long, so that a client that reconnects quickly doesn't cause a new subscription each time.
You can change that delay in the gateway's shell:

.. code-block:: console

   epics> gateSetUnsubscribeDelay 5

Repeat the experiment:
now the upstream rate drops 5 seconds after the last monitor stops.

The queues
----------

Every client of the gateway has a queue of updates waiting to be sent to it.
For a client that keeps up, it is empty.
Look at it from the gateway's shell:

.. code-block:: console

   epics> gateQueueReport 1

The ``gw:queueDepth``, ``gw:queueBytes`` and ``gw:queueDropped`` PVs show the same totals.
A queue that stays full, or a growing ``queueDropped``, means some client can't keep up with its updates.

What you have learned
---------------------

* ``statusprefix`` (or the ``gateInitStats`` command) creates the statistics PVs.
* The gateway connects to each PV once, however many clients use it, and keeps idle connections.
* It sends each update to every interested client, and stops its own subscriptions some time after the last client stopped.

That's the end of the tutorials.
To set up a real gateway between two networks, continue with :doc:`../how-to/connect-two-networks`.
The statistics PVs are described in full in :doc:`../reference/statistics-pvs`, and why the gateway behaves as it does in :doc:`../explanation/channel-lifecycle`.
