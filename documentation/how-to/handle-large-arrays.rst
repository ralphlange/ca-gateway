Pass large arrays and images
============================

Waveforms and camera images need some settings that small PVs don't.

Allow large arrays
------------------

Channel Access limits the size of arrays to ``EPICS_CA_MAX_ARRAY_BYTES``
(16 kB by default, unless ``EPICS_CA_AUTO_ARRAY_BYTES`` is in effect).
The gateway is a client and a server,
so set it in the gateway's environment at least as large as on the IOCs,
before starting it (the gateway's shell has no ``epicsEnvSet``).
In a systemd unit (see :doc:`run-as-a-service`):

.. code-block:: ini

   Environment=EPICS_CA_MAX_ARRAY_BYTES=20000000

or on the command line:

.. code-block:: console

   $ EPICS_CA_MAX_ARRAY_BYTES=20000000 ./st.cmd

The clients need the same setting.

Limit what slow clients cost
----------------------------

Each client has a queue of updates waiting to be sent to it
(see :doc:`../explanation/event-delivery`).
By default a queue holds up to 2000 updates or 16 MiB of data, whichever comes first.
With a 4 MB image, that is four images per client.

When a queue is full, the oldest queued images are dropped by default,
so a slow client gets the most recent images and misses some in between.
For images that is usually right.
To keep the queued images instead, with each new image replacing only the most recent queued one:

.. code-block:: text

   gateSetQueueLimits 2000 16777216 newest

To allow more memory per client, for example for a client that must not miss any frame of a short burst:

.. code-block:: text

   gateSetQueueLimits 2000 104857600 oldest

The limits apply to every client.
Keep in mind that the worst case is the byte limit times the number of slow clients.

Avoid needless traffic from the IOC
-----------------------------------

While any client has a channel to a PV,
the gateway subscribes to the PV's value at the IOC, even if the client never monitors it:
monitors share this subscription,
and a GW Server with ``getcache`` answers reads from it.
For a large image, a client that keeps channels open without using them,
such as a display that is open but hidden,
still causes the full image traffic between IOC and gateway.

When the last client closes its channel,
the gateway cancels the subscription after the unsubscribe delay (30 s by default).
For images, a shorter delay saves traffic:

.. code-block:: text

   gateSetUnsubscribeDelay 5

The connection to the IOC stays open
(until the inactive timeout, two hours by default),
so a client that connects later still finds the PV at once.

Check
-----

``gw:upstreamVolumeRate`` and ``gw:downstreamVolumeRate`` (with your prefix) show the traffic in bytes per second.
``gw:queueDropped`` counts dropped updates.
