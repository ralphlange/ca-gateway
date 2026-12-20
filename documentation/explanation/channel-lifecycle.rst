Channels, searches and subscriptions
====================================

This page follows a PV through the gateway,
from a client's first search to the moment the gateway forgets it.
It explains the numbers in the statistics PVs,
and why the gateway holds on to some connections and lets go of others.

Terms
-----

*Channel*
   The gateway's connection to one upstream PV, through one of its Gateway Clients.
   All Gateway Servers and all names (aliases) that lead to the same PV through the same GW Client share one channel.

*Client channel*
   A Channel Access client's connection to a PV of the gateway.
   Many client channels can share one channel.

*Claim*
   The gateway's side of a client channel:
   while a channel has at least one claim, it is *active*.

Searching
---------

A client looking for a PV sends a search for its name.
When the search reaches a GW Server of the gateway:

#. The GW Server's routes decide whether the name is served at all, and what its upstream name is.
   A denied name gets no answer.
#. If one of the route's candidate GW Clients already has a connected channel for the upstream name,
   the gateway answers the search at once.
#. Otherwise the gateway creates a channel on each candidate GW Client,
   which starts searching upstream,
   and doesn't answer yet.

The client repeats its search after a short time,
by which time the channel has usually connected,
and the gateway answers.
On a local network this takes a few tens of milliseconds.

The gateway answers only for PVs it has actually found.
So a client never connects to the gateway for a name that no IOC has,
and a name that two gateways could serve is answered only by those that really have it.
The |v2| did the same.

A searched-for channel subscribes to nothing.
If no client claims it, the gateway removes it again:

* a connected channel, when nobody has searched for it for the unsubscribe delay
  (``gateSetUnsubscribeDelay``, 30 seconds by default);
* a channel that never connects, after the dead timeout
  (``gateSetDeadTimeout``, 120 seconds by default),
  counted from its creation.

The dead timeout keeps names that no IOC serves from piling up,
each with its own search, while clients keep asking for them.
It is counted from creation, not from the last search,
so that a PV that is slow to connect gets the full time.

Connecting
----------

When the client opens its channel to the gateway, the gateway claims the channel:

#. It takes the first candidate GW Client whose channel is connected,
   or waits up to 10 seconds for one to connect.
   Once one has won, the other candidates' unconnected channels are dropped.
#. It subscribes to the PV at the IOC,
   for value, alarm and time stamp (the *data* subscription),
   and for the properties: units, limits, precision, enum strings
   (the *property* subscription).
#. It waits, again up to 10 seconds, until both subscriptions have delivered their first update.

Only then does the client's channel connect.
So the first read of a client gets real data,
including all properties,
even right after the gateway connected to the PV.

If the PV still isn't connected after the wait
(for example because the IOC went away in between),
the gateway refuses the channel,
and the client searches for it again.
(Had the channel been granted, it would have kept a type and size the gateway could only guess,
as these are fixed when a channel connects.)
If the PV is connected but its first updates haven't arrived,
the client's channel connects,
and monitors get their first update once data arrives.
(Reads are forwarded to the IOC, see below;
from a GW Server with ``getcache`` they fail until data arrives.)

Reading and monitoring
----------------------

Reads are forwarded to the IOC, which answers them with its current value,
as if the client had asked it directly
(see :doc:`architecture` for why, and for reads sharing one request to the IOC).
A GW Server with ``getcache`` answers them instead from the data and properties the gateway received last,
in whatever form the client asks for,
without any traffic to the IOC.

A client monitor with the usual event mask, value and alarm
(the default of ``camonitor``, CS-Studio and most other clients),
uses the gateway's data subscription.
A monitor with another mask, for example the archive mask (``DBE_LOG``) or properties (``DBE_PROPERTY``),
causes a second subscription at the IOC, with that mask,
shared by all client monitors with the same mask.

Writing
-------

Writes are passed to the IOC.
A write with completion callback (``caput -c``) completes for the client when it completes at the IOC.
A plain write that the gateway can't pass on
(the PV is disconnected, or the IOC refuses the gateway write access)
fails for the client with ``ECA_PUTFAIL``.

Letting go
----------

When the last client channel to a PV closes,
the channel becomes *inactive*.
After the unsubscribe delay, the gateway cancels its subscriptions at the IOC.
A monitor subscription with an unusual mask is cancelled in the same way,
when its last client monitor has been gone for the delay.

The channel itself stays connected.
The next client to claim it gets the PV at once,
and the gateway subscribes again and waits for fresh data, as for a new channel.
Only when no client has claimed it for the inactive timeout
(``gateSetInactiveTimeout``, two hours by default, as in the |v2|)
does the gateway remove the channel and close its connection to the PV.

The delay prevents a client that opens and closes a channel repeatedly,
such as a script running ``caget`` in a loop,
from causing a new subscription each time.
For large arrays, a short delay saves traffic;
see :doc:`../how-to/handle-large-arrays`.

When the IOC goes away
----------------------

When an IOC disconnects, the gateway's channels to its PVs disconnect,
and the gateway's client library searches for them again.

The gateway passes the disconnect on:
it disconnects the client channels to those PVs,
just as the IOC would have disconnected the clients' own channels.
Displays show the PVs as disconnected,
and the clients start searching for them.
While the PV is gone, the gateway doesn't answer these searches.

When the IOC comes back, the gateway's channels reconnect.
To make its clients search again at once,
instead of waiting for their next, ever rarer, search,
the gateway then sends a beacon anomaly:
a short burst of beacons, which clients take as a server coming up.
This happens at most once per reconnect inhibit time
(``gateSetReconnectInhibit``, five minutes by default, as in the |v2|);
a reconnect within that time gets its beacon anomaly once the time has passed.
The clients find the PVs and connect,
and the gateway subscribes again, as for new channels.

A disconnected channel that no client uses is removed after the disconnect timeout
(``gateSetDisconnectTimeout``, two hours by default, as in the |v2|).
A later search for the name starts over, as for a new PV.

Mapping to the statistics
-------------------------

.. list-table::
   :header-rows: 1
   :widths: 30 70

   * - Statistic
     - Channels counted
   * - ``pvtotal``
     - All channels: searched-for, connecting, active, inactive
   * - ``connected``
     - Channels connected to their IOC
   * - ``active``
     - Connected channels with at least one claim
   * - ``inactive``
     - Connected channels without claims,
       whether only searched for or used before
   * - ``vctotal``
     - Claims, over all channels
