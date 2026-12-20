How updates reach the clients
=============================

When an IOC sends the gateway an update,
the gateway passes it on to every client monitoring the PV.
How it does that decides what happens when one of those clients is slow.

The problem
-----------

Sending data to a client over TCP blocks when the client doesn't read it:
the operating system's send buffer fills up, and the sender waits.
The Channel Access client library receives all updates from one IOC in one thread,
and calls the gateway from that thread.
If the gateway sent the update to its clients right there,
one client that stopped reading
(a hung display, a laptop on a bad wireless network)
would stop that thread,
and with it all updates from that IOC, to every client of the gateway.

An IOC avoids this problem with an event queue and a sending thread for each client.
The gateway does the same.

Queues
------

Each client of the gateway has a queue,
and a thread that takes updates from the queue and sends them.
The thread receiving from the IOC only puts the update into the queues of the interested clients,
which never blocks.
A slow client then only delays itself.

An update sent to many clients is stored once,
and shared by all the queues it is in.

The same thread sends the client's other replies that wait for an IOC:
those to reads forwarded to the IOC
(see :doc:`architecture`)
and to writes with completion.
They are never sent from the thread receiving from the IOC either,
and go ahead of queued updates.

Limits
------

A client that never catches up would make its queue grow without limit.
So each queue has limits,
by number of updates (2000 by default) and by the size of their data (16 MiB by default).
When a limit is reached, the gateway drops updates,
but only those that a later update of the same subscription (monitor) supersedes:
the client always gets each subscription's latest value.
A new update of a subscription that has updates queued either makes the gateway drop its oldest queued one
(by default, so the client gets the most recent updates)
or replaces its newest queued one
(keeping the older ones).
An update of a subscription with nothing queued makes room by dropping superseded updates of others, oldest first;
if there are none, it is queued beyond the limit,
which can thus be exceeded by one update per subscription of the client
(a client monitoring a PV twice, for example with two event masks, has two).
An IOC's event queue keeps each subscription's latest value the same way.
``gateSetQueueLimits`` sets both limits and the policy.

Dropped updates are counted in the ``queueDropped`` statistics PV.

Pausing
-------

A Channel Access client can ask its server to pause sending updates for a while
(clients do this when they fall behind themselves).
The gateway then holds the client's queue,
which keeps filling up to its limits,
and resumes sending when the client asks for it.
Replies to reads and writes are still sent meanwhile, as by an IOC.
