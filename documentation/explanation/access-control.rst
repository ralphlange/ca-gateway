Access control
==============

The gateway decides about access at three points,
each answering a different question.

Does the PV exist? (routes)
---------------------------

The Gateway Server's routes decide whether a name is visible at all.
For a denied name, the gateway behaves as if it didn't exist:
it doesn't answer searches for it,
and refuses to create a channel for it.
A client can't tell a denied PV from one that no IOC has.

This decision is made once, when the client channel is created.

May this client read or write it? (access security)
---------------------------------------------------

For a visible PV, the access security file decides what each client may do with it.
The route gives the PV an access security group and level;
the rules of that group, for the client's user name and host name,
give the client read access, write access, both or neither.

This is EPICS access security, exactly as in an IOC:
the gateway uses the same server code and the same access security library.
The rules are evaluated again whenever they change,
so loading a new access security file changes the rights of existing client channels too,
and clients are told.

Unlike in an IOC, all PVs of a route share the route's group:
there are no per-record ``ASG`` fields.
Different PVs can get different groups through different routes.

Is anything writable? (read-only mode)
--------------------------------------

``"readOnly": true`` makes every PV of the gateway read-only,
regardless of routes and access security.
It is a simple, reliable switch for gateways that must never write,
such as a gateway for the office network.

And the IOC
-----------

The IOC sees the gateway as one client,
with the gateway's user name and host.
Its own access security applies to that client,
on top of the gateway's.
To let users write through the gateway,
both the gateway and the IOC must allow it:
the IOC for the gateway's user and host,
the gateway for the user and host of the client.

Trust
-----

Channel Access clients report their user name and host name themselves,
and nothing checks them.
So access security is a guard against mistakes,
not against attacks.
Routes and ``DENY FROM`` work with what the network says
(the PV name and the client's IP address),
and read-only mode doesn't depend on the client at all.
