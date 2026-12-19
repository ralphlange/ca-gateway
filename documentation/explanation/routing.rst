Gateway Servers, Gateway Clients and routes
===========================================

The configuration describes three kinds of things.
This page explains how they work together.

Gateway Clients: where the PVs are
----------------------------------

A Gateway Client is a Channel Access client with its own address list and port:
a way to reach a set of IOCs.
A gateway connecting one office network to one machine network needs one GW Client.
A gateway that reaches several networks, or IOCs on unusual ports, needs one GW Client for each.

Each GW Client has its own address list,
and doesn't use the ``EPICS_CA_ADDR_LIST`` of the gateway's environment.
So a GW Client finds only the IOCs it is meant to find,
however the gateway was started.

Gateway Servers: where the Channel Access clients are
-----------------------------------------------------

A Gateway Server is a set of network interfaces, with a port,
on which the gateway accepts Channel Access clients.
Each GW Server has

* a list of the GW Clients through which it finds PVs, in order of preference,
* its own routes,
* its own statistics PVs, if wanted.

Several GW Servers in one gateway let one process serve several networks with different rules,
while sharing the connections to the IOCs:
a PV used through two GW Servers is still connected to its IOC once.

Routes: what passes
-------------------

A route maps a requested PV name to an upstream PV and a GW Client,
or denies it.
Routes are evaluated for every search and every new client channel:

#. If any deny route matches, the name is denied.
#. Otherwise the last matching allow route applies.
#. If none matches, the name is denied.

This is the rule of the pvAccess gateway of p4p.
It has two convenient properties.
Deny routes can be written anywhere in the list and still win,
so they can't be overridden by mistake.
And among allow routes, the order is "general first, special later",
the natural order to write them in.

The |v2| had a choice of evaluation orders, and searched its lists from the bottom up,
which gives the same result for the default order.

An allow route without a GW Client uses all of the GW Server's GW Clients:
the gateway searches through all of them,
and takes the first that finds the PV
(preferring, among those already connected, the first in the GW Server's list).
A route with a GW Client uses only that one,
for example to make sure a name is looked for on one network only.

Why the Gateway Server matters
------------------------------

Each request belongs to the GW Server whose interface and port it came in on.
For searches, that is the interface the search was received on;
for client channels, the interface of the client's TCP connection.
So the same gateway can show a PV to one network and hide it from another,
or show it under different names.

``DENY FROM`` routes look at the other side:
the address of the client that sent the request.

Changing routes
---------------

Routes are evaluated on every request,
so new routes apply at once.
A client channel that exists keeps the route it was created with:
its upstream PV, access security group and level don't change when routes change.
The gateway doesn't close existing client channels.
To withdraw access from connected clients, change the access security rules,
which apply to existing channels too.
