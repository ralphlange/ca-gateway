What a gateway is for
=====================

Channel Access is designed for a local network:
clients find PVs by broadcasting their names,
and every client opens its own connection to every IOC it uses.
That works well on a control system network.
It becomes a problem when many clients, or clients on other networks, need the same PVs.

A gateway sits between the two sides.
To the clients it is a Channel Access server, like an IOC;
to the IOCs it is a Channel Access client, like any other.

.. graph:: nogw
   :caption: Channel Access connections without a gateway

   rankdir="RL";
   serv1 [shape=box,label="EPICS IOC"];
   serv2 [shape=box,label="CA server"];
   serv3 [shape=box,label="EPICS IOC"];
   cli1 [shape=box,label="caget"];
   cli2 [shape=box,label="CA client"];
   serv1 -- cli1
   serv2 -- cli1
   serv3 -- cli1
   serv1 -- cli2
   serv2 -- cli2
   serv3 -- cli2

Without a gateway, ``M`` clients connect to ``N`` servers
with ``M*N`` connections (TCP sockets).
If all clients monitor the same PVs,
each server sends the same updates ``M`` times.

.. graph:: gwnames
   :caption: Channel Access connections through a gateway

   rankdir="RL";
   serv1 [shape=box,label="EPICS IOC"];
   serv2 [shape=box,label="CA server"];
   serv3 [shape=box,label="EPICS IOC"];
   subgraph clustergw {
       label="Gateway\nProcess";
       gwc [label="Gateway\nClient"];
       gws [label="Gateway\nServer"];
   }
   cli1 [shape=box,label="caget"];
   cli2 [shape=box,label="CA client"];

   serv1 -- gwc;
   serv2 -- gwc;
   serv3 -- gwc;
   gws -- cli1;
   gws -- cli2;

A gateway reduces the number of connections to ``M+N``:
``M`` clients connect to the Gateway Server on one side,
and the Gateway Client connects to ``N`` servers on the other.
Each server sends an update once, to the gateway,
which repeats it to each client.
A gateway process can have several GW Servers and GW Clients,
for example to connect several networks
(see :doc:`../how-to/serve-several-networks`).

Protecting the IOCs
-------------------

An IOC's main job is to control hardware.
Each client connection costs it memory, CPU time and network bandwidth,
and a popular PV (the beam current, say) can have hundreds of clients.
Through a gateway, the IOC has one connection per PV, however many clients use it;
the gateway does the copying.
Searches from clients for names that don't exist,
which can be a heavy load on a large network,
don't reach the IOCs at all, except for the gateway's own searches.

Connecting networks
-------------------

Channel Access name searches are broadcasts,
which routers usually don't pass between networks.
A gateway with an interface on each network carries the PVs across,
without opening the control network to everything else from the office network.
At large facilities this is the most common use:
one gateway lets office and remote users see the machine,
and further gateways connect each experiment's network to the machine network and back.

Controlling access
------------------

A gateway decides what passes through it.
It can hide PVs, make them read-only,
allow writes only to certain users or hosts,
and log every write.
This adds to the IOCs' own access security;
it can't override it.

Renaming
--------

A gateway can serve a PV under another name.
That keeps old names working after a rename,
or gives users stable names for PVs that move between IOCs.

What a gateway is not
---------------------

* It is not a firewall.
  User and host names in Channel Access are reported by the clients themselves and can't be trusted;
  access rules keep honest users from making mistakes.
* It doesn't speed up a single client.
  Every value passes through one more program and one more network hop.
* It doesn't translate between Channel Access and pvAccess.
  For pvAccess, use the pvAccess gateway of p4p,
  whose configuration this gateway's resembles.
