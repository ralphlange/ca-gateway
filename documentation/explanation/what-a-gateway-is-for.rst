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

.. code-block:: text

   clients              gateway                        IOCs
   +-----+                                             +-----+
   | OPI |---+    +------------------------+     +-----| IOC |
   +-----+   +----| server          client |-----+     +-----+
   +-----+   |    +------------------------+     |     +-----+
   | OPI |---+                                   +-----| IOC |
   +-----+                                             +-----+
   office network                              machine network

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
