Prevent loops between gateways
==============================

When several gateways connect the same networks,
a gateway's client can find PVs through another gateway's server,
which finds them through the first gateway, and so on.
Clients then see PVs twice, and connections go through two gateways instead of one.

The cure is always the same:
each gateway must not answer the searches of the other gateways' clients.

With one gateway process
------------------------

Prefer one gateway with several servers (:doc:`serve-several-networks`).
Its clients only search the IOC networks you list,
and its servers only answer on the interfaces you list,
so it never sees itself.

Symmetric gateways
------------------

Three networks A, B and C each have a gateway (on hosts ``gwa``, ``gwb``, ``gwc``)
whose server is on its own network and whose client searches the two other networks.
Gateway A's server is on network A,
where gateways B and C have clients searching.
Without precautions, gateway B finds network A's PVs directly *and* through gateway A,
and network C's PVs (through gateway A, which found them on C).

Make each server ignore the searches of the other gateways' clients,
by their addresses on the server's network:

.. code-block:: json

   {
       "name": "a",
       "clients": ["bc"],
       "interface": ["10.1.0.5"],
       "ignoreaddr": ["10.1.0.6", "10.1.0.7"]
   }

Here ``10.1.0.6`` and ``10.1.0.7`` are gateway B's and C's addresses on network A.
The server then doesn't answer their searches.
(It still accepts a connection from them,
but a Channel Access client connects only to a server that answered its search.)

The ignore list is shared by all servers of a gateway process:
an address ignored by one server is ignored by all.

To hide only some PVs from another gateway, use ``DENY FROM`` routes instead:

.. code-block:: text

   .*            ALLOW
   BC:.*         DENY FROM 10.1.0.6 10.1.0.7

Statistics PVs of several gateways
----------------------------------

If gateways' statistics PVs should be visible across networks,
make sure each gateway's routes don't pass on the other gateways' statistics PVs back to where they came from.
For example, with statistics prefixes ``gw:a:``, ``gw:b:`` and ``gw:c:``,
gateway A's pvlist on network A contains

.. code-block:: text

   gw:(?:b|c):.*    DENY

so that clients on network A see gateway B's and C's statistics only from those gateways directly.
