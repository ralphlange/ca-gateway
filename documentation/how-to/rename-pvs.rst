Give PVs other names
====================

An ``ALIAS`` route serves an upstream PV under another name.
Uses are giving a group of PVs a new prefix,
keeping old names working after IOCs were renamed,
and offering a stable name for a PV that moves between IOCs.

Rename one PV
-------------

.. code-block:: text

   BEAM:current      ALIAS   SR:DCCT:current

Clients ask for ``BEAM:current``;
the gateway connects to ``SR:DCCT:current``.

Rename a group of PVs
---------------------

Use a group in the pattern and ``\1`` in the target:

.. code-block:: text

   OLD:(.*)          ALIAS   NEW:\1

``OLD:temp`` is served from ``NEW:temp``, ``OLD:temp.HIHI`` from ``NEW:temp.HIHI``.

In the configuration file's ``pvs``, the target uses ``$1`` instead:

.. code-block:: json

   { "pattern": "OLD:(.*)", "target": "NEW:$1" }

Give the alias its own access rights
------------------------------------

The access security group and level come after the target in the ``ALIAS`` line:

.. code-block:: text

   OLD:(.*)          ALIAS   NEW:\1   READONLY

Each name keeps the group of the route it matched.
So ``NEW:temp`` can be writable through one route while ``OLD:temp`` is read-only through another,
even though both use the same upstream connection.

Hide the original name
----------------------

If only the alias should be visible, deny the original:

.. code-block:: text

   NEW:.*            DENY
   OLD:(.*)          ALIAS   NEW:\1

The ``DENY`` route applies to the name the client asks for,
so ``OLD:temp`` is still served, and ``NEW:temp`` is not.

Avoid duplicate names
---------------------

If clients can reach the IOC directly as well as through the gateway,
the alias must not have the same name as any real PV,
or clients find the name twice.
