.. _ref-putlog:

Put log formats
===============

The gateway can log every write ("put") by a client,
for PVs whose access security group has a rule with ``TRAPWRITE``.
It has three log destinations, each switched on by its own command
(see :ref:`ref-commands` and :doc:`../how-to/log-puts`).

In all formats, *user* and *host* are the name and host the client reported to the gateway,
and *PV* is the name the client used
(for an alias, the alias, not the upstream name).
The *old* value is the gateway's latest value of the PV before the put.
Arrays are written as a bracketed list of elements, ``[1, 2, 3]``.

Text, to a log server
---------------------

Switched on by ``gateLoadPutLogText``.
One line per put,
in the format of caPutLog's traditional log:

.. code-block:: text

   <date> <time> <host> <user> <PV> new=<value> old=<value>

The time stamp is that of the put, formatted ``%d-%b-%y %H:%M:%S``.
String values are quoted.

.. code-block:: text

   13-Dec-26 10:15:02 opi17 jdoe BL1:motor.VAL new=12.5 old=10

JSON, to a log server
---------------------

Switched on by ``gateLoadPutLogJson``.
One JSON object per line,
with the keys of caPutLog's JSON log:

.. code-block:: json

   {"date":"13-12-2026","time":"10:15:02","host":"opi17","user":"jdoe",
    "pv":"BL1:motor.VAL","new":12.5,"old":10}

``date`` is formatted ``%d-%m-%Y``, ``time`` ``%H:%M:%S``.
Values are JSON numbers, strings or arrays.

Local file
----------

Switched on by ``gateLoadPutLogFile``.
One line per put,
in the format of the |v2|'s ``-putlog`` file:

.. code-block:: text

   <time> <user>@<host> <PV> <new value> old=<old value>

The time is formatted ``%b %d %H:%M:%S`` (no year).
Values are not quoted.
``old=?`` means the gateway had no value of the PV yet.

.. code-block:: text

   Dec 13 10:15:02 jdoe@opi17 BL1:motor.VAL 12.5 old=10

Every put is written to the file, regardless of the configuration of the other two logs,
and the file is flushed after each line.
``gateLoadPutLogFile`` empties the file, so it holds the puts since the gateway's last start.

Filtering
---------

The two network logs take caPutLog's configuration value:

``-1``
   Log nothing.
``0``
   Log only puts that change the value.
``1``, ``2``
   Log every put.

caPutLog's level ``1`` merges bursts of puts to the same PV into one log entry;
the gateway doesn't do that, so ``1`` and ``2`` are the same.
