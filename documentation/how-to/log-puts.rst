Log writes to PVs
=================

The gateway can log every write ("put") a client makes through it:
who wrote which value to which PV, and what the value was before.

Requirements
------------

* The gateway must be built with caPutLog support
  (``CAPUTLOG`` in ``configure/RELEASE.local``, see :doc:`build-and-install`).
  Without it, the put-log commands only print that the feature is not built in.
* Only writes to PVs in access security groups with a ``TRAPWRITE`` rule are logged.

Mark the PVs to log
-------------------

In the access security file, add ``TRAPWRITE`` to the write rule of each group whose writes you want to log:

.. code-block:: text

   ASG(OPERATOR) {
       RULE(1, READ)
       RULE(1, WRITE, TRAPWRITE) {
           UAG(operators)
       }
   }

Log to a local file
-------------------

.. code-block:: text

   gateLoadPutLogFile /var/log/gateway/puts.log

The file is emptied each time this command runs,
so also at every start of the gateway (under procServ, at every restart):
it holds the writes since the last start.
For a record that survives restarts, use a log server (below).
Each write adds a line like

.. code-block:: text

   Dec 13 10:15:02 jdoe@opi17 BL1:motor.VAL 12.5 old=10

This is the format of the |v2|'s ``-putlog`` file.

Log to a log server
-------------------

To send the logs to an EPICS log server, or any program that reads lines from a TCP connection,
in caPutLog's text format:

.. code-block:: text

   gateLoadPutLogText "logserver.example.org:7011" 0 0

or in caPutLog's JSON format:

.. code-block:: text

   gateLoadPutLogJson "logserver.example.org:7011" 1 0

The first argument may list several servers, separated by spaces.
Running the command again adds servers; they can't be removed.
The second chooses what to log:
``0`` only writes that change the value,
``1`` every write,
``-1`` nothing (switch this log off; the first argument must still be a valid address).
The third argument is not used.

The three logs are independent:
you can use any combination of them.
The formats are described in :doc:`../reference/put-log-formats`.

Check it
--------

Write to a PV through the gateway and look at the log.
If nothing appears:

* Check that the PV's group, as given in the pvlist, has a ``TRAPWRITE`` rule.
  ``gateRouteReport`` shows each route's group.
* Check that the write was allowed:
  refused writes are not logged.
* For the network logs, check that the gateway can reach the log server's port.
