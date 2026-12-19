.. _tutorial-restricting-access:

Restricting access
==================

The gateway from :doc:`first-gateway` shows every PV of the IOC to everybody, and lets everybody write.
In this lesson you limit that:
you hide a PV, make most PVs read-only, allow only yourself to change the set point, and give a PV a second name.

Two files do this:

* a **pvlist** file decides which PV names the gateway serves at all, under which names, and which access security group each one belongs to;
* an **access security file** (the same format an IOC uses) decides who may read and write the PVs of each group.

Add a PV to hide
----------------

Stop the IOC (:kbd:`Ctrl-D` or ``exit`` in its terminal), add a third record to ``tut.db`` and start the IOC again:

.. code-block:: text

   record(ao, "tut:calibration") {
       field(DESC, "Not for the public")
       field(VAL,  "1.5")
   }

.. code-block:: console

   $ softIoc -d tut.db

Write the pvlist
----------------

Create ``gw.pvlist``:

.. code-block:: text

   # Everything under tut: is visible, read-only by default.
   tut:.*            ALLOW   READONLY
   # The set point may be written by operators.
   tut:setpoint      ALLOW   OPERATOR
   # Never show the calibration.
   tut:calibration   DENY
   # A second name for the counter.
   lab:counter       ALIAS   tut:counter   READONLY

Each line has a pattern, a command and the command's arguments.
The pattern is a regular expression that must match the *whole* PV name.
The rules for which line applies are simple:

* If any ``DENY`` line matches, the name is hidden.
* Otherwise the *last* matching ``ALLOW`` or ``ALIAS`` line applies.
  ``tut:setpoint`` matches both ``tut:.*`` and ``tut:setpoint``, so the later line, with group ``OPERATOR``, wins.
  That's why general rules go first and special ones after them.
* A name that no line matches is hidden too.

Write the access security file
------------------------------

Create ``gw.acf``.
Replace ``yourname`` with your login name (the output of ``whoami``):

.. code-block:: text

   UAG(operators) { yourname }

   ASG(DEFAULT) {
       RULE(1, READ)
   }
   ASG(READONLY) {
       RULE(1, READ)
   }
   ASG(OPERATOR) {
       RULE(1, READ)
       RULE(1, WRITE) {
           UAG(operators)
       }
   }

Everybody may read the PVs of all three groups;
only members of ``operators`` may write the PVs of group ``OPERATOR``.

Use both files
--------------

Add the two files to the Gateway Server in ``gw.json``:

.. code-block:: json
   :emphasize-lines: 13,14

   {
       "version": 2,
       "clients": [
           { "name": "ioc", "addrlist": "127.0.0.1", "autoaddrlist": false }
       ],
       "servers": [
           {
               "name": "gw",
               "clients": ["ioc"],
               "interface": ["127.0.0.1"],
               "serverport": 5070,
               "autoaddrlist": false,
               "pvlist": "gw.pvlist",
               "access": "gw.acf"
           }
       ]
   }

A GW Server can't be changed once it has started, so restart the gateway:
``exit`` its shell, start it again and load the new configuration:

.. code-block:: console

   $ $GATEWAY
   epics> gateLoadConfig gw.json
   ...
   gateLoadConfig: 'gw.json' loaded
   epics> gateStart
   ...
   gateStart: CA server running

If you made a mistake in one of the files, ``gateLoadConfig`` names the file and line and loads nothing at all.
Fix the file and run ``gateLoadConfig`` again.

Try it
------

In the client terminal (with ``EPICS_CA_ADDR_LIST`` still pointing at the gateway):

.. code-block:: console

   $ caget tut:counter lab:counter
   tut:counter                    317
   lab:counter                    317
   $ caget tut:calibration
   Channel connect timed out: 'tut:calibration' not found.

The calibration is hidden:
the gateway doesn't even answer the search for it.
The alias ``lab:counter`` shows the same value as ``tut:counter``.
Now look at the access rights:

.. code-block:: console

   $ cainfo tut:counter | grep Access
       Access:           read, no write
   $ cainfo tut:setpoint | grep Access
       Access:           read, write
   $ caput tut:setpoint 23
   Old : tut:setpoint                   22.5
   New : tut:setpoint                   23

A ``caput tut:counter 0``, on the other hand, fails:
``caput`` reports that you have no write access.

Change the routes while the gateway runs
----------------------------------------

The routes of a GW Server can be changed at any time.
Hide the counter under its original name from the gateway's shell:

.. code-block:: console

   epics> gateAddDeny gw tut:counter ""
   epics> gateRouteReport gw

The report shows the new route at the end.
New searches for ``tut:counter`` now go unanswered, while ``lab:counter`` still works:

.. code-block:: console

   $ caget lab:counter tut:counter
   lab:counter                    402
   Channel connect timed out: 'tut:counter' not found.

Clients that were already connected keep their channels;
the route decides only on new connections.

What you have learned
---------------------

* The pvlist decides which names exist, what they're called, and their access security group.
  A matching ``DENY`` always wins, otherwise the last matching ``ALLOW``/``ALIAS``.
* The access security file, in the same format as an IOC's, decides who may read and write.
* A configuration with an error is not loaded at all.
* Routes can be added at run time with ``gateAddPV``, ``gateAddDeny`` and ``gateLoadPVList``.

In the next lesson, :doc:`watching-the-gateway`, you look at what the gateway is doing.
