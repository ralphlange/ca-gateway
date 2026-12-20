Migrate from the classic Gateway
================================

This guide converts a |v2| setup (command line options, ``GATEWAY.pvlist``, ``GATEWAY.access``)
to this gateway.
The complete list of options and their equivalents is in :doc:`../reference/v2-comparison`.

Let gateway-v2 convert it
-------------------------

``gateway-v2``, installed next to the gateway, takes the |v2|'s command line and environment.
To try this gateway without changing anything else,
put ``gateway-v2`` where the |v2|'s command line calls ``gateway``:

.. code-block:: console

   $ gateway-v2 -sip 192.168.10.5 -cip "10.0.255.255" -pvlist GATEWAY.pvlist \
       -access GATEWAY.access -putlog gateway.putlog -prefix gw:office -ro -server

It converts the command line, the environment and the pvlist into a configuration of this gateway,
writes it into the directory ``gateway-v3``,
and runs the gateway with it,
in the background with ``-server``, restarting it, as the |v2| did.
It prints notes about options it can't convert and settings worth a second look.

To migrate for good, let it only write the configuration:

.. code-block:: console

   $ gateway-v2 <the same options> --convert-only --config-dir /etc/gateway/office

Then check the notes at the top of ``st.cmd``,
and run the gateway with ``st.cmd`` as in :doc:`run-as-a-service`.
:doc:`../reference/gateway-v2` describes every conversion.
The rest of this guide does the same by hand.

Start from the command line
---------------------------

Take a typical |v2| command line:

.. code-block:: console

   $ gateway -sip 192.168.10.5 -cip "10.0.255.255" -pvlist GATEWAY.pvlist \
       -access GATEWAY.access -putlog gateway.putlog -prefix gw:office -ro -server

Each option becomes a key of the configuration file:

.. code-block:: json

   {
       "version": 2,
       "readOnly": true,
       "clients": [
           { "name": "ioc", "addrlist": "10.0.255.255", "autoaddrlist": false }
       ],
       "servers": [
           {
               "name": "office",
               "clients": ["ioc"],
               "interface": ["192.168.10.5"],
               "statusprefix": "gw:office:",
               "access": "GATEWAY.access",
               "pvlist": "GATEWAY.pvlist"
           }
       ]
   }

* ``-cip`` becomes the Gateway Client's ``addrlist``, with ``autoaddrlist`` off (as ``-cip`` did).
* ``-sip`` becomes the Gateway Server's ``interface``, ``-sport`` its ``serverport``.
* ``-prefix`` becomes ``statusprefix``, *with* the ``:`` the |v2| added.
* ``-ro`` becomes ``readOnly``.

The rest goes into the startup script:

.. code-block:: text

   gateLoadConfig office.json
   gateLoadPutLogFile gateway.putlog
   gateStart

``-server`` is replaced by procServ, started by a service manager,
and ``-log`` by procServ's log file;
see :doc:`run-as-a-service`.

The timeouts ``-dead_timeout``, ``-inactive_timeout``, ``-disconnect_timeout`` and ``-reconnect_inhibit`` have the same defaults as in the |v2|.
If you changed them, set them with the matching commands
(``gateSetDeadTimeout``, ``gateSetInactiveTimeout``, ``gateSetDisconnectTimeout``, ``gateSetReconnectInhibit``)
in the startup script.

Reads are forwarded to the IOC by default, as the |v2| did with ``-no_cache``,
so that they return the IOC's current value also within a record's monitor deadband.
To answer them from the cache, as the |v2| did without ``-no_cache``,
give the GW Server ``"getcache": true``;
to limit how often they reach the IOCs, a ``getholdoff``.
See :doc:`../explanation/architecture`.

Options with no equivalent, such as ``-connect_timeout`` and ``-mask``, can be dropped;
:doc:`../reference/v2-comparison` says why.

Convert the pvlist
------------------

Most pvlist files work unchanged.
Check for these differences:

Regular expressions
   If your |v2| was built without ``USE_PCRE2`` (the default),
   its patterns are GNU regex in Emacs syntax.
   Replace ``\(``, ``\)`` and ``\|`` with ``(``, ``)`` and ``|``.
   ``+`` and ``?`` mean the same in both,
   but ``(``, ``)``, ``{``, ``}`` and ``|`` are literal characters in the |v2|'s patterns:
   escape them with a backslash.
   :doc:`../reference/gateway-v2` lists all differences.

``EVALUATION ORDER DENY, ALLOW``
   Not supported:
   a matching ``DENY`` always wins here.
   In this order, the |v2| never used ``DENY`` lines without hosts:
   remove them.

``PATTERN`` and ``PV`` lines
   Replace them with ``ALLOW``, which they meant in the |v2|.

Capture groups in ``ALLOW`` lines
   Not allowed.
   Use non-capturing groups, ``(?:...)``.

Comments after a rule
   Not supported here:
   move them to a line of their own.

Default access security level
   The |v2| gave PVs without an explicit level the level 1, this gateway gives them 0.
   This matters only if your access file has rules with level 0
   (``RULE(0, ...)``):
   these now apply to those PVs too.
   Add the level ``1`` explicitly to the pvlist lines where that is wrong.

Load the file with ``gateLoadConfig``:
any line it can't use is reported with its line number,
and nothing is loaded until all are fixed.

The access security file
------------------------

It works unchanged.
If it used ``TRAPWRITE`` for the ``-putlog`` file, that works the same with ``gateLoadPutLogFile``.

Statistics and control PVs
--------------------------

The count PVs (``vctotal``, ``pvtotal``, ``connected``, ``active``, ``inactive``) keep their names and meanings.
Others are renamed or gone;
see :doc:`../reference/statistics-pvs`.
Update displays and archiver configurations accordingly.

The control PVs (``commandFlag``, ``report1Flag`` … ``newAsFlag``, ``quitFlag``) don't exist.
Use the gateway's shell commands, or restart the service.

Clients
-------

Clients need no change,
as long as the gateway keeps the address and port of the |v2|.
Alarm handlers (ALH) work as through the |v2|:
the acknowledgement state (``DBR_STSACK_STRING``) is served, and acknowledging works.
