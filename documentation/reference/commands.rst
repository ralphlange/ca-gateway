.. _ref-commands:

Shell commands
==============

The gateway is started as ``gateway [startup-script]``.
Like an IOC, it runs the commands of the startup script, if one is given,
then opens an EPICS shell (``iocsh``) on its standard input, its console;
it is configured and controlled with the commands below.
All other ``iocsh`` commands of EPICS Base are available too,
for example ``epicsEnvSet``, ``< file`` to read commands from a file, and ``help``.

The gateway ends when the shell ends:
on ``exit``, or when standard input is closed.
SIGTERM, SIGHUP and SIGINT end it in the same orderly way.
See :doc:`../how-to/run-as-a-service` for running it under procServ,
which keeps its console open and restarts it when it ends.

Arguments containing spaces must be quoted.
Lists (interfaces, clients, hosts) are separated by spaces or commas, in one quoted argument.
An empty argument is written ``""``.

Setting up
----------

``gateLoadConfig <file>``
   Load a JSON configuration file:
   clients, servers, routes, the access security file and statistics PVs.
   See :doc:`configuration-file`.
   Nothing is applied if the file has any error.

``gateCreateClient <name> <addrlist> <autoaddrlist> <serverport>``
   Create an upstream client, as in the configuration file's ``clients``.
   ``<autoaddrlist>`` is ``0`` or ``1``;
   ``<serverport>`` ``0`` means the default port.

   .. code-block:: text

      gateCreateClient machine "10.0.1.255 10.0.2.17" 0 0

``gateCreateServer <name> <interfaces> <clients> <addrlist> <autoaddrlist> <serverport>``
   Create a server, as in the configuration file's ``servers``.
   ``<interfaces>`` and ``<clients>`` are lists;
   ``<addrlist>`` and ``<autoaddrlist>`` are the beacon destinations;
   ``<serverport>`` ``0`` means the default port.
   Only possible before ``gateStart``.

   .. code-block:: text

      gateCreateServer office "192.168.10.5" "machine" "192.168.10.255" 0 0

``gateLoadAccess <file>``
   Load the access security file (ACF) for the whole gateway.
   Running it again replaces the rules;
   if the new file doesn't parse, the previous rules stay in force.
   Load it before ``gateInitStats``.

``gateInitStats <server> <prefix> [<as_group>]``
   Create the statistics PVs on a server, named ``<prefix>`` followed by the statistic's name.
   ``<as_group>`` is their access security group, default ``DEFAULT``.
   See :doc:`statistics-pvs`.

``gateStart``
   Start serving on all servers' interfaces.
   Prints ``gateStart: CA server running`` when done.
   Can be run only once.

Routes
------

Routes can be changed at any time, before and after ``gateStart``.
New routes are appended after the existing ones.
They take effect for new searches and channels at once.

``gateAddPV <server> <pattern> <client> <as_group> <asl> <target>``
   Add an ``ALLOW`` route, or an ``ALIAS`` route if ``<target>`` is not empty.
   ``<client>`` ``""`` means any of the server's clients;
   ``<as_group>`` ``""`` means ``DEFAULT``.
   ``<target>`` uses PCRE2 substitution syntax (``$1``, ``${1}``).

   .. code-block:: text

      gateAddPV office "SR:.*" "" READONLY 0 ""
      gateAddPV office "OLD:(.*)" machine READONLY 0 "SR:$1"

``gateAddDeny <server> <pattern> <hosts>``
   Add a ``DENY`` route.
   With ``<hosts>`` ``""``, the names are denied to everybody;
   otherwise only to clients on the listed hosts (names are resolved now).

``gateLoadPVList <server> <file>``
   Append the routes of a pvlist file, see :doc:`pvlist`.
   Nothing is added if the file has any error.

``gateClearRoutes <server>``
   Remove all routes of a server.
   The server then denies every name.

Tuning
------

``gateSetUnsubscribeDelay <seconds>``
   How long an upstream subscription, or a searched-for channel, may stay unused before the gateway cancels it.
   Default 30 seconds.
   See :doc:`../explanation/channel-lifecycle`.

``gateSetDeadTimeout <seconds>``
   How long the gateway keeps trying to connect a searched-for PV that no client has claimed, counted from the first search.
   Default 120 seconds;
   ``0`` means forever.

``gateSetInactiveTimeout <seconds>``
   How long a connected channel that no client uses is kept before the gateway removes it,
   closing its connection to the PV.
   Default 7200 seconds;
   ``0`` means forever.

``gateSetDisconnectTimeout <seconds>``
   How long a channel whose IOC has disconnected is kept, if no client uses it.
   Until then, the gateway notices when the PV comes back.
   Default 7200 seconds;
   ``0`` means forever.

``gateSetReconnectInhibit <seconds>``
   The minimum time between two beacon anomalies the gateway sends when PVs reconnect.
   A reconnect within that time gets its beacon anomaly once the time has passed.
   Default 300 seconds;
   ``0`` means a beacon anomaly for every reconnect.

``gateSetQueueLimits <maxElements> <maxBytes> <policy>``
   Limit the queue of updates waiting to be sent to each client.
   ``<maxElements>`` is the number of updates (default 2000),
   ``<maxBytes>`` the size of their data (default 16 MiB);
   ``0`` means no limit.
   ``<policy>`` is what happens to a PV's update when a limit is reached:
   ``oldest`` drops the PV's oldest queued update (the default),
   ``newest`` replaces the PV's newest queued update with it.
   Either way only updates that a later one of the same PV supersedes are dropped,
   so a client always gets each PV's latest value.
   Applies to existing queues at once.
   See :doc:`../explanation/event-delivery`.

Put logging
-----------

These commands exist only if the gateway was built with caPutLog support
(see :doc:`build-options`);
otherwise they print that the feature is not built in.
Puts are logged only for PVs whose access security group has a rule with ``TRAPWRITE``.
See :doc:`../how-to/log-puts` and :doc:`put-log-formats`.

``gateLoadPutLogText <addresses> <config> <timeout>``
   Send put logs in caPutLog's text format to log servers.
   ``<addresses>`` is a list of ``host[:port]`` (default port 7011).
   ``<config>``:
   ``-1`` switches this log off,
   ``0`` logs only puts that change the value,
   ``1`` and ``2`` log every put.
   ``<timeout>`` is accepted for compatibility and ignored.

``gateLoadPutLogJson <addresses> <config> <timeout>``
   The same, in caPutLog's JSON format.

``gateLoadPutLogFile <file>``
   Write every put to a local file, in the format of the |v2|'s ``-putlog`` option.

Reports
-------

``gateRouteReport [<server>]``
   List all servers, or one, with their interfaces, ports, clients and routes.

``gateAsTest <server> <pv> <user> <peer> <roles>``
   Show what a client would get for ``<pv>`` on ``<server>``,
   like the ``asTest`` PV of the p4p gateway:
   the route the name takes (or that it is denied),
   with its upstream name, clients, access security group and level,
   and the access the client gets: ``READ WRITE``, ``READ`` or ``NONE``.
   ``<user>`` is the client's user name,
   ``<peer>`` its host, as a name or an IPv4 address:
   ``DENY FROM`` routes match its address,
   host access groups (``HAG``) the name as given,
   as they match the host name a real client reports.
   ``<roles>`` is accepted for compatibility with p4p and ignored:
   Channel Access has no roles.
   Whether an IOC serves the PV isn't checked.

   .. code-block:: text

      epics> gateAsTest gw ops:temp alice ws1 ""
      gateAsTest: server 'gw', PV 'ops:temp', user 'alice', peer 'ws1' ..., host 'ws1'
        route: allowed, upstream 'ops:temp' through client 'default', as_group 'OPS', asl 0
        access: READ WRITE

``gateQueueReport <level>``
   Print the totals of the client queues;
   with ``<level>`` greater than 0, also each client's queue.

``casr [<level>]``
   The report of the Channel Access server, as on an IOC:
   the connected clients, and with higher levels their channels.
