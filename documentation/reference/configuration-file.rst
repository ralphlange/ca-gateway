.. _ref-config:

Configuration file
==================

The gateway reads a JSON configuration file with the ``gateLoadConfig`` command.
The format follows the configuration of the pvAccess gateway of `p4p <https://epics-base.github.io/p4p/gw.html>`_, so that one file layout serves both.
Keys without a meaning for Channel Access are accepted with a warning.

General rules
-------------

* The file is JSON.
  C-style comments (``/* ... */`` and ``// ...``) are allowed.
* File names in the file (``access``, ``pvlist``) are relative to the directory of the configuration file, unless absolute.
* Where a list of strings is expected, a single string is accepted too.
  Address lists given as one string may contain several addresses separated by spaces.
* An unknown key causes a warning, not an error.
* The whole file is checked first:
  JSON syntax, key types, names, references between Gateway Clients and Gateway Servers, pvlist files, host names in ``DENY FROM`` routes, the GW Servers' addresses and ports against each other and against GW Servers already created, and the readability of the access security file.
  If anything is wrong, every error is printed and **nothing** is applied.
* The access security file is loaded before anything else.
  If it doesn't parse, nothing else is applied either.
* ``gateLoadConfig`` may be run several times, for example to load GW Clients and GW Servers from separate files.
  GW Clients and GW Servers can't be redefined:
  a name that already exists is an error.
  GW Servers can only be created before ``gateStart``.

Top level
---------

.. code-block:: text

   {
       "version": 2,
       "readOnly": false,
       "clients": [ ... ],
       "servers": [ ... ]
   }

``version`` (integer, optional)
   Format version, ``1`` or ``2``.
   Other values cause a warning, and the file is read as version 2.

``readOnly`` (boolean, default ``false``)
   If ``true``, no PV of the gateway can be written, on any GW Server, whatever the access security file says.
   Channel Access clients are told they have no write access.
   Once switched on, it stays on for the life of the process.

``clients`` (list of objects)
   The upstream GW Clients, see `Gateway Clients`_.

``servers`` (list of objects)
   The downstream GW Servers, see `Gateway Servers`_.

``statsdb``
   Accepted with a warning;
   p4p's statistics database has no equivalent.

.. _ref-config-clients:

Gateway Clients
---------------

A Gateway Client is a Channel Access client context that searches for and connects to IOCs.
Each GW Client has its own address list.

.. code-block:: json

   {
       "name": "machine",
       "addrlist": ["10.0.1.255", "10.0.2.17"],
       "autoaddrlist": false,
       "serverport": 5064
   }

``name`` (string, required)
   The GW Client's name, used by GW Servers and routes to refer to it.
   Must be unique.

``addrlist`` (string or list of strings, default empty)
   Where the GW Client searches for PVs:
   like ``EPICS_CA_ADDR_LIST``.
   Entries are IP addresses or host names, optionally with ``:port``.
   The process's own ``EPICS_CA_ADDR_LIST`` is *not* used, even when this list is empty.

``autoaddrlist`` (boolean, default ``true``)
   Whether the GW Client also searches on the broadcast addresses of all the host's interfaces:
   like ``EPICS_CA_AUTO_ADDR_LIST``.

``serverport`` (integer, default: ``EPICS_CA_SERVER_PORT``, else 5064)
   The port the GW Client sends searches to, for addresses without their own port and for the automatic broadcast addresses.

``provider`` (string, optional)
   Must be ``"ca"`` if given.

``bcastport``
   Accepted with a warning;
   Channel Access sends searches to ``serverport``.

``EPICS_CA_*`` (string, number, boolean or list of strings)
   Channel Access client settings for this GW Client only,
   as p4p's ``EPICS_PVA_*`` keys:
   for example ``"EPICS_CA_MAX_ARRAY_BYTES": 10000000`` or ``"EPICS_CA_CONN_TMO": 60``.
   They override the process environment and the keys above
   (``EPICS_CA_ADDR_LIST`` replaces ``addrlist``, used as given).
   A boolean becomes ``YES`` or ``NO``, a list its items separated by spaces.
   Accepted are the variables the client library reads:
   ``EPICS_CA_ADDR_LIST``, ``EPICS_CA_AUTO_ADDR_LIST``, ``EPICS_CA_SERVER_PORT``,
   ``EPICS_CA_REPEATER_PORT``, ``EPICS_CA_CONN_TMO``, ``EPICS_CA_MAX_SEARCH_PERIOD``,
   ``EPICS_CA_MAX_ARRAY_BYTES``, ``EPICS_CA_AUTO_ARRAY_BYTES``, ``EPICS_CA_NAME_SERVERS``
   and ``EPICS_CA_MCAST_TTL``;
   others are ignored with a warning.

.. _ref-config-servers:

Gateway Servers
---------------

A Gateway Server is a set of network interfaces on which the gateway accepts Channel Access clients, with its own upstream GW Clients, routes and statistics PVs.

.. code-block:: json

   {
       "name": "office",
       "clients": ["machine"],
       "interface": ["192.168.10.5"],
       "serverport": 5064,
       "addrlist": "192.168.10.255",
       "autoaddrlist": false,
       "ignoreaddr": ["192.168.10.6"],
       "statusprefix": "gw:office:",
       "access": "gateway.acf",
       "pvlist": "office.pvlist",
       "pvs": [
           { "pattern": "SR:.*", "action": "allow", "as_group": "READONLY" }
       ]
   }

``name`` (string, required)
   The GW Server's name, used by the commands.
   Must be unique.

``clients`` (list of strings)
   The names of the GW Clients through which the GW Server finds PVs, in order of preference.
   Each must be defined in the same file or before.

``interface`` (string or list of strings, default ``0.0.0.0``)
   The local IP addresses on which the GW Server accepts clients.
   ``0.0.0.0`` means all interfaces;
   a GW Server on ``0.0.0.0`` must be the only GW Server of the gateway.

``serverport`` (integer, default: ``EPICS_CAS_SERVER_PORT``, else ``EPICS_CA_SERVER_PORT``, else 5064)
   The TCP and UDP port the GW Server listens on.
   GW Servers can share a port if their interface addresses differ, and an address if their ports differ;
   an address and port belong to one GW Server only.
   A GW Server whose port differs from the default port never moves to another port:
   if the port is taken, the interface is skipped with an error
   (and if no interface of any GW Server is left, the gateway exits with status 1).
   A GW Server on the default port (also when given explicitly)
   moves to a random TCP port if the default one is taken, as an IOC does.

``addrlist`` (string or list of strings, default empty)
   Where to send beacons, in addition to the automatic destinations:
   like ``EPICS_CAS_BEACON_ADDR_LIST``.

``autoaddrlist`` (boolean, default ``true``)
   Whether to send beacons to the broadcast addresses of the GW Server's interfaces
   (of all the host's interfaces for ``0.0.0.0``):
   like ``EPICS_CAS_AUTO_BEACON_ADDR_LIST``.
   As beacon settings are merged (see the note below),
   ``true`` on one GW Server sends beacons to the broadcast addresses of all GW Servers' interfaces.

``ignoreaddr`` (string or list of strings, default empty)
   Client addresses whose searches are ignored:
   like ``EPICS_CAS_IGNORE_ADDR_LIST``.

``statusprefix`` (string, optional)
   Create the gateway's statistics PVs on this GW Server, with this prefix (used as given:
   include a trailing ``:`` if you want one).
   See :doc:`statistics-pvs`.

``access`` (string, optional)
   The access security file (ACF).
   There is one ACF for the whole gateway:
   if several GW Servers name one, it must be the same file.
   See :doc:`../how-to/restrict-access`.

``pvlist`` (string, optional)
   A pvlist file with the GW Server's routes, see :doc:`pvlist`.
   An empty file counts as no pvlist.

``pvs`` (list of objects, optional)
   More routes, appended after those of the ``pvlist`` file.
   See `Routes`_.

``getcache`` (boolean, default ``false``)
   Answer reads from the gateway's cache instead of forwarding them to the IOC,
   as the |v2| did unless started with ``-no_cache``.
   Faster, but within a record's monitor deadband the cached value can differ from the IOC's:
   see :doc:`../explanation/architecture`.
   Reads of ``DBR_STSACK_STRING`` and ``DBR_CLASS_NAME`` are forwarded anyway.

``getholdoff`` (number, seconds, default ``0``)
   As in p4p: a read forwarded to the IOC sooner than this after the previous one of the same PV
   waits until this time has passed, sharing the reply with other reads made meanwhile.
   Limits the load that clients reading a PV in a tight loop put on its IOC.

``bcastport``, ``acf_client``
   Accepted with a warning;
   not supported.

``EPICS_CAS_*``, ``EPICS_CA_*`` (string, number, boolean or list of strings)
   Channel Access server settings,
   as p4p's ``EPICS_PVA*`` keys,
   converted as for GW Clients.
   They override the process environment.

   ``EPICS_CAS_INTF_ADDR_LIST``, ``EPICS_CAS_SERVER_PORT``,
   ``EPICS_CAS_BEACON_ADDR_LIST``, ``EPICS_CAS_AUTO_BEACON_ADDR_LIST``
   and ``EPICS_CAS_IGNORE_ADDR_LIST``
   are this GW Server's ``interface``, ``serverport``, ``addrlist``, ``autoaddrlist`` and ``ignoreaddr``,
   and override those keys.

   ``EPICS_CAS_BEACON_PERIOD``, ``EPICS_CAS_BEACON_PORT``,
   ``EPICS_CA_MAX_ARRAY_BYTES``, ``EPICS_CA_AUTO_ARRAY_BYTES`` and ``EPICS_CA_MCAST_TTL``
   apply to all GW Servers (see the note below):
   GW Servers that give them must give the same values.
   ``gateStart`` sets them before it starts the Channel Access server,
   and ``gateRouteReport`` shows them.

   Others are ignored with a warning,
   among them ``EPICS_CA_ADDR_LIST``, ``EPICS_CA_AUTO_ADDR_LIST``, ``EPICS_CA_SERVER_PORT``,
   ``EPICS_CA_BEACON_PERIOD`` and ``EPICS_CA_REPEATER_PORT``,
   which a Channel Access server only uses as defaults of ``EPICS_CAS_*`` variables:
   use those, or the keys above, instead.

.. note::

   Beacons and the ignore list are not really per GW Server.
   The gateway runs a single Channel Access server for all its GW Servers,
   with one beacon period and one largest array size:
   the beacon destinations and ignored addresses of all GW Servers are merged
   (``autoaddrlist`` counts as ``true`` if it is for any GW Server),
   and beacons for each GW Server's port go to every destination.

.. _ref-config-routes:

Routes
------

Each object in ``pvs`` is one route, equivalent to one pvlist line.

.. code-block:: json

   [
       { "pattern": "SR:.*", "action": "allow", "as_group": "READONLY" },
       { "pattern": "SR:BPM:(.*)", "target": "BPM:$1", "client": "machine" },
       { "pattern": ".*:secret", "action": "deny" },
       { "pattern": "SR:.*", "action": "deny", "hosts": ["office-gw-2"] }
   ]

``pattern`` (string, required)
   A Perl-compatible regular expression (PCRE2) that must match the *whole* PV name the client asks for.

``action`` (``"allow"`` or ``"deny"``, default ``"allow"``)
   Whether the route serves or hides matching names.

For ``"allow"`` routes:

``target`` (string, optional)
   The name of the upstream PV, as a PCRE2 substitution:
   ``$1`` or ``${1}`` insert the first group matched by ``pattern``, ``$$`` a dollar sign.
   Using a group that ``pattern`` doesn't have is an error.
   Without ``target``, the upstream PV has the name the client asked for.

``client`` (string, optional)
   The only GW Client through which to find the PV.
   Without it, all of the GW Server's GW Clients are tried (see :doc:`../explanation/routing`).

``as_group`` (string, default ``"DEFAULT"``)
   The access security group of the PV.

``asl`` (integer, default ``0``)
   The access security level of the PV.

For ``"deny"`` routes:

``hosts`` (string or list of strings, optional)
   Deny only to clients from these hosts (names or IPv4 addresses).
   Names are resolved when the route is loaded.
   Without ``hosts``, the name is denied to everybody.

How routes are evaluated is described in :ref:`ref-pvlist-evaluation`.

Complete example
----------------

A gateway that lets the office network read the machine network, and lets one group of users write a few PVs:

.. code-block:: json

   {
       "version": 2,
       "clients": [
           { "name": "machine", "addrlist": "10.0.255.255", "autoaddrlist": false }
       ],
       "servers": [
           {
               "name": "office",
               "clients": ["machine"],
               "interface": ["192.168.10.5"],
               "autoaddrlist": false,
               "addrlist": "192.168.10.255",
               "statusprefix": "gw:office:",
               "access": "gateway.acf",
               "pvlist": "office.pvlist"
           }
       ]
   }
