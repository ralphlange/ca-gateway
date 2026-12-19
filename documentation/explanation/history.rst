History
=======

The first Channel Access gateway was written by Jim Kowalkowski at the Advanced Photon Source (APS) starting in 1996.
Kenneth Evans made it work reliably from 1999,
which needed changes to EPICS Base that were never part of an official release.
Ralph Lange at BESSY added regular expressions in pvlist files and support for the Alarm Handler.
For EPICS 3.14, Kenneth Evans and Jeff Hill moved the gateway onto the Portable Channel Access Server,
so that it could be built with a standard Base:
the gateway's version 2.
Gasper Jansa (Cosylab) and Dirk Zimoch (PSI) added features and fixes from 2007,
among them separate archive monitors.
The gateway has since been maintained in the ``epics-extensions/ca-gateway`` repository.

Version 2 was used at many facilities:
the APS alone ran about 60 gateways,
the largest connected to tens of thousands of PVs in hundreds of IOCs.

Why a new implementation
------------------------

The Portable Channel Access Server is a separate implementation of the Channel Access server protocol.
Since Base 3.16 it is no longer part of EPICS Base,
but a separate module.
The |v2| depended on it, and on the general data descriptor library (``gdd``) that comes with it,
for every PV it served.

The gateway described here instead uses ``rsrv``,
the server every IOC uses,
which is maintained as part of EPICS Base.
See :doc:`architecture`.

Its configuration follows the pvAccess gateway of p4p,
so that sites running both protocols can use one way of describing networks, Gateway Servers and routes.
It reads the |v2|'s pvlist files, in the interpretation of the p4p gateway.
