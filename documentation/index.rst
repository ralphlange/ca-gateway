EPICS Channel Access Gateway
============================

The Channel Access Gateway is a Channel Access server and client in one program.
Clients on one network connect to the gateway as if it were an IOC;
the gateway connects, once per PV, to the IOCs on another network and shares that connection among all its clients.
On the way it decides which PV names are visible, renames PVs, enforces access security and logs writes.

This documentation describes the gateway built on EPICS Base's own Channel Access server, ``rsrv``.
It replaces the |v2| (versions 1 and 2, based on the Portable Channel Access Server), which is configured differently.
Users of the |v2| should start with :doc:`how-to/migrate-from-v2`.

.. warning::

   This gateway is under development.
   Its configuration format and commands may still change.

How this documentation is organized
-----------------------------------

The documentation follows the `Diátaxis <https://diataxis.fr/>`_ framework:
four parts, each written for a different need.

:doc:`tutorials/index`
   Lessons that take you through setting up a working gateway, step by step.
   Start here if you have never run this gateway.

:doc:`how-to/index`
   Recipes for specific tasks:
   connecting two networks, restricting access, logging puts, monitoring the gateway, migrating a |v2| setup.

:doc:`reference/index`
   Exact descriptions of the configuration file, the pvlist format, the shell commands, the statistics PVs and the log formats.

:doc:`explanation/index`
   Background:
   what a gateway is for, how this one is built, how it handles connections, subscriptions and access control, and why.

.. toctree::
   :maxdepth: 2
   :hidden:

   tutorials/index
   how-to/index
   reference/index
   explanation/index
