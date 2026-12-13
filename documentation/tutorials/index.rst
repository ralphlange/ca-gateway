Tutorials
=========

These lessons take you from nothing to a working, protected gateway.
Everything runs on one computer, on the loopback interface, so you need no second network and no root rights.
Do them in order:
each one continues where the previous one stopped.

You need:

* a Linux computer with a built EPICS Base (3.15 or 7.0), whose ``bin/<arch>`` directory is on your ``PATH`` (for ``softIoc``, ``caget``, ``caput`` and ``camonitor``),
* the PCRE2 development package (``libpcre2-dev`` on Debian and Ubuntu, ``pcre2-devel`` on RHEL and Fedora),
* a copy of the gateway sources,
* three terminal windows.

.. toctree::
   :maxdepth: 1

   first-gateway
   restricting-access
   watching-the-gateway
