#!../../bin/linux-x86_64/gateway
# Startup script of the CA Gateway, e.g. under procServ (see README.md).
# Run from this directory: the "#!" path and the files below are relative to it.

# Clients, servers, routes, access security and statistics PVs
gateLoadConfig gateway.json

# Optional: put-logging to a local file (needs TRAPWRITE in the ACF, and caPutLog support)
#gateLoadPutLogFile /var/log/gateway/putlog

gateStart
