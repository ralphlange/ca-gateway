#ifndef GATE_DB_INTERFACE_H
#define GATE_DB_INTERFACE_H
#include <stddef.h>
#ifdef __cplusplus
extern "C" {
#endif
void gate_init(void);
// Orderly teardown (background threads, upstream CA contexts) before static destructors run.
void gate_shutdown(void);
// Search path (gateShim.c's dbChannelTest()): does the server owning the rsrv interface
// `local`:`localPort` (the TCP endpoint the request belongs to) offer `name` to the client at
// `peer`? Addresses are IPv4 in network byte order, the port in host order; 0 if unknown.
// Starts the upstream connect, and answers yes once it's connected.
int gate_channel_exists(const char* name, unsigned int local, unsigned short localPort, unsigned int peer);
void gate_wait_channel_ready(void* handle);
int gate_native_ca_type(void* handle);
long gate_native_count(void* handle);
void gate_delete_channel(void* channel);
// pfl mirrors real EPICS Base's db_field_log: NULL for a plain get (uses the data
// subscription's cached data); for a monitor-triggered call (via gate_event_callback below), the
// GateData* snapshot of the specific event being delivered -- see GateLogic.cpp for why this
// matters (a non-default-mask event, e.g. a bare DBE_ALARM severity transition, never touches
// the default mask's own cache at all).
int gate_get_count(void* channel, int buffer_type, void* pbuffer, long* nRequest, void* pfl);
int gate_put(void* channel, int src_type, const void* psrc, long no_elements);
// Async put-with-completion: `cb` fires once the upstream IOC's own put-notify actually
// completes (status 0) or fails (status -1) -- not merely once the write was queued.
typedef void (gate_put_notify_callback)(void* user_arg, int status);
void gate_put_notify(void* channel, int src_type, const void* psrc, long no_elements,
                      gate_put_notify_callback* cb, void* user_arg);
// Once this returns, the callback of the gate_put_notify() with this user_arg won't be
// called (waits for one already running). Used by gateShim.c's dbNotifyCancel().
void gate_put_notify_cancel(void* user_arg);
// Bridges a real struct dbChannel* (as seen by rsrv's write_notify_action, camessage.c)
// to the gate_put_notify() call above; defined in gateShim.c alongside dbChannel_put().
struct dbChannel;
void dbChannel_put_notify(struct dbChannel* chan, int buffer_type, const void* pbuffer,
                           long no_elements, gate_put_notify_callback* cb, void* user_arg);
// A get forwarded to the upstream IOC (the vendored rsrv's asynchronous READ_NOTIFY, through
// gateShim.c's dbChannel_get_notify()). Returns 0 if it isn't forwarded (a server answering
// gets from its cache, a statistics PV, an unconnected channel): the caller then answers at
// once from gate_get_count(). Otherwise cb(user_arg, result) follows exactly once, from any
// thread, unless gate_get_notify_cancel(user_arg) came first (which waits for a cb in
// progress); `result` goes to gate_get_count() as pfl, then to gate_get_notify_release().
typedef void (gate_get_notify_callback)(void* user_arg, void* result);
int gate_get_notify(void* channel, int dbr_type, unsigned long count,
                    gate_get_notify_callback* cb, void* user_arg);
void gate_get_notify_cancel(void* user_arg);
void gate_get_notify_release(void* result);
// Matches rsrv's real EVENTFUNC/read_reply signature (pArg, dbChannel*, eventsRemaining,
// db_field_log*) exactly -- `channel` is really a struct dbChannel*, and the last argument is
// really a GateData* (see GateLogic.cpp's gate_get_count()), not a raw value pointer.
typedef void (gate_event_callback)(void* user_arg, void* channel, int eventsRemaining, void* pfl);
// `queue` is the subscribing downstream client's delivery queue (gate_queue_create(), below):
// events are handed to it rather than written to that client's socket from the upstream
// thread. NULL falls back to inline delivery.
// `dbr_type` is the type the client asked for: DBR_STSACK_STRING monitors get their own,
// on-demand upstream subscription of that type.
void* gate_add_event(void* channel, gate_event_callback* cb, void* user_arg, void* real_dbchan,
                      unsigned int select, void* queue, int dbr_type);
void gate_cancel_event(void* event_id);
// Whether the subscription gets updates (it does from the start).
void gate_event_enable(void* event_id, int enable);
// Queues the current value for the subscription, enabled or not. The first call does nothing:
// rsrv makes it right after adding the event, and gate_add_event() has seen to that value.
void gate_post_single_event(void* event_id);
// How long an unused upstream subscription is kept before being cancelled (gateSetUnsubscribeDelay).
void gate_set_unsubscribe_delay_cmd(double seconds);
// How long an unclaimed upstream channel may stay unconnected before removal (gateSetDeadTimeout; 0 = never).
void gate_set_dead_timeout_cmd(double seconds);
// How long a connected upstream channel no downstream client claims is kept (gateSetInactiveTimeout; 0 = never).
void gate_set_inactive_timeout_cmd(double seconds);
// How long an unclaimed upstream channel that was connected and disconnected is kept
// (gateSetDisconnectTimeout; 0 = never). Its reconnection triggers a downstream beacon anomaly.
void gate_set_disconnect_timeout_cmd(double seconds);
// Minimum time between two downstream beacon anomalies (gateSetReconnectInhibit; 0 = none).
void gate_set_reconnect_inhibit_cmd(double seconds);
// --- Per-downstream-client delivery queue, one per rsrv client event context (client->evuser).
// Decouples upstream CA callbacks from blocking writes to one client's socket, so a client that
// stops draining can't stall its whole upstream circuit -- see GateLogic.cpp's GateClientQueue.
void* gate_queue_create(void);
void gate_queue_start(void* queue, const char* name, unsigned int priority);
void gate_queue_destroy(void* queue);
// CA_PROTO_EVENTS_OFF/ON: pause/resume delivery (events keep queueing meanwhile).
void gate_queue_set_flow_ctrl(void* queue, int on);
// rsrv's extra labor, run by the queue's reader thread (see GateQueue.h).
void gate_queue_set_labor(void* queue, void (*func)(void*), void* arg);
int gate_queue_post_labor(void* queue);
void gate_queue_flush_labor(void* queue);
// Queue bounds/overflow policy ("oldest"|"newest") and reporting; see GateLogic.cpp.
void gate_set_queue_limits_cmd(int maxElements, int maxBytes, const char* policy);
void gate_queue_report_cmd(int level);
void gate_create_client_cmd(const char* name, const char* addr_list, int auto_addr, int port);
// A downstream CA server: interfaces and clients are whitespace/comma-separated lists.
void gate_create_server_cmd(const char* name, const char* interfaces, const char* clients,
                            const char* addr_list, int auto_addr, int port);
// Routes of a server (see GateLogic.cpp's match_routes_locked()). client empty: any of the
// server's clients; target: PCRE2 "$1"-style rewrite of the upstream name, empty: same name.
void gate_add_pv_cmd(const char* server, const char* pattern, const char* client,
                     const char* as_group, int asl, const char* target);
// hosts empty: blanket deny; else DENY FROM these hosts (names or addresses), matched against
// the requesting client's IP address.
void gate_add_deny_cmd(const char* server, const char* pattern, const char* hosts);
void gate_load_pvlist_cmd(const char* server, const char* filename);
void gate_clear_routes_cmd(const char* server);
// gateSetGetMode: how a server answers gets, "upstream" (forwarded to the IOC, at most one per
// PV and `holdoff` seconds) or "cache".
void gate_set_get_mode_cmd(const char* server, const char* mode, double holdoff);
void gate_route_report_cmd(const char* server);
#ifdef GATE_FAULT_INJECT
// gateInjectFault (test builds only): the next `count` libca requests at `site` fail.
void gate_inject_fault_cmd(const char* site, int count);
#endif
// gateAsTest: the route and access a client (user, peer) would get for a PV on a server.
void gate_as_test_cmd(const char* server, const char* pv, const char* user, const char* peer,
                      const char* roles);
// gateStart: configures rsrv from the servers; 0 if GateMain.cpp should now start rsrv.
int gate_start(void);
// After rsrv's init: reports the server interfaces it couldn't set up (e.g. port taken), and
// returns their number.
int gate_report_skipped_interfaces(void);
// In rsrv (caservertask.c): whether it listens on this interface; port 0: the default port.
int rsrv_gate_listening(unsigned int addr, unsigned short port);
void gate_load_config(const char* filename);
// Loads an ACF (access security) file via asInitFile(); see GateLogic.cpp for details.
void gate_load_access(const char* filename);
void* gate_get_as_member(void* handle);
int gate_get_asl(void* handle);
// 0 if downstream clients must not write the channel (statistics PVs, "readOnly").
int gate_channel_writable(void* handle);
// Claim path (gateShim.c's dbNameToAddr()/dbChannel_create()): `local`/`peer` as for
// gate_channel_exists(). Routes are re-evaluated on every claim.
void* gate_create_channel_for_client(const char* name, unsigned int local, unsigned short localPort,
                                     unsigned int peer);
// Registers the statistics PVs "<prefix>vctotal" etc. on a server (gateInitStats); the prefix
// is used verbatim; as_group defaults to "DEFAULT" if empty/NULL.
void gate_init_stats_cmd(const char* server, const char* prefix, const char* as_group);
// Marks `handle` (a real, upstream-backed channel, never a statistics PV) as claimed by one
// more/one fewer downstream dbChannel -- called by gateShim.c's dbChannel_create/
// dbChannelDelete, which pair 1:1 per downstream client channel. Drives the "vctotal"/
// "active"/"inactive" statistics PVs, and whether the channel's data subscription exists
// (so claim before gate_wait_channel_ready(), which waits for that subscription's data).
void gate_channel_claim(void* handle);
// Recovers the gate_create_channel_for_client()-returned handle from a real struct dbChannel*
// (asTrapWriteMessage::serverSpecific, see GateLogic.cpp's caPutLog trap-write listener);
// implemented in gateShim.c, which alone knows the dbChannelGate layout.
void* gate_handle_from_dbchannel(struct dbChannel* chan);
// dbNameToAddr() takes no claim: releases what gate_create_channel_for_client() reserved for one.
void gate_cancel_claim(void* handle);
// Whether `handle` (a gate_create_channel_for_client() handle) is bound to the upstream channel
// `upstream` (a GateChannel*). For gateShim.c's gate_dbchannel_on_upstream().
int gate_handle_on_upstream(void* handle, void* upstream);
// gateShim.c: the channel name without '%', for rsrv's RECORD_NAME() (camessage.c GATEWAY PATCH).
const char* gate_dbchannel_record_name(struct dbChannel* chan);
// gateShim.c: rsrv_gate_disconnect_channels() predicate, `upstream` a GateChannel*.
int gate_dbchannel_on_upstream(struct dbChannel* chan, void* upstream);
// GATEWAY PATCHes in the vendored rsrv: disconnect the downstream channels `match` selects
// (camessage.c; any thread, done by each client's own thread), and restart the fast beacon
// sequence so clients search for their disconnected channels at once (online_notify.c).
void rsrv_gate_disconnect_channels(int (*match)(struct dbChannel*, void*), void* arg);
void rsrv_gate_beacon_anomaly(void);
// GATEWAY PATCH (camessage.c): access security was just activated; add the asLib clients of the
// downstream channels claimed before, each on its client's own thread.
void rsrv_gate_as_activated(void);
// Configures caPutLog network put-logging (see GateLogic.cpp for the full design comment on
// why this bypasses caPutLogAsInit()/the caPutLog module's own convenience entry points).
// config: -1 (none/disable) / 0 (on-change) / 1 (log all) / 2 (log all, no same-PV filtering) --
// same convention as caPutLog.h's caPutLogNone/OnChange/All/AllNoFilter. addr is a
// whitespace-separated list of "host[:port]" log-server destinations.
void gate_load_put_log_text_cmd(const char* addr, int config, double timeout);
void gate_load_put_log_json_cmd(const char* addr, int config, double timeout);
// Local put-log file -- a drop-in replacement for the old PCAS-based Gateway's "-putlog
// <file>" (same line format; see GateLogic.cpp's gate_send_put_log_file() for the exact match).
// Always logs every trapped write (no config level -- the old file writer had none).
void gate_load_put_log_file_cmd(const char* filename);
#ifdef __cplusplus
}
#endif
#endif
