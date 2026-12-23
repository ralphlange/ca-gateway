/*************************************************************************\
* Copyright (c) 2002 The University of Chicago, as Operator of Argonne
*     National Laboratory.
* Copyright (c) 2002 The Regents of the University of California, as
*     Operator of Los Alamos National Laboratory.
* SPDX-License-Identifier: EPICS
* EPICS BASE is distributed subject to a Software License Agreement found
* in file LICENSE that is included with this distribution.
\*************************************************************************/

/*
 *  Author: Jeffrey O. Hill
 *
 */

#ifndef INCLserverh
#define INCLserverh

#include "epicsThread.h"
#include "epicsMutex.h"
#include "epicsEvent.h"
#include "bucketLib.h"
#include "asLib.h"
#include "dbChannel.h"
#include "dbNotify.h"
#define CA_MINOR_PROTOCOL_REVISION 13
#include "caProto.h"
#include "ellLib.h"
#include "epicsTime.h"
#include "epicsAssert.h"
#include "osiSock.h"

/* a modified ca header with capacity for large arrays */
typedef struct caHdrLargeArray {
    ca_uint32_t m_postsize;     /* size of message extension */
    ca_uint32_t m_count;        /* operation data count      */
    ca_uint32_t m_cid;          /* channel identifier        */
    ca_uint32_t m_available;    /* protocol stub dependent   */
    ca_uint16_t m_dataType;     /* operation data type       */
    ca_uint16_t m_cmmd;         /* operation to be performed */
} caHdrLargeArray;

/*
 * !! buf must be the first item in this structure !!
 * This guarantees that buf will have 8 byte natural
 * alignment
 *
 * The terminating unsigned pad0 field is there to force the
 * length of the message_buffer to be a multiple of 8 bytes.
 * This is due to the sequential placing of two message_buffer
 * structures (trans, rec) within the client structure.
 * Eight-byte alignment is required by the Sparc 5 and other RISC
 * processors.
 */
enum messageBufferType { mbtUDP, mbtSmallTCP, mbtLargeTCP };
struct message_buffer {
  char                      *buf;
  /* Invariants: stk <= cnt <= maxstk
   *
   * buf : |-*****-----|
   *         ^    ^    ^
   *         |    |    \- maxstk
   *         |    \------ cnt
   *         \----------- stk
   */
  /* points to first filled byte in buffer */
  unsigned                  stk;
  /* allocated capacity of buffer */
  unsigned                  maxstk;
  /* points to first unused byte in buffer (after filled bytes) */
  unsigned                  cnt;
  enum messageBufferType    type;
};

extern epicsThreadPrivateId rsrvCurrentClient;

typedef struct client {
  ELLNODE               node;
  /*! guarded by SEND_LOCK()  aka. client::lock */
  struct message_buffer send;
  /*! accessed by receive thread w/o locks cf. camsgtask() */
  struct message_buffer recv;
  epicsMutexId          lock;
  epicsMutexId          putNotifyLock;
  epicsMutexId          chanListLock;
  epicsMutexId          eventqLock;
  ELLLIST               chanList;
  ELLLIST               chanPendingUpdateARList;
  ELLLIST               putNotifyQue;
  struct sockaddr_in    addr; /* peer address, TCP only */
  epicsTimeStamp        time_at_last_send;
  epicsTimeStamp        time_at_last_recv;
  void                  *evuser;
  char                  *pUserName;
  char                  *pHostName;
  epicsEventId          blockSem; /* used whenever the client blocks */
  SOCKET                sock, udpRecv;
  int                   proto;
  epicsThreadId         tid;
  unsigned              minor_version_number;
  ca_uint32_t           seqNoOfReq; /* for udp  */
  unsigned              recvBytesToDrain;
  unsigned              priority;
  char                  disconnect; /* disconnect detected */
  char                  *sssb; // scalar string scratch buffer
  /* GATEWAY PATCH: the interface this client came in through (set before its thread runs) */
  struct rsrv_iface_config *iface;
  /* GATEWAY PATCH: channels to disconnect, or zombies to reclaim, by rsrv_gate_client_work()
   * on this client's thread (camessage.c). Guarded by chanListLock; camsgtask() reads it
   * without, as a hint. */
  int gateWork;
  /* GATEWAY PATCH: access security became active (rsrv_gate_as_activated()): add the asLib
   * clients of channels claimed before, in rsrv_gate_client_work(). Guarded by chanListLock. */
  char gateAsFixup;
  /* GATEWAY PATCH: READ_NOTIFY requests answered asynchronously (struct rsrv_gate_get in
   * camessage.c), pending or completed. Guarded by putNotifyLock. */
  ELLLIST gateGetQue;
} client;

/* Channel state shows which struct client list a
 * channel_in_us::node is in.
 *
 * client::chanList
 *   rsrvCS_pendConnectResp, rsrvCS_inService
 * client::chanPendingUpdateARList
 *   rsrvCS_pendConnectRespUpdatePendAR, rsrvCS_inServiceUpdatePendAR
 * Not in any list
 *   rsrvCS_shutdown
 *
 * rsrvCS_invalid is not used
 */
enum rsrvChanState {
    rsrvCS_invalid,
    rsrvCS_pendConnectResp,
    rsrvCS_inService,
    rsrvCS_pendConnectRespUpdatePendAR,
    rsrvCS_inServiceUpdatePendAR,
    rsrvCS_shutdown
};

/*
 * per channel structure
 * (stored in chanList or chanPendingUpdateARList off of a client block)
 */
struct channel_in_use {
    ELLNODE node;
    ELLLIST eventq;
    struct client *client;
    struct rsrv_put_notify *pPutNotify; /* potential active put notify */
    const unsigned cid;    /* client id */
    const unsigned sid;    /* server id */
    epicsTimeStamp time_at_creation;   /* for UDP timeout */
    struct dbChannel *dbch;
    ASCLIENTPVT asClientPVT;
    enum rsrvChanState state;
    /* GATEWAY PATCH: server-side disconnect, see rsrv_gate_disconnect_channels() (camessage.c).
     * Guarded by client::chanListLock. */
    char gateDisconnect;            /* requested, not yet done */
    char gateZombie;                /* done: the client was told, reclaimed after a grace time */
    epicsTimeStamp gateZombieSince;
};

/*
 * Event block extension for channel access
 * some things duplicated for speed
 */
struct event_ext {
    ELLNODE                 node;
    caHdrLargeArray         msg;
    struct channel_in_use   *pciu;
    struct evSubscrip       *pdbev;     /* ptr to db event block */
    unsigned                size;       /* for speed */
    unsigned                mask;
    char                    modified;   /* mod & ev flw ctrl enbl */
};

typedef struct rsrv_iface_config { /* GATEWAY PATCH: named, for client::iface */
    ELLNODE node;
    osiSockAddr tcpAddr, /* TCP listener endpoint */
                udpAddr, /* UDP name unicast receiver endpoint */
                udpbcastAddr; /* UDP name broadcast receiver endpoint */
    SOCKET tcp, udp, udpbcast;
    struct client *client, *bclient;

    unsigned int startbcast:1;
} rsrv_iface_config;

/* GATEWAY PATCH: interfaces may have their own port ("addr:port" in EPICS_CAS_INTF_ADDR_LIST;
 * one without a port gets ca_udp_port there), used for their TCP and UDP sockets alike.
 * RSRV_CLIENT_PORT is the TCP port of the interface a client came in through. */
#define RSRV_IFACE_OWN_PORT(paddr) \
    ((paddr)->ia.sin_port != 0 && (paddr)->ia.sin_port != htons(ca_udp_port))
#define RSRV_CLIENT_PORT(pclient) \
    ((pclient)->iface ? ntohs((pclient)->iface->tcpAddr.ia.sin_port) : ca_server_port)

enum ctl {ctlInit, ctlRun, ctlPause, ctlExit};

/*  NOTE: external used so they remember the state across loads */
#ifdef  GLBLSOURCE
#   define GLBLTYPE
#   define GLBLTYPE_INIT(A) = A
#else
#   define GLBLTYPE extern
#   define GLBLTYPE_INIT(A)
#endif

/*
 *  for debug-level dependent messages:
 */
#ifdef DEBUG
#   define DLOG(LEVEL,ARGSINPAREN) \
    if (CASDEBUG > LEVEL) errlogPrintf ARGSINPAREN
#else
#   define DLOG(LEVEL,ARGSINPAREN)
#endif

GLBLTYPE int                CASDEBUG;
GLBLTYPE unsigned short     ca_server_port, ca_udp_port, ca_beacon_port;
GLBLTYPE ELLLIST            clientQ             GLBLTYPE_INIT(ELLLIST_INIT);
GLBLTYPE ELLLIST            servers; /* rsrv_iface_config::node, read-only after rsrv_init() */
GLBLTYPE ELLLIST            beaconAddrList;
GLBLTYPE SOCKET             beaconSocket;
GLBLTYPE ELLLIST            casIntfAddrList, casMCastAddrList;
GLBLTYPE epicsUInt32        *casIgnoreAddrs;
GLBLTYPE epicsMutexId       clientQlock;
GLBLTYPE BUCKET             *pCaBucket; /* locked by clientQlock */
GLBLTYPE void               *rsrvClientFreeList;
GLBLTYPE void               *rsrvChanFreeList;
GLBLTYPE void               *rsrvEventFreeList;
GLBLTYPE void               *rsrvSmallBufFreeListTCP;
GLBLTYPE void               *rsrvLargeBufFreeListTCP;
GLBLTYPE unsigned           rsrvSizeofLargeBufTCP;
GLBLTYPE void               *rsrvPutNotifyFreeList;
GLBLTYPE unsigned           rsrvChannelCount; /* locked by clientQlock */

GLBLTYPE epicsEventId       casudp_startStopEvent;
GLBLTYPE epicsEventId       beacon_startStopEvent;
GLBLTYPE epicsEventId       castcp_startStopEvent;
GLBLTYPE volatile enum ctl  casudp_ctl;
GLBLTYPE volatile enum ctl  beacon_ctl;
GLBLTYPE volatile enum ctl  castcp_ctl;

GLBLTYPE unsigned int       threadPrios[5];

#define CAS_HASH_TABLE_SIZE 4096

#define SEND_LOCK(CLIENT) epicsMutexMustLock((CLIENT)->lock)
#define SEND_UNLOCK(CLIENT) epicsMutexUnlock((CLIENT)->lock)

#define LOCK_CLIENTQ    epicsMutexMustLock (clientQlock);
#define UNLOCK_CLIENTQ  epicsMutexUnlock (clientQlock);

#ifdef __cplusplus
extern "C" {
#endif

void camsgtask (void *client);
void cas_send_bs_msg ( struct client *pclient, int lock_needed );
void cas_send_dg_msg ( struct client *pclient );
void rsrv_online_notify_task (void *);
void cast_server (void *);
struct client *create_client ( SOCKET sock, int proto );
void destroy_client ( struct client * );
struct client *create_tcp_client ( SOCKET sock, const osiSockAddr* peerAddr );
void destroy_tcp_client ( struct client * );
void casAttachThreadToClient ( struct client * );
int camessage ( struct client *client );
void rsrv_extra_labor ( void * pArg );
int rsrvCheckPut ( const struct channel_in_use *pciu );
int rsrv_version_reply ( struct client *client );
void rsrvFreePutNotify ( struct client *pClient,
                        struct rsrv_put_notify *pNotify );
/* GATEWAY PATCH: see camessage.c */
void rsrv_gate_client_work ( struct client *client );

/* GATEWAY PATCH: rsrv has no interface to serve on. Ends the gateway (GateMain.cpp). */
void gate_rsrv_failed ( void );

/* GATEWAY PATCH: asynchronous READ_NOTIFY (see rsrv_gate_read_notify() in camessage.c). The
 * gateway's database shim forwards a get to the upstream IOC: dbChannel_get_notify() returns
 * nonzero if it does, and then calls done(arg, result) exactly once, from any thread, unless
 * dbChannel_get_notify_cancel(arg) came first (which also waits for a done() in progress).
 * `result` is what read_reply() passes on to dbChannel_get_count() as its field log; the reply
 * releases it with dbChannel_get_notify_release(). */
typedef void (dbChannelGetNotifyDone)(void *arg, void *result);
int dbChannel_get_notify(struct dbChannel *chan, short dbrType, unsigned long count,
                         dbChannelGetNotifyDone *done, void *arg);
void dbChannel_get_notify_cancel(void *arg);
void dbChannel_get_notify_release(void *result);
void rsrv_gate_cancel_gets ( struct client *client, struct channel_in_use *pciu );

/* GATEWAY PATCH: a channel claimed while access security was inactive has no asLib client
 * (asAddClient() leaves it NULL), until rsrv_gate_client_work() adds one once access security
 * has been activated at run time (gateLoadAccess). Until then it gets no access, rather than
 * the NULL dereference of asLib's macros, and removing its non-existent client is no error. */
#undef asCheckGet
#undef asCheckPut
#undef asTrapWriteWithData
#define asCheckGet(asClientPvt) \
    (!asActive || ((asClientPvt) && (asClientPvt)->access >= asREAD))
#define asCheckPut(asClientPvt) \
    (!asActive || ((asClientPvt) && (asClientPvt)->access >= asWRITE))
#define asTrapWriteWithData(asClientPvt, user, host, addr, type, count, data) \
    ((asActive && (asClientPvt) && (asClientPvt)->trapMask) \
    ? asTrapWriteBeforeWithData((user), (host), (addr), (type), (count), (data)) \
    : 0)
long rsrvGateAsRemoveClient(ASCLIENTPVT *pasClientPvt); /* camessage.c */
#define asRemoveClient rsrvGateAsRemoveClient
void initializePutNotifyFreeList (void);
unsigned rsrvSizeOfPutNotify ( struct rsrv_put_notify *pNotify );

/*
 * incoming protocol maintenance
 */
void casExpandRecvBuffer ( struct client *pClient, ca_uint32_t size );

/*
 * outgoing protocol maintenance
 */
void casExpandSendBuffer ( struct client *pClient, ca_uint32_t size );
int cas_copy_in_header (
    struct client *pClient, ca_uint16_t response, ca_uint32_t payloadSize,
    ca_uint16_t dataType, ca_uint32_t nElem, ca_uint32_t cid,
    ca_uint32_t responseSpecific, void **pPayload );
void cas_set_header_cid ( struct client *pClient, ca_uint32_t );
void cas_set_header_count (struct client *pClient, ca_uint32_t count);
void cas_commit_msg ( struct client *pClient, ca_uint32_t size );

#ifdef __cplusplus
}
#endif

#endif /*INCLserverh*/
