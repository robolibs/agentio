/* agentio C API: agents, RawMsg pub/sub and req/res by topic name.
 * Build the library with `cargo build --features ffi` and link libagentio.
 * Messages are peerbus RawMsg values: a uint64 kind tag plus bytes. */
#ifndef AGENTIO_H
#define AGENTIO_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef struct AgentioAgent AgentioAgent;
typedef struct AgentioPublisher AgentioPublisher;
typedef struct AgentioSubscriber AgentioSubscriber;
typedef struct AgentioService AgentioService;
typedef struct AgentioReply AgentioReply;

/* Zero-initialize, then set what you need. Peers are did:key strings. */
typedef struct AgentioOptions {
    const char *name;
    const char *const *bootstrap;
    size_t bootstrap_len;
    const char *const *allow;
    size_t allow_len;
    bool allow_any;
    bool random_identity;
    bool skip_shm;
    bool no_relay;
} AgentioOptions;

/* Fill `reply` with agentio_reply_set and return 0; other returns leave the request unanswered. */
typedef int (*AgentioHandler)(void *user, uint64_t kind, const uint8_t *data, size_t len,
                              AgentioReply *reply);
typedef void (*AgentioTopicFn)(void *user, const char *topic, const char *exchange,
                               const char *owner_did);

/* The calling thread's last error, empty when none; valid until its next agentio call. */
const char *agentio_last_error(void);

/* Agents. NULL options build a default agent. */
AgentioAgent *agentio_agent_new(const AgentioOptions *options);
void agentio_agent_free(AgentioAgent *agent);
/* did:key length, -1 on failure, -2 when cap is too small. */
int agentio_agent_did(const AgentioAgent *agent, char *out, size_t cap);
/* Records learned from the seeds, or -1. */
int agentio_agent_reconcile(AgentioAgent *agent);
/* Topics under prefix, through callback; count or -1. */
int agentio_topics(const AgentioAgent *agent, const char *prefix, AgentioTopicFn callback,
                   void *user);

/* Publishers. */
AgentioPublisher *agentio_publish(AgentioAgent *agent, const char *topic);
int agentio_publisher_send(AgentioPublisher *publisher, uint64_t kind, const uint8_t *data,
                           size_t len);
void agentio_publisher_free(AgentioPublisher *publisher);

/* Subscribers follow their topic's owner; wait_ms waits for one to appear. */
AgentioSubscriber *agentio_subscribe(AgentioAgent *agent, const char *topic, uint32_t wait_ms);
/* 1 message, 0 timeout, -1 failure, -2 buffer too small (len holds the size). */
int agentio_subscriber_recv(AgentioSubscriber *subscriber, uint32_t timeout_ms, uint64_t *kind,
                            uint8_t *out, size_t cap, size_t *len);
void agentio_subscriber_free(AgentioSubscriber *subscriber);

/* Services answer on their own thread; `user` must be usable from it. */
AgentioService *agentio_serve(AgentioAgent *agent, const char *topic, AgentioHandler handler,
                              void *user);
int agentio_reply_set(AgentioReply *reply, uint64_t kind, const uint8_t *data, size_t len);
void agentio_service_free(AgentioService *service);
/* 1 response, -1 failure, -2 buffer too small (out_len holds the size). */
int agentio_call(AgentioAgent *agent, const char *topic, uint64_t kind, const uint8_t *data,
                 size_t len, uint32_t timeout_ms, uint64_t *out_kind, uint8_t *out, size_t cap,
                 size_t *out_len);

#ifdef __cplusplus
}
#endif

#endif
