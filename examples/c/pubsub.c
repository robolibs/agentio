/* Two agents in one process: one publishes and serves, the other
 * subscribes and calls, all by topic name. */
#include <ctype.h>
#include <stdio.h>
#include <string.h>

#include "agentio.h"

static int upper(void *user, uint64_t kind, const uint8_t *data, size_t len, AgentioReply *reply) {
    (void)user;
    uint8_t out[256];
    size_t n = len < sizeof out ? len : sizeof out;
    for (size_t i = 0; i < n; i++) out[i] = (uint8_t)toupper(data[i]);
    return agentio_reply_set(reply, kind + 1, out, n);
}

static void list(void *user, const char *topic, const char *exchange, const char *owner) {
    (void)user;
    printf("  %-14s %-7s %.20s...\n", topic, exchange, owner);
}

static int fail(const char *what) {
    fprintf(stderr, "%s: %s\n", what, agentio_last_error());
    return 1;
}

int main(void) {
    AgentioOptions host_options = {0};
    host_options.name = "c-host";
    host_options.random_identity = true;
    host_options.allow_any = true;
    AgentioAgent *host = agentio_agent_new(&host_options);
    if (!host) return fail("host");

    char host_did[128];
    if (agentio_agent_did(host, host_did, sizeof host_did) < 0) return fail("did");
    const char *seeds[] = {host_did};
    AgentioOptions client_options = {0};
    client_options.name = "c-client";
    client_options.random_identity = true;
    client_options.allow_any = true;
    client_options.bootstrap = seeds;
    client_options.bootstrap_len = 1;
    AgentioAgent *client = agentio_agent_new(&client_options);
    if (!client) return fail("client");

    AgentioPublisher *publisher = agentio_publish(host, "/c/hello");
    AgentioService *service = agentio_serve(host, "/c/upper", upper, NULL);
    if (!publisher || !service) return fail("host topics");
    AgentioSubscriber *subscriber = agentio_subscribe(client, "/c/hello", 5000);
    if (!subscriber) return fail("subscribe");

    uint8_t buffer[256];
    size_t len = 0;
    uint64_t kind = 0;
    int got = 0;
    for (int attempt = 0; attempt < 50 && got != 1; attempt++) {
        const char *text = "hello from c";
        agentio_publisher_send(publisher, 7, (const uint8_t *)text, strlen(text));
        got = agentio_subscriber_recv(subscriber, 100, &kind, buffer, sizeof buffer, &len);
        if (got < 0) return fail("recv");
    }
    if (got != 1) return fail("no sample");
    printf("received kind=%llu \"%.*s\"\n", (unsigned long long)kind, (int)len, buffer);

    const char *request = "shout";
    if (agentio_call(client, "/c/upper", 1, (const uint8_t *)request, strlen(request), 5000, &kind,
                     buffer, sizeof buffer, &len) != 1)
        return fail("call");
    printf("called  kind=%llu \"%.*s\"\n", (unsigned long long)kind, (int)len, buffer);

    printf("topics:\n");
    if (agentio_topics(client, "/c", list, NULL) < 0) return fail("topics");

    agentio_subscriber_free(subscriber);
    agentio_service_free(service);
    agentio_publisher_free(publisher);
    agentio_agent_free(client);
    agentio_agent_free(host);
    return 0;
}
