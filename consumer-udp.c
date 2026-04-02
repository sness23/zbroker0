/*
 * UDP Consumer Client
 * Sends SUBSCRIBE to broker-unified, then receives messages via UDP
 *
 * Usage: ./consumer-udp [listen_port]
 */

#define _GNU_SOURCE

#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#include <math.h>
#include <time.h>
#include <sys/time.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

#define BROKER_HOST "127.0.0.1"
#define BROKER_PORT 11003
#define MAX_MESSAGE_SIZE 8192

static volatile sig_atomic_t running = 1;

typedef struct {
    uint64_t count;
    uint64_t total_bytes;
} stats_t;

static stats_t stats = {0, 0};

static void signal_handler(int signum) {
    (void)signum;
    running = 0;
}

int main(int argc, char *argv[]) {
    int listen_port = 0; /* 0 = OS-assigned ephemeral port */
    if (argc > 1) listen_port = atoi(argv[1]);

    printf("UDP Consumer\n");
    printf("============\n\n");

    signal(SIGINT, signal_handler);

    /* Create UDP socket */
    int sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (sock < 0) { perror("socket"); return 1; }

    /* Bind to receive responses */
    struct sockaddr_in local_addr = {0};
    local_addr.sin_family = AF_INET;
    local_addr.sin_addr.s_addr = INADDR_ANY;
    local_addr.sin_port = htons(listen_port);

    if (bind(sock, (struct sockaddr *)&local_addr, sizeof(local_addr)) < 0) {
        perror("bind"); close(sock); return 1;
    }

    /* Get actual bound port */
    socklen_t addr_len = sizeof(local_addr);
    getsockname(sock, (struct sockaddr *)&local_addr, &addr_len);
    printf("Listening on port %d\n", ntohs(local_addr.sin_port));

    /* Send SUBSCRIBE to broker */
    struct sockaddr_in broker_addr = {0};
    broker_addr.sin_family = AF_INET;
    broker_addr.sin_port = htons(BROKER_PORT);
    inet_pton(AF_INET, BROKER_HOST, &broker_addr.sin_addr);

    const char *sub_msg = "SUBSCRIBE\n";
    sendto(sock, sub_msg, strlen(sub_msg), 0,
           (struct sockaddr *)&broker_addr, sizeof(broker_addr));

    printf("Subscribed to broker at %s:%d\n", BROKER_HOST, BROKER_PORT);
    printf("Press Ctrl+C to exit and see statistics.\n\n");

    /* Set receive timeout for clean shutdown */
    struct timeval tv = { .tv_sec = 0, .tv_usec = 200000 };
    setsockopt(sock, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));

    /* Receive loop */
    char buf[MAX_MESSAGE_SIZE];
    while (running) {
        struct sockaddr_in sender_addr;
        socklen_t sender_len = sizeof(sender_addr);

        ssize_t n = recvfrom(sock, buf, sizeof(buf) - 1, 0,
                             (struct sockaddr *)&sender_addr, &sender_len);
        if (n < 0) continue; /* Timeout or error */
        if (n == 0) continue;

        buf[n] = '\0';
        stats.count++;
        stats.total_bytes += n;

        printf("[%lu] Received %zd bytes: %s\n", stats.count, n, buf);
    }

    printf("\n==============================\n");
    printf("UDP Consumer Statistics\n");
    printf("==============================\n");
    printf("Total messages: %lu\n", stats.count);
    printf("Total bytes: %lu\n", stats.total_bytes);
    if (stats.count > 0)
        printf("Average size: %lu bytes\n", stats.total_bytes / stats.count);
    printf("==============================\n\n");

    /* Send UNSUBSCRIBE */
    const char *unsub_msg = "UNSUBSCRIBE\n";
    sendto(sock, unsub_msg, strlen(unsub_msg), 0,
           (struct sockaddr *)&broker_addr, sizeof(broker_addr));

    close(sock);
    return 0;
}
