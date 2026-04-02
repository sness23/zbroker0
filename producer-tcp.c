/*
 * TCP Producer Client
 * Sends messages to custom TCP broker with microsecond timing
 */

#define _POSIX_C_SOURCE 200809L

#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <errno.h>

#define BROKER_HOST "127.0.0.1"
#define BROKER_PORT 11001
#define MAX_MESSAGE_SIZE 8192

/* Get high-resolution timestamp in microseconds */
static uint64_t get_timestamp_micros(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000 + (uint64_t)ts.tv_nsec / 1000;
}

/* Write exactly n bytes to socket */
static int write_exact(int fd, const void *buf, size_t n) {
    size_t total = 0;
    while (total < n) {
        ssize_t w = write(fd, (const char *)buf + total, n - total);
        if (w < 0) {
            if (errno == EINTR) continue;
            perror("write");
            return -1;
        }
        total += w;
    }
    return 0;
}

/* Send message to broker */
static int send_message(int sock, const char *data, size_t len) {
    if (len > MAX_MESSAGE_SIZE) {
        fprintf(stderr, "Message too large: %zu bytes (max: %d)\n", len, MAX_MESSAGE_SIZE);
        return -1;
    }

    /* Send length prefix (4 bytes, network byte order) */
    uint32_t net_length = htonl((uint32_t)len);
    if (write_exact(sock, &net_length, sizeof(net_length)) < 0) {
        return -1;
    }

    /* Send payload */
    if (write_exact(sock, data, len) < 0) {
        return -1;
    }

    return 0;
}

int main(int argc, char *argv[]) {
    int message_count = 1;
    int interval_ms = 1000;

    /* Parse command line arguments */
    if (argc > 1) {
        message_count = atoi(argv[1]);
    }
    if (argc > 2) {
        interval_ms = atoi(argv[2]);
    }

    printf("TCP Producer Client\n");
    printf("===================\n\n");

    /* Create socket */
    int sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) {
        perror("socket");
        return 1;
    }

    /* Enable TCP_NODELAY for low latency */
    int flag = 1;
    setsockopt(sock, IPPROTO_TCP, TCP_NODELAY, &flag, sizeof(flag));

    /* Connect to broker */
    struct sockaddr_in broker_addr;
    memset(&broker_addr, 0, sizeof(broker_addr));
    broker_addr.sin_family = AF_INET;
    broker_addr.sin_port = htons(BROKER_PORT);

    if (inet_pton(AF_INET, BROKER_HOST, &broker_addr.sin_addr) <= 0) {
        fprintf(stderr, "Invalid address: %s\n", BROKER_HOST);
        close(sock);
        return 1;
    }

    printf("Connecting to broker at %s:%d...\n", BROKER_HOST, BROKER_PORT);

    if (connect(sock, (struct sockaddr *)&broker_addr, sizeof(broker_addr)) < 0) {
        perror("connect");
        close(sock);
        return 1;
    }

    printf("Connected. Sending %d message(s)...\n\n", message_count);

    /* Send messages */
    int failed = 0;
    for (int i = 0; i < message_count; i++) {
        uint64_t timestamp = get_timestamp_micros();

        /* Create JSON message */
        char message_body[MAX_MESSAGE_SIZE];
        time_t now = time(NULL);
        struct tm *tm_info = gmtime(&now);
        char iso_time[32];
        strftime(iso_time, sizeof(iso_time), "%Y-%m-%dT%H:%M:%SZ", tm_info);

        int len = snprintf(message_body, sizeof(message_body),
                          "{\"id\":%d,\"timestamp\":%lu,\"data\":\"Message %d sent at %s\"}",
                          i + 1, timestamp, i + 1, iso_time);

        if (len < 0 || len >= (int)sizeof(message_body)) {
            fprintf(stderr, "Error formatting message\n");
            failed++;
            break;
        }

        /* Send to broker */
        if (send_message(sock, message_body, len) < 0) {
            fprintf(stderr, "Failed to send message %d\n", i + 1);
            failed++;
            break;
        }

        printf("[%d/%d] Sent message ID %d at %lu μs (%d bytes)\n",
               i + 1, message_count, i + 1, timestamp, len);

        /* Wait for interval (except for last message) */
        if (i < message_count - 1 && interval_ms > 0) {
            usleep(interval_ms * 1000);
        }
    }

    if (failed == 0) {
        printf("\nAll messages sent successfully!\n");
    } else {
        printf("\nFailed to send %d message(s)\n", failed);
    }

    /* Clean up */
    close(sock);

    return (failed > 0) ? 1 : 0;
}
