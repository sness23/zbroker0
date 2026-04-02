/*
 * TCP Consumer Client
 * Receives messages from custom TCP broker with microsecond timing
 */

#define _POSIX_C_SOURCE 200809L

#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <time.h>
#include <signal.h>
#include <unistd.h>
#include <math.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <errno.h>

#define BROKER_HOST "127.0.0.1"
#define BROKER_PORT 11002
#define MAX_MESSAGE_SIZE 8192

/* Statistics tracking */
typedef struct {
    uint64_t message_count;
    uint64_t total_latency;
    uint64_t min_latency;
    uint64_t max_latency;
    uint64_t *latencies;
    size_t latencies_capacity;
} stats_t;

static stats_t stats = {0, 0, UINT64_MAX, 0, NULL, 0};
static volatile sig_atomic_t running = 1;

/* Get high-resolution timestamp in microseconds */
static uint64_t get_timestamp_micros(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000 + (uint64_t)ts.tv_nsec / 1000;
}

/* Update statistics */
static void update_stats(uint64_t latency) {
    stats.message_count++;
    stats.total_latency += latency;

    if (latency < stats.min_latency) {
        stats.min_latency = latency;
    }
    if (latency > stats.max_latency) {
        stats.max_latency = latency;
    }

    /* Store latency for median calculation */
    if (stats.message_count > stats.latencies_capacity) {
        stats.latencies_capacity = stats.latencies_capacity == 0 ? 1024 : stats.latencies_capacity * 2;
        stats.latencies = realloc(stats.latencies, stats.latencies_capacity * sizeof(uint64_t));
    }
    stats.latencies[stats.message_count - 1] = latency;
}

/* Compare function for qsort */
static int compare_uint64(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a;
    uint64_t y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}

/* Print statistics */
static void print_stats(void) {
    if (stats.message_count == 0) {
        printf("\nNo messages received yet.\n");
        return;
    }

    double avg_latency = (double)stats.total_latency / stats.message_count;

    /* Calculate standard deviation */
    double variance = 0.0;
    for (size_t i = 0; i < stats.message_count; i++) {
        double diff = (double)stats.latencies[i] - avg_latency;
        variance += diff * diff;
    }
    variance /= stats.message_count;
    double stddev = sqrt(variance);

    /* Calculate median */
    qsort(stats.latencies, stats.message_count, sizeof(uint64_t), compare_uint64);
    uint64_t median = stats.latencies[stats.message_count / 2];

    printf("\n==============================\n");
    printf("Message Timing Statistics\n");
    printf("==============================\n");
    printf("Total messages: %lu\n", stats.message_count);
    printf("Average latency: %.0f μs (%.3f ms)\n", avg_latency, avg_latency / 1000.0);
    printf("Std deviation: %.0f μs (%.3f ms)\n", stddev, stddev / 1000.0);
    printf("Median latency: %lu μs (%.3f ms)\n", median, median / 1000.0);
    printf("Min latency (low): %lu μs (%.3f ms)\n", stats.min_latency, stats.min_latency / 1000.0);
    printf("Max latency (high): %lu μs (%.3f ms)\n", stats.max_latency, stats.max_latency / 1000.0);
    printf("==============================\n\n");
}

/* Signal handler for graceful shutdown */
static void signal_handler(int signum) {
    (void)signum;
    running = 0;
}

/* Read exactly n bytes from socket */
static int read_exact(int fd, void *buf, size_t n) {
    size_t total = 0;
    while (total < n && running) {
        ssize_t r = read(fd, (char *)buf + total, n - total);
        if (r < 0) {
            if (errno == EINTR) continue;
            perror("read");
            return -1;
        }
        if (r == 0) {
            /* Connection closed */
            return 0;
        }
        total += r;
    }
    return (total == n) ? 1 : 0;
}

int main(void) {
    /* Disable stdout buffering for immediate output */
    setbuf(stdout, NULL);
    setbuf(stderr, NULL);

    printf("TCP Consumer Client\n");
    printf("===================\n\n");

    /* Set up signal handler */
    signal(SIGINT, signal_handler);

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

    printf("Connected. Waiting for messages...\n");
    printf("Press Ctrl+C to exit and see statistics.\n\n");

    /* Receive messages */
    char message_buffer[MAX_MESSAGE_SIZE];

    while (running) {
        /* Read length prefix (4 bytes, network byte order) */
        uint32_t net_length;
        int result = read_exact(sock, &net_length, sizeof(net_length));

        if (result <= 0) {
            if (result == 0 && running) {
                printf("Connection closed by broker\n");
            }
            break;
        }

        uint32_t message_len = ntohl(net_length);

        /* Validate length */
        if (message_len == 0 || message_len > MAX_MESSAGE_SIZE) {
            fprintf(stderr, "Invalid message length: %u\n", message_len);
            break;
        }

        /* Read message payload */
        result = read_exact(sock, message_buffer, message_len);
        if (result <= 0) {
            if (running) {
                fprintf(stderr, "Error reading message payload\n");
            }
            break;
        }

        uint64_t receive_time = get_timestamp_micros();

        /* Parse message (simple JSON parsing) */
        message_buffer[message_len] = '\0'; /* Null-terminate for string operations */

        /* Extract timestamp from JSON */
        uint64_t send_timestamp = 0;
        int message_id = 0;

        char *timestamp_ptr = strstr(message_buffer, "\"timestamp\":");
        if (timestamp_ptr) {
            sscanf(timestamp_ptr, "\"timestamp\":%lu", &send_timestamp);
        }

        char *id_ptr = strstr(message_buffer, "\"id\":");
        if (id_ptr) {
            sscanf(id_ptr, "\"id\":%d", &message_id);
        }

        uint64_t latency = receive_time - send_timestamp;
        update_stats(latency);

        printf("[%lu] Received message ID %d\n", stats.message_count, message_id);
        printf("    Sent at: %lu μs\n", send_timestamp);
        printf("    Received at: %lu μs\n", receive_time);
        printf("    Latency: %lu μs (%.3f ms)\n", latency, latency / 1000.0);
        printf("    Data: %.*s\n\n", (int)message_len, message_buffer);
    }

    printf("\nShutting down...\n");
    print_stats();

    /* Clean up */
    if (stats.latencies) {
        free(stats.latencies);
    }
    close(sock);

    return 0;
}
