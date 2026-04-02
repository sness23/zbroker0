/*
 * consumer-ultra: Ultra-low-latency consumer for broker-ultra
 *
 * Features:
 * - Zero-copy reads from shared memory
 * - Busy-polling with eventfd fallback
 * - Per-consumer read cursor
 * - Nanosecond latency measurement
 * - CPU pinning support
 */

#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <fcntl.h>
#include <time.h>
#include <sched.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/mman.h>
#include <sys/epoll.h>

#define SOCKET_PATH "/tmp/broker-ultra.sock"
#define MAX_MESSAGE_SIZE 8192
#define CACHE_LINE_SIZE 64
#define CACHE_ALIGNED __attribute__((aligned(CACHE_LINE_SIZE)))
#define SPIN_ITERATIONS 1000  /* Busy-poll iterations before eventfd wait */

/* Commands */
#define CMD_SUBSCRIBE 1

typedef struct {
    uint8_t cmd;
    char topic_name[64];
} __attribute__((packed)) cmd_msg_t;

/* Ring buffer header */
typedef struct {
    volatile uint64_t write_idx CACHE_ALIGNED;
    uint64_t padding[7];
} ring_header_t;

/* Message entry */
typedef struct {
    uint32_t length;
    uint64_t timestamp;
    char data[];
} __attribute__((packed)) ring_entry_t;

/* Latency statistics */
typedef struct {
    uint64_t min_ns;
    uint64_t max_ns;
    uint64_t sum_ns;
    uint64_t count;
    uint64_t *samples;  /* For percentile calculation */
    size_t samples_capacity;
} latency_stats_t;

/* Consumer state */
typedef struct {
    int sock_fd;
    int memfd;
    int eventfd;
    void *ring_memory;
    ring_header_t *header;
    uint64_t read_idx;  /* Per-consumer cursor */
    uint64_t ring_size;
    uint64_t total_size;
    latency_stats_t latency;
} consumer_t;

/* Global state */
static volatile sig_atomic_t running = 1;

/* Signal handler */
static void signal_handler(int signum) {
    (void)signum;
    running = 0;
}

/* Get current time in nanoseconds */
static inline uint64_t get_time_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000000000ULL + ts.tv_nsec;
}

/* Initialize latency statistics */
static void latency_init(latency_stats_t *lat, size_t capacity) {
    lat->min_ns = UINT64_MAX;
    lat->max_ns = 0;
    lat->sum_ns = 0;
    lat->count = 0;
    lat->samples_capacity = capacity;
    lat->samples = calloc(capacity, sizeof(uint64_t));
}

/* Record latency sample */
static void latency_record(latency_stats_t *lat, uint64_t ns) {
    if (ns < lat->min_ns) lat->min_ns = ns;
    if (ns > lat->max_ns) lat->max_ns = ns;
    lat->sum_ns += ns;

    if (lat->count < lat->samples_capacity) {
        lat->samples[lat->count] = ns;
    }
    lat->count++;
}

/* Compare function for qsort */
static int cmp_u64(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a;
    uint64_t y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}

/* Print latency statistics */
static void latency_print(latency_stats_t *lat) {
    if (lat->count == 0) {
        printf("No latency samples\n");
        return;
    }

    double avg = (double)lat->sum_ns / lat->count;

    printf("\nLatency Statistics:\n");
    printf("  Messages: %lu\n", (unsigned long)lat->count);
    printf("  Min: %.2f µs\n", lat->min_ns / 1000.0);
    printf("  Max: %.2f µs\n", lat->max_ns / 1000.0);
    printf("  Avg: %.2f µs\n", avg / 1000.0);

    /* Calculate percentiles */
    size_t n = lat->count < lat->samples_capacity ? lat->count : lat->samples_capacity;
    if (n > 0) {
        qsort(lat->samples, n, sizeof(uint64_t), cmp_u64);

        size_t p50 = n * 50 / 100;
        size_t p90 = n * 90 / 100;
        size_t p99 = n * 99 / 100;

        printf("  p50: %.2f µs\n", lat->samples[p50] / 1000.0);
        printf("  p90: %.2f µs\n", lat->samples[p90] / 1000.0);
        printf("  p99: %.2f µs\n", lat->samples[p99] / 1000.0);
    }
}

/* Receive file descriptors via SCM_RIGHTS */
static int recv_fds(int sock, int *memfd, int *eventfd) {
    struct msghdr msg = {0};
    struct iovec iov;
    char buf[1];
    char control[CMSG_SPACE(sizeof(int) * 2)];

    iov.iov_base = buf;
    iov.iov_len = 1;

    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control;
    msg.msg_controllen = sizeof(control);

    if (recvmsg(sock, &msg, 0) < 0) {
        perror("recvmsg");
        return -1;
    }

    struct cmsghdr *cmsg = CMSG_FIRSTHDR(&msg);
    if (!cmsg || cmsg->cmsg_type != SCM_RIGHTS) {
        fprintf(stderr, "No SCM_RIGHTS received\n");
        return -1;
    }

    int *fds = (int *)CMSG_DATA(cmsg);
    *memfd = fds[0];
    *eventfd = fds[1];

    return 0;
}

/* Initialize consumer */
static int consumer_init(consumer_t *c, size_t max_samples) {
    /* Connect to broker */
    c->sock_fd = socket(AF_UNIX, SOCK_SEQPACKET, 0);
    if (c->sock_fd < 0) {
        perror("socket");
        return -1;
    }

    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    strncpy(addr.sun_path, SOCKET_PATH, sizeof(addr.sun_path) - 1);

    if (connect(c->sock_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("connect");
        close(c->sock_fd);
        return -1;
    }

    /* Send SUBSCRIBE command */
    cmd_msg_t cmd = {0};
    cmd.cmd = CMD_SUBSCRIBE;
    strncpy(cmd.topic_name, "default", sizeof(cmd.topic_name) - 1);

    if (send(c->sock_fd, &cmd, sizeof(cmd), 0) != sizeof(cmd)) {
        perror("send");
        close(c->sock_fd);
        return -1;
    }

    /* Receive memfd and eventfd */
    if (recv_fds(c->sock_fd, &c->memfd, &c->eventfd) < 0) {
        fprintf(stderr, "Failed to receive FDs\n");
        close(c->sock_fd);
        return -1;
    }

    /* Receive ring buffer size */
    if (recv(c->sock_fd, &c->total_size, sizeof(c->total_size), 0) != sizeof(c->total_size)) {
        perror("recv size");
        close(c->memfd);
        close(c->eventfd);
        close(c->sock_fd);
        return -1;
    }

    c->ring_size = c->total_size - sizeof(ring_header_t);

    /* Map shared memory as read-only */
    c->ring_memory = mmap(NULL, c->total_size, PROT_READ,
                          MAP_SHARED, c->memfd, 0);
    if (c->ring_memory == MAP_FAILED) {
        perror("mmap");
        close(c->memfd);
        close(c->eventfd);
        close(c->sock_fd);
        return -1;
    }

    /* Lock pages */
    mlock(c->ring_memory, c->total_size);
    madvise(c->ring_memory, c->total_size, MADV_WILLNEED);

    c->header = (ring_header_t *)c->ring_memory;
    c->read_idx = c->header->write_idx;  /* Start from current position */

    /* Initialize latency tracking */
    latency_init(&c->latency, max_samples);

    printf("Consumer initialized:\n");
    printf("  memfd=%d, eventfd=%d\n", c->memfd, c->eventfd);
    printf("  ring_size=%lu bytes (%lu MB)\n",
           (unsigned long)c->ring_size, (unsigned long)(c->ring_size / (1024*1024)));
    printf("  total_size=%lu bytes\n", (unsigned long)c->total_size);
    printf("  starting read_idx=%lu\n", (unsigned long)c->read_idx);

    return 0;
}

/* Wait for new data with busy-polling and eventfd fallback */
static void consumer_wait(consumer_t *c) {
    /* Busy-poll for a short time */
    for (int i = 0; i < SPIN_ITERATIONS; i++) {
        uint64_t write_idx = __atomic_load_n(&c->header->write_idx, __ATOMIC_ACQUIRE);
        if (write_idx > c->read_idx) {
            return;  /* New data available */
        }
        __builtin_ia32_pause();  /* CPU hint for spin-wait */
    }

    /* Fall back to eventfd wait */
    uint64_t val;
    ssize_t n = read(c->eventfd, &val, sizeof(val));
    (void)n;  /* Suppress unused result warning */
}

/* Read next message from ring buffer */
static int consumer_recv(consumer_t *c, char *buf, size_t buf_size, uint64_t *latency_ns) {
    /* Check if new data is available */
    uint64_t write_idx = __atomic_load_n(&c->header->write_idx, __ATOMIC_ACQUIRE);

    if (write_idx <= c->read_idx) {
        /* No new data, wait */
        consumer_wait(c);
        write_idx = __atomic_load_n(&c->header->write_idx, __ATOMIC_ACQUIRE);

        if (write_idx <= c->read_idx) {
            return 0;  /* Still no data */
        }
    }

    /* Get pointer to ring buffer */
    char *ring_base = (char *)c->ring_memory + sizeof(ring_header_t);
    uint64_t ring_offset = c->read_idx & (c->ring_size - 1);
    ring_entry_t *entry = (ring_entry_t *)(ring_base + ring_offset);

    /* Read message */
    uint32_t length = entry->length;
    uint64_t timestamp = entry->timestamp;

    if (length > buf_size || length > MAX_MESSAGE_SIZE) {
        fprintf(stderr, "Message too large: %u\n", length);
        return -1;
    }

    memcpy(buf, entry->data, length);

    /* Calculate latency */
    uint64_t now = get_time_ns();
    *latency_ns = now - timestamp;

    /* Advance read cursor (aligned to 8 bytes) */
    size_t entry_size = sizeof(ring_entry_t) + length;
    entry_size = (entry_size + 7) & ~7ULL;
    c->read_idx += entry_size;

    return length;
}

/* Cleanup consumer */
static void consumer_cleanup(consumer_t *c) {
    if (c->ring_memory) {
        munmap(c->ring_memory, c->total_size);
    }
    if (c->memfd >= 0) {
        close(c->memfd);
    }
    if (c->eventfd >= 0) {
        close(c->eventfd);
    }
    if (c->sock_fd >= 0) {
        close(c->sock_fd);
    }
    if (c->latency.samples) {
        free(c->latency.samples);
    }
}

/* Pin to CPU core */
static void pin_to_cpu(int cpu) {
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(cpu, &cpuset);
    if (sched_setaffinity(0, sizeof(cpuset), &cpuset) < 0) {
        perror("sched_setaffinity");
    } else {
        printf("Pinned to CPU %d\n", cpu);
    }
}

int main(int argc, char *argv[]) {
    /* Setup signal handlers */
    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);

    if (argc < 2) {
        fprintf(stderr, "Usage: %s <num_messages> [cpu_core]\n", argv[0]);
        return 1;
    }

    int num_messages = atoi(argv[1]);
    int cpu_core = (argc >= 3) ? atoi(argv[2]) : -1;

    if (cpu_core >= 0) {
        pin_to_cpu(cpu_core);
    }

    consumer_t consumer = {0};
    if (consumer_init(&consumer, num_messages) < 0) {
        return 1;
    }

    printf("Waiting for %d messages...\n", num_messages);

    /* Skip warmup messages */
    char warmup_buf[256];
    uint64_t warmup_latency;
    for (int i = 0; i < 100; i++) {
        if (consumer_recv(&consumer, warmup_buf, sizeof(warmup_buf), &warmup_latency) > 0) {
            /* Skip */
        }
    }

    printf("Warmup complete, starting measurement...\n");

    /* Receive and measure messages */
    char message[MAX_MESSAGE_SIZE];
    int received = 0;

    while (received < num_messages && running) {
        uint64_t latency_ns;
        int len = consumer_recv(&consumer, message, sizeof(message), &latency_ns);

        if (len > 0) {
            latency_record(&consumer.latency, latency_ns);
            received++;

            /* Print progress every 1000 messages */
            if (received % 1000 == 0) {
                printf("Received %d/%d messages...\r", received, num_messages);
                fflush(stdout);
            }
        } else if (len < 0) {
            fprintf(stderr, "Error receiving message\n");
            break;
        }
    }

    printf("\nReceived %d messages\n", received);

    /* Print statistics */
    latency_print(&consumer.latency);

    consumer_cleanup(&consumer);
    return 0;
}
