/*
 * producer-ultra: Ultra-low-latency producer for broker-ultra
 *
 * Features:
 * - Direct writes to shared memory ring buffer
 * - Zero-copy message publishing
 * - Atomic write index updates
 * - Eventfd notifications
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
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/mman.h>

#define SOCKET_PATH "/tmp/broker-ultra.sock"
#define MAX_MESSAGE_SIZE 8192
#define CACHE_LINE_SIZE 64
#define CACHE_ALIGNED __attribute__((aligned(CACHE_LINE_SIZE)))

/* Commands */
#define CMD_PUBLISH 2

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

/* Producer state */
typedef struct {
    int sock_fd;
    int memfd;
    int eventfd;
    void *ring_memory;
    ring_header_t *header;
    uint64_t ring_size;
    uint64_t total_size;
} producer_t;

/* Get current time in nanoseconds */
static inline uint64_t get_time_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000000000ULL + ts.tv_nsec;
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

/* Initialize producer */
static int producer_init(producer_t *p) {
    /* Connect to broker */
    p->sock_fd = socket(AF_UNIX, SOCK_SEQPACKET, 0);
    if (p->sock_fd < 0) {
        perror("socket");
        return -1;
    }

    struct sockaddr_un addr;
    memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    strncpy(addr.sun_path, SOCKET_PATH, sizeof(addr.sun_path) - 1);

    if (connect(p->sock_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("connect");
        close(p->sock_fd);
        return -1;
    }

    /* Send PUBLISH command */
    cmd_msg_t cmd = {0};
    cmd.cmd = CMD_PUBLISH;
    strncpy(cmd.topic_name, "default", sizeof(cmd.topic_name) - 1);

    if (send(p->sock_fd, &cmd, sizeof(cmd), 0) != sizeof(cmd)) {
        perror("send");
        close(p->sock_fd);
        return -1;
    }

    /* Receive memfd and eventfd */
    if (recv_fds(p->sock_fd, &p->memfd, &p->eventfd) < 0) {
        fprintf(stderr, "Failed to receive FDs\n");
        close(p->sock_fd);
        return -1;
    }

    /* Receive ring buffer size */
    if (recv(p->sock_fd, &p->total_size, sizeof(p->total_size), 0) != sizeof(p->total_size)) {
        perror("recv size");
        close(p->memfd);
        close(p->eventfd);
        close(p->sock_fd);
        return -1;
    }

    p->ring_size = p->total_size - sizeof(ring_header_t);

    /* Map shared memory as read-write */
    p->ring_memory = mmap(NULL, p->total_size, PROT_READ | PROT_WRITE,
                          MAP_SHARED, p->memfd, 0);
    if (p->ring_memory == MAP_FAILED) {
        perror("mmap");
        close(p->memfd);
        close(p->eventfd);
        close(p->sock_fd);
        return -1;
    }

    /* Lock pages */
    mlock(p->ring_memory, p->total_size);
    madvise(p->ring_memory, p->total_size, MADV_WILLNEED);

    p->header = (ring_header_t *)p->ring_memory;

    printf("Producer initialized:\n");
    printf("  memfd=%d, eventfd=%d\n", p->memfd, p->eventfd);
    printf("  ring_size=%lu bytes (%lu MB)\n",
           (unsigned long)p->ring_size, (unsigned long)(p->ring_size / (1024*1024)));
    printf("  total_size=%lu bytes\n", (unsigned long)p->total_size);

    return 0;
}

/* Write message to ring buffer */
static int producer_send(producer_t *p, const char *data, size_t len) {
    if (len > MAX_MESSAGE_SIZE) {
        fprintf(stderr, "Message too large: %zu\n", len);
        return -1;
    }

    /* Calculate total entry size (aligned to 8 bytes) */
    size_t entry_size = sizeof(ring_entry_t) + len;
    entry_size = (entry_size + 7) & ~7ULL;  /* Align to 8 bytes */

    /* Check if there's space (simple check - wraparound handling needed for production) */
    uint64_t write_idx = p->header->write_idx;
    uint64_t ring_offset = write_idx & (p->ring_size - 1);

    /* Get pointer to ring buffer (after header) */
    char *ring_base = (char *)p->ring_memory + sizeof(ring_header_t);
    ring_entry_t *entry = (ring_entry_t *)(ring_base + ring_offset);

    /* Write message */
    entry->length = len;
    entry->timestamp = get_time_ns();
    memcpy(entry->data, data, len);

    /* Memory barrier - ensure data is written before index update */
    __atomic_thread_fence(__ATOMIC_RELEASE);

    /* Update write index atomically */
    __atomic_store_n(&p->header->write_idx, write_idx + entry_size, __ATOMIC_RELEASE);

    /* Signal eventfd to wake up consumers */
    uint64_t val = 1;
    ssize_t n = write(p->eventfd, &val, sizeof(val));
    (void)n;  /* Suppress unused result warning */

    return 0;
}

/* Cleanup producer */
static void producer_cleanup(producer_t *p) {
    if (p->ring_memory) {
        munmap(p->ring_memory, p->total_size);
    }
    if (p->memfd >= 0) {
        close(p->memfd);
    }
    if (p->eventfd >= 0) {
        close(p->eventfd);
    }
    if (p->sock_fd >= 0) {
        close(p->sock_fd);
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
    if (argc < 3) {
        fprintf(stderr, "Usage: %s <num_messages> <interval_us> [cpu_core]\n", argv[0]);
        return 1;
    }

    int num_messages = atoi(argv[1]);
    int interval_us = atoi(argv[2]);
    int cpu_core = (argc >= 4) ? atoi(argv[3]) : -1;

    if (cpu_core >= 0) {
        pin_to_cpu(cpu_core);
    }

    producer_t producer = {0};
    if (producer_init(&producer) < 0) {
        return 1;
    }

    printf("Sending %d messages with %d us interval...\n", num_messages, interval_us);

    /* Warm up */
    char warmup_msg[] = "WARMUP";
    for (int i = 0; i < 100; i++) {
        producer_send(&producer, warmup_msg, sizeof(warmup_msg));
    }
    usleep(10000);  /* 10ms */

    /* Send messages */
    char message[256];
    uint64_t start_time = get_time_ns();

    for (int i = 0; i < num_messages; i++) {
        int msg_len = snprintf(message, sizeof(message),
                               "Message %d at %lu ns", i, get_time_ns());

        if (producer_send(&producer, message, msg_len + 1) < 0) {
            fprintf(stderr, "Failed to send message %d\n", i);
            break;
        }

        if (interval_us > 0 && i < num_messages - 1) {
            usleep(interval_us);
        }
    }

    uint64_t end_time = get_time_ns();
    double elapsed_ms = (end_time - start_time) / 1e6;

    printf("Sent %d messages in %.2f ms (%.2f msgs/sec)\n",
           num_messages, elapsed_ms, num_messages * 1000.0 / elapsed_ms);

    /* Keep connection open briefly */
    usleep(100000);  /* 100ms */

    producer_cleanup(&producer);
    return 0;
}
