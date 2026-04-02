/*
 * broker-unified: Multi-Transport Message Broker
 *
 * Combines TCP, UDP, and shared-memory transports in a single process.
 * Cross-transport fan-out: any producer's message reaches all consumers.
 *
 * Transports:
 *   TCP  — ports 11001 (producer) / 11002 (consumer), length-prefixed framing
 *   UDP  — port 11003, raw datagrams, SUBSCRIBE\n to register as consumer
 *   SHM  — /tmp/broker-ultra.sock, memfd ring buffer + eventfd, sub-μs local IPC
 *
 * Threads:
 *   main            — startup, sigwait, shutdown
 *   tcp_udp_loop    — epoll over TCP listeners + TCP producers + UDP socket
 *   shm_control     — epoll over Unix socket (SCM_RIGHTS handshake)
 *   shm_bridge      — busy-poll ring write_idx, relay SHM messages → TCP/UDP
 *
 * Log: append-only broker-unified.log (timestamp_us|length|data\n)
 * Replay: ./broker-unified replay
 */

#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <pthread.h>
#include <poll.h>
#include <sched.h>
#include <time.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/mman.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/syscall.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <dirent.h>
#include <sys/stat.h>

/* ---- Configuration ---- */
#define TCP_PRODUCER_PORT   11001
#define TCP_CONSUMER_PORT   11002
#define UDP_PORT            11003
#define SHM_SOCKET_PATH     "/tmp/broker-ultra.sock"
#define RING_SIZE           (16 * 1024 * 1024)  /* 16MB, must be power of 2 */
#define RING_MASK           (RING_SIZE - 1)
#define MAX_MESSAGE_SIZE    8192
#define MAX_TCP_CLIENTS     200
#define MAX_SHM_CLIENTS     100
#define MAX_UDP_TARGETS     64
#define LOG_FILE            "broker-unified.log"
#define CACHE_LINE_SIZE     64
#define SOCKET_BUFSIZE      (256 * 1024)
#define EPOLL_EVENTS        128
#define BACKLOG             128
#define BRIDGE_SPIN_COUNT   1000

/* WAL configuration */
#define WAL_DIR             "wal"
#define WAL_SEG_MAX_SIZE    (64 * 1024 * 1024)  /* 64MB per segment */
#define WAL_ENTRY_MAGIC     0xB10C
#define WAL_SEG_MAGIC       0x57414C31          /* "WAL1" */
#define WAL_SEG_VERSION     1
#define WAL_MAX_SEGMENTS    1024
#define WAL_MAX_CONSUMERS   64
#define WAL_OFFSETS_MAGIC   0x4F465354          /* "OFST" */

/* Epoll data markers for listener sockets */
#define EPOLL_TCP_PRODUCER  0x80000000u
#define EPOLL_TCP_CONSUMER  0x80000001u
#define EPOLL_UDP           0x80000002u
#define EPOLL_SHM_LISTEN    0xFFFFFFFFu

/* SHM protocol commands */
#define CMD_SUBSCRIBE       1
#define CMD_PUBLISH         2
#define CMD_SHUTDOWN        3

/* ---- Cache alignment ---- */
#define CACHE_ALIGNED __attribute__((aligned(CACHE_LINE_SIZE)))

/* ---- Ring buffer types (from broker-ultra) ---- */

typedef struct {
    volatile uint64_t write_idx CACHE_ALIGNED;
    uint64_t padding[7]; /* Pad to 64 bytes */
} ring_header_t;

typedef struct {
    uint32_t length;
    uint64_t timestamp;
    char data[];
} __attribute__((packed)) ring_entry_t;

/* ---- Internal message (transport-agnostic) ---- */

typedef enum {
    ORIGIN_TCP,
    ORIGIN_SHM,
    ORIGIN_UDP
} msg_origin_t;

typedef struct {
    uint32_t     length;
    uint64_t     timestamp_ns;
    msg_origin_t origin;
    char         data[MAX_MESSAGE_SIZE];
} broker_msg_t;

/* ---- SHM protocol command message ---- */
typedef struct {
    uint8_t cmd;
    char topic_name[64];
} __attribute__((packed)) cmd_msg_t;

/* ---- TCP client ---- */
typedef struct {
    int     fd;
    int     active;
    uint8_t is_consumer;
} tcp_client_t;

/* ---- SHM client ---- */
typedef struct {
    int  fd;
    int  active;
    enum { SHM_ROLE_NONE, SHM_ROLE_PRODUCER, SHM_ROLE_CONSUMER } role;
} shm_client_t;

/* ---- UDP target ---- */
typedef struct {
    struct sockaddr_in addr;
    int active;
} udp_target_t;

/* ---- SHM topic ---- */
typedef struct {
    int              memfd;
    int              eventfd_notify;
    void            *ring_memory;
    ring_header_t   *header;
    uint64_t         total_size;
    pthread_mutex_t  write_lock; /* Serialize cross-transport writes to ring */
} shm_topic_t;

/* ---- Append-only log ---- */
typedef struct {
    FILE            *fp;
    pthread_mutex_t  lock;
} broker_log_t;

/* ---- WAL types ---- */

typedef struct {
    uint16_t magic;          /*  0: 0xB10C                    */
    uint16_t origin;         /*  2: msg_origin_t              */
    uint32_t data_len;       /*  4: payload bytes             */
    uint64_t sequence;       /*  8: global monotonic ID       */
    uint64_t timestamp_ns;   /* 16: CLOCK_MONOTONIC           */
    uint32_t crc32;          /* 24: CRC32 over payload        */
    uint32_t total_len;      /* 28: aligned entry size        */
    char     data[];         /* 32: payload                   */
} __attribute__((packed)) wal_entry_t;

typedef struct {
    uint32_t magic;            /*  0: 0x57414C31 "WAL1"       */
    uint32_t version;          /*  4: 1                       */
    uint64_t base_sequence;    /*  8: first sequence          */
    uint64_t created_ns;       /* 16: creation timestamp      */
    uint32_t entry_count;      /* 24: entries written          */
    uint32_t flags;            /* 28: bit 0 = cleanly closed   */
    uint8_t  reserved[32];     /* 32: future use               */
} __attribute__((packed)) wal_seg_header_t;

#define WAL_SEG_HDR_SIZE sizeof(wal_seg_header_t)  /* 64 bytes */
#define WAL_FLAG_CLEAN   1

typedef struct {
    int         fd;
    void       *map;
    size_t      map_size;
    uint64_t    base_sequence;
    uint64_t    file_size;       /* write offset */
    uint32_t    entry_count;
    char        path[256];
} wal_segment_t;

typedef struct {
    char     name[64];
    uint64_t sequence;
    uint64_t timestamp_ns;
} __attribute__((packed)) wal_consumer_offset_t;

typedef struct {
    uint32_t magic;
    uint32_t version;
    uint32_t count;
    uint32_t max_count;
    uint8_t  reserved[48];
} __attribute__((packed)) wal_offsets_header_t;

typedef struct {
    char              dir[256];
    wal_segment_t     active;
    uint64_t          next_sequence;
    pthread_mutex_t   write_lock;

    uint64_t          seg_bases[WAL_MAX_SEGMENTS];
    int               seg_count;

    int               offsets_fd;
    void             *offsets_map;
    size_t            offsets_map_size;
    pthread_mutex_t   offsets_lock;
} wal_state_t;

/* ---- Global broker state ---- */
typedef struct {
    /* TCP */
    int              tcp_producer_listener;
    int              tcp_consumer_listener;
    int              tcp_epoll_fd;
    tcp_client_t     tcp_clients[MAX_TCP_CLIENTS];
    pthread_mutex_t  tcp_clients_lock;

    /* UDP */
    int              udp_fd;
    udp_target_t     udp_targets[MAX_UDP_TARGETS];
    pthread_mutex_t  udp_targets_lock;

    /* SHM */
    int              shm_listen_fd;
    int              shm_epoll_fd;
    shm_client_t     shm_clients[MAX_SHM_CLIENTS];
    pthread_mutex_t  shm_clients_lock;
    shm_topic_t      topic;

    /* Bridge → TCP/UDP relay pipe (lock-free SPSC ring) */
    uint64_t         shm_bridge_cursor;
#define BRIDGE_PIPE_SIZE 256  /* must be power of 2 */
#define BRIDGE_PIPE_MASK (BRIDGE_PIPE_SIZE - 1)
    broker_msg_t    *bridge_pipe;  /* heap-allocated */
    volatile uint64_t bridge_pipe_head;  /* written by bridge thread */
    volatile uint64_t bridge_pipe_tail;  /* read by tcp_udp thread */

    /* Log */
    broker_log_t     log;

    /* WAL */
    wal_state_t      wal;

    /* Global */
    volatile sig_atomic_t running;
    uint64_t         msg_sequence;
} broker_state_t;

static broker_state_t state;

static void signal_handler(int signum) {
    (void)signum;
    state.running = 0;
}

/* ---- Utility functions ---- */

static inline uint64_t get_time_ns(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000000000ULL + ts.tv_nsec;
}

static inline uint64_t get_time_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000 + (uint64_t)ts.tv_nsec / 1000;
}

static inline void set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags != -1) fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

static inline void optimize_tcp_socket(int fd) {
    int flag = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &flag, sizeof(flag));
#ifdef TCP_QUICKACK
    setsockopt(fd, IPPROTO_TCP, TCP_QUICKACK, &flag, sizeof(flag));
#endif
    int bufsize = SOCKET_BUFSIZE;
    setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &bufsize, sizeof(bufsize));
    setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &bufsize, sizeof(bufsize));
    setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &flag, sizeof(flag));
}

/* Read exactly n bytes */
static int read_exact(int fd, void *buf, size_t n) {
    size_t total = 0;
    while (total < n) {
        ssize_t r = read(fd, (char *)buf + total, n - total);
        if (r <= 0) {
            if (r == 0) return 0;
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                usleep(10);
                continue;
            }
            return -1;
        }
        total += r;
    }
    return 1;
}

/* Write exactly n bytes */
static int write_exact(int fd, const void *buf, size_t n) {
    size_t total = 0;
    while (total < n) {
        ssize_t w = write(fd, (const char *)buf + total, n - total);
        if (w < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
                continue;
            return -1;
        }
        total += w;
    }
    return 0;
}

/* ---- Logging ---- */

static int init_log(broker_log_t *log, const char *path) {
    log->fp = fopen(path, "a");
    if (!log->fp) {
        perror("fopen log");
        return -1;
    }
    pthread_mutex_init(&log->lock, NULL);
    return 0;
}

static void log_message(broker_log_t *log, const broker_msg_t *msg) {
    if (!log->fp) return;
    /* Use thread-local buffer to avoid mutex contention on hot path */
    static __thread char lbuf[MAX_MESSAGE_SIZE + 128];
    uint64_t ts = get_time_us();
    int n = snprintf(lbuf, sizeof(lbuf), "%lu|%u|%.*s\n",
                     ts, msg->length, (int)msg->length, msg->data);
    if (n > 0) {
        pthread_mutex_lock(&log->lock);
        fwrite(lbuf, 1, n, log->fp);
        pthread_mutex_unlock(&log->lock);
    }
}

static void replay_log(const char *path) {
    FILE *f = fopen(path, "r");
    if (!f) {
        printf("No log file to replay: %s\n", path);
        return;
    }

    printf("\nReplaying log: %s\n", path);
    printf("=====================================\n");

    char line[MAX_MESSAGE_SIZE + 128];
    uint64_t count = 0;

    while (fgets(line, sizeof(line), f)) {
        uint64_t timestamp;
        unsigned int length;

        if (sscanf(line, "%lu|%u|", &timestamp, &length) == 2) {
            char *data_start = strchr(line, '|');
            if (data_start) {
                data_start = strchr(data_start + 1, '|');
                if (data_start) {
                    data_start++;
                    size_t data_len = strlen(data_start);
                    if (data_len > 0 && data_start[data_len - 1] == '\n')
                        data_start[data_len - 1] = '\0';

                    count++;
                    printf("[%lu] %lu μs | %u bytes | %s\n",
                           count, timestamp, length, data_start);
                }
            }
        }
    }

    printf("=====================================\n");
    printf("Replayed %lu messages\n\n", count);
    fclose(f);
}

/* ---- CRC32 ---- */

static const uint32_t crc32_table[256] = {
    0x00000000,0x77073096,0xEE0E612C,0x990951BA,0x076DC419,0x706AF48F,0xE963A535,0x9E6495A3,
    0x0EDB8832,0x79DCB8A4,0xE0D5E91B,0x97D2D988,0x09B64C2B,0x7EB17CBF,0xE7B82D09,0x90BF1D9F,
    0x1DB71064,0x6AB020F2,0xF3B97148,0x84BE41DE,0x1ADAD47D,0x6DDDE4EB,0xF4D4B551,0x83D385C7,
    0x136C9856,0x646BA8C0,0xFD62F97A,0x8A65C9EC,0x14015C4F,0x63066CD9,0xFA0F3D63,0x8D080DF5,
    0x3B6E20C8,0x4C69105E,0xD56041E4,0xA2677172,0x3C03E4D1,0x4B04D447,0xD20D85FD,0xA50AB56B,
    0x35B5A8FA,0x42B2986C,0xDBBBB9D6,0xACBCB9C0,0x32D86CE3,0x45DF5C75,0xDCD60DCF,0xABD13D59,
    0x26D930AC,0x51DE003A,0xC8D75180,0xBFD06116,0x21B4F6B5,0x56B3C423,0xCFBA9599,0xB8BDA50F,
    0x2802B89E,0x5F058808,0xC60CD9B2,0xB10BE924,0x2F6F7C87,0x58684C11,0xC1611DAB,0xB6662D3D,
    0x76DC4190,0x01DB7106,0x98D220BC,0xEFD5102A,0x71B18589,0x06B6B51F,0x9FBFE4A5,0xE8B8D433,
    0x7807C9A2,0x0F00F934,0x9609A88E,0xE10E9818,0x7F6A0D6B,0x086D3D2D,0x91646C97,0xE6635C01,
    0x6B6B51F4,0x1C6C6162,0x856530D8,0xF262004E,0x6C0695ED,0x1B01A57B,0x8208F4C1,0xF50FC457,
    0x65B0D9C6,0x12B7E950,0x8BBEB8EA,0xFCB9887C,0x62DD1DDF,0x15DA2D49,0x8CD37CF3,0xFBD44C65,
    0x4DB26158,0x3AB551CE,0xA3BC0074,0xD4BB30E2,0x4ADFA541,0x3DD895D7,0xA4D1C46D,0xD3D6F4FB,
    0x4369E96A,0x346ED9FC,0xAD678846,0xDA60B8D0,0x44042D73,0x33031DE5,0xAA0A4C5F,0xDD0D7822,
    0x5005713C,0x270241AA,0xBE0B1010,0xC90C2086,0x5768B525,0x206F85B3,0xB966D409,0xCE61E49F,
    0x5EDEF90E,0x29D9C998,0xB0D09822,0xC7D7A8B4,0x59B33D17,0x2EB40D81,0xB7BD5C3B,0xC0BA6CCD,
    0xEDB88320,0x9ABFB3B6,0x03B6E20C,0x74B1D29A,0xEAD54739,0x9DD277AF,0x04DB2615,0x73DC1683,
    0xE3630B12,0x94643B84,0x0D6D6A3E,0x7A6A5A08,0xE40ECF0B,0x9309FF9D,0x0A00AE27,0x7D079EB1,
    0xF00F9344,0x8708A3D2,0x1E01F268,0x6906C2FE,0xF762575D,0x806567CB,0x196C3671,0x6E6B06E7,
    0xFED41B76,0x89D32BE0,0x10DA7A5A,0x67DD4ACC,0xF9B9DF6F,0x8EBEEFF9,0x17B7BE43,0x60B08ED5,
    0xD6D6A3E8,0xA1D1937E,0x38D8C2C4,0x4FDFF252,0xD1BB67F1,0xA6BC5767,0x3FB506DD,0x48B2364B,
    0xD80D2BDA,0xAF0A1B4C,0x36034AF6,0x41047A60,0xDF60EFC3,0xA8670591,0x31684D8A,0x4E6F5D9E,
    0xE757461B,0x9050768D,0x09017A37,0x7E0480A1,0xE7621D02,0x90653294,0x09643B8C,0x7E63411A,
    0xEE1E6589,0x99194B1F,0x000E03A5,0x770D0333,0x0E036ABA,0x7904CA2C,0xE00BE396,0x9708A300,
    0x2E0B4482,0x59066014,0xC00F51AE,0xB7085838,0x2964CD9B,0x5E63FD0D,0xC76C48B7,0xB06C7A21,
    0x209A5D01,0x579D4D97,0xCE946A2D,0xB9934ABB,0x27F71918,0x50F0298E,0xC9F92C34,0xBEB564A2,
    0x2E5A6A33,0x595D5AA5,0xC0544B1F,0xB7534989,0x29372C2A,0x5E301CBC,0xC7394D06,0xB03E7D90,
    0x34867077,0x438140E1,0xDA88515B,0xAD8F61CD,0x33EB046E,0x44EC34F8,0xDDC54542,0xAAC275D4,
    0x3A721045,0x4D7520D3,0xD47C3169,0xA37B01FF,0x3D1F665C,0x4A1856CA,0xD3116070,0xA41650E6,
    0x5E9F46BF,0x29987629,0xB0914793,0xC7967705,0x59F212A6,0x2EF52230,0xB7FC738A,0xC0FB431C,
    0x507CAF8D,0x27799F1B,0xBE70AEA1,0xC9778137,0x57134294,0x20147202,0xB91D63B8,0xCE1A532E,
    0x4314583B,0x341768AD,0xAD1E5917,0xDA196981,0x447D0C22,0x337A3CB4,0xAA730D0E,0xDD746298
};

static uint32_t wal_crc32(const void *data, size_t len) {
    const uint8_t *p = (const uint8_t *)data;
    uint32_t crc = 0xFFFFFFFF;
    for (size_t i = 0; i < len; i++)
        crc = crc32_table[(crc ^ p[i]) & 0xFF] ^ (crc >> 8);
    return crc ^ 0xFFFFFFFF;
}

/* ---- WAL implementation ---- */

static int wal_segment_create(wal_state_t *w, uint64_t base_sequence) {
    wal_segment_t *seg = &w->active;

    snprintf(seg->path, sizeof(seg->path), "%s/segment-%012lu.wal",
             w->dir, base_sequence);

    seg->fd = open(seg->path, O_RDWR | O_CREAT | O_TRUNC, 0644);
    if (seg->fd < 0) { perror("wal segment open"); return -1; }

    /* Pre-allocate to max size */
    if (ftruncate(seg->fd, WAL_SEG_MAX_SIZE) < 0) {
        perror("wal ftruncate"); close(seg->fd); return -1;
    }

    seg->map_size = WAL_SEG_MAX_SIZE;
    seg->map = mmap(NULL, seg->map_size, PROT_READ | PROT_WRITE,
                    MAP_SHARED, seg->fd, 0);
    if (seg->map == MAP_FAILED) {
        perror("wal mmap"); close(seg->fd); return -1;
    }

    /* Write segment header */
    wal_seg_header_t *hdr = (wal_seg_header_t *)seg->map;
    memset(hdr, 0, sizeof(*hdr));
    hdr->magic = WAL_SEG_MAGIC;
    hdr->version = WAL_SEG_VERSION;
    hdr->base_sequence = base_sequence;
    hdr->created_ns = get_time_ns();
    hdr->entry_count = 0;
    hdr->flags = 0;

    seg->base_sequence = base_sequence;
    seg->file_size = WAL_SEG_HDR_SIZE;
    seg->entry_count = 0;

    return 0;
}

static void wal_segment_close(wal_segment_t *seg) {
    if (!seg->map || seg->map == MAP_FAILED) return;

    /* Update header with final counts and clean flag */
    wal_seg_header_t *hdr = (wal_seg_header_t *)seg->map;
    hdr->entry_count = seg->entry_count;
    hdr->flags |= WAL_FLAG_CLEAN;

    msync(seg->map, seg->file_size, MS_SYNC);
    munmap(seg->map, seg->map_size);
    seg->map = MAP_FAILED;

    /* Truncate to actual size */
    ftruncate(seg->fd, seg->file_size);
    close(seg->fd);
    seg->fd = -1;
}

static int wal_segment_rotate(wal_state_t *w) {
    wal_segment_close(&w->active);

    if (w->seg_count < WAL_MAX_SEGMENTS)
        w->seg_bases[w->seg_count++] = w->next_sequence;

    return wal_segment_create(w, w->next_sequence);
}

/* Compare for qsort */
static int cmp_uint64(const void *a, const void *b) {
    uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
    return (x > y) - (x < y);
}

/* Scan existing segment files, recover state */
static int wal_scan_segments(wal_state_t *w) {
    DIR *d = opendir(w->dir);
    if (!d) return 0; /* No dir yet = fresh start */

    struct dirent *ent;
    w->seg_count = 0;

    while ((ent = readdir(d)) != NULL) {
        uint64_t base;
        if (sscanf(ent->d_name, "segment-%lu.wal", &base) == 1) {
            if (w->seg_count < WAL_MAX_SEGMENTS)
                w->seg_bases[w->seg_count++] = base;
        }
    }
    closedir(d);

    if (w->seg_count == 0) return 0;

    qsort(w->seg_bases, w->seg_count, sizeof(uint64_t), cmp_uint64);

    /* Recover from the last segment */
    char path[256];
    snprintf(path, sizeof(path), "%s/segment-%012lu.wal",
             w->dir, w->seg_bases[w->seg_count - 1]);

    int fd = open(path, O_RDONLY);
    if (fd < 0) { perror("wal recovery open"); return -1; }

    struct stat st;
    fstat(fd, &st);
    size_t fsize = st.st_size;

    void *map = mmap(NULL, fsize, PROT_READ, MAP_PRIVATE, fd, 0);
    close(fd);
    if (map == MAP_FAILED) { perror("wal recovery mmap"); return -1; }

    wal_seg_header_t *hdr = (wal_seg_header_t *)map;
    if (hdr->magic != WAL_SEG_MAGIC) {
        fprintf(stderr, "WAL: corrupt segment header in %s\n", path);
        munmap(map, fsize);
        return -1;
    }

    /* Scan entries to find highest sequence and valid write position */
    uint64_t offset = WAL_SEG_HDR_SIZE;
    uint64_t highest_seq = 0;
    uint32_t recovered_count = 0;

    while (offset + sizeof(wal_entry_t) <= fsize) {
        const wal_entry_t *e = (const wal_entry_t *)((char *)map + offset);

        if (e->magic != WAL_ENTRY_MAGIC) break;
        if (e->total_len < sizeof(wal_entry_t)) break;
        if (offset + e->total_len > fsize) break;
        if (e->data_len > MAX_MESSAGE_SIZE) break;

        if (e->sequence > highest_seq)
            highest_seq = e->sequence;
        recovered_count++;
        offset += e->total_len;
    }

    uint32_t seg_flags = hdr->flags;
    munmap(map, fsize);

    w->next_sequence = (recovered_count > 0) ? highest_seq + 1 : w->seg_bases[w->seg_count - 1];

    printf("  WAL recovery: %u entries in last segment, next_sequence=%lu\n",
           recovered_count, w->next_sequence);

    /* If last segment has room and was not cleanly closed, reopen it for appending */
    if (offset < WAL_SEG_MAX_SIZE && !(seg_flags & WAL_FLAG_CLEAN)) {
        /* Reopen for writing — extend back to max size */
        wal_segment_t *seg = &w->active;
        strncpy(seg->path, path, sizeof(seg->path));

        seg->fd = open(path, O_RDWR);
        if (seg->fd < 0) { perror("wal reopen"); return -1; }

        ftruncate(seg->fd, WAL_SEG_MAX_SIZE);
        seg->map_size = WAL_SEG_MAX_SIZE;
        seg->map = mmap(NULL, seg->map_size, PROT_READ | PROT_WRITE,
                        MAP_SHARED, seg->fd, 0);
        if (seg->map == MAP_FAILED) { perror("wal reopen mmap"); close(seg->fd); return -1; }

        seg->base_sequence = w->seg_bases[w->seg_count - 1];
        seg->file_size = offset;
        seg->entry_count = recovered_count;

        printf("  WAL: reopened last segment at offset %lu\n", offset);
        return 1; /* Signal: existing segment reopened */
    }

    return 0; /* Signal: need to create new segment */
}

/* Initialize consumer offsets file */
static int wal_offsets_init(wal_state_t *w) {
    char path[256];
    snprintf(path, sizeof(path), "%s/offsets.dat", w->dir);

    size_t total = sizeof(wal_offsets_header_t) +
                   WAL_MAX_CONSUMERS * sizeof(wal_consumer_offset_t);

    int is_new = (access(path, F_OK) != 0);

    w->offsets_fd = open(path, O_RDWR | O_CREAT, 0644);
    if (w->offsets_fd < 0) { perror("offsets open"); return -1; }

    if (is_new) ftruncate(w->offsets_fd, total);

    w->offsets_map_size = total;
    w->offsets_map = mmap(NULL, total, PROT_READ | PROT_WRITE,
                          MAP_SHARED, w->offsets_fd, 0);
    if (w->offsets_map == MAP_FAILED) {
        perror("offsets mmap"); close(w->offsets_fd); return -1;
    }

    if (is_new) {
        wal_offsets_header_t *hdr = (wal_offsets_header_t *)w->offsets_map;
        memset(hdr, 0, sizeof(*hdr));
        hdr->magic = WAL_OFFSETS_MAGIC;
        hdr->version = 1;
        hdr->count = 0;
        hdr->max_count = WAL_MAX_CONSUMERS;
        msync(w->offsets_map, total, MS_SYNC);
    }

    pthread_mutex_init(&w->offsets_lock, NULL);
    return 0;
}

static uint64_t wal_offset_get(wal_state_t *w, const char *name) {
    wal_consumer_offset_t *records =
        (wal_consumer_offset_t *)((char *)w->offsets_map + sizeof(wal_offsets_header_t));

    pthread_mutex_lock(&w->offsets_lock);
    for (int i = 0; i < WAL_MAX_CONSUMERS; i++) {
        if (records[i].name[0] && strcmp(records[i].name, name) == 0) {
            uint64_t seq = records[i].sequence;
            pthread_mutex_unlock(&w->offsets_lock);
            return seq;
        }
    }
    pthread_mutex_unlock(&w->offsets_lock);
    return 0;
}

static void wal_offset_set(wal_state_t *w, const char *name, uint64_t seq) {
    wal_consumer_offset_t *records =
        (wal_consumer_offset_t *)((char *)w->offsets_map + sizeof(wal_offsets_header_t));
    wal_offsets_header_t *hdr = (wal_offsets_header_t *)w->offsets_map;

    pthread_mutex_lock(&w->offsets_lock);

    /* Find existing or empty slot */
    int empty = -1;
    for (int i = 0; i < WAL_MAX_CONSUMERS; i++) {
        if (records[i].name[0] && strcmp(records[i].name, name) == 0) {
            records[i].sequence = seq;
            records[i].timestamp_ns = get_time_ns();
            msync(&records[i], sizeof(records[i]), MS_SYNC);
            pthread_mutex_unlock(&w->offsets_lock);
            return;
        }
        if (!records[i].name[0] && empty < 0)
            empty = i;
    }

    if (empty >= 0) {
        memset(&records[empty], 0, sizeof(records[empty]));
        strncpy(records[empty].name, name, sizeof(records[empty].name) - 1);
        records[empty].sequence = seq;
        records[empty].timestamp_ns = get_time_ns();
        hdr->count++;
        msync(w->offsets_map, w->offsets_map_size, MS_SYNC);
    }

    pthread_mutex_unlock(&w->offsets_lock);
}

/* Initialize WAL */
static int wal_init(wal_state_t *w, const char *dir) {
    memset(w, 0, sizeof(*w));
    strncpy(w->dir, dir, sizeof(w->dir) - 1);
    w->active.fd = -1;
    w->active.map = MAP_FAILED;
    pthread_mutex_init(&w->write_lock, NULL);

    mkdir(dir, 0755); /* EEXIST is fine */

    /* Scan existing segments */
    int result = wal_scan_segments(w);
    if (result < 0) return -1;

    /* Create new segment if needed */
    if (result == 0) {
        if (w->seg_count < WAL_MAX_SEGMENTS)
            w->seg_bases[w->seg_count++] = w->next_sequence;
        if (wal_segment_create(w, w->next_sequence) < 0) return -1;
    }

    /* Initialize offsets */
    if (wal_offsets_init(w) < 0) return -1;

    return 0;
}

/* Append message to WAL. Returns assigned sequence number.
 * Uses a spinlock-style CAS to reserve space, avoiding mutex overhead. */
static uint64_t wal_append(wal_state_t *w, const broker_msg_t *msg) {
    size_t entry_size = sizeof(wal_entry_t) + msg->length;
    entry_size = (entry_size + 7) & ~7ULL; /* 8-byte align */

    /* Reserve space atomically */
    uint64_t offset;
    for (;;) {
        offset = __atomic_load_n(&w->active.file_size, __ATOMIC_ACQUIRE);

        /* Check rotation (rare path — fall back to mutex) */
        if (offset + entry_size > WAL_SEG_MAX_SIZE) {
            pthread_mutex_lock(&w->write_lock);
            /* Double-check after acquiring lock */
            if (w->active.file_size + entry_size > WAL_SEG_MAX_SIZE)
                wal_segment_rotate(w);
            pthread_mutex_unlock(&w->write_lock);
            continue;
        }

        if (__atomic_compare_exchange_n(&w->active.file_size, &offset,
                                         offset + entry_size, 0,
                                         __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE))
            break;
    }

    uint64_t seq = __atomic_fetch_add(&w->next_sequence, 1, __ATOMIC_RELAXED);

    /* Write entry to reserved region (no lock needed — we own this slice) */
    wal_entry_t *entry = (wal_entry_t *)((char *)w->active.map + offset);
    entry->magic = WAL_ENTRY_MAGIC;
    entry->origin = (uint16_t)msg->origin;
    entry->data_len = msg->length;
    entry->sequence = seq;
    entry->timestamp_ns = msg->timestamp_ns;
    entry->crc32 = wal_crc32(msg->data, msg->length);
    entry->total_len = (uint32_t)entry_size;
    memcpy(entry->data, msg->data, msg->length);

    __atomic_fetch_add(&w->active.entry_count, 1, __ATOMIC_RELAXED);

    return seq;
}

/* Shutdown WAL */
static void wal_shutdown(wal_state_t *w) {
    wal_segment_close(&w->active);

    if (w->offsets_map && w->offsets_map != MAP_FAILED) {
        msync(w->offsets_map, w->offsets_map_size, MS_SYNC);
        munmap(w->offsets_map, w->offsets_map_size);
    }
    if (w->offsets_fd >= 0)
        close(w->offsets_fd);

    pthread_mutex_destroy(&w->write_lock);
    pthread_mutex_destroy(&w->offsets_lock);
}

/* Replay WAL entries to stdout */
static void wal_replay(const char *dir) {
    char pattern[256];
    DIR *d = opendir(dir);
    if (!d) {
        printf("No WAL directory: %s\n", dir);
        return;
    }

    /* Collect and sort segment files */
    uint64_t bases[WAL_MAX_SEGMENTS];
    int count = 0;
    struct dirent *ent;

    while ((ent = readdir(d)) != NULL) {
        uint64_t base;
        if (sscanf(ent->d_name, "segment-%lu.wal", &base) == 1) {
            if (count < WAL_MAX_SEGMENTS)
                bases[count++] = base;
        }
    }
    closedir(d);

    if (count == 0) { printf("No WAL segments found.\n"); return; }

    qsort(bases, count, sizeof(uint64_t), cmp_uint64);

    printf("\nReplaying WAL: %s (%d segment%s)\n", dir, count, count > 1 ? "s" : "");
    printf("=====================================\n");

    uint64_t total_entries = 0;

    for (int s = 0; s < count; s++) {
        snprintf(pattern, sizeof(pattern), "%s/segment-%012lu.wal", dir, bases[s]);

        int fd = open(pattern, O_RDONLY);
        if (fd < 0) continue;

        struct stat st;
        fstat(fd, &st);
        size_t fsize = st.st_size;

        void *map = mmap(NULL, fsize, PROT_READ, MAP_PRIVATE, fd, 0);
        close(fd);
        if (map == MAP_FAILED) continue;

        wal_seg_header_t *hdr = (wal_seg_header_t *)map;
        if (hdr->magic != WAL_SEG_MAGIC) { munmap(map, fsize); continue; }

        uint64_t offset = WAL_SEG_HDR_SIZE;

        while (offset + sizeof(wal_entry_t) <= fsize) {
            const wal_entry_t *e = (const wal_entry_t *)((char *)map + offset);
            if (e->magic != WAL_ENTRY_MAGIC) break;
            if (e->total_len < sizeof(wal_entry_t) || offset + e->total_len > fsize) break;

            const char *origin_str = (e->origin == ORIGIN_TCP) ? "TCP" :
                                     (e->origin == ORIGIN_SHM) ? "SHM" :
                                     (e->origin == ORIGIN_UDP) ? "UDP" : "???";

            uint32_t check = wal_crc32(e->data, e->data_len);
            const char *crc_ok = (check == e->crc32) ? "OK" : "FAIL";

            total_entries++;
            printf("[seq=%lu] %s | %u bytes | crc=%s | %.*s\n",
                   e->sequence, origin_str, e->data_len, crc_ok,
                   (int)e->data_len, e->data);

            offset += e->total_len;
        }

        munmap(map, fsize);
    }

    printf("=====================================\n");
    printf("Replayed %lu entries from %d segment(s)\n\n", total_entries, count);
}

/* ---- SHM topic ---- */

static int init_shm_topic(shm_topic_t *t) {
    t->memfd = syscall(SYS_memfd_create, "broker-unified-ring", MFD_CLOEXEC);
    if (t->memfd < 0) {
        perror("memfd_create");
        return -1;
    }

    t->total_size = sizeof(ring_header_t) + RING_SIZE;
    if (ftruncate(t->memfd, t->total_size) < 0) {
        perror("ftruncate");
        close(t->memfd);
        return -1;
    }

    t->ring_memory = mmap(NULL, t->total_size, PROT_READ | PROT_WRITE,
                          MAP_SHARED, t->memfd, 0);
    if (t->ring_memory == MAP_FAILED) {
        perror("mmap");
        close(t->memfd);
        return -1;
    }

    mlock(t->ring_memory, t->total_size);
    madvise(t->ring_memory, t->total_size, MADV_WILLNEED);

    t->header = (ring_header_t *)t->ring_memory;
    t->header->write_idx = 0;

    t->eventfd_notify = eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
    if (t->eventfd_notify < 0) {
        perror("eventfd");
        munmap(t->ring_memory, t->total_size);
        close(t->memfd);
        return -1;
    }

    pthread_mutex_init(&t->write_lock, NULL);

    printf("  SHM ring: memfd=%d, eventfd=%d, %lu MB\n",
           t->memfd, t->eventfd_notify, (unsigned long)(RING_SIZE / (1024 * 1024)));
    return 0;
}

/* Origin tag stored in ring entry: we encode origin in the high byte of timestamp.
 * This lets the bridge thread know which transport produced the message so it can
 * avoid re-broadcasting to that same transport. We use the top 8 bits of the
 * 64-bit timestamp (nanosecond timestamps don't use those bits for ~500 years). */
#define RING_ORIGIN_SHIFT   56
#define RING_ORIGIN_MASK    0x00FFFFFFFFFFFFFFULL
#define RING_ENCODE_TS(ts, origin) ((ts) | ((uint64_t)(origin) << RING_ORIGIN_SHIFT))
#define RING_DECODE_TS(val)        ((val) & RING_ORIGIN_MASK)
#define RING_DECODE_ORIGIN(val)    ((msg_origin_t)((val) >> RING_ORIGIN_SHIFT))

/* Write a message into the SHM ring buffer (called from TCP/UDP thread for cross-transport) */
static void shm_write_entry(shm_topic_t *t, const broker_msg_t *msg) {
    size_t entry_size = sizeof(ring_entry_t) + msg->length;
    entry_size = (entry_size + 7) & ~7ULL; /* 8-byte align */

    pthread_mutex_lock(&t->write_lock);

    uint64_t idx = __atomic_load_n(&t->header->write_idx, __ATOMIC_ACQUIRE);
    char *ring_base = (char *)t->ring_memory + sizeof(ring_header_t);
    uint64_t ring_offset = idx & RING_MASK;

    /* Handle wraparound: if entry would span boundary, skip to start */
    if (ring_offset + entry_size > RING_SIZE) {
        /* Write a zero-length marker at current offset to signal skip */
        ring_entry_t *skip = (ring_entry_t *)(ring_base + ring_offset);
        skip->length = 0;
        idx += (RING_SIZE - ring_offset);
        ring_offset = 0;
    }

    ring_entry_t *entry = (ring_entry_t *)(ring_base + ring_offset);
    entry->length = msg->length;
    entry->timestamp = RING_ENCODE_TS(msg->timestamp_ns, msg->origin);
    memcpy(entry->data, msg->data, msg->length);

    __atomic_store_n(&t->header->write_idx, idx + entry_size, __ATOMIC_RELEASE);

    pthread_mutex_unlock(&t->write_lock);

    /* Signal eventfd for consumer wakeup */
    uint64_t val = 1;
    write(t->eventfd_notify, &val, sizeof(val));
}

/* Send memfd + eventfd to SHM client via SCM_RIGHTS */
static int shm_send_fds(int sock, int memfd, int efd) {
    struct msghdr msg = {0};
    struct iovec iov;
    char buf[1] = {'K'};
    char control[CMSG_SPACE(sizeof(int) * 2)];

    iov.iov_base = buf;
    iov.iov_len = 1;
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control;
    msg.msg_controllen = sizeof(control);

    struct cmsghdr *cmsg = CMSG_FIRSTHDR(&msg);
    cmsg->cmsg_level = SOL_SOCKET;
    cmsg->cmsg_type = SCM_RIGHTS;
    cmsg->cmsg_len = CMSG_LEN(sizeof(int) * 2);

    int *fds = (int *)CMSG_DATA(cmsg);
    fds[0] = memfd;
    fds[1] = efd;

    if (sendmsg(sock, &msg, 0) < 0) {
        perror("sendmsg SCM_RIGHTS");
        return -1;
    }
    return 0;
}

/* ---- TCP transport ---- */

static int create_tcp_listener(int port) {
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
    if (fd < 0) { perror("socket"); return -1; }

    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
#ifdef SO_REUSEPORT
    setsockopt(fd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt));
#endif

    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(port);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind"); close(fd); return -1;
    }
    if (listen(fd, BACKLOG) < 0) {
        perror("listen"); close(fd); return -1;
    }
    return fd;
}

static void tcp_accept(broker_state_t *s, int listener_fd, uint8_t is_consumer) {
    struct sockaddr_in client_addr;
    socklen_t addr_len = sizeof(client_addr);

    int client_fd = accept4(listener_fd, (struct sockaddr *)&client_addr,
                            &addr_len, SOCK_NONBLOCK);
    if (client_fd < 0) return;

    optimize_tcp_socket(client_fd);

    /* Find free slot (main thread only — no lock needed) */
    int idx = -1;
    for (int i = 0; i < MAX_TCP_CLIENTS; i++) {
        if (!s->tcp_clients[i].active) {
            s->tcp_clients[i].fd = client_fd;
            s->tcp_clients[i].active = 1;
            s->tcp_clients[i].is_consumer = is_consumer;
            idx = i;
            break;
        }
    }

    if (idx < 0) {
        close(client_fd);
        return;
    }

    /* Add to epoll (only producers generate events) */
    if (!is_consumer) {
        struct epoll_event ev;
        ev.events = EPOLLIN | EPOLLET;
        ev.data.u32 = (uint32_t)idx;
        if (epoll_ctl(s->tcp_epoll_fd, EPOLL_CTL_ADD, client_fd, &ev) < 0) {
            close(client_fd);
            s->tcp_clients[idx].active = 0;
            return;
        }
    }

    printf("[tcp] %s %d connected from %s:%d\n",
           is_consumer ? "consumer" : "producer", idx,
           inet_ntoa(client_addr.sin_addr), ntohs(client_addr.sin_port));
}

static void tcp_remove_client(broker_state_t *s, int idx) {
    if (s->tcp_clients[idx].active) {
        epoll_ctl(s->tcp_epoll_fd, EPOLL_CTL_DEL, s->tcp_clients[idx].fd, NULL);
        close(s->tcp_clients[idx].fd);
        s->tcp_clients[idx].active = 0;
    }
}

/* Broadcast to all TCP consumers.
 * IMPORTANT: Only called from the main (tcp_udp) thread — no locking needed. */
static void tcp_broadcast(broker_state_t *s, const broker_msg_t *msg) {
    uint32_t net_length = htonl(msg->length);

    /* Pre-build complete frame */
    static char send_buf[sizeof(uint32_t) + MAX_MESSAGE_SIZE];
    memcpy(send_buf, &net_length, sizeof(net_length));
    memcpy(send_buf + sizeof(net_length), msg->data, msg->length);
    size_t total_len = sizeof(net_length) + msg->length;

    for (int i = 0; i < MAX_TCP_CLIENTS; i++) {
        if (s->tcp_clients[i].active && s->tcp_clients[i].is_consumer) {
            if (write_exact(s->tcp_clients[i].fd, send_buf, total_len) < 0) {
                epoll_ctl(s->tcp_epoll_fd, EPOLL_CTL_DEL, s->tcp_clients[i].fd, NULL);
                close(s->tcp_clients[i].fd);
                s->tcp_clients[i].active = 0;
                printf("[tcp] consumer %d disconnected (write failed)\n", i);
            }
        }
    }
}

/* Handle data from a TCP producer */
static void tcp_handle_producer(broker_state_t *s, int idx) {
    uint32_t net_length;
    int result = read_exact(s->tcp_clients[idx].fd, &net_length, sizeof(net_length));
    if (result <= 0) {
        tcp_remove_client(s, idx);
        return;
    }

    uint32_t length = ntohl(net_length);
    if (length == 0 || length > MAX_MESSAGE_SIZE) {
        tcp_remove_client(s, idx);
        return;
    }

    broker_msg_t msg;
    msg.length = length;
    msg.timestamp_ns = get_time_ns();
    msg.origin = ORIGIN_TCP;

    result = read_exact(s->tcp_clients[idx].fd, msg.data, length);
    if (result <= 0) {
        tcp_remove_client(s, idx);
        return;
    }

    s->msg_sequence++;

    /* Persist + fan out */
    //wal_append(&s->wal, &msg);
    //log_message(&s->log, &msg);
    tcp_broadcast(s, &msg);

    /* Only touch SHM ring if there are SHM consumers (avoid mutex when unnecessary) */
    if (__atomic_load_n(&s->topic.header->write_idx, __ATOMIC_RELAXED) > 0 ||
        s->shm_clients[0].active) {
        shm_write_entry(&s->topic, &msg);
    }

    /* Only touch UDP if there are targets */
    if (s->udp_targets[0].active) {
        pthread_mutex_lock(&s->udp_targets_lock);
        for (int i = 0; i < MAX_UDP_TARGETS; i++) {
            if (s->udp_targets[i].active) {
                sendto(s->udp_fd, msg.data, msg.length, 0,
                       (struct sockaddr *)&s->udp_targets[i].addr,
                       sizeof(s->udp_targets[i].addr));
            }
        }
        pthread_mutex_unlock(&s->udp_targets_lock);
    }
}

/* ---- UDP transport ---- */

static int create_udp_socket(int port) {
    int fd = socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK, 0);
    if (fd < 0) { perror("socket udp"); return -1; }

    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(port);

    if (bind(fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind udp"); close(fd); return -1;
    }
    return fd;
}

static void udp_register_target(broker_state_t *s, const struct sockaddr_in *addr) {
    pthread_mutex_lock(&s->udp_targets_lock);

    /* Check if already registered */
    for (int i = 0; i < MAX_UDP_TARGETS; i++) {
        if (s->udp_targets[i].active &&
            s->udp_targets[i].addr.sin_addr.s_addr == addr->sin_addr.s_addr &&
            s->udp_targets[i].addr.sin_port == addr->sin_port) {
            pthread_mutex_unlock(&s->udp_targets_lock);
            return;
        }
    }

    /* Find free slot */
    for (int i = 0; i < MAX_UDP_TARGETS; i++) {
        if (!s->udp_targets[i].active) {
            s->udp_targets[i].addr = *addr;
            s->udp_targets[i].active = 1;
            printf("[udp] consumer registered: %s:%d\n",
                   inet_ntoa(addr->sin_addr), ntohs(addr->sin_port));
            pthread_mutex_unlock(&s->udp_targets_lock);
            return;
        }
    }

    pthread_mutex_unlock(&s->udp_targets_lock);
    fprintf(stderr, "[udp] max targets reached\n");
}

static void udp_unregister_target(broker_state_t *s, const struct sockaddr_in *addr) {
    pthread_mutex_lock(&s->udp_targets_lock);
    for (int i = 0; i < MAX_UDP_TARGETS; i++) {
        if (s->udp_targets[i].active &&
            s->udp_targets[i].addr.sin_addr.s_addr == addr->sin_addr.s_addr &&
            s->udp_targets[i].addr.sin_port == addr->sin_port) {
            s->udp_targets[i].active = 0;
            printf("[udp] consumer unregistered: %s:%d\n",
                   inet_ntoa(addr->sin_addr), ntohs(addr->sin_port));
            break;
        }
    }
    pthread_mutex_unlock(&s->udp_targets_lock);
}

static void udp_broadcast(broker_state_t *s, const broker_msg_t *msg,
                           const struct sockaddr_in *skip_addr) {
    pthread_mutex_lock(&s->udp_targets_lock);
    for (int i = 0; i < MAX_UDP_TARGETS; i++) {
        if (!s->udp_targets[i].active) continue;

        /* Skip the sender to avoid echo */
        if (skip_addr &&
            s->udp_targets[i].addr.sin_addr.s_addr == skip_addr->sin_addr.s_addr &&
            s->udp_targets[i].addr.sin_port == skip_addr->sin_port)
            continue;

        ssize_t sent = sendto(s->udp_fd, msg->data, msg->length, 0,
                              (struct sockaddr *)&s->udp_targets[i].addr,
                              sizeof(s->udp_targets[i].addr));
        if (sent < 0 && errno != EAGAIN) {
            /* Mark target as dead after sendto failure */
            s->udp_targets[i].active = 0;
        }
    }
    pthread_mutex_unlock(&s->udp_targets_lock);
}

static void udp_handle_recv(broker_state_t *s) {
    char buf[MAX_MESSAGE_SIZE];
    struct sockaddr_in sender_addr;
    socklen_t addr_len = sizeof(sender_addr);

    ssize_t n = recvfrom(s->udp_fd, buf, sizeof(buf), 0,
                         (struct sockaddr *)&sender_addr, &addr_len);
    if (n <= 0) return;

    /* Check for SUBSCRIBE / UNSUBSCRIBE commands */
    if (n >= 9 && memcmp(buf, "SUBSCRIBE", 9) == 0) {
        udp_register_target(s, &sender_addr);
        return;
    }
    if (n >= 11 && memcmp(buf, "UNSUBSCRIBE", 11) == 0) {
        udp_unregister_target(s, &sender_addr);
        return;
    }

    /* Treat as produced message */
    broker_msg_t msg;
    msg.length = (uint32_t)n;
    msg.timestamp_ns = get_time_ns();
    msg.origin = ORIGIN_UDP;
    memcpy(msg.data, buf, n);

    s->msg_sequence++;

    /* Persist first, then fan out */
    wal_append(&s->wal, &msg);
    log_message(&s->log, &msg);
    tcp_broadcast(s, &msg);
    shm_write_entry(&s->topic, &msg);
    udp_broadcast(s, &msg, &sender_addr);
}

/* ---- TCP/UDP I/O thread ---- */

static void *tcp_udp_loop(void *arg) {
    broker_state_t *s = (broker_state_t *)arg;
    struct epoll_event events[EPOLL_EVENTS];

    while (s->running) {
        int nfds = epoll_wait(s->tcp_epoll_fd, events, EPOLL_EVENTS, 100);
        if (nfds < 0) {
            if (errno == EINTR) continue;
            perror("epoll_wait tcp_udp");
            break;
        }

        for (int i = 0; i < nfds; i++) {
            uint32_t data = events[i].data.u32;

            if (data == EPOLL_TCP_PRODUCER) {
                tcp_accept(s, s->tcp_producer_listener, 0);
            } else if (data == EPOLL_TCP_CONSUMER) {
                tcp_accept(s, s->tcp_consumer_listener, 1);
            } else if (data == EPOLL_UDP) {
                udp_handle_recv(s);
            } else {
                /* TCP producer data */
                int idx = (int)data;
                if (s->tcp_clients[idx].active && !s->tcp_clients[idx].is_consumer) {
                    tcp_handle_producer(s, idx);
                }
            }
        }

        /* Drain bridge pipe: relay SHM-originated messages to TCP + UDP */
        uint64_t tail = __atomic_load_n(&s->bridge_pipe_tail, __ATOMIC_RELAXED);
        uint64_t head = __atomic_load_n(&s->bridge_pipe_head, __ATOMIC_ACQUIRE);
        while (tail < head) {
            broker_msg_t *msg = &s->bridge_pipe[tail & BRIDGE_PIPE_MASK];
            tcp_broadcast(s, msg);
            udp_broadcast(s, msg, NULL);
            tail++;
        }
        if (tail != __atomic_load_n(&s->bridge_pipe_tail, __ATOMIC_RELAXED))
            __atomic_store_n(&s->bridge_pipe_tail, tail, __ATOMIC_RELEASE);
    }

    return NULL;
}

/* ---- SHM control thread ---- */

static void shm_accept_client(broker_state_t *s) {
    int client_fd = accept4(s->shm_listen_fd, NULL, NULL, SOCK_NONBLOCK | SOCK_CLOEXEC);
    if (client_fd < 0) return;

    pthread_mutex_lock(&s->shm_clients_lock);
    int idx = -1;
    for (int i = 0; i < MAX_SHM_CLIENTS; i++) {
        if (!s->shm_clients[i].active) {
            s->shm_clients[i].fd = client_fd;
            s->shm_clients[i].active = 1;
            s->shm_clients[i].role = SHM_ROLE_NONE;
            idx = i;
            break;
        }
    }
    pthread_mutex_unlock(&s->shm_clients_lock);

    if (idx < 0) {
        close(client_fd);
        return;
    }

    struct epoll_event ev;
    ev.events = EPOLLIN | EPOLLET;
    ev.data.u32 = (uint32_t)idx;

    if (epoll_ctl(s->shm_epoll_fd, EPOLL_CTL_ADD, client_fd, &ev) < 0) {
        pthread_mutex_lock(&s->shm_clients_lock);
        s->shm_clients[idx].active = 0;
        pthread_mutex_unlock(&s->shm_clients_lock);
        close(client_fd);
        return;
    }

    printf("[shm] client %d connected\n", idx);
}

static void shm_handle_client(broker_state_t *s, int idx) {
    cmd_msg_t cmd;
    int client_fd = s->shm_clients[idx].fd;

    ssize_t n = recv(client_fd, &cmd, sizeof(cmd), 0);
    if (n <= 0) {
        pthread_mutex_lock(&s->shm_clients_lock);
        if (s->shm_clients[idx].active) {
            epoll_ctl(s->shm_epoll_fd, EPOLL_CTL_DEL, client_fd, NULL);
            close(client_fd);
            s->shm_clients[idx].active = 0;
            printf("[shm] client %d disconnected\n", idx);
        }
        pthread_mutex_unlock(&s->shm_clients_lock);
        return;
    }

    if (n != sizeof(cmd)) return;

    switch (cmd.cmd) {
    case CMD_SUBSCRIBE:
        printf("[shm] client %d: SUBSCRIBE\n", idx);
        if (shm_send_fds(client_fd, s->topic.memfd, s->topic.eventfd_notify) == 0) {
            uint64_t size = s->topic.total_size;
            send(client_fd, &size, sizeof(size), 0);
            s->shm_clients[idx].role = SHM_ROLE_CONSUMER;
        }
        break;

    case CMD_PUBLISH:
        printf("[shm] client %d: PUBLISH\n", idx);
        if (shm_send_fds(client_fd, s->topic.memfd, s->topic.eventfd_notify) == 0) {
            uint64_t size = s->topic.total_size;
            send(client_fd, &size, sizeof(size), 0);
            s->shm_clients[idx].role = SHM_ROLE_PRODUCER;
        }
        break;

    case CMD_SHUTDOWN:
        printf("[shm] client %d: SHUTDOWN\n", idx);
        s->running = 0;
        break;

    default:
        fprintf(stderr, "[shm] unknown command %d from client %d\n", cmd.cmd, idx);
        break;
    }
}

static void *shm_control_loop(void *arg) {
    broker_state_t *s = (broker_state_t *)arg;
    struct epoll_event events[32];

    while (s->running) {
        int nfds = epoll_wait(s->shm_epoll_fd, events, 32, 100);
        if (nfds < 0) {
            if (errno == EINTR) continue;
            perror("epoll_wait shm");
            break;
        }

        for (int i = 0; i < nfds; i++) {
            uint32_t data = events[i].data.u32;
            if (data == EPOLL_SHM_LISTEN) {
                shm_accept_client(s);
            } else {
                shm_handle_client(s, (int)data);
            }
        }
    }

    return NULL;
}

/* ---- SHM bridge thread ---- */

static void *shm_bridge_loop(void *arg) {
    broker_state_t *s = (broker_state_t *)arg;
    char *ring_base = (char *)s->topic.ring_memory + sizeof(ring_header_t);

    while (s->running) {
        uint64_t write_idx = __atomic_load_n(&s->topic.header->write_idx, __ATOMIC_ACQUIRE);

        if (write_idx > s->shm_bridge_cursor) {
            /* New data in ring buffer from SHM producers */
            uint64_t ring_offset = s->shm_bridge_cursor & RING_MASK;

            ring_entry_t *entry = (ring_entry_t *)(ring_base + ring_offset);

            /* Check for wraparound skip marker */
            if (entry->length == 0) {
                s->shm_bridge_cursor += (RING_SIZE - ring_offset);
                continue;
            }

            /* Build internal message, decode origin tag */
            broker_msg_t msg;
            msg.length = entry->length;
            msg.timestamp_ns = RING_DECODE_TS(entry->timestamp);
            msg.origin = RING_DECODE_ORIGIN(entry->timestamp);

            if (msg.length > 0 && msg.length <= MAX_MESSAGE_SIZE) {
                memcpy(msg.data, entry->data, msg.length);

                /* Only bridge to transports that didn't originate this message.
                 * SHM consumers already read directly from the ring buffer.
                 * TCP/UDP-originated messages were already broadcast to their
                 * own transport by the tcp_udp_loop, so skip those. */
                if (msg.origin == ORIGIN_SHM) {
                    /* SHM-originated: persist + enqueue for TCP/UDP thread */
                    s->msg_sequence++;
                    wal_append(&s->wal, &msg);
                    log_message(&s->log, &msg);

                    /* Enqueue to bridge pipe (SPSC: bridge writes, tcp_udp reads) */
                    uint64_t head = __atomic_load_n(&s->bridge_pipe_head, __ATOMIC_RELAXED);
                    uint64_t tail = __atomic_load_n(&s->bridge_pipe_tail, __ATOMIC_ACQUIRE);
                    if (head - tail < BRIDGE_PIPE_SIZE) {
                        s->bridge_pipe[head & BRIDGE_PIPE_MASK] = msg;
                        __atomic_store_n(&s->bridge_pipe_head, head + 1, __ATOMIC_RELEASE);
                    }
                }
                /* TCP/UDP-originated messages were already logged and broadcast
                 * by the tcp_udp_loop — the bridge just skips them. */
            }

            /* Advance cursor past this entry (8-byte aligned) */
            size_t entry_size = sizeof(ring_entry_t) + entry->length;
            entry_size = (entry_size + 7) & ~7ULL;
            s->shm_bridge_cursor += entry_size;

        } else {
            /* No new data — spin then fallback to eventfd */
            int spun = 0;
            while (spun < BRIDGE_SPIN_COUNT && s->running) {
                write_idx = __atomic_load_n(&s->topic.header->write_idx, __ATOMIC_ACQUIRE);
                if (write_idx > s->shm_bridge_cursor) break;
                spun++;
                __builtin_ia32_pause();
            }

            if (write_idx <= s->shm_bridge_cursor) {
                /* Fallback: wait on eventfd with timeout */
                struct pollfd pfd = { .fd = s->topic.eventfd_notify, .events = POLLIN };
                poll(&pfd, 1, 10); /* 10ms timeout */
                if (pfd.revents & POLLIN) {
                    uint64_t val;
                    read(s->topic.eventfd_notify, &val, sizeof(val));
                }
            }
        }
    }

    return NULL;
}

/* ---- Main ---- */

int main(int argc, char *argv[]) {
    /* Check for replay mode */
    if (argc > 1 && strcmp(argv[1], "replay") == 0) {
        if (argc > 2 && strcmp(argv[2], "--text") == 0)
            replay_log(LOG_FILE);
        else
            wal_replay(WAL_DIR);
        return 0;
    }

    printf("Broker Unified Starting...\n");
    printf("==========================\n");

    /* Initialize state */
    memset(&state, 0, sizeof(state));
    state.running = 1;
    pthread_mutex_init(&state.tcp_clients_lock, NULL);
    pthread_mutex_init(&state.udp_targets_lock, NULL);
    pthread_mutex_init(&state.shm_clients_lock, NULL);
    state.bridge_pipe = calloc(BRIDGE_PIPE_SIZE, sizeof(broker_msg_t));

    /* 1. SHM topic */
    if (init_shm_topic(&state.topic) < 0) return 1;

    /* 2. Log */
    if (init_log(&state.log, LOG_FILE) < 0) return 1;
    printf("  Log: %s\n", LOG_FILE);

    /* 2.5 WAL */
    if (wal_init(&state.wal, WAL_DIR) < 0) return 1;
    state.msg_sequence = state.wal.next_sequence;
    printf("  WAL: %s/ (sequence=%lu)\n", WAL_DIR, state.wal.next_sequence);

    /* 3. TCP listeners */
    state.tcp_producer_listener = create_tcp_listener(TCP_PRODUCER_PORT);
    if (state.tcp_producer_listener < 0) return 1;

    state.tcp_consumer_listener = create_tcp_listener(TCP_CONSUMER_PORT);
    if (state.tcp_consumer_listener < 0) return 1;

    printf("  TCP: producer=%d, consumer=%d\n", TCP_PRODUCER_PORT, TCP_CONSUMER_PORT);

    /* 4. UDP socket */
    state.udp_fd = create_udp_socket(UDP_PORT);
    if (state.udp_fd < 0) return 1;
    printf("  UDP: %d\n", UDP_PORT);

    /* 5. SHM listener (Unix domain socket) */
    state.shm_listen_fd = socket(AF_UNIX, SOCK_SEQPACKET | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (state.shm_listen_fd < 0) { perror("socket unix"); return 1; }

    unlink(SHM_SOCKET_PATH);
    struct sockaddr_un un_addr = {0};
    un_addr.sun_family = AF_UNIX;
    strncpy(un_addr.sun_path, SHM_SOCKET_PATH, sizeof(un_addr.sun_path) - 1);

    if (bind(state.shm_listen_fd, (struct sockaddr *)&un_addr, sizeof(un_addr)) < 0) {
        perror("bind unix"); return 1;
    }
    if (listen(state.shm_listen_fd, BACKLOG) < 0) {
        perror("listen unix"); return 1;
    }
    printf("  SHM: %s\n", SHM_SOCKET_PATH);

    /* 6. Create epoll instances */

    /* TCP/UDP epoll */
    state.tcp_epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    if (state.tcp_epoll_fd < 0) { perror("epoll_create1"); return 1; }

    struct epoll_event ev;

    ev.events = EPOLLIN;
    ev.data.u32 = EPOLL_TCP_PRODUCER;
    epoll_ctl(state.tcp_epoll_fd, EPOLL_CTL_ADD, state.tcp_producer_listener, &ev);

    ev.events = EPOLLIN;
    ev.data.u32 = EPOLL_TCP_CONSUMER;
    epoll_ctl(state.tcp_epoll_fd, EPOLL_CTL_ADD, state.tcp_consumer_listener, &ev);

    ev.events = EPOLLIN;
    ev.data.u32 = EPOLL_UDP;
    epoll_ctl(state.tcp_epoll_fd, EPOLL_CTL_ADD, state.udp_fd, &ev);

    /* SHM epoll */
    state.shm_epoll_fd = epoll_create1(EPOLL_CLOEXEC);
    if (state.shm_epoll_fd < 0) { perror("epoll_create1 shm"); return 1; }

    ev.events = EPOLLIN;
    ev.data.u32 = EPOLL_SHM_LISTEN;
    epoll_ctl(state.shm_epoll_fd, EPOLL_CTL_ADD, state.shm_listen_fd, &ev);

    /* 7. Signal handling */
    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);
    signal(SIGPIPE, SIG_IGN);

    /* 8. Spawn SHM threads (TCP/UDP runs on main thread) */
    pthread_t shm_ctrl_tid, shm_bridge_tid;

    if (pthread_create(&shm_ctrl_tid, NULL, shm_control_loop, &state) != 0) {
        perror("pthread_create shm_ctrl"); return 1;
    }
    if (pthread_create(&shm_bridge_tid, NULL, shm_bridge_loop, &state) != 0) {
        perror("pthread_create shm_bridge"); return 1;
    }

    printf("\nBroker Unified running. Press Ctrl+C to stop.\n\n");

    /* 9. Run TCP/UDP loop on main thread (same as broker-fast for best latency) */
    tcp_udp_loop(&state);

    /* 10. Join SHM threads */
    pthread_join(shm_ctrl_tid, NULL);
    pthread_join(shm_bridge_tid, NULL);

    /* 11. Cleanup */

    /* TCP clients */
    for (int i = 0; i < MAX_TCP_CLIENTS; i++) {
        if (state.tcp_clients[i].active)
            close(state.tcp_clients[i].fd);
    }
    close(state.tcp_producer_listener);
    close(state.tcp_consumer_listener);
    close(state.tcp_epoll_fd);

    /* UDP */
    close(state.udp_fd);

    /* SHM clients */
    for (int i = 0; i < MAX_SHM_CLIENTS; i++) {
        if (state.shm_clients[i].active)
            close(state.shm_clients[i].fd);
    }
    close(state.shm_listen_fd);
    close(state.shm_epoll_fd);
    unlink(SHM_SOCKET_PATH);

    /* SHM topic */
    if (state.topic.ring_memory)
        munmap(state.topic.ring_memory, state.topic.total_size);
    if (state.topic.memfd >= 0)
        close(state.topic.memfd);
    if (state.topic.eventfd_notify >= 0)
        close(state.topic.eventfd_notify);

    /* Log */
    if (state.log.fp)
        fclose(state.log.fp);

    /* Bridge pipe */
    free(state.bridge_pipe);

    /* WAL */
    wal_shutdown(&state.wal);

    /* Mutexes */
    pthread_mutex_destroy(&state.tcp_clients_lock);
    pthread_mutex_destroy(&state.udp_targets_lock);
    pthread_mutex_destroy(&state.shm_clients_lock);
    pthread_mutex_destroy(&state.topic.write_lock);
    pthread_mutex_destroy(&state.log.lock);

    printf("Broker Unified stopped. Messages: %lu\n", state.msg_sequence);
    return 0;
}
