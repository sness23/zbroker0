/*
 * UDP Producer Client
 * Sends messages to broker-unified via UDP datagrams
 *
 * Usage: ./producer-udp [count] [interval_ms]
 */

#define _GNU_SOURCE

#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <unistd.h>
#include <time.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>

#define BROKER_HOST "127.0.0.1"
#define BROKER_PORT 11003
#define MAX_MESSAGE_SIZE 8192

static uint64_t get_timestamp_micros(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000 + (uint64_t)ts.tv_nsec / 1000;
}

int main(int argc, char *argv[]) {
    int message_count = 10;
    int interval_ms = 100;

    if (argc > 1) message_count = atoi(argv[1]);
    if (argc > 2) interval_ms = atoi(argv[2]);

    printf("UDP Producer: %d messages, %dms interval\n", message_count, interval_ms);

    int sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (sock < 0) { perror("socket"); return 1; }

    struct sockaddr_in broker_addr = {0};
    broker_addr.sin_family = AF_INET;
    broker_addr.sin_port = htons(BROKER_PORT);
    inet_pton(AF_INET, BROKER_HOST, &broker_addr.sin_addr);

    for (int i = 0; i < message_count; i++) {
        uint64_t timestamp = get_timestamp_micros();
        char message[MAX_MESSAGE_SIZE];

        time_t now = time(NULL);
        struct tm *tm = gmtime(&now);
        char timestr[64];
        strftime(timestr, sizeof(timestr), "%Y-%m-%dT%H:%M:%SZ", tm);

        int len = snprintf(message, sizeof(message),
                           "{\"id\":%d,\"timestamp\":%lu,\"data\":\"UDP message %d sent at %s\"}",
                           i + 1, timestamp, i + 1, timestr);

        ssize_t sent = sendto(sock, message, len, 0,
                              (struct sockaddr *)&broker_addr, sizeof(broker_addr));
        if (sent < 0) {
            perror("sendto");
            break;
        }

        printf("[%d/%d] Sent %d bytes at %lu μs\n", i + 1, message_count, len, timestamp);

        if (i < message_count - 1 && interval_ms > 0)
            usleep(interval_ms * 1000);
    }

    printf("\nAll messages sent!\n");
    close(sock);
    return 0;
}
