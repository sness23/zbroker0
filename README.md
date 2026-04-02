# zbroker0

A high-performance, multi-transport message broker written in C. A single broker process handles TCP, UDP, and shared-memory (SHM) transports with cross-transport fan-out — any producer's message reaches all consumers regardless of which transport they use.

## Architecture

```
Producers                    Broker                         Consumers
─────────                    ──────                         ─────────
producer-tcp  ──TCP:11001──►                              ──TCP:11002──► consumer-tcp
producer-udp  ──UDP:11003──►  broker-unified              ──UDP:11003──► consumer-udp
producer-ultra ──SHM/Unix──►  (single process)            ──SHM/Unix──► consumer-ultra
                                   │
                                   ▼
                              WAL (wal/)
                              append-only log
```

### Transports

| Transport | Producer Port | Consumer Port | Framing | Latency |
|-----------|--------------|---------------|---------|---------|
| TCP | 11001 | 11002 | 4-byte length prefix | ~200 us |
| UDP | 11003 | 11003 | Raw datagrams, `SUBSCRIBE\n` to register | ~200 us |
| SHM | Unix socket `/tmp/broker-ultra.sock` | Same | memfd ring buffer + eventfd | ~7-10 us |

### Threading Model

| Thread | Role |
|--------|------|
| `main` | Startup, signal handling (SIGINT/SIGTERM via `sigwait`), shutdown |
| `tcp_udp_loop` | epoll over TCP listeners, TCP producers, and UDP socket |
| `shm_control` | epoll over Unix domain socket for SHM client handshake (SCM_RIGHTS) |
| `shm_bridge` | Busy-polls SHM ring buffer `write_idx`, relays SHM messages to TCP/UDP consumers |

### Write-Ahead Log (WAL)

All messages are durably written to a WAL in the `wal/` directory before fan-out:

- **Segments**: 64 MB mmap'd files (`segment-XXXXXXXXXXXX.wal`)
- **Entries**: Magic-tagged, CRC32-checksummed, 8-byte aligned
- **Writes**: Lock-free CAS to reserve space; mutex only on segment rotation
- **Consumer offsets**: Tracked in `wal/offsets.dat` (mmap'd, per-consumer named cursors)
- **Recovery**: On restart, scans the last segment to find the valid write position and resumes

## Building

```bash
make
```

Requires Linux (uses epoll, eventfd, memfd_create, SCM_RIGHTS). GCC with `-O3 -march=native -flto`.

## Running

Start the broker:

```bash
./broker-unified
```

Output:
```
Broker Unified Starting...
==========================
  Log: broker-unified.log
  WAL: wal/ (sequence=0)
  TCP: producer=11001, consumer=11002
  UDP: 11003
  SHM: /tmp/broker-ultra.sock
  Threads started. Ctrl+C to stop.
```

Then connect producers and consumers in separate terminals:

```bash
# TCP
./producer-tcp [count] [interval_ms]     # default: 100 messages, 100ms apart
./consumer-tcp

# UDP
./producer-udp [count] [interval_ms]
./consumer-udp

# SHM (ultra-low-latency)
./producer-ultra [count] [interval_us]   # interval in microseconds
./consumer-ultra [count]                 # count = messages to receive
```

Cross-transport works automatically. For example, `producer-tcp` messages are delivered to `consumer-udp` and `consumer-ultra` simultaneously.

## Replay

Replay all WAL entries:

```bash
./broker-unified replay
```

Output:
```
Replaying WAL: wal (1 segment)
=====================================
[seq=0] TCP | 82 bytes | crc=OK | {"id":1,"timestamp":...,"data":"Message 1 ..."}
[seq=1] UDP | 84 bytes | crc=OK | {"id":1,"timestamp":...,"data":"UDP message 1 ..."}
```

Replay the text log (older format):

```bash
./broker-unified replay --text
```

## Testing

Run the full test suite:

```bash
./test-unified.sh
```

This exercises:
1. TCP producer/consumer (5 messages)
2. UDP producer/consumer (5 messages)
3. SHM producer/consumer (5 messages)
4. Cross-transport: TCP producer to UDP consumer (3 messages)
5. WAL log verification and replay

## Files

| File | Description |
|------|-------------|
| `broker-unified.c` | Unified broker — all transports, WAL, fan-out, replay |
| `producer-tcp.c` | TCP producer with microsecond timestamps |
| `consumer-tcp.c` | TCP consumer with latency statistics |
| `producer-udp.c` | UDP producer |
| `consumer-udp.c` | UDP consumer (sends SUBSCRIBE, then receives) |
| `producer-ultra.c` | SHM producer — zero-copy writes to ring buffer |
| `consumer-ultra.c` | SHM consumer — busy-poll with eventfd fallback, nanosecond latency |
| `test-unified.sh` | Integration test script |
| `Makefile` | Build all targets |

## Wire Protocols

### TCP

Producers connect to port 11001, consumers to port 11002. Messages use a 4-byte little-endian length prefix followed by the payload:

```
[4 bytes: uint32_t length][length bytes: payload]
```

### UDP

Single port 11003. Consumers send `SUBSCRIBE\n` to register their address. Messages are raw datagrams (no framing needed since UDP preserves boundaries).

### SHM

Clients connect to `/tmp/broker-ultra.sock` (Unix `SOCK_SEQPACKET`). The broker sends the memfd and eventfd file descriptors via `SCM_RIGHTS`. The shared ring buffer is a 16 MB region with a cache-aligned `write_idx` header:

```
[ring_header_t: 64 bytes (write_idx + padding)]
[ring_entry_t: 4-byte length + 8-byte timestamp + data]...
```

Producers write entries and bump `write_idx` atomically. Consumers busy-poll `write_idx` or wait on eventfd.

## Ports Summary

| Port | Protocol | Role |
|------|----------|------|
| 11001 | TCP | Producer input |
| 11002 | TCP | Consumer output |
| 11003 | UDP | Producer input + consumer output |
| `/tmp/broker-ultra.sock` | Unix | SHM handshake |
