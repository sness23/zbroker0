# CLAUDE.md

## Overview

**zbroker0** is a multi-transport message broker in C. Single process, three transports (TCP, UDP, shared memory), cross-transport fan-out, and a durable WAL.

## Commands

```bash
make                    # build everything
make clean              # remove binaries
./test-unified.sh       # run integration tests
./broker-unified        # start the broker
./broker-unified replay # replay WAL entries
```

## Ports

| Port | Service |
|------|---------|
| 11001 | TCP producer input |
| 11002 | TCP consumer output |
| 11003 | UDP producer/consumer |
| `/tmp/broker-ultra.sock` | SHM handshake (Unix socket) |

## Key Patterns

- All source is in single-file C programs (no shared headers)
- WAL uses mmap'd segments with lock-free CAS for writes
- SHM transport uses memfd + eventfd passed via SCM_RIGHTS
- Build requires Linux (epoll, memfd_create, eventfd)
