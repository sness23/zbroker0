CC = gcc
CFLAGS = -Wall -Wextra -O3 -march=native -std=c11
CFLAGS_UNIFIED = -Wall -Wextra -O3 -march=native -std=gnu11 -flto
LDFLAGS = -lpthread

UNAME_S := $(shell uname -s)
ifeq ($(UNAME_S),Linux)
    LDFLAGS += -lrt
endif

TARGETS = broker-unified producer-tcp consumer-tcp producer-udp consumer-udp producer-ultra consumer-ultra

.PHONY: all clean

all: $(TARGETS)

broker-unified: broker-unified.c
	$(CC) $(CFLAGS_UNIFIED) -o $@ $< $(LDFLAGS)

producer-tcp: producer-tcp.c
	$(CC) $(CFLAGS) -o $@ $< $(LDFLAGS)

consumer-tcp: consumer-tcp.c
	$(CC) $(CFLAGS) -o $@ $< $(LDFLAGS) -lm

producer-udp: producer-udp.c
	$(CC) $(CFLAGS) -o $@ $< $(LDFLAGS)

consumer-udp: consumer-udp.c
	$(CC) $(CFLAGS) -o $@ $< $(LDFLAGS) -lm

producer-ultra: producer-ultra.c
	$(CC) $(CFLAGS_UNIFIED) -o $@ $< $(LDFLAGS)

consumer-ultra: consumer-ultra.c
	$(CC) $(CFLAGS_UNIFIED) -o $@ $< $(LDFLAGS) -lm

clean:
	rm -f $(TARGETS)
