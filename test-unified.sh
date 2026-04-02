#!/bin/bash
set -e
cd "$(dirname "$0")"

RESULTS="/tmp/unified-test"
rm -rf "$RESULTS"
mkdir -p "$RESULTS"

cleanup() {
    kill $BROKER_PID $TCP_PID $UDP_PID $SHM_PID 2>/dev/null || true
    wait 2>/dev/null || true
    rm -f broker-unified.log /tmp/broker-unified.sock
}
trap cleanup EXIT

rm -f broker-unified.log /tmp/broker-unified.sock

echo "Starting broker-unified..."
./broker-unified > "$RESULTS/broker.txt" 2>&1 &
BROKER_PID=$!
sleep 1

echo ""
echo "========================================="
echo "  TEST 1: TCP (5 messages)"
echo "========================================="
./consumer-tcp > "$RESULTS/tcp-consumer.txt" 2>&1 &
TCP_PID=$!
sleep 0.5

./producer-tcp 5 50 > "$RESULTS/tcp-producer.txt" 2>&1
sleep 1

kill -INT $TCP_PID 2>/dev/null || true
wait $TCP_PID 2>/dev/null || true

grep -E "Total messages|Average latency|Median" "$RESULTS/tcp-consumer.txt" || echo "No TCP stats"

echo ""
echo "========================================="
echo "  TEST 2: UDP (5 messages)"
echo "========================================="
./consumer-udp > "$RESULTS/udp-consumer.txt" 2>&1 &
UDP_PID=$!
sleep 0.5

./producer-udp 5 50 > "$RESULTS/udp-producer.txt" 2>&1
sleep 1

kill -INT $UDP_PID 2>/dev/null || true
wait $UDP_PID 2>/dev/null || true

grep -E "Total messages|Total bytes" "$RESULTS/udp-consumer.txt" || echo "No UDP stats"

echo ""
echo "========================================="
echo "  TEST 3: SHM (5 messages)"
echo "========================================="
./consumer-ultra 5 > "$RESULTS/shm-consumer.txt" 2>&1 &
SHM_PID=$!
sleep 0.5

./producer-ultra 5 1000 > "$RESULTS/shm-producer.txt" 2>&1
sleep 2

kill -INT $SHM_PID 2>/dev/null || true
wait $SHM_PID 2>/dev/null || true

grep -E "Messages:|Avg:|p50:" "$RESULTS/shm-consumer.txt" || echo "No SHM stats"

echo ""
echo "========================================="
echo "  TEST 4: Cross-transport (TCP producer → UDP consumer)"
echo "========================================="
./consumer-udp > "$RESULTS/cross-udp.txt" 2>&1 &
UDP_PID=$!
sleep 0.5

./producer-tcp 3 100 > "$RESULTS/cross-tcp.txt" 2>&1
sleep 1

kill -INT $UDP_PID 2>/dev/null || true
wait $UDP_PID 2>/dev/null || true

grep -E "Total messages" "$RESULTS/cross-udp.txt" || echo "No cross-transport stats"

echo ""
echo "========================================="
echo "  LOG CHECK"
echo "========================================="
if [ -f broker-unified.log ]; then
    echo "Log entries: $(wc -l < broker-unified.log)"
    echo "First 3 entries:"
    head -3 broker-unified.log
else
    echo "No log file created"
fi

echo ""
echo "========================================="
echo "  REPLAY TEST"
echo "========================================="
./broker-unified replay 2>&1 | head -10

echo ""
echo "All tests complete. Raw output in $RESULTS/"

# Kill broker
kill $BROKER_PID 2>/dev/null || true
wait $BROKER_PID 2>/dev/null || true
