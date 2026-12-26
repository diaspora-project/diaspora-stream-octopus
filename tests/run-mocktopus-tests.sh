#!/usr/bin/env bash

HERE=$(dirname "$0")
MOCKTOPUS="${HERE}/../build/tests/mocktopus"
if [ -n "$MOCKTOPUS_BIN" ]; then
    MOCKTOPUS="$MOCKTOPUS_BIN"
fi

PASS=0
FAIL=0
TESTS=0

pass() {
    PASS=$((PASS + 1))
    TESTS=$((TESTS + 1))
    echo "  PASS: $1"
}

fail() {
    FAIL=$((FAIL + 1))
    TESTS=$((TESTS + 1))
    echo "  FAIL: $1"
    echo "        $2"
}

assert_topic_listed() {
    local test_name="$1"
    local body="$2"
    local topic="$3"
    local found
    found=$(echo "$body" | python3 -c "
import sys, json
print('$topic' in [t['name'] for t in json.load(sys.stdin)['topics']])
" 2>/dev/null)
    if [ "$found" = "True" ]; then
        pass "$test_name"
    else
        fail "$test_name" "'$topic' not listed, body=$body"
    fi
}

assert_topic_not_listed() {
    local test_name="$1"
    local body="$2"
    local topic="$3"
    local found
    found=$(echo "$body" | python3 -c "
import sys, json
print('$topic' in [t['name'] for t in json.load(sys.stdin)['topics']])
" 2>/dev/null)
    if [ "$found" = "False" ]; then
        pass "$test_name"
    else
        fail "$test_name" "'$topic' should not be listed, body=$body"
    fi
}

assert_http_code() {
    local test_name="$1"
    local actual_code="$2"
    local expected_code="$3"
    if [ "$actual_code" = "$expected_code" ]; then
        pass "$test_name"
    else
        fail "$test_name" "expected HTTP $expected_code, got HTTP $actual_code"
    fi
}

# ============================================================
# Start Kafka
# ============================================================

$HERE/pre-test.sh
if [ $? -ne 0 ]; then
    echo "FATAL: Failed to start Kafka"
    exit 1
fi

# ============================================================
# Start mocktopus
# ============================================================

MOCKTOPUS_LOG=$(mktemp /tmp/mocktopus.XXXXXX.log)

echo "==> Starting mocktopus"
$MOCKTOPUS --port 0 --kafka localhost:9092 > "$MOCKTOPUS_LOG" 2>&1 &
MOCKTOPUS_PID=$!

# Wait for mocktopus to print its port
MOCKTOPUS_PORT=""
for i in $(seq 1 20); do
    MOCKTOPUS_PORT=$(grep -oP 'listening on port \K[0-9]+' "$MOCKTOPUS_LOG" 2>/dev/null || true)
    if [ -n "$MOCKTOPUS_PORT" ]; then
        break
    fi
    sleep 0.5
done

if [ -z "$MOCKTOPUS_PORT" ]; then
    echo "FATAL: mocktopus did not start"
    cat "$MOCKTOPUS_LOG"
    rm -f "$MOCKTOPUS_LOG"
    kill $MOCKTOPUS_PID 2>/dev/null
    wait $MOCKTOPUS_PID 2>/dev/null
    $HERE/post-test.sh 1
    exit 1
fi

BASE_URL="http://localhost:${MOCKTOPUS_PORT}"
echo "==> mocktopus running on port $MOCKTOPUS_PORT (PID $MOCKTOPUS_PID)"

# ============================================================
# Run tests
# ============================================================

TOPIC1="test-ns.alpha"
TOPIC2="test-ns.beta"

echo ""
echo "================================================"
echo "Test: Empty topic listing"
echo "================================================"

BODY=$(curl -s "$BASE_URL/api/v4/topics")
assert_topic_not_listed "$TOPIC1 absent initially" "$BODY" "$TOPIC1"

echo ""
echo "================================================"
echo "Test: Create first topic"
echo "================================================"

HTTP_CODE=$(curl -s -o /dev/null -w "%{http_code}" -X PUT "$BASE_URL/api/v4/topics/$TOPIC1")
assert_http_code "PUT $TOPIC1 returns 201" "$HTTP_CODE" "201"

# Allow Kafka metadata to propagate
sleep 2

echo ""
echo "================================================"
echo "Test: Create second topic"
echo "================================================"

HTTP_CODE=$(curl -s -o /dev/null -w "%{http_code}" -X PUT "$BASE_URL/api/v4/topics/$TOPIC2")
assert_http_code "PUT $TOPIC2 returns 201" "$HTTP_CODE" "201"

sleep 2

echo ""
echo "================================================"
echo "Test: List topics after creation"
echo "================================================"

BODY=$(curl -s "$BASE_URL/api/v4/topics")
assert_topic_listed "$TOPIC1 listed" "$BODY" "$TOPIC1"
assert_topic_listed "$TOPIC2 listed" "$BODY" "$TOPIC2"

echo ""
echo "================================================"
echo "Test: Create duplicate topic (should change nothing)"
echo "================================================"

HTTP_CODE=$(curl -s -o /dev/null -w "%{http_code}" -X PUT "$BASE_URL/api/v4/topics/$TOPIC1")
assert_http_code "PUT duplicate topic returns 204" "$HTTP_CODE" "204"

echo ""
echo "================================================"
echo "Test: Delete first topic"
echo "================================================"

HTTP_CODE=$(curl -s -o /dev/null -w "%{http_code}" -X DELETE "$BASE_URL/api/v4/topics/$TOPIC1")
assert_http_code "DELETE $TOPIC1 returns 204" "$HTTP_CODE" "204"

sleep 2

echo ""
echo "================================================"
echo "Test: List topics after deletion"
echo "================================================"

BODY=$(curl -s "$BASE_URL/api/v4/topics")
assert_topic_not_listed "$TOPIC1 removed" "$BODY" "$TOPIC1"
assert_topic_listed "$TOPIC2 still present" "$BODY" "$TOPIC2"

echo ""
echo "================================================"
echo "Test: Delete non-existent topic (should fail)"
echo "================================================"

HTTP_CODE=$(curl -s -o /dev/null -w "%{http_code}" -X DELETE "$BASE_URL/api/v4/topics/test-ns.no-such-topic")
assert_http_code "DELETE non-existent topic returns 404" "$HTTP_CODE" "404"

echo ""
echo "================================================"
echo "Test: Clean up — delete remaining topic"
echo "================================================"

HTTP_CODE=$(curl -s -o /dev/null -w "%{http_code}" -X DELETE "$BASE_URL/api/v4/topics/$TOPIC2")
assert_http_code "DELETE $TOPIC2 returns 204" "$HTTP_CODE" "204"

sleep 2

echo ""
echo "================================================"
echo "Test: No topics after full cleanup"
echo "================================================"

BODY=$(curl -s "$BASE_URL/api/v4/topics")
assert_topic_not_listed "$TOPIC2 absent after cleanup" "$BODY" "$TOPIC2"

# ============================================================
# Cleanup
# ============================================================

echo ""
echo "================================================"
echo "Stopping mocktopus"
echo "================================================"

kill $MOCKTOPUS_PID 2>/dev/null
wait $MOCKTOPUS_PID 2>/dev/null
rm -f "$MOCKTOPUS_LOG"

echo ""
echo "================================================"
echo "Results: $PASS/$TESTS passed, $FAIL failed"
echo "================================================"

if [ "$FAIL" -ne 0 ]; then
    RET=1
else
    RET=0
fi

$HERE/post-test.sh $RET
exit $RET
