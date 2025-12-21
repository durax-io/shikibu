#!/bin/bash
# Crash recovery test script for wait_event_server.rb
# Usage: ./examples/wait_event_server_crash_test.sh
#
# This script demonstrates workflow crash recovery:
# 1. Starts the server
# 2. Creates an order (workflow waits for payment)
# 3. Kills the server (simulating crash)
# 4. Restarts the server (detects pending workflow)
# 5. Sends payment event
# 6. Verifies workflow completes

set -e

BASE_URL="http://localhost:9292"
DB_FILE="examples/wait_event_server.db"

echo "============================================"
echo "Crash Recovery Test Script"
echo "============================================"
echo ""

# Clean up any existing database
rm -f "$DB_FILE"

# Step 1: Start server
echo "=== Step 1: Starting server ==="
bundle exec ruby examples/wait_event_server.rb &
SERVER_PID=$!
echo "Server PID: $SERVER_PID"
sleep 3

# Step 2: Create an order
echo ""
echo "=== Step 2: Create an order ==="
ORDER_RESPONSE=$(curl -s -X POST "$BASE_URL/orders" \
  -H 'Content-Type: application/json' \
  -d '{"order_id": "ORD-CRASH-TEST"}')
echo "$ORDER_RESPONSE"
INSTANCE_ID=$(echo "$ORDER_RESPONSE" | grep -o '"instance_id":"[^"]*"' | cut -d'"' -f4)
echo "Instance ID: $INSTANCE_ID"
sleep 2

echo ""
echo "=== Checking status (should be waiting_for_message) ==="
curl -s "$BASE_URL/status"
echo ""

# Step 3: Kill the server (simulate crash)
echo ""
echo "=== Step 3: Killing server (simulating crash) ==="
kill -9 $SERVER_PID 2>/dev/null || true
wait $SERVER_PID 2>/dev/null || true
sleep 1
echo "Server killed."

# Step 4: Restart server
echo ""
echo "=== Step 4: Restarting server ==="
bundle exec ruby examples/wait_event_server.rb &
SERVER_PID=$!
echo "Server PID: $SERVER_PID"
sleep 3

echo ""
echo "=== Checking status (workflow should still be pending) ==="
curl -s "$BASE_URL/status"
echo ""

# Step 5: Send payment event
echo ""
echo "=== Step 5: Send payment event ==="
curl -s -X POST "$BASE_URL/events" \
  -H 'Content-Type: application/json' \
  -H 'Ce-Type: payment.confirmed' \
  -H 'Ce-Source: payment-service' \
  -H 'Ce-Id: evt-CRASH-001' \
  -H 'Ce-Specversion: 1.0' \
  -d '{"order_id": "ORD-CRASH-TEST", "amount": 299.99}'
echo ""

# Step 6: Wait and verify
echo ""
echo "=== Step 6: Wait for workflow to complete... ==="
sleep 15

echo ""
echo "=== Checking final status (should be completed) ==="
curl -s "$BASE_URL/status"
echo ""

# Cleanup
echo ""
echo "=== Cleaning up ==="
kill $SERVER_PID 2>/dev/null || true
wait $SERVER_PID 2>/dev/null || true
rm -f "$DB_FILE"

echo ""
echo "============================================"
echo "Crash Recovery Test Complete!"
echo "============================================"
