#!/bin/bash
# Test script for shikibuinstanceid targeted event delivery
# Usage: ./examples/wait_event_server_targeted_test.sh
#
# This script demonstrates Point-to-Point event delivery:
# 1. Starts the server
# 2. Creates an order (workflow waits for payment)
# 3. Sends payment event WITH shikibuinstanceid targeting
# 4. Verifies workflow completes

set -e

BASE_URL="http://localhost:9292"
DB_FILE="examples/wait_event_server.db"

echo "============================================"
echo "Targeted Event Delivery Test (shikibuinstanceid)"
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
  -d '{"order_id": "ORD-TARGETED-001", "timeout_seconds": 60}')
echo "$ORDER_RESPONSE"

# Extract instance_id using Python
INSTANCE_ID=$(echo "$ORDER_RESPONSE" | python3 -c "import sys,json; print(json.load(sys.stdin)['instance_id'])")
echo "Instance ID: $INSTANCE_ID"
sleep 2

# Step 3: Check status (should be waiting_for_message)
echo ""
echo "=== Step 3: Check status (should be waiting_for_message) ==="
curl -s "$BASE_URL/status"
echo ""

# Step 4: Send payment event WITH shikibuinstanceid
echo ""
echo "=== Step 4: Send payment event with shikibuinstanceid targeting ==="
echo "Target Instance: $INSTANCE_ID"
curl -s -X POST "$BASE_URL/events" \
  -H 'Content-Type: application/json' \
  -H 'Ce-Type: payment.confirmed' \
  -H 'Ce-Source: payment-service' \
  -H 'Ce-Id: evt-targeted-001' \
  -H 'Ce-Specversion: 1.0' \
  -H "Ce-Shikibuinstanceid: $INSTANCE_ID" \
  -d '{"order_id": "ORD-TARGETED-001", "amount": 199.99}'
echo ""

# Step 5: Wait and verify
echo ""
echo "=== Step 5: Wait for workflow to complete... ==="
sleep 8

echo ""
echo "=== Step 6: Check final status (should be completed) ==="
curl -s "$BASE_URL/status"
echo ""

# Check specific instance status
echo ""
echo "=== Step 7: Check specific instance status ==="
curl -s "$BASE_URL/status?id=$INSTANCE_ID"
echo ""

# Cleanup
echo ""
echo "=== Cleaning up ==="
kill $SERVER_PID 2>/dev/null || true
wait $SERVER_PID 2>/dev/null || true
rm -f "$DB_FILE"

echo ""
echo "============================================"
echo "Targeted Event Delivery Test Complete!"
echo "============================================"
