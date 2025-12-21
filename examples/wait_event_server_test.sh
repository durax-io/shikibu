#!/bin/bash
# Test script for wait_event_server.rb
# Usage: ./examples/wait_event_server_test.sh
#
# Before running this script, start the server in another terminal:
#   bundle exec ruby examples/wait_event_server.rb

set -e

BASE_URL="http://localhost:9292"

echo "============================================"
echo "Wait Event Server Test Script"
echo "============================================"
echo ""

# Test 1: Create an order
echo "=== Step 1: Create an order ==="
ORDER_RESPONSE=$(curl -s -X POST "$BASE_URL/orders" \
  -H 'Content-Type: application/json' \
  -d '{"order_id": "ORD-TEST-001"}')
echo "$ORDER_RESPONSE"
echo ""

# Extract instance_id from response
INSTANCE_ID=$(echo "$ORDER_RESPONSE" | grep -o '"instance_id":"[^"]*"' | cut -d'"' -f4)
echo "Instance ID: $INSTANCE_ID"
echo ""

# Test 2: Check status (should be waiting_for_message)
echo "=== Step 2: Check status (should be waiting_for_message) ==="
sleep 2
curl -s "$BASE_URL/status"
echo ""
echo ""

# Test 3: Send payment event
echo "=== Step 3: Send payment confirmation event ==="
curl -s -X POST "$BASE_URL/events" \
  -H 'Content-Type: application/json' \
  -H 'Ce-Type: payment.confirmed' \
  -H 'Ce-Source: payment-service' \
  -H 'Ce-Id: evt-TEST-001' \
  -H 'Ce-Specversion: 1.0' \
  -d '{"order_id": "ORD-TEST-001", "amount": 99.99}'
echo ""
echo ""

# Test 4: Wait and check final status
echo "=== Step 4: Wait for workflow to complete... ==="
echo "(Worker poll interval is ~2s, message delivery check is ~2s)"
sleep 10

echo "=== Step 5: Check final status (should be completed) ==="
curl -s "$BASE_URL/status"
echo ""
echo ""

# Check specific instance status
echo "=== Step 6: Check specific instance status ==="
curl -s "$BASE_URL/status?id=$INSTANCE_ID"
echo ""
echo ""

echo "============================================"
echo "Test Complete!"
echo "============================================"
