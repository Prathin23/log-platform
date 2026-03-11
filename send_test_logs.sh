#!/bin/bash
# scripts/send_test_logs.sh
# Sends a burst of test logs to the ingester to verify the pipeline is working.
# Usage: ./scripts/send_test_logs.sh

INGESTER_URL="http://localhost:8080"
API_URL="http://localhost:8081"

echo "==> Sending single log..."
curl -s -X POST "$INGESTER_URL/logs" \
  -H "Content-Type: application/json" \
  -d '{
    "service": "auth-service",
    "level": "ERROR",
    "message": "connection refused: could not reach database",
    "trace_id": "abc-123",
    "meta": {"host": "web-01", "region": "us-east-1"}
  }' | jq .

echo ""
echo "==> Sending batch of 5 logs..."
curl -s -X POST "$INGESTER_URL/logs/batch" \
  -H "Content-Type: application/json" \
  -d '[
    {"service": "auth-service",    "level": "INFO",  "message": "user login successful", "meta": {"user_id": "u1"}},
    {"service": "payment-service", "level": "WARN",  "message": "payment retry attempt 2/3"},
    {"service": "payment-service", "level": "ERROR", "message": "payment failed: card declined"},
    {"service": "api-gateway",     "level": "INFO",  "message": "GET /api/products 200 OK"},
    {"service": "api-gateway",     "level": "DEBUG", "message": "rate limit check passed"}
  ]' | jq .

echo ""
echo "==> Waiting 2s for Kafka + ES to process..."
sleep 2

echo ""
echo "==> Querying all ERROR logs..."
curl -s -X POST "$API_URL/query" \
  -H "Content-Type: application/json" \
  -d '{"level": "ERROR", "limit": 10}' | jq .

echo ""
echo "==> Querying auth-service logs..."
curl -s "$API_URL/query?service=auth-service" | jq .

echo ""
echo "==> Full-text search for 'payment'..."
curl -s "$API_URL/query?q=payment" | jq .

echo ""
echo "==> Checking ingester health..."
curl -s "$INGESTER_URL/health" | jq .
