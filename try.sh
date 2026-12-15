# 1. Login as buyer and find your PENDING booking ID from Phase 6 (or create a fresh booking)
BUYER_TOKEN=$(curl -s -X POST http://localhost:8080/api/v1/auth/login \
  -H "Content-Type: application/json" \
  -d '{"email":"aditya@gmail.com","password":"Password123"}' | jq -r '.access_token')

BOOKING_ID=$(curl -s http://localhost:8080/api/v1/bookings \
  -H "Authorization: Bearer $BUYER_TOKEN" | jq -r '.bookings[0].id')
echo "Booking ID: $BOOKING_ID"

# 2. Unsigned or invalid signature -> rejected with 401 Unauthorized
curl -i -X POST http://localhost:8080/api/v1/webhooks/payments \
  -H "Content-Type: application/json" \
  -H "X-Signature: deadbeef" \
  -d "{\"booking_id\":\"$BOOKING_ID\",\"status\":\"succeeded\"}"

# 3. Sign the exact payload with WEBHOOK_SECRET ("dev-webhook-secret") and send -> 200 OK
PAYLOAD="{\"booking_id\":\"$BOOKING_ID\",\"status\":\"succeeded\"}"
SIG=$(printf '%s' "$PAYLOAD" | openssl dgst -sha256 -hmac "dev-webhook-secret" | awk '{print $2}')

curl -i -X POST http://localhost:8080/api/v1/webhooks/payments \
  -H "Content-Type: application/json" \
  -H "X-Signature: $SIG" \
  -d "$PAYLOAD"

# 4. Confirm booking status is now CONFIRMED and booking.confirmed is in outbox_events
curl -s http://localhost:8080/api/v1/bookings/$BOOKING_ID \
  -H "Authorization: Bearer $BUYER_TOKEN" | jq '{id, status, total_cents}'

docker compose exec postgres psql -U app -d eventbooking \
  -c "SELECT topic, event_type, partition_key, published_at FROM outbox_events WHERE topic = 'booking.events' ORDER BY created_at;"

# 5. Test rate limiter (6 rapid requests -> 6th returns 429 Too Many Requests + Retry-After)
for i in {1..6}; do
  curl -s -o /dev/null -w "Req $i: %{http_code}\n" -X POST http://localhost:8080/api/v1/bookings \
    -H "Authorization: Bearer $BUYER_TOKEN" \
    -H "Idempotency-Key: rl-test-$i" \
    -H "Content-Type: application/json" \
    -d '{"tier_id":"00000000-0000-0000-0000-000000000000","quantity":1}'
done