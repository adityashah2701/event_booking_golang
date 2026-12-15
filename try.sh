# 1. Verify Postgres + Redis + Kafka are all ready
curl -i http://localhost:8080/readyz

# 2. Verify all 4 Kafka topics exist and inspect messages on booking.events
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic booking.events \
  --from-beginning \
  --max-messages 2 \
  --property print.key=true \
  --property print.headers=true

# 3. Verify outbox_events in Postgres now have published_at populated
docker compose exec postgres psql -U app -d eventbooking \
  -c "SELECT topic, event_type, published_at IS NOT NULL AS published FROM outbox_events ORDER BY created_at;"