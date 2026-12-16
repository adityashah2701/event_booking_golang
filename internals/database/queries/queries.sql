-- name: CreateUser :one
INSERT INTO users (email, password_hash, role)
VALUES ($1, $2, $3)
RETURNING id, email, password_hash, role, created_at, name;

-- name: GetUserByEmail :one
SELECT id, email, password_hash, role, created_at, name
FROM users
WHERE email = $1;

-- name: GetUserByID :one
SELECT id, email, password_hash, role, created_at, name
FROM users
WHERE id = $1;

-- name: GetUserByIDForUpdate :one
SELECT id, email, password_hash, role, created_at, name
FROM users
WHERE id = $1
FOR UPDATE;

-- name: UpdateUserProfile :one
UPDATE users
SET name = $2, email = $3
WHERE id = $1
RETURNING id, email, password_hash, role, created_at, name;

-- name: UpdateUserPassword :exec
UPDATE users
SET password_hash = $2
WHERE id = $1;

-- name: CreateEvent :one
INSERT INTO events (organizer_id, title, description, venue, starts_at)
VALUES ($1, $2, $3, $4, $5)
RETURNING id, organizer_id, title, description, venue, starts_at, created_at, status;

-- name: GetEventByID :one
SELECT id, organizer_id, title, description, venue, starts_at, created_at, status
FROM events
WHERE id = $1;

-- name: UpdateEvent :one
UPDATE events
SET title = $2, description = $3, venue = $4, starts_at = $5
WHERE id = $1 AND organizer_id = $6
RETURNING id, organizer_id, title, description, venue, starts_at, created_at, status;

-- name: CreateTicketTier :one
INSERT INTO ticket_tiers (event_id, name, price_cents, total_seats, available_seats)
VALUES ($1, $2, $3, $4, $4)
RETURNING id, event_id, name, price_cents, total_seats, available_seats;

-- name: ListTiersByEvent :many
SELECT id, event_id, name, price_cents, total_seats, available_seats
FROM ticket_tiers
WHERE event_id = $1
ORDER BY price_cents ASC;

-- name: GetTicketTierForUpdate :one
SELECT t.id, t.event_id, t.name, t.price_cents, t.total_seats, t.available_seats,
       e.starts_at AS event_starts_at, e.status AS event_status
FROM ticket_tiers t
JOIN events e ON e.id = t.event_id
WHERE t.id = $1
FOR UPDATE OF t;

-- name: DecrementAvailableSeats :exec
UPDATE ticket_tiers
SET available_seats = available_seats - sqlc.arg(quantity)::int
WHERE id = sqlc.arg(id);

-- name: IncrementAvailableSeats :exec
UPDATE ticket_tiers
SET available_seats = available_seats + sqlc.arg(quantity)::int
WHERE id = sqlc.arg(id);

-- name: CreateBooking :one
INSERT INTO bookings (user_id, tier_id, quantity, total_cents, status, idem_key, expires_at)
VALUES ($1, $2, $3, $4, 'PENDING', $5, $6)
RETURNING id, user_id, tier_id, quantity, total_cents, status, idem_key, expires_at, created_at, payment_intent_id;

-- name: GetBookingForUpdate :one
SELECT id, user_id, tier_id, quantity, total_cents, status, idem_key, expires_at, created_at, payment_intent_id
FROM bookings
WHERE id = $1
FOR UPDATE;

-- name: UpdateBookingStatus :one
UPDATE bookings
SET status = $2
WHERE id = $1
RETURNING id, user_id, tier_id, quantity, total_cents, status, idem_key, expires_at, created_at, payment_intent_id;

-- name: GetExpiredPendingBookings :many
SELECT id, user_id, tier_id, quantity
FROM bookings
WHERE status = 'PENDING' AND expires_at < NOW()
LIMIT 100
FOR UPDATE SKIP LOCKED;

-- name: InsertOutboxEvent :exec
INSERT INTO outbox_events (topic, partition_key, event_type, payload, request_id)
VALUES ($1, $2, $3, $4, $5);

-- name: GetUnpublishedOutboxEvents :many
SELECT id, topic, partition_key, event_type, payload, request_id, created_at
FROM outbox_events
WHERE published_at IS NULL
ORDER BY created_at ASC
LIMIT 50
FOR UPDATE SKIP LOCKED;

-- name: MarkOutboxEventPublished :exec
UPDATE outbox_events
SET published_at = NOW()
WHERE id = $1;

-- name: ListUpcomingEvents :many
SELECT e.id, e.organizer_id, e.title, e.description, e.venue, e.starts_at, e.created_at, e.status
FROM events e
WHERE e.status = 'ACTIVE'
  AND e.starts_at >= NOW()
  AND (e.starts_at, e.id) > (sqlc.arg(cursor_starts_at)::timestamptz, sqlc.arg(cursor_id)::uuid)
  AND (
      sqlc.arg(search_query)::text = ''
      OR e.title ILIKE '%' || sqlc.arg(search_query)::text || '%'
      OR e.description ILIKE '%' || sqlc.arg(search_query)::text || '%'
  )
  AND (
      sqlc.arg(venue_filter)::text = ''
      OR e.venue ILIKE '%' || sqlc.arg(venue_filter)::text || '%'
  )
  AND (NOT sqlc.arg(has_from)::bool OR e.starts_at >= sqlc.arg(from_time)::timestamptz)
  AND (NOT sqlc.arg(has_to)::bool OR e.starts_at <= sqlc.arg(to_time)::timestamptz)
  AND (
      sqlc.arg(max_price_cents)::bigint < 0
      OR EXISTS (
          SELECT 1 FROM ticket_tiers t
          WHERE t.event_id = e.id AND t.price_cents <= sqlc.arg(max_price_cents)::bigint
      )
  )
ORDER BY e.starts_at ASC, e.id ASC
LIMIT sqlc.arg(page_limit)::int;

-- name: GetBookingByIdemKey :one
SELECT id, user_id, tier_id, quantity, total_cents, status, idem_key, expires_at, created_at, payment_intent_id
FROM bookings
WHERE user_id = $1 AND idem_key = $2;

-- name: GetBookingByIDForUser :one
SELECT
    b.id,
    b.user_id,
    b.tier_id,
    b.quantity,
    b.total_cents,
    b.status,
    b.idem_key,
    b.payment_intent_id,
    b.expires_at,
    b.created_at,
    t.event_id,
    t.name AS tier_name,
    e.title AS event_title,
    e.venue AS event_venue,
    e.starts_at AS event_starts_at
FROM bookings b
JOIN ticket_tiers t ON t.id = b.tier_id
JOIN events e ON e.id = t.event_id
WHERE b.id = $1 AND b.user_id = $2;

-- name: ListBookingsByUser :many
SELECT
    b.id,
    b.user_id,
    b.tier_id,
    b.quantity,
    b.total_cents,
    b.status,
    b.idem_key,
    b.payment_intent_id,
    b.expires_at,
    b.created_at,
    t.event_id,
    t.name AS tier_name,
    e.title AS event_title,
    e.venue AS event_venue,
    e.starts_at AS event_starts_at
FROM bookings b
JOIN ticket_tiers t ON t.id = b.tier_id
JOIN events e ON e.id = t.event_id
WHERE b.user_id = $1
ORDER BY b.created_at DESC
LIMIT 50;

-- name: GetTicketTierByID :one
SELECT id, event_id, name, price_cents, total_seats, available_seats
FROM ticket_tiers
WHERE id = $1;

-- name: GetBookingForUserForUpdate :one
SELECT
    b.id,
    b.user_id,
    b.tier_id,
    b.quantity,
    b.total_cents,
    b.status,
    b.idem_key,
    b.payment_intent_id,
    b.expires_at,
    b.created_at,
    t.event_id,
    t.name AS tier_name,
    e.title AS event_title,
    e.venue AS event_venue,
    e.starts_at AS event_starts_at,
    e.status AS event_status
FROM bookings b
JOIN ticket_tiers t ON t.id = b.tier_id
JOIN events e ON e.id = t.event_id
WHERE b.id = $1 AND b.user_id = $2
FOR UPDATE OF b;

-- name: SetBookingPaymentIntent :one
UPDATE bookings
SET payment_intent_id = $2
WHERE id = $1
RETURNING id, user_id, tier_id, quantity, total_cents, status, idem_key, expires_at, created_at, payment_intent_id;

-- name: GetEventForUpdate :one
SELECT id, organizer_id, title, description, venue, starts_at, created_at, status
FROM events
WHERE id = $1
FOR UPDATE;

-- name: GetEventStatusForBookingForShare :one
SELECT e.status
FROM bookings b
JOIN ticket_tiers t ON t.id = b.tier_id
JOIN events e ON e.id = t.event_id
WHERE b.id = $1
FOR SHARE OF e;

-- name: CancelEvent :one
UPDATE events
SET status = 'CANCELLED'
WHERE id = $1
RETURNING id, organizer_id, title, description, venue, starts_at, created_at, status;

-- name: ListEventsByOrganizer :many
SELECT
    e.id,
    e.organizer_id,
    e.title,
    e.description,
    e.venue,
    e.starts_at,
    e.status,
    e.created_at,
    COALESCE(SUM(t.total_seats), 0)::bigint AS total_seats,
    COALESCE(SUM(t.total_seats - t.available_seats), 0)::bigint AS reserved_seats
FROM events e
LEFT JOIN ticket_tiers t ON t.event_id = e.id
WHERE e.organizer_id = $1
GROUP BY e.id
ORDER BY e.created_at DESC
LIMIT 50;

-- name: UpdateTicketTier :one
UPDATE ticket_tiers
SET name = $2, price_cents = $3, total_seats = $4, available_seats = $5
WHERE id = $1 AND event_id = $6
RETURNING id, event_id, name, price_cents, total_seats, available_seats;

-- name: GetActiveBookingsForEventForUpdate :many
SELECT b.id, b.user_id, b.tier_id, b.quantity, b.total_cents, b.status
FROM bookings b
JOIN ticket_tiers t ON t.id = b.tier_id
WHERE t.event_id = $1 AND b.status IN ('PENDING', 'CONFIRMED')
FOR UPDATE OF b;

-- name: ListEventBookings :many
SELECT
    b.id,
    b.user_id,
    u.email AS buyer_email,
    b.tier_id,
    t.name AS tier_name,
    b.quantity,
    b.total_cents,
    b.status,
    b.expires_at,
    b.created_at
FROM bookings b
JOIN ticket_tiers t ON t.id = b.tier_id
JOIN users u ON u.id = b.user_id
WHERE t.event_id = $1
  AND (sqlc.arg(status_filter)::text = '' OR b.status = sqlc.arg(status_filter)::text)
  AND (NOT sqlc.arg(has_cursor)::bool
       OR (b.created_at, b.id) < (sqlc.arg(cursor_created_at)::timestamptz, sqlc.arg(cursor_id)::uuid))
ORDER BY b.created_at DESC, b.id DESC
LIMIT sqlc.arg(page_limit)::int;