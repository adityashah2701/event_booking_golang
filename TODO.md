# Event Booking API: kya baaki hai

Priority: **P0** = bug, pehle karo · **P1** = API poori lagne ke liye · **P2** = product features · **P3** = production / scale

## Jo already hai

- [x] Auth: register, login, refresh (reuse detection), logout, `/auth/me`
- [x] Events: create, update, detail (Redis cache), list (keyset pagination)
- [x] Bookings: reserve (row lock + idempotency + rate limit), get, list mine
- [x] Payment webhook (HMAC verified)
- [x] Transactional outbox + Kafka relay, consumer with DLQ, hold sweeper
- [x] Repository layer (`Store` + `ExecTx`)
- [x] Security headers, OpenAPI docs (`/docs`), health checks
- [x] `.env.example`, CI workflow

## P0: Bugs

- [ ] **Expired booking pe payment success aaye to paisa gaya, seat nahi mili.** `FinalizePayment` non-`PENDING` booking pe `nil` return karta hai, to webhook ko 200 milta hai. Refund flag karo ya seat dobara reserve karne ki koshish karo.
- [ ] **Jo event ho chuka hai uski seat book ho jati hai.** `ReserveSeats` mein `events.starts_at` ka check nahi hai.
- [ ] **DLQ publish fail ho to message kho jata hai.** `processWithRetry` sirf log karta hai, aur offset phir bhi commit ho jata hai.
- [ ] **Hold sweeper bahut slow hai.** 100 bookings per 15 sec (~6/sec per worker). Jab tak batch full aaye, loop mein chalate raho.

## P1: Missing endpoints

Bookings
- [ ] `POST /bookings/:id/cancel` (seats wapas + outbox event)
- [ ] `POST /bookings/:id/pay` (payment intent banana)
- [ ] Booking response mein event title aur tier name

Events
- [ ] `GET /events/mine` (organizer ke apne events)
- [ ] `DELETE /events/:id` ya event cancel (existing bookings ka kya hoga, ye bhi decide karna)
- [ ] `GET /events` mein search aur filters: text, venue, date, price
- [ ] `POST /events/:id/tiers`, `PATCH /events/:id/tiers/:tierId`
- [ ] `GET /events/:id/bookings` (organizer ke liye attendee list)
- [ ] Real partial update: `PATCH /events/:id` abhi saare fields required maangta hai

Users
- [ ] `/auth/me` mein email aur created_at (`GetUserByID` query chahiye)
- [ ] `PATCH /users/me` (profile update)
- [ ] `POST /auth/change-password` (baaki sessions revoke)

## P2: Product features

- [ ] Forgot / reset password
- [ ] Email verification
- [ ] Real emails (consumer abhi sirf log karta hai)
- [ ] Ticket + signed QR code generation
- [ ] Check-in endpoint (QR scan, ek ticket ek hi baar)
- [ ] Refunds
- [ ] Admin routes (`admin` role hai, admin ke apne endpoints nahi)
- [ ] Webhook event ID se dedupe + timestamp check (replay protection)

## P3: Production

Security
- [ ] CORS
- [ ] Global request body size limit
- [ ] Login / register pe rate limit + brute-force lockout
- [ ] Prod mein `/docs` band ya auth ke peeche

Ops
- [ ] `api`, `worker`, `migrate` services in `docker-compose.yml`
- [ ] Prometheus metrics
- [ ] Tracing (OpenTelemetry)
- [ ] README
- [ ] Makefile `.env` ke bina bhi chale (`-include .env`)

Tests
- [ ] Handler tests
- [ ] Webhook HMAC test
- [ ] Refresh token reuse test
- [ ] `ExecTx` rollback test
- [ ] Rate limiter test
- [ ] DLQ routing test

Scale (tab, jab load test bole)
- [ ] Outbox relay: bada batch size
- [ ] `outbox_events` ki published rows ka cleanup
- [ ] PgBouncer
- [ ] HTTP caching (`Cache-Control`, `ETag`) on event reads
- [ ] Redis seat counter as gate for flash sales

## Suggested order

1. Saare P0
2. Booking cancel (best practice task: query, sqlc, service, handler, route, test)
3. `/events/mine` + search
4. Tiers edit + attendee list
5. Tickets, QR, email
6. P3
