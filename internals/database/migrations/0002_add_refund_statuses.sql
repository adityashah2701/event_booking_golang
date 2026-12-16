-- +goose Up


ALTER TABLE bookings 
    DROP CONSTRAINT IF EXISTS bookings_status_check;

ALTER TABLE bookings
    ADD CONSTRAINT bookings_status_check
    CHECK (status IN ('PENDING','CONFIRMED','CANCELLED', 'EXPIRED', 'REFUND_REQUIRED', 'REFUNDED'));

-- +goose Down

ALTER TABLE bookings 
    DROP CONSTRAINT IF EXISTS bookings_status_check;

ALTER TABLE bookings
    ADD CONSTRAINT bookings_status_check
    CHECK (status IN ('PENDING', 'CONFIRMED', 'CANCELLED', 'EXPIRED'));