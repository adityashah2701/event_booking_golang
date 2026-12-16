-- +goose Up

ALTER TABLE bookings
    DROP CONSTRAINT IF EXISTS bookings_status_check;

ALTER TABLE bookings
    ADD CONSTRAINT bookings_status_check
    CHECK (status IN ('PENDING', 'CONFIRMED', 'CANCELLED', 'USER_CANCELLED', 'EXPIRED', 'REFUND_REQUIRED', 'REFUNDED'));

-- +goose Down

UPDATE bookings SET status = 'CANCELLED' WHERE status = 'USER_CANCELLED';

ALTER TABLE bookings
    DROP CONSTRAINT IF EXISTS bookings_status_check;

ALTER TABLE bookings
    ADD CONSTRAINT bookings_status_check
    CHECK (status IN ('PENDING', 'CONFIRMED', 'CANCELLED', 'EXPIRED', 'REFUND_REQUIRED', 'REFUNDED'));
