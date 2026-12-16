-- +goose Up

ALTER TABLE bookings 
    ADD COLUMN payment_intent_id TEXT NOT NULL DEFAULT '';

-- +goose Down

ALTER TABLE bookings    
    DROP COLUMN IF EXISTS payment_intent_id;