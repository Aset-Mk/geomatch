-- +goose Up
-- the trace of the request that made the event, it goes on to Kafka in the record headers
ALTER TABLE order_events ADD COLUMN trace text;

-- +goose Down
ALTER TABLE order_events DROP COLUMN trace;
