-- +goose Up
-- ids are uint64 in the API and the same bits as bigint here
CREATE TABLE orders (
    id         bigint PRIMARY KEY,
    pickup_lat double precision NOT NULL,
    pickup_lon double precision NOT NULL,
    status     text NOT NULL CHECK (status IN ('created', 'assigned', 'no_driver', 'canceled', 'failed', 'completed')),
    driver_id  bigint,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL
);

CREATE TABLE order_events (
    id        bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id  bigint NOT NULL REFERENCES orders,
    status    text NOT NULL,
    driver_id bigint,
    at        timestamptz NOT NULL
);

CREATE INDEX order_events_order_id ON order_events (order_id);

-- events that are not in Kafka yet
CREATE TABLE outbox (
    event_id bigint PRIMARY KEY REFERENCES order_events
);

-- +goose Down
DROP TABLE outbox;
DROP TABLE order_events;
DROP TABLE orders;
