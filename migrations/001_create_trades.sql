CREATE TABLE trades (
    product_id text NOT NULL,
    trade_id text NOT NULL,
    price numeric NOT NULL CHECK (price > 0 AND price < 'Infinity'::numeric),
    size numeric NOT NULL CHECK (size > 0 AND size < 'Infinity'::numeric),
    traded_at timestamptz NOT NULL,
    PRIMARY KEY (product_id, trade_id)
);

CREATE INDEX trades_product_time_idx ON trades (product_id, traded_at);
