CREATE TABLE orders (
  order_id VARCHAR(36) PRIMARY KEY,
  event_time TIMESTAMP,
  channel VARCHAR(10),
  customer_id VARCHAR(20),
  table_number INT,
  dish VARCHAR(60),
  dish_category VARCHAR(20),
  items_count INT,
  total_amount NUMERIC(8,2),
  ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE kitchen_events (
  event_id VARCHAR(36) PRIMARY KEY,
  order_id VARCHAR(36),
  event_time TIMESTAMP,
  status VARCHAR(15),
  station VARCHAR(20),
  prep_seconds INT,
  ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE payments (
  payment_id VARCHAR(36) PRIMARY KEY,
  order_id VARCHAR(36),
  event_time TIMESTAMP,
  method VARCHAR(10),
  amount NUMERIC(8,2),
  tip NUMERIC(6,2),
  status VARCHAR(10),
  ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);