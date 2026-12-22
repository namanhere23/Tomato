CREATE TABLE actors (
  id uuid PRIMARY KEY,
  role text NOT NULL CHECK (role IN ('customer','restaurant','rider','admin')),
  pickup geography(Point,4326),
  CHECK ((role = 'restaurant') = (pickup IS NOT NULL))
);
CREATE TABLE menu_items (
  restaurant_id uuid NOT NULL REFERENCES actors(id),
  sku text NOT NULL,
  price integer NOT NULL CHECK (price > 0),
  PRIMARY KEY (restaurant_id, sku)
);
CREATE TABLE rider_slots (
  rider_id uuid NOT NULL REFERENCES actors(id),
  slot integer NOT NULL CHECK (slot > 0),
  PRIMARY KEY (rider_id, slot)
);
CREATE TABLE rider_locations (
  rider_id uuid PRIMARY KEY REFERENCES actors(id),
  point geography(Point,4326) NOT NULL,
  received_at timestamptz NOT NULL
);
CREATE INDEX rider_locations_geo ON rider_locations USING gist(point);
CREATE TABLE orders (
  id uuid PRIMARY KEY,
  customer_id uuid NOT NULL REFERENCES actors(id),
  restaurant_id uuid NOT NULL REFERENCES actors(id),
  delivery geography(Point,4326) NOT NULL,
  items jsonb NOT NULL,
  total integer NOT NULL CHECK (total > 0),
  status text NOT NULL DEFAULT 'PLACED' CHECK (status IN ('PLACED','ACCEPTED','READY','PICKED_UP','DELIVERED','CANCELLED')),
  payment_status text NOT NULL DEFAULT 'PENDING' CHECK (payment_status IN ('PENDING','PAID','REFUNDED')),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  ready_at timestamptz
);
CREATE TABLE order_events (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  order_id uuid NOT NULL REFERENCES orders(id),
  status text NOT NULL,
  occurred_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE order_requests (
  customer_id uuid NOT NULL REFERENCES actors(id),
  key text NOT NULL,
  fingerprint text NOT NULL,
  response jsonb,
  PRIMARY KEY (customer_id,key)
);
CREATE TABLE payment_events (
  id text PRIMARY KEY,
  order_id uuid NOT NULL UNIQUE REFERENCES orders(id),
  amount integer NOT NULL,
  received_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE mock_refunds (
  order_id uuid PRIMARY KEY REFERENCES payment_events(order_id),
  refunded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE dispatch_jobs (
  order_id uuid PRIMARY KEY REFERENCES orders(id),
  run_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  lease_until timestamptz,
  lease_token uuid,
  tried_riders uuid[] NOT NULL DEFAULT '{}',
  misses integer NOT NULL DEFAULT 0
);
CREATE INDEX dispatch_due ON dispatch_jobs(run_at,order_id);
CREATE TABLE offers (
  id uuid PRIMARY KEY,
  order_id uuid NOT NULL REFERENCES orders(id),
  rider_id uuid NOT NULL,
  slot integer NOT NULL,
  state text NOT NULL CHECK (state IN ('PENDING','ACCEPTED','EXPIRED','CANCELLED','COMPLETED')),
  created_at timestamptz NOT NULL,
  expires_at timestamptz NOT NULL,
  ended_at timestamptz,
  CHECK ((state IN ('PENDING','ACCEPTED')) = (ended_at IS NULL)),
  FOREIGN KEY (rider_id,slot) REFERENCES rider_slots(rider_id,slot),
  UNIQUE (id,order_id,rider_id)
);
CREATE UNIQUE INDEX live_order_offer ON offers(order_id) WHERE state IN ('PENDING','ACCEPTED');
CREATE UNIQUE INDEX live_slot_offer ON offers(rider_id,slot) WHERE state IN ('PENDING','ACCEPTED');
CREATE INDEX pending_rider_offers ON offers(rider_id, expires_at) WHERE state = 'PENDING';
CREATE INDEX offer_order_history ON offers(order_id, created_at);
CREATE TABLE assignments (
  order_id uuid PRIMARY KEY,
  offer_id uuid NOT NULL UNIQUE,
  rider_id uuid NOT NULL,
  accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  FOREIGN KEY (offer_id,order_id,rider_id) REFERENCES offers(id,order_id,rider_id)
);
CREATE TABLE support_checks (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  order_id uuid NOT NULL REFERENCES orders(id),
  reason text NOT NULL,
  facts jsonb NOT NULL,
  checked_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
