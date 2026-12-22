-- The assignments table continues to contain at most one owner per order.
-- Archive the previous acceptance when a rider disconnects before pickup.
CREATE TABLE rider_incidents (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  order_id uuid NOT NULL,
  rider_id uuid NOT NULL,
  offer_id uuid NOT NULL,
  accepted_at timestamptz NOT NULL,
  last_ping timestamptz,
  kind text NOT NULL CHECK (kind IN ('REQUEUED','OFFLINE_IN_TRANSIT')),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  resolved_at timestamptz,
  FOREIGN KEY (offer_id,order_id,rider_id) REFERENCES offers(id,order_id,rider_id)
);
CREATE UNIQUE INDEX incident_open ON rider_incidents(offer_id) WHERE resolved_at IS NULL;
CREATE INDEX recent_incidents ON rider_incidents(created_at DESC);
CREATE TABLE dispatch_health (
  singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
  last_sweep timestamptz NOT NULL
);
ALTER TABLE rider_locations ADD COLUMN observed_at timestamptz;
CREATE TABLE gps_flags (
  rider_id uuid NOT NULL REFERENCES actors(id),
  kind text NOT NULL CHECK (kind IN ('INVALID_COORDINATES','STALE_PING','CLOCK_SKEW','POSITION_JUMP','EXCESS_SPEED')),
  occurrences bigint NOT NULL DEFAULT 1,
  last_seen timestamptz NOT NULL DEFAULT clock_timestamp(),
  distance_m integer,
  speed_mps integer,
  PRIMARY KEY (rider_id,kind)
);
CREATE INDEX latest_flags ON gps_flags(last_seen DESC);
CREATE INDEX active_orders ON orders(updated_at,id) WHERE status NOT IN ('CANCELLED','DELIVERED');
CREATE INDEX restaurant_history ON orders(restaurant_id,updated_at DESC) WHERE status='DELIVERED';
CREATE INDEX orders_recent_ready ON orders(ready_at) WHERE ready_at IS NOT NULL;
CREATE INDEX recent_offers ON offers(created_at);
